package rpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

// Only carry IDs: a queued bank should not pin disconnected clients.
type blockEvent struct {
	viewEvent
	ids        []uint64
	generation uint64
}

type blockRequest struct {
	config blockHistoryConfig
	all    bool
	// A version error holds this subscription at the unsupported slot.
	// The worker retries that same immutable result until unsubscribe.
	versionError *blockNotice
}

type blockNotice struct {
	Context struct {
		Slot uint64 `json:"slot"`
	} `json:"context"`
	Value struct {
		Slot  uint64        `json:"slot"`
		Block *encodedBlock `json:"block"`
		Err   any           `json:"err"`
	} `json:"value"`
}

// EnableBlockSubscriptions must precede Serve and replay.
func (ps *PubSub) EnableBlockSubscriptions(session *replay.TransactionHistorySession) {
	ps.readBlock = session.EnableBlockSubscriptions()
}

func (ps *PubSub) subscribeBlock(c *pubsubClient, req *pubsubRequest) error {
	params, err := decodeBoundedParams(jsonrpc.RawParams(req.Params), maxStandardRPCParamsBytes, maxStandardRPCParamElements)
	if err != nil || len(params) < 1 || len(params) > 2 {
		return &InvalidParamsError{Message: "blockSubscribe requires a filter and optional config"}
	}
	conf, err := parseBlockConfig(params, "blockSubscribe")
	if err != nil {
		return err
	}
	sub := &subscription{kind: "block", level: bankview.Finalized, block: &blockRequest{config: conf}}
	var name string
	if json.Unmarshal(params[0], &name) == nil && name == "all" {
		sub.block.all = true
	} else {
		var filter map[string]string
		if json.Unmarshal(params[0], &filter) != nil || len(filter) != 1 || len(filter["mentionsAccountOrProgram"]) > 44 {
			return &InvalidParamsError{Message: "expected all or mentionsAccountOrProgram"}
		}
		sub.key, err = solana.PublicKeyFromBase58(filter["mentionsAccountOrProgram"])
		if err != nil {
			return &InvalidParamsError{Message: "invalid mentionsAccountOrProgram address"}
		}
	}
	return ps.subscribe(c, req.ID, sub)
}

func (ps *PubSub) dispatchBlocks(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-ps.blockEvents:
			ps.sendBlocks(ctx, ev)
		}
	}
}

// A single pass over resolved keys covers all mentions, including loaded
// addresses. A matching transaction contributes at most once per filter.
func blockMatches(ctx context.Context, block *replay.BlockReplay, wanted map[solana.PublicKey][]int) error {
	for i, record := range block.Records {
		if err := ctx.Err(); err != nil {
			return err
		}
		m, err := transactionhistory.UnmarshalMetadata(record.Metadata)
		if err != nil {
			return err
		}
		for _, key := range m.AccountKeys {
			if matches, ok := wanted[key]; ok && (len(matches) == 0 || matches[len(matches)-1] != i) {
				wanted[key] = append(matches, i)
			}
		}
	}
	return nil
}

func encodeSubscriptionBlock(ctx context.Context, block *replay.BlockReplay, config blockHistoryConfig, indices []int) (*encodedBlock, error) {
	remaining := pubsubClientBytes - 1024
	if config.rewards {
		remaining -= len(block.Rewards) * 256
		if remaining < 0 {
			return nil, transactionhistory.ErrLimit
		}
	}
	out := &encodedBlock{GetBlockResp: replayBlockHeader(block, config.rewards)}
	switch config.details {
	case "none":
		return out, nil
	case "signatures":
		if len(indices) > remaining/91 {
			return nil, transactionhistory.ErrLimit
		}
		out.Signatures = make([]string, len(indices))
		for j, i := range indices {
			out.Signatures[j] = solana.Signature(block.Records[i].FirstSignature).String()
		}
	default:
		out.Transactions = make([]json.RawMessage, len(indices))
		for j, i := range indices {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			tx, err := replayBlockTransaction(block, i, config)
			if err != nil {
				return nil, err
			}
			raw, err := json.Marshal(tx)
			if err != nil {
				return nil, err
			}
			remaining -= len(raw) + 1
			if remaining < 0 {
				return nil, transactionhistory.ErrLimit
			}
			out.Transactions[j] = raw
		}
	}
	return out, nil
}

func sameBlockRequest(a, b *subscription) bool {
	return a.key == b.key && a.block.all == b.block.all && a.block.config.equal(b.block.config)
}

func (ps *PubSub) sendBlocks(ctx context.Context, ev blockEvent) {
	var subs []*subscription
	wanted := make(map[solana.PublicKey][]int)
	ps.mu.Lock()
	for _, id := range ev.ids {
		s := ps.subs[id]
		if s == nil {
			continue
		}
		select {
		case <-s.client.done:
			continue
		default:
		}
		subs = append(subs, s)
		if !s.block.all {
			wanted[s.key] = nil
		}
	}
	ps.mu.Unlock()
	if len(subs) == 0 {
		return
	}
	check := func() error {
		if err := ps.readEvent(ctx, bankview.Finalized, &ev.viewEvent, func(*bankview.Read) error { return nil }); err != nil {
			return err
		}
		if pending, now := ps.server.recoveryState(); pending || now != ev.generation {
			return errHistoryRecovering
		}
		return nil
	}
	if check() != nil {
		for _, s := range subs {
			ps.disconnect(s)
		}
		return
	}
	subs = slices.DeleteFunc(subs, func(s *subscription) bool {
		if s.id <= ps.droppedThrough.Load() {
			ps.disconnect(s)
			return true
		}
		if s.block.versionError == nil {
			return false
		}
		ps.notify(s, "blockNotification", s.block.versionError)
		return true
	})
	if len(subs) == 0 {
		return
	}
	block := ps.readBlock(ctx, ev.bank.Value())
	valid := block != nil && block.Executed && block.Slot == ev.slot && len(block.Records) == len(block.Logs)
	var all []int
	if valid {
		all = make([]int, len(block.Records))
		for i := range all {
			all[i] = i
		}
		if len(wanted) > 0 && blockMatches(ctx, block, wanted) != nil {
			valid = false
		}
	}
	for len(subs) > 0 && ctx.Err() == nil {
		first := subs[0]
		indices := all
		if valid && !first.block.all {
			indices = wanted[first.key]
			if len(indices) == 0 {
				subs = subs[1:]
				continue
			}
		}
		var result blockNotice
		result.Context.Slot, result.Value.Slot = ev.slot, ev.slot
		var err error = transactionhistory.ErrUnavailable
		var version *historyUnsupportedVersionError
		if valid {
			result.Value.Block, err = encodeSubscriptionBlock(ctx, block, first.block.config, indices)
		}
		if err != nil {
			if errors.As(err, &version) {
				result.Value.Err = map[string]uint8{"UnsupportedTransactionVersion": version.Version}
			} else {
				result.Value.Err = "BlockStoreError"
			}
		}
		// Marshal once per filter and encoding, not once per connection.
		body, marshalErr := json.Marshal(&result)
		subs = slices.DeleteFunc(subs, func(s *subscription) bool {
			if !sameBlockRequest(first, s) {
				return false
			}
			select {
			case <-s.client.done:
				return true
			default:
			}
			frame := make([]byte, 0, len(body)+128)
			frame = append(frame, `{"jsonrpc":"2.0","method":"blockNotification","params":{"subscription":`...)
			frame = strconv.AppendUint(frame, s.id, 10)
			frame = append(frame, `,"result":`...)
			frame = append(frame, body...)
			frame = append(frame, '}', '}')
			// Never hold a bank lock while waiting for results or encoding.
			if marshalErr != nil || ctx.Err() != nil || check() != nil || s.id <= ps.droppedThrough.Load() {
				ps.disconnect(s)
				return true
			}
			if version != nil {
				s.block.versionError = &result
			}
			ps.notifyBatch(s, [][]byte{frame})
			return true
		})
	}
}
