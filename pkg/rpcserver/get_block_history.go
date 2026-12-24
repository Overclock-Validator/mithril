package rpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"sync"

	"github.com/Overclock-Validator/mithril/pkg/blockhistory"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
)

type GetBlockResp struct {
	BlockHeight         uint64                       `json:"blockHeight"`
	BlockTime           *int64                       `json:"blockTime"`
	Blockhash           string                       `json:"blockhash"`
	PreviousBlockhash   string                       `json:"previousBlockhash"`
	ParentSlot          uint64                       `json:"parentSlot"`
	Rewards             []blockRewardResponse        `json:"rewards,omitzero"`
	NumRewardPartitions uint64                       `json:"numRewardPartitions,omitempty"`
	Transactions        []historyTransactionResponse `json:"transactions,omitzero"`
	Signatures          []string                     `json:"signatures,omitzero"`
	encoded             []json.RawMessage
}

// GetBlock lets the HTTP dispatcher reuse the exact bytes charged against the
// size limit; direct callers still receive the typed transactions.
func (h rpcHandler) GetBlock(ctx context.Context, p jsonrpc.RawParams) (any, error) {
	bw, _ := ctx.Value(blockWriterKey{}).(*blockWriter)
	block, err := h.getBlock(ctx, p, bw)
	if err != nil {
		return nil, err
	}
	if bw != nil && bw.body != nil {
		// The request-local writer supplies this result after ID encoding.
		return nil, nil
	}
	if block.encoded == nil {
		return block, nil
	}
	block.Transactions = nil
	return encodedBlock{GetBlockResp: block, Transactions: block.encoded}, nil
}

type encodedBlock struct {
	GetBlockResp
	Transactions []json.RawMessage `json:"transactions,omitzero"`
}

type blockRewardResponse struct {
	rpc.BlockReward
	Commission *uint8 `json:"commission"`
}

// A fold may persist records and skipped slots before the corresponding bank is published.
func (rpcServer *RpcServer) hasPublishedHistorySlot(slot uint64) bool {
	root := rpcServer.rootedBank.Load()
	return root != nil && slot <= root.Slot
}

// A checkpoint can commit before its RPC bank. This fence is only for
// folded records, not the independently finalized tail held by bank views.
func (s *RpcServer) unpublishedFold(slot uint64) bool {
	return s.blockHistory != nil && !s.hasPublishedHistorySlot(slot)
}

func (rpcServer *RpcServer) MinimumLedgerSlot(ctx context.Context, p jsonrpc.RawParams) (uint64, error) {
	if err := requireNoParams(p, "minimumLedgerSlot"); err != nil {
		return 0, err
	}
	if lister := rpcServer.replayedBlockLister(); lister != nil {
		return rpcServer.firstReplayedBlock(ctx, lister)
	}
	rpcServer.historyRecoveryMu.RLock()
	defer rpcServer.historyRecoveryMu.RUnlock()
	if rpcServer.historyRecoveryPending {
		return 0, errHistoryRecovering
	}
	if rpcServer.blockHistory == nil {
		return 0, errors.New("node has no retained block history")
	}
	slot, err := rpcServer.blockHistory.MinimumLedgerSlot()
	if err == nil && !rpcServer.hasPublishedHistorySlot(slot) {
		return 0, blockhistory.ErrNotAvailable
	}
	return slot, err
}

func (rpcServer *RpcServer) GetFirstAvailableBlock(ctx context.Context, p jsonrpc.RawParams) (uint64, error) {
	if err := requireNoParams(p, "getFirstAvailableBlock"); err != nil {
		return 0, err
	}
	if lister := rpcServer.replayedBlockLister(); lister != nil {
		return rpcServer.firstReplayedBlock(ctx, lister)
	}
	rpcServer.historyRecoveryMu.RLock()
	defer rpcServer.historyRecoveryMu.RUnlock()
	if rpcServer.historyRecoveryPending {
		return 0, errHistoryRecovering
	}
	if rpcServer.blockHistory == nil {
		return 0, errors.New("node has no retained block history")
	}
	slot, err := rpcServer.blockHistory.FirstAvailableBlock()
	if err == nil && !rpcServer.hasPublishedHistorySlot(slot) {
		return 0, blockhistory.ErrNotAvailable
	}
	return slot, err
}

func (rpcServer *RpcServer) GetBlock(ctx context.Context, p jsonrpc.RawParams) (GetBlockResp, error) {
	return rpcServer.getBlock(ctx, p, nil)
}

// Cache only the result, never the request ID. Total retained bytes are
// bounded to 64 MiB across up to 64 associative LRU entries (max 16 MiB each).
const (
	blockJSONMaxBytes   = 64 << 20
	blockJSONMaxEntry   = 16 << 20
	blockJSONMaxEntries = 64
)

type encodedBlockReply struct {
	slot       uint64
	digest     [32]byte
	config     blockHistoryConfig
	header     blockhistory.Record
	body       []byte
	prev, next *encodedBlockReply
}

type blockJSONCache struct {
	mu         sync.Mutex
	bySlot     map[uint64]*encodedBlockReply
	head, tail *encodedBlockReply // head = MRU, tail = LRU
	totalBytes int
}

func (c *blockJSONCache) get(slot uint64, config blockHistoryConfig) *encodedBlockReply {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.bySlot[slot]
	if e == nil || !e.config.equal(config) {
		return nil
	}
	c.moveToFront(e)
	return e
}

func (c *blockJSONCache) put(entry *encodedBlockReply) {
	if len(entry.body) > blockJSONMaxEntry {
		return
	}
	if cap(entry.body) > len(entry.body)+len(entry.body)/4 {
		compact := make([]byte, len(entry.body))
		copy(compact, entry.body)
		entry.body = compact
	}
	entryBytes := cap(entry.body)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.bySlot == nil {
		c.bySlot = make(map[uint64]*encodedBlockReply, 16)
	}
	if old := c.bySlot[entry.slot]; old != nil {
		c.remove(old)
	}
	for len(c.bySlot) >= blockJSONMaxEntries || (c.tail != nil && c.totalBytes+entryBytes > blockJSONMaxBytes) {
		c.remove(c.tail)
	}
	if c.totalBytes+entryBytes > blockJSONMaxBytes {
		return
	}
	c.bySlot[entry.slot] = entry
	c.totalBytes += entryBytes
	entry.prev = nil
	entry.next = c.head
	if c.head != nil {
		c.head.prev = entry
	} else {
		c.tail = entry
	}
	c.head = entry
}

func (c *blockJSONCache) moveToFront(e *encodedBlockReply) {
	if c.head == e {
		return
	}
	if e.prev != nil {
		e.prev.next = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		c.tail = e.prev
	}
	e.prev = nil
	e.next = c.head
	if c.head != nil {
		c.head.prev = e
	} else {
		c.tail = e
	}
	c.head = e
}

func (c *blockJSONCache) remove(e *encodedBlockReply) {
	delete(c.bySlot, e.slot)
	c.totalBytes -= cap(e.body)
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		c.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		c.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

func sameBlockHeader(a, b blockhistory.Record, showRewards bool) bool {
	if a.BlockHeight != b.BlockHeight || a.ParentSlot != b.ParentSlot ||
		a.NumRewardPartitions != b.NumRewardPartitions ||
		a.Blockhash != b.Blockhash || a.PreviousBlockhash != b.PreviousBlockhash {
		return false
	}
	if (a.BlockTime == nil) != (b.BlockTime == nil) {
		return false
	}
	if a.BlockTime != nil && *a.BlockTime != *b.BlockTime {
		return false
	}
	if !showRewards {
		return true
	}
	if len(a.Rewards) != len(b.Rewards) {
		return false
	}
	for i := range a.Rewards {
		ra, rb := a.Rewards[i], b.Rewards[i]
		if ra.Pubkey != rb.Pubkey || ra.Lamports != rb.Lamports ||
			ra.PostBalance != rb.PostBalance || ra.RewardType != rb.RewardType {
			return false
		}
		if (ra.Commission == nil) != (rb.Commission == nil) {
			return false
		}
		if ra.Commission != nil && *ra.Commission != *rb.Commission {
			return false
		}
	}
	return true
}

func cloneBlockHeader(r blockhistory.Record, showRewards bool) blockhistory.Record {
	out := blockhistory.Record{
		Slot:                r.Slot,
		ParentSlot:          r.ParentSlot,
		BlockHeight:         r.BlockHeight,
		Blockhash:           r.Blockhash,
		PreviousBlockhash:   r.PreviousBlockhash,
		NumRewardPartitions: r.NumRewardPartitions,
	}
	if r.BlockTime != nil {
		t := *r.BlockTime
		out.BlockTime = &t
	}
	if showRewards && len(r.Rewards) > 0 {
		out.Rewards = make([]rpc.BlockReward, len(r.Rewards))
		for i, rw := range r.Rewards {
			if rw.Commission != nil {
				c := *rw.Commission
				rw.Commission = &c
			}
			out.Rewards[i] = rw
		}
	}
	return out
}

type fullBlockJSONResp struct {
	BlockHeight         uint64                    `json:"blockHeight"`
	BlockTime           *int64                    `json:"blockTime"`
	Blockhash           string                    `json:"blockhash"`
	PreviousBlockhash   string                    `json:"previousBlockhash"`
	ParentSlot          uint64                    `json:"parentSlot"`
	Rewards             []blockRewardResponse     `json:"rewards,omitzero"`
	NumRewardPartitions uint64                    `json:"numRewardPartitions,omitempty"`
	Transactions        []fullTransactionResponse `json:"transactions,omitzero"`
}

func (rpcServer *RpcServer) getBlock(ctx context.Context, p jsonrpc.RawParams, bw *blockWriter) (GetBlockResp, error) {
	params, err := decodeBoundedParams(p, maxStandardRPCParamsBytes, maxStandardRPCParamElements)
	if err != nil {
		return GetBlockResp{}, &InvalidParamsError{Message: fmt.Sprintf("decoding params: %s", boundedErrorText(err.Error(), 128))}
	}
	if len(params) < 1 || len(params) > 2 {
		return GetBlockResp{}, &InvalidParamsError{Message: "getBlock requires a slot and optional config"}
	}
	var slot *uint64
	if err := json.Unmarshal(params[0], &slot); err != nil || slot == nil {
		return GetBlockResp{}, &InvalidParamsError{Message: "invalid slot"}
	}
	config, err := validateBlockConfig(params)
	if err != nil {
		return GetBlockResp{}, err
	}
	// A mixed node can re-execute an unfolded block for rewards, but
	// header-only reads use the same source as getBlockTime.
	if config.details == "none" && rpcServer.blockHistory != nil && (!config.rewards || rpcServer.hasPublishedHistorySlot(*slot)) {
		return rpcServer.storedBlockHeader(ctx, *slot, config.rewards)
	}
	if rpcServer.transactionReplayer != nil && rpcServer.transactionHistory == nil {
		var block GetBlockResp
		err := rpcServer.readReplaySlot(*slot, func() (err error) {
			block, err = rpcServer.replayedBlock(ctx, *slot, config)
			return err
		})
		if err != nil {
			return GetBlockResp{}, err
		}
		return block, nil
	}
	if config.details != "none" {
		if rpcServer.transactionHistory == nil {
			return GetBlockResp{}, &InvalidParamsError{Message: fmt.Sprintf("getBlock transactionDetails: %s is not supported because transactions are not retained", config.details)}
		}
		// Recorded blocks then hold only watched transactions, and must not
		// be presented as whole blocks.
		if rpcServer.historyWatched.Load() != 0 {
			return GetBlockResp{}, &InvalidParamsError{Message: fmt.Sprintf("getBlock transactionDetails: %s is not supported because this node records only transactions naming a watched address; use transactionDetails none or getTransaction", config.details)}
		}
		ctx = rpcServer.withHistoryRead(ctx, historyResponseKey{})
		if err := acquireHistoryResponse(ctx); err != nil {
			return GetBlockResp{}, blockHistoryRPCError(*slot, err)
		}
		// Always recheck the selected bank, receipt bytes and signature index
		// first. The same slot can be pruned or select a different bank.
		cacheable := bw != nil && config.encoding == "json" && config.details == "full"
		var cached *encodedBlockReply
		if cacheable {
			cached = rpcServer.blockJSON.get(*slot, config)
		}
		var signatures [][64]byte
		var block transactionhistory.Block
		var digest [32]byte
		var cacheMatched bool
		record, err := rpcServer.readSelectedHistoryBlockSummary(ctx, *slot, !config.rewards, func(snapshot *transactionhistory.ReadSnapshot, id transactionhistory.BlockID, summary blockhistory.Record) error {
			cacheMatched = false
			var readErr error
			if config.details == "signatures" {
				signatures, readErr = snapshot.BlockSignatures(ctx, id)
			} else if cached != nil && sameBlockHeader(cached.header, summary, config.rewards) {
				block, digest, cacheMatched, readErr = snapshot.VerifyBlockDigestOrRead(ctx, id, cached.digest, true)
			} else {
				block, digest, _, readErr = snapshot.VerifyBlockDigestOrRead(ctx, id, [32]byte{}, false)
			}
			return readErr
		})
		if err != nil {
			return GetBlockResp{}, blockHistoryRPCError(*slot, err)
		}
		if cacheMatched {
			if err := ctx.Err(); err != nil {
				return GetBlockResp{}, err
			}
			bw.body = cached.body
			return GetBlockResp{}, nil
		}
		response := blockHistoryResponse(record, config.rewards)
		if config.details == "signatures" {
			response.Signatures = make([]string, len(signatures))
			for i, signature := range signatures {
				if err := ctx.Err(); err != nil {
					return GetBlockResp{}, err
				}
				response.Signatures[i] = solana.Signature(signature).String()
			}
			return response, nil
		}
		err = response.fillTransactions(ctx, len(block.Records), config.parsedLimit(), func(i int) (historyTransactionResponse, error) {
			return encodeBlockReceipt(block.Records[i], config)
		})
		if err != nil {
			return GetBlockResp{}, blockHistoryRPCError(*slot, err)
		}
		if cacheable {
			fullTxs := make([]fullTransactionResponse, len(response.Transactions))
			for i := range response.Transactions {
				fullTxs[i] = fullTransactionResponse{
					Transaction: response.Transactions[i].Transaction,
					Meta:        fullTransactionMeta(response.Transactions[i].Meta),
					Version:     response.Transactions[i].Version,
				}
			}
			body, err := json.Marshal(fullBlockJSONResp{
				BlockHeight:         response.BlockHeight,
				BlockTime:           response.BlockTime,
				Blockhash:           response.Blockhash,
				PreviousBlockhash:   response.PreviousBlockhash,
				ParentSlot:          response.ParentSlot,
				Rewards:             response.Rewards,
				NumRewardPartitions: response.NumRewardPartitions,
				Transactions:        fullTxs,
			})
			if err != nil {
				return GetBlockResp{}, err
			}
			if err := ctx.Err(); err != nil {
				return GetBlockResp{}, err
			}
			if len(body) <= blockJSONMaxEntry {
				rpcServer.blockJSON.put(&encodedBlockReply{
					slot:   *slot,
					digest: digest,
					config: config,
					header: cloneBlockHeader(record, config.rewards),
					body:   body,
				})
			}
			bw.body = body
			return GetBlockResp{}, nil
		}
		return response, nil
	}
	return rpcServer.storedBlockHeader(ctx, *slot, config.rewards)
}

func (rpcServer *RpcServer) storedBlockHeader(ctx context.Context, slot uint64, rewards bool) (GetBlockResp, error) {
	// A finalized bank can answer before the fold, but it has no reward
	// list. Never substitute a pending disk record for a missing bank.
	root := rpcServer.rootedBank.Load()
	if !rewards && rpcServer.blockHistory != nil && root != nil && slot > root.Slot {
		var block *replay.BlockReplay
		err := rpcServer.outsideRecoveryGate(func() (err error) {
			block, err = rpcServer.unfoldedBlockHeader(ctx, slot)
			return err
		})
		if err != nil {
			if err == errHistoryRecovering {
				return GetBlockResp{}, err
			}
			return GetBlockResp{}, replayedBlockRPCError(ctx, slot, err)
		}
		if block != nil {
			return replayBlockHeader(block, false), nil
		}
		// A concurrent fold may have moved this block to disk.
	}
	rpcServer.historyRecoveryMu.RLock()
	if rpcServer.historyRecoveryPending {
		rpcServer.historyRecoveryMu.RUnlock()
		return GetBlockResp{}, errHistoryRecovering
	}
	if rpcServer.blockHistory == nil {
		rpcServer.historyRecoveryMu.RUnlock()
		return GetBlockResp{}, errors.New("node has no retained block history")
	}
	if !rpcServer.hasPublishedHistorySlot(slot) {
		rpcServer.historyRecoveryMu.RUnlock()
		return GetBlockResp{}, &BlockNotAvailableError{Slot: slot}
	}
	record, err := rpcServer.blockHistory.Get(slot)
	rpcServer.historyRecoveryMu.RUnlock()
	if err != nil {
		return GetBlockResp{}, blockHistoryRPCError(slot, err)
	}
	if rewards && len(record.Rewards) > 1 {
		if err := acquireTransportQueryResponse(ctx); err != nil {
			return GetBlockResp{}, blockHistoryRPCError(slot, err)
		}
	}
	return blockHistoryResponse(record, rewards), nil
}

func blockHistoryRPCError(slot uint64, err error) error {
	if errors.Is(err, blockhistory.ErrSlotSkipped) {
		return &SlotSkippedError{Slot: slot}
	}
	if errors.Is(err, blockhistory.ErrNotAvailable) || errors.Is(err, transactionhistory.ErrUnavailable) {
		return &BlockNotAvailableError{Slot: slot}
	}
	return sanitizeStoragePathError("getBlock", "block history read failed", err)
}

func blockHistoryResponse(record blockhistory.Record, showRewards bool) GetBlockResp {
	response := GetBlockResp{
		BlockHeight:         record.BlockHeight,
		BlockTime:           record.BlockTime,
		Blockhash:           record.Blockhash,
		PreviousBlockhash:   record.PreviousBlockhash,
		ParentSlot:          record.ParentSlot,
		NumRewardPartitions: record.NumRewardPartitions,
	}
	if showRewards {
		response.Rewards = make([]blockRewardResponse, len(record.Rewards))
		for i, reward := range record.Rewards {
			response.Rewards[i] = blockRewardResponse{BlockReward: reward, Commission: reward.Commission}
		}
	}
	return response
}

func requireNoParams(p jsonrpc.RawParams, method string) error {
	if len(p) == 0 {
		return nil
	}
	params, err := decodeBoundedParams(p, maxNoParamsBytes, 0)
	if err != nil {
		return &InvalidParamsError{Message: fmt.Sprintf("decoding params: %s", boundedErrorText(err.Error(), 128))}
	}
	if len(params) != 0 {
		return &InvalidParamsError{Message: method + " does not accept parameters"}
	}
	return nil
}

type blockHistoryConfig struct {
	encoding       string
	details        string
	rewards        bool
	maxVersion     *uint8
	minContextSlot uint64
}

func (x blockHistoryConfig) equal(y blockHistoryConfig) bool {
	if x.maxVersion != nil && y.maxVersion != nil && *x.maxVersion == *y.maxVersion {
		x.maxVersion = y.maxVersion
	}
	return x == y
}

func validateBlockConfig(params []json.RawMessage) (blockHistoryConfig, error) {
	return parseBlockConfig(params, "getBlock")
}

func parseBlockConfig(params []json.RawMessage, method string) (blockHistoryConfig, error) {
	var config struct {
		Encoding                       *string `json:"encoding"`
		TransactionDetails             *string `json:"transactionDetails"`
		Rewards                        *bool   `json:"rewards"`
		ShowRewards                    *bool   `json:"showRewards"`
		Commitment                     *string `json:"commitment"`
		MaxSupportedTransactionVersion *uint8  `json:"maxSupportedTransactionVersion"`
	}
	if len(params) == 2 {
		if err := json.Unmarshal(params[1], &config); err != nil {
			var fieldError *json.UnmarshalTypeError
			if errors.As(err, &fieldError) && fieldError.Field != "" {
				return blockHistoryConfig{}, &InvalidParamsError{Message: "invalid " + fieldError.Field}
			}
			if method != "getBlock" {
				return blockHistoryConfig{}, &InvalidParamsError{Message: "invalid blockSubscribe config"}
			}
			// The legacy config form is an encoding string.
			var encoding string
			if err := json.Unmarshal(params[1], &encoding); err != nil {
				return blockHistoryConfig{}, &InvalidParamsError{Message: "invalid getBlock config"}
			}
			config.Encoding = &encoding
		}
	}
	if config.Commitment != nil {
		if value := *config.Commitment; value != "confirmed" && value != "finalized" {
			return blockHistoryConfig{}, &InvalidParamsError{Message: method + " requires confirmed or finalized commitment"}
		}
	}
	encoding := "json"
	showRewards := true
	if method == "blockSubscribe" {
		encoding, showRewards = "base64", false
		config.Rewards = config.ShowRewards
	}
	if config.Encoding != nil {
		encoding = *config.Encoding
	}
	details := "full"
	if config.TransactionDetails != nil {
		details = *config.TransactionDetails
	}
	switch details {
	case "full", "none", "signatures", "accounts":
	default:
		return blockHistoryConfig{}, &InvalidParamsError{Message: "invalid transactionDetails"}
	}
	if err := validateHistoryEncoding(encoding, config.MaxSupportedTransactionVersion); err != nil {
		return blockHistoryConfig{}, err
	}
	if config.Rewards != nil {
		showRewards = *config.Rewards
	}
	return blockHistoryConfig{encoding: encoding, details: details, rewards: showRewards, maxVersion: config.MaxSupportedTransactionVersion}, nil
}

func (s *RpcServer) readReplaySlot(slot uint64, read func() error) error {
	err := s.outsideRecoveryGate(read)
	if err == errHistoryRecovering {
		return &BlockNotAvailableError{Slot: slot}
	}
	return err
}

// replayedBlock answers getBlock for a folded block by reading it from the
// node's spooled shreds and, when results or rewards are asked for,
// executing it again (replay.CheckpointQuerier).
func (rpcServer *RpcServer) replayedBlock(ctx context.Context, slot uint64, config blockHistoryConfig) (GetBlockResp, error) {
	// A header alone is a few hundred bytes read from account history: it
	// takes no response permit, which bounds the large answers.
	headerOnly := config.details == "none" && !config.rewards
	execute := config.details == "full" || config.details == "accounts" || config.rewards
	var block *replay.BlockReplay
	var err error
	if headerOnly {
		// A finalized block not folded yet is still held by the bank views.
		if block, err = rpcServer.unfoldedBlockHeader(ctx, slot); err != nil {
			return GetBlockResp{}, replayedBlockRPCError(ctx, slot, err)
		}
	} else {
		if err := acquireHistoryResponse(ctx); err != nil {
			return GetBlockResp{}, blockHistoryRPCError(slot, err)
		}
		// A finalized block not folded yet: its signatures from the shreds
		// the node still holds, or the whole block executed again on the
		// bank the views retain.
		if block, err = rpcServer.tailReplayedBlock(ctx, slot, execute); err != nil {
			return GetBlockResp{}, replayedBlockRPCError(ctx, slot, err)
		}
	}
	if block == nil {
		if rpcServer.unpublishedFold(slot) {
			return GetBlockResp{}, &BlockNotAvailableError{Slot: slot}
		}
		// Rewards and results come only from executing the block.
		read := rpcServer.transactionReplayer.BlockHeader
		switch {
		case execute:
			read = rpcServer.transactionReplayer.ReplayBlock
		case headerOnly:
			read = rpcServer.transactionReplayer.BlockHeaderOnly
		}
		if block, err = read(ctx, slot); err != nil {
			return GetBlockResp{}, replayedBlockRPCError(ctx, slot, err)
		}
	}
	response := replayBlockHeader(block, config.rewards)
	switch config.details {
	case "signatures":
		if block.SignaturesMissing {
			// The header is in account history; the signatures were in
			// shreds this node no longer holds.
			return GetBlockResp{}, &BlockNotAvailableError{Slot: slot}
		}
		response.Signatures = make([]string, len(block.Signatures))
		for i, signature := range block.Signatures {
			response.Signatures[i] = signature.String()
		}
	case "full", "accounts":
		err = response.fillTransactions(ctx, len(block.Records), config.parsedLimit(), func(i int) (historyTransactionResponse, error) {
			return replayBlockTransaction(block, i, config)
		})
		if err != nil {
			return GetBlockResp{}, blockHistoryRPCError(slot, err)
		}
	}
	return response, nil
}

// Parsed instructions expand each one-byte account index to an address.
func (c blockHistoryConfig) parsedLimit() int {
	if c.encoding == "jsonParsed" && c.details == "full" {
		return 32 << 20
	}
	return 0
}

// Charge each receipt before building more, never return a partial block.
func (b *GetBlockResp) fillTransactions(ctx context.Context, n, limit int, render func(int) (historyTransactionResponse, error)) error {
	remaining := limit - 2 - max(0, n-1) // brackets and separators
	txs := make([]historyTransactionResponse, n)
	var encoded []json.RawMessage
	if limit > 0 {
		encoded = make([]json.RawMessage, n)
	}
	for i := range txs {
		if err := ctx.Err(); err != nil {
			return err
		}
		tx, err := render(i)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if limit > 0 {
			raw, err := json.Marshal(tx)
			if err != nil {
				return err
			}
			remaining -= len(raw)
			if remaining < 0 {
				return transactionhistory.ErrLimit
			}
			encoded[i] = raw
		}
		txs[i] = tx
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	b.Transactions, b.encoded = txs, encoded
	return nil
}

func replayBlockHeader(block *replay.BlockReplay, rewards bool) GetBlockResp {
	response := GetBlockResp{
		BlockHeight:         block.BlockHeight,
		BlockTime:           block.BlockTime,
		Blockhash:           solana.Hash(block.Blockhash).String(),
		PreviousBlockhash:   solana.Hash(block.PreviousBlockhash).String(),
		ParentSlot:          block.ParentSlot,
		NumRewardPartitions: block.NumRewardPartitions,
	}
	if rewards {
		response.Rewards = make([]blockRewardResponse, len(block.Rewards))
		for i, reward := range block.Rewards {
			response.Rewards[i] = blockRewardResponse{BlockReward: reward, Commission: reward.Commission}
		}
	}
	return response
}

func replayBlockTransaction(block *replay.BlockReplay, i int, config blockHistoryConfig) (historyTransactionResponse, error) {
	tx, err := encodeBlockReceipt(block.Records[i], config)
	if err != nil {
		return tx, err
	}
	var logs []string
	if !tx.Meta.simple && i < len(block.Logs) {
		logs = block.Logs[i]
	}
	finishReplayedTransaction(&tx, logs)
	if !config.rewards {
		tx.Meta.Rewards = nil
	}
	return tx, nil
}

// Keep the public slot errors, but do not expose storage paths in replay failures.
func replayedBlockRPCError(ctx context.Context, slot uint64, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	switch err.(type) {
	case *SlotSkippedError, *BlockNotAvailableError:
		return err
	}
	switch {
	case errors.Is(err, replay.ErrNoBlockAtSlot):
		return &SlotSkippedError{Slot: slot}
	case errors.Is(err, replay.ErrSlotNotCheckpointed), errors.Is(err, fs.ErrNotExist):
		return &BlockNotAvailableError{Slot: slot}
	}
	return replayUnavailable(err)
}
