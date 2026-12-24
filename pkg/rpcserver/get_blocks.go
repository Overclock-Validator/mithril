package rpcserver

import (
	"context"
	"encoding/json"
	"math"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/blockhistory"
	"github.com/filecoin-project/go-jsonrpc"
)

type blocksConfig struct {
	limit          uint64 // internal page size; zero reads the whole range unless hasLimit is true
	hasLimit       bool
	Commitment     *string `json:"commitment"`
	MinContextSlot *uint64 `json:"minContextSlot"`
}

// GetBlocks enumerates retained rooted summaries. Missing coverage is an error,
// not evidence of a skipped slot; transaction payloads may have a shorter window.
// The shared HTTP query permit covers enumeration, serialization and the write.
func (server *RpcServer) GetBlocks(ctx context.Context, p jsonrpc.RawParams) ([]uint64, error) {
	start, end, config, err := parseBlocksParams(p)
	if err != nil {
		return nil, err
	}
	return server.listBlocks(ctx, start, end, config)
}

func (server *RpcServer) listBlocks(ctx context.Context, start uint64, end *uint64, config blocksConfig) ([]uint64, error) {
	if err := acquireQueryResponse(ctx); err != nil {
		return nil, err
	}
	if lister := server.replayedBlockLister(); lister != nil {
		last := uint64(math.MaxUint64)
		if end != nil {
			last = *end
		} else if start <= math.MaxUint64-blockhistory.MaxBlocksRange {
			last = start + blockhistory.MaxBlocksRange
		}
		slots, _, err := server.replayedBlocks(ctx, lister, start, last, config)
		return slots, err
	}
	var previous historyReadStamp
	for attempt := 0; ; attempt++ {
		slots, err := server.getBlocksOnce(ctx, start, end, config, &previous)
		if err != errHistoryViewChanged {
			return slots, err
		}
		if attempt == 1 {
			return nil, &BlockNotAvailableError{Slot: start}
		}
		if err := waitForRootedPublication(ctx); err != nil {
			return nil, err
		}
	}
}

// getBlocksOnce waits for initial publication without consuming a scan attempt.
// Every wait releases the recovery gate and retains the request's original deadline.
func (server *RpcServer) getBlocksOnce(ctx context.Context, start uint64, end *uint64, config blocksConfig, previous *historyReadStamp) ([]uint64, error) {
	owner := ctx.Value(queryResponseKey{}).(*historyResponseOwner) // GetBlocks already acquired this HTTP owner.
	var stamp historyReadStamp
	for {
		if !time.Now().Before(owner.deadline) {
			return nil, context.DeadlineExceeded
		}
		server.historyRecoveryMu.RLock()
		if server.historyRecoveryPending || server.blockHistory == nil || server.acctsDb == nil {
			server.historyRecoveryMu.RUnlock()
			return nil, &BlockNotAvailableError{Slot: start}
		}
		bank := server.rootedBank.Load()
		version, stable := server.historyAccountVersion()
		stamp = historyReadStamp{bank: bank, version: version, durable: server.acctsDb.DurableThrough()}
		historyRoot := server.blockHistory.Rooted()
		valid := stable && server.historyStampValid(stamp)
		if bank == nil || (!stable && version&1 == 0) || historyRoot < bank.Slot ||
			(stamp.durable != 0 && stamp.durable < bank.Slot) ||
			(previous.bank != nil && (bank.Slot < previous.bank.Slot || stamp.durable < previous.durable)) ||
			(valid && historyRoot > bank.Slot && historyRoot > stamp.durable) {
			server.historyRecoveryMu.RUnlock()
			return nil, &BlockNotAvailableError{Slot: start}
		}
		*previous = stamp
		if valid && !server.rootedPublicationPending(bank.Slot) && historyRoot == bank.Slot {
			break
		}
		server.historyRecoveryMu.RUnlock()
		if err := waitForRootedPublication(ctx); err != nil {
			return nil, err
		}
	}
	defer server.historyRecoveryMu.RUnlock()
	bank, version := stamp.bank, stamp.version
	if config.MinContextSlot != nil && bank.Slot < *config.MinContextSlot {
		return nil, &MinContextSlotNotReachedError{ContextSlot: bank.Slot}
	}
	if config.hasLimit && config.limit == 0 {
		return []uint64{}, nil
	}
	last := uint64(math.MaxUint64)
	if start <= math.MaxUint64-blockhistory.MaxBlocksRange {
		last = start + blockhistory.MaxBlocksRange
	}
	if end != nil {
		last = *end
	}
	last = min(last, bank.Slot)
	if last >= start && last-start > blockhistory.MaxBlocksRange {
		return nil, &InvalidParamsError{Message: "slot range too large; max 500000"}
	}
	slots, unavailable, err := server.blockHistory.BlocksLimit(ctx, start, last, bank.Slot, config.limit)
	if err != nil && err != blockhistory.ErrNotAvailable {
		return nil, blockHistoryRPCError(unavailable, err)
	}
	latest, stable := server.acctsDb.CommittedAccountVersion()
	if !stable || latest != version || server.rootedBank.Load() != bank ||
		server.rootedPublicationPending(bank.Slot) || server.blockHistory.Rooted() != bank.Slot {
		current, durable := server.rootedBank.Load(), server.acctsDb.DurableThrough()
		if current != nil && current.Slot >= bank.Slot && durable >= stamp.durable && server.blockHistory.Rooted() >= bank.Slot {
			*previous = historyReadStamp{bank: current, version: latest, durable: durable}
			if (!stable && latest&1 != 0) || server.historyReadChange(stamp) == errHistoryViewChanged {
				return nil, errHistoryViewChanged
			}
		}
		return nil, &BlockNotAvailableError{Slot: start}
	}
	if err != nil {
		return nil, blockHistoryRPCError(unavailable, err)
	}
	return slots, nil
}

func parseBlocksParams(p jsonrpc.RawParams) (uint64, *uint64, blocksConfig, error) {
	invalid := func(message string) (uint64, *uint64, blocksConfig, error) {
		return 0, nil, blocksConfig{}, &InvalidParamsError{Message: message}
	}
	params, err := decodeBoundedParams(p, maxStandardRPCParamsBytes, maxStandardRPCParamElements)
	if err != nil || len(params) < 1 || len(params) > 3 {
		return invalid("getBlocks requires a start slot, optional end slot and config")
	}
	var start, end *uint64
	if err := json.Unmarshal(params[0], &start); err != nil || start == nil {
		return invalid("invalid start slot")
	}
	var config blocksConfig
	// Accept a config object in params[1] even when params[2] is present to
	// match Solana's RpcBlocksConfigWrapper parsing (tested by TestGetBlocksHTTPParameters).
	if len(params) >= 2 {
		if err := json.Unmarshal(params[1], &end); err != nil {
			end = nil
			if err := json.Unmarshal(params[1], &config); err != nil {
				return invalid("invalid end slot or config")
			}
			if config.Commitment != nil && *config.Commitment != "processed" && *config.Commitment != "confirmed" && *config.Commitment != "finalized" {
				return invalid("invalid commitment")
			}
		}
	}
	if len(params) == 3 {
		var third *blocksConfig
		if err := json.Unmarshal(params[2], &third); err != nil {
			return invalid("invalid getBlocks config")
		}
		if third != nil {
			config = *third
		}
	}
	if config.Commitment != nil && *config.Commitment != "confirmed" && *config.Commitment != "finalized" {
		return invalid("getBlocks requires confirmed or finalized commitment")
	}
	return *start, end, config, nil
}
