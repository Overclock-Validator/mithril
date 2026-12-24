package rpcserver

import (
	"context"
	"errors"
	"os"
	"strings"

	"github.com/Overclock-Validator/mithril/pkg/blockhistory"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

const (
	// historyCoverageScanSlots bounds one coverage scan. Each slot costs a map
	// probe and at most one store lookup.
	historyCoverageScanSlots = 65_536
	// historyCoverageListed bounds how many missing slots are named.
	historyCoverageListed = 64
)

type HistoryCoverageResp struct {
	Blocks            *BlockCoverage       `json:"blocks"`
	Transactions      *TransactionCoverage `json:"transactions"`
	SignatureStatuses bool                 `json:"signatureStatuses"`
}

type BlockCoverage struct {
	// FirstSlot is the oldest retained slot; RootedSlot the newest served.
	FirstSlot  uint64 `json:"firstSlot"`
	RootedSlot uint64 `json:"rootedSlot"`
}

type TransactionCoverage struct {
	FirstSlot    uint64 `json:"firstSlot"`
	LastSlot     uint64 `json:"lastSlot"`
	Blocks       uint64 `json:"blocks"`
	LogicalBytes uint64 `json:"logicalBytes"`
	// WatchedAddresses is nonzero when only transactions naming a watched
	// address are recorded. A recorded block then holds a subset.
	WatchedAddresses int64 `json:"watchedAddresses"`
	// Recording is false once the recorder has stopped; StoppedReason says why.
	Recording     bool   `json:"recording"`
	StoppedReason string `json:"stoppedReason,omitempty"`
	// Rooted blocks from CheckedFromSlot through CheckedThroughSlot that have
	// no recorded transactions. MissingSlots names the newest of them.
	CheckedFromSlot    uint64   `json:"checkedFromSlot"`
	CheckedThroughSlot uint64   `json:"checkedThroughSlot"`
	MissingBlocks      uint64   `json:"missingBlocks"`
	MissingSlots       []uint64 `json:"missingSlots"`
}

// SetHistoryRecorderStatus supplies the replay recorder's state: whether it is
// still recording, and why not.
func (rpcServer *RpcServer) SetHistoryRecorderStatus(status func() (recording bool, stoppedReason string)) {
	rpcServer.slotCtxMu.Lock()
	rpcServer.historyRecorderStatus = status
	rpcServer.slotCtxMu.Unlock()
}

// SetHistoryWatch records how many addresses limit transaction history; zero
// means every transaction is recorded.
func (rpcServer *RpcServer) SetHistoryWatch(addresses int) {
	rpcServer.historyWatched.Store(int64(addresses))
}

func (rpcServer *RpcServer) servesSignatureStatuses() bool {
	return rpcServer.resultCache != nil || (rpcServer.transactionReplayer != nil && rpcServer.transactionHistory == nil)
}

// GetHistoryCoverage reports retained block and transaction ranges, recorder
// status, and rooted blocks missing recorded transactions so callers can
// distinguish capture holes from absent transactions.
func (rpcServer *RpcServer) GetHistoryCoverage(ctx context.Context, p jsonrpc.RawParams) (HistoryCoverageResp, error) {
	if err := requireNoParams(p, "getHistoryCoverage"); err != nil {
		return HistoryCoverageResp{}, err
	}
	if err := acquireTransportQueryResponse(ctx); err != nil {
		return HistoryCoverageResp{}, err
	}
	var resp HistoryCoverageResp
	err := rpcServer.outsideRecoveryGate(func() error {
		var readErr error
		resp, readErr = rpcServer.historyCoverage(ctx)
		return readErr
	})
	if errors.Is(err, transactionhistory.ErrUnavailable) {
		return HistoryCoverageResp{}, &transactionHistoryNotAvailableError{}
	}
	if err != nil {
		return HistoryCoverageResp{}, sanitizeStoragePathError("getHistoryCoverage", "history coverage unavailable", err)
	}
	return resp, nil
}

func (rpcServer *RpcServer) historyCoverage(ctx context.Context) (resp HistoryCoverageResp, err error) {
	resp.SignatureStatuses = rpcServer.servesSignatureStatuses()
	blocks := rpcServer.blockHistory
	root := rpcServer.rootedBank.Load()
	var hasRange bool
	if blocks != nil {
		resp.Blocks = &BlockCoverage{}
		if root != nil {
			resp.Blocks.RootedSlot = min(root.Slot, blocks.Rooted())
			if first, e := blocks.MinimumLedgerSlot(); e == nil && first <= resp.Blocks.RootedSlot {
				resp.Blocks.FirstSlot = first
				hasRange = true
			}
		}
	}
	if rpcServer.transactionHistory == nil {
		return resp, nil
	}
	snapshot, release, err := rpcServer.acquireTransactionHistory(ctx)
	if err != nil {
		return HistoryCoverageResp{}, sanitizeStoragePathError("getHistoryCoverage", "history coverage unavailable", err)
	}
	defer func() { err = errors.Join(err, release()) }()
	stats, err := snapshot.Stats()
	if err != nil {
		return HistoryCoverageResp{}, sanitizeStoragePathError("getHistoryCoverage", "history coverage unavailable", err)
	}
	coverage := &TransactionCoverage{
		FirstSlot: stats.FirstSlot, LastSlot: stats.LastSlot, Blocks: stats.Blocks, LogicalBytes: stats.LogicalBytes,
		Recording: true, MissingSlots: []uint64{}, WatchedAddresses: rpcServer.historyWatched.Load(),
	}
	rpcServer.slotCtxMu.RLock()
	status := rpcServer.historyRecorderStatus
	rpcServer.slotCtxMu.RUnlock()
	if status != nil {
		coverage.Recording, coverage.StoppedReason = status()
		if strings.Contains(coverage.StoppedReason, string(os.PathSeparator)) {
			mlog.Log.FileOnlyf("rpc: getHistoryCoverage stoppedReason: %s", coverage.StoppedReason)
			coverage.StoppedReason = "transaction history recorder stopped"
		}
	}
	resp.Transactions = coverage
	if !hasRange || stats.Blocks == 0 {
		return resp, nil
	}
	// Holes are judged against rooted blocks only, newest first, so the named
	// slots are the ones a client is most likely to ask about.
	through := resp.Blocks.RootedSlot
	from := max(stats.FirstSlot, resp.Blocks.FirstSlot)
	if through >= historyCoverageScanSlots && from < through-historyCoverageScanSlots+1 {
		from = through - historyCoverageScanSlots + 1
	}
	if from > through {
		return resp, nil
	}
	coverage.CheckedFromSlot, coverage.CheckedThroughSlot = from, through
	for slot := through; ; slot-- {
		if slot == through || slot&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return HistoryCoverageResp{}, err
			}
		}
		if record, err := blocks.Get(slot); err == nil {
			hash, hashErr := solana.HashFromBase58(record.Blockhash)
			recorded, readErr := snapshot.HasBlock(transactionhistory.BlockID{Slot: slot, Blockhash: hash})
			if readErr != nil {
				return HistoryCoverageResp{}, readErr
			}
			if hashErr != nil || !recorded {
				coverage.MissingBlocks++
				if len(coverage.MissingSlots) < historyCoverageListed {
					coverage.MissingSlots = append(coverage.MissingSlots, slot)
				}
			}
		} else if !errors.Is(err, blockhistory.ErrSlotSkipped) && !errors.Is(err, blockhistory.ErrNotAvailable) {
			return HistoryCoverageResp{}, err
		}
		if slot == from {
			break
		}
	}
	// Forward pruning is not a recovery. A pruned block must not count as
	// a skipped slot in a range we claim to have checked.
	if first, e := blocks.MinimumLedgerSlot(); e != nil || first > from {
		return HistoryCoverageResp{}, &transactionHistoryNotAvailableError{}
	}
	return resp, nil
}
