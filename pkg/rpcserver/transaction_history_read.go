package rpcserver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/blockhistory"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/gagliardetto/solana-go"
)

// Only this exact internal error permits one fresh selection. A joined cleanup
// or storage error is never retryable, even if it contains this sentinel.
var errHistoryViewChanged = fmt.Errorf("transaction history view changed: %w", transactionhistory.ErrUnavailable)

// Allow a short durable fold to finish without tying up the bounded RPC
// permits indefinitely. A shorter caller deadline still takes precedence.
// Forward writes can still have over 100 ms remaining at request arrival.
const historyPublicationWaitLimit = 150 * time.Millisecond

// Wait outside the recovery gate and without a store snapshot. Bound the wait
// for an active write, then reselect from scratch at most once.
func (server *RpcServer) waitForHistoryReadRetry(ctx context.Context) error {
	deadline := time.Now().Add(historyPublicationWaitLimit)
	for {
		if err := waitForRootedPublication(ctx); err != nil {
			return err
		}
		server.historyRecoveryMu.RLock()
		if server.historyRecoveryPending.Load() || server.acctsDb == nil {
			server.historyRecoveryMu.RUnlock()
			return transactionhistory.ErrUnavailable
		}
		version, _ := server.acctsDb.CommittedAccountVersion()
		server.historyRecoveryMu.RUnlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		if !time.Now().Before(deadline) {
			return transactionhistory.ErrUnavailable
		}
		if version&1 == 0 {
			return nil
		}
	}
}

// InitTransactionHistory attaches optional history before the HTTP server starts.
// The node owns the store and closes it after the writer and RPC readers finish.
func (server *RpcServer) InitTransactionHistory(store *transactionhistory.Store) {
	server.transactionHistory = store
	if store != nil {
		// ponytail: two concurrent history reads; tune only after measuring full
		// response memory, including encoded copies and pinned engine snapshots.
		server.transactionHistoryReads = make(chan struct{}, 2)
		server.transactionHistoryResponses = make(chan struct{}, 2)
	} else {
		server.transactionHistoryReads = nil
		server.transactionHistoryResponses = nil
	}
}

func (server *RpcServer) acquireTransactionHistory(ctx context.Context) (*transactionhistory.ReadSnapshot, func() error, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if server.transactionHistory == nil || server.transactionHistoryReads == nil {
		return nil, nil, transactionhistory.ErrUnavailable
	}
	select {
	case server.transactionHistoryReads <- struct{}{}:
	default:
		return nil, nil, transactionhistory.ErrUnavailable
	}
	// Snapshot waits for acknowledged writes. Do not hold the recovery gate
	// while waiting on optional storage; this admission bounds waiting readers.
	snapshot, err := server.transactionHistory.Snapshot()
	if err != nil {
		<-server.transactionHistoryReads
		return nil, nil, err
	}
	release := func() error {
		err := snapshot.Close()
		<-server.transactionHistoryReads
		return err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, errors.Join(err, release())
	}
	return snapshot, release, nil
}

// canonicalHistorySummary distinguishes an absent or orphaned record from a
// damaged canonical summary. The caller controls the publication fence.
func (server *RpcServer) canonicalHistorySummary(id transactionhistory.BlockID) (blockhistory.Record, bool, error) {
	summary, err := server.blockHistory.Get(id.Slot)
	if errors.Is(err, blockhistory.ErrNotAvailable) || errors.Is(err, blockhistory.ErrSlotSkipped) {
		return blockhistory.Record{}, false, nil
	}
	if err != nil {
		return blockhistory.Record{}, false, err
	}
	hash, err := solana.HashFromBase58(summary.Blockhash)
	if err != nil {
		return blockhistory.Record{}, false, transactionhistory.ErrUnavailable
	}
	return summary, [32]byte(hash) == id.Blockhash, nil
}

// selectTransactionHistoryBlock reuses the published durable branch. A history
// completion record or an AccountsDB bankhash alone does not choose that branch.
// Optional storage reads stay outside the recovery gate. Selection is fenced
// before payload reads; an acquired view may finish after a later rewind.
func (server *RpcServer) selectTransactionHistoryBlock(snapshot *transactionhistory.ReadSnapshot, id transactionhistory.BlockID) (blockhistory.Record, error) {
	server.historyRecoveryMu.RLock()
	if server.historyRecoveryPending.Load() || server.blockHistory == nil || server.acctsDb == nil {
		server.historyRecoveryMu.RUnlock()
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	bank := server.rootedBank.Load()
	version, stable := server.acctsDb.CommittedAccountVersion()
	stamp := historyReadStamp{bank: bank, version: version, durable: server.acctsDb.DurableThrough()}
	if bank == nil || id.Slot > bank.Slot || id.Slot > stamp.durable {
		server.historyRecoveryMu.RUnlock()
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	if !stable {
		err := server.historyReadChange(stamp)
		server.historyRecoveryMu.RUnlock()
		return blockhistory.Record{}, err
	}
	summary, err := server.blockHistory.Get(id.Slot)
	if err == nil && !server.historyStampValid(stamp) {
		err = server.historyReadChange(stamp)
	}
	server.historyRecoveryMu.RUnlock()
	if err != nil {
		return blockhistory.Record{}, err
	}
	blockhash, err := solana.HashFromBase58(summary.Blockhash)
	if err != nil || [32]byte(blockhash) != id.Blockhash {
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	header, err := snapshot.BlockHeader(id)
	if err != nil {
		return blockhistory.Record{}, err
	}
	bankhash, err := server.acctsDb.GetBankHashForSlot(id.Slot)
	if err != nil || !bytes.Equal(bankhash, header.Bankhash[:]) {
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	server.historyRecoveryMu.RLock()
	defer server.historyRecoveryMu.RUnlock()
	// Summary replacement or pruning can happen without changing the bank.
	// Recheck the selected identity and its binding while holding the gate.
	summary, err = server.blockHistory.Get(id.Slot)
	if err != nil {
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	blockhash, err = solana.HashFromBase58(summary.Blockhash)
	if err != nil || [32]byte(blockhash) != id.Blockhash {
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	previous, err := solana.HashFromBase58(summary.PreviousBlockhash)
	if err != nil || header.ParentSlot != summary.ParentSlot || header.PreviousBlockhash != [32]byte(previous) ||
		header.CaptureVersion != transactionhistory.CaptureVersion {
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	if !server.historyStampValid(stamp) {
		return blockhistory.Record{}, server.historyReadChange(stamp)
	}
	return summary, nil
}

func (server *RpcServer) readTransactionHistoryBlock(ctx context.Context, slot uint64) (summary blockhistory.Record, block transactionhistory.Block, err error) {
	for attempt := 0; ; attempt++ {
		summary, block, err = server.readTransactionHistoryBlockOnce(ctx, slot)
		if err != errHistoryViewChanged {
			return summary, block, err
		}
		if attempt == 1 {
			return blockhistory.Record{}, transactionhistory.Block{}, transactionhistory.ErrUnavailable
		}
		if err = server.waitForHistoryReadRetry(ctx); err != nil {
			return blockhistory.Record{}, transactionhistory.Block{}, err
		}
	}
}

func (server *RpcServer) readTransactionHistoryBlockOnce(ctx context.Context, slot uint64) (summary blockhistory.Record, block transactionhistory.Block, err error) {
	snapshot, release, err := server.acquireTransactionHistory(ctx)
	if err != nil {
		return summary, block, err
	}
	defer func() {
		if releaseErr := release(); releaseErr != nil {
			err = errors.Join(err, releaseErr)
		}
	}()
	server.historyRecoveryMu.RLock()
	if server.historyRecoveryPending.Load() || server.blockHistory == nil {
		err = transactionhistory.ErrUnavailable
	} else {
		summary, err = server.blockHistory.Get(slot)
		// A skip has no payload, so it bypasses the bank checks below.
		if errors.Is(err, blockhistory.ErrSlotSkipped) && !server.hasPublishedHistorySlot(slot) {
			err = blockhistory.ErrNotAvailable
		}
	}
	server.historyRecoveryMu.RUnlock()
	var id transactionhistory.BlockID
	if err == nil {
		var hash solana.Hash
		hash, err = solana.HashFromBase58(summary.Blockhash)
		id = transactionhistory.BlockID{Slot: slot, Blockhash: hash}
		if err == nil {
			summary, err = server.selectTransactionHistoryBlock(snapshot, id)
		}
	}
	if err == nil {
		block, err = snapshot.Block(id)
	}
	if err != nil {
		return blockhistory.Record{}, transactionhistory.Block{}, err
	}
	return summary, block, nil
}
