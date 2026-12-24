package rpcserver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/blockhistory"
	"github.com/Overclock-Validator/mithril/pkg/statsd"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
)

// Only this exact internal error permits one fresh selection. A joined cleanup
// or storage error is never retryable, even if it contains this sentinel.
var errHistoryViewChanged = fmt.Errorf("transaction history view changed: %w", transactionhistory.ErrUnavailable)

// A writer may start between the two version loads. Distinguish that
// transition from an even version that remains unreadable after a failure.
func (server *RpcServer) historyAccountVersion() (uint64, bool) {
	version, stable := server.acctsDb.CommittedAccountVersion()
	if !stable && version&1 == 0 {
		return server.acctsDb.CommittedAccountVersion()
	}
	return version, stable
}

// A fold already in progress must not spend the one fresh selection. Both
// waits share a deadline and hold neither a snapshot nor the recovery lock.
// A slow first lookup may leave no time to wait, but a stable bank is ready now.
func (server *RpcServer) waitForHistoryRead(ctx context.Context, start time.Time, retry bool) error {
	if !retry && server.acctsDb != nil {
		if version, _ := server.historyAccountVersion(); version&1 == 0 {
			return nil
		}
	}
	deadline := start.Add(time.Second)
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		server.historyRecoveryMu.RLock()
		if server.historyRecoveryPending || server.acctsDb == nil {
			server.historyRecoveryMu.RUnlock()
			return transactionhistory.ErrUnavailable
		}
		version, stable := server.historyAccountVersion()
		pending := version&1 != 0
		// Accounts can be durable before replay publishes block history,
		// the result cache root and finally the RPC bank, in that order.
		if retry && stable && server.blockHistory != nil {
			durable := server.acctsDb.DurableThrough()
			if bank := server.rootedBank.Load(); bank != nil && bank.Slot < durable {
				pending = server.blockHistory.Rooted() == durable
				if !pending && server.resultCache != nil {
					view, err := server.resultCache.Lookup(nil)
					pending = err == nil && view.Tip.Slot >= durable
				}
			}
		}
		server.historyRecoveryMu.RUnlock()
		if !pending && stable {
			return nil
		}
		if !pending || !time.Now().Before(deadline) {
			return transactionhistory.ErrUnavailable
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// InitTransactionHistory attaches optional history before the HTTP server starts.
// The node owns the store and closes it after the writer and RPC readers finish.
func (server *RpcServer) InitTransactionHistory(store *transactionhistory.Store) {
	server.transactionHistory = store
	if store != nil {
		// Two concurrent history reads; tune only after measuring full
		// response memory, including encoded copies and pinned engine snapshots.
		server.transactionHistoryReads = make(chan struct{}, 2)
		server.transactionHistoryResponses = make(chan struct{}, 2)
		server.historyResponseWait = queryResponseWait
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
	wait := server.queryAdmissionWait()
	if owner, _ := ctx.Value(snapshotResponseKey{}).(*historyResponseOwner); owner != nil && owner.acquired && !owner.readUntil.IsZero() {
		wait = min(time.Until(owner.readUntil), time.Until(owner.deadline))
		owner.readUntil = time.Time{}
	}
	if err := acquireReadPermit(ctx, server.transactionHistoryReads, wait, transactionhistory.ErrUnavailable); err != nil {
		if err == transactionhistory.ErrUnavailable {
			_ = statsd.Count(statsd.HistoryQueueTimeouts, 1, []string{"snapshot"})
		}
		return nil, nil, err
	}
	// The prior acknowledged view remains readable during a WAL sync.
	// Canonical selection and recovery checks still apply to that view.
	snapshot, err := server.transactionHistory.PublishedSnapshot(ctx)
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

func (server *RpcServer) receiptStamp() (historyReadStamp, error) {
	// A newer bank cannot establish absence in an older index snapshot.
	server.historyRecoveryMu.RLock()
	defer server.historyRecoveryMu.RUnlock()
	if server.acctsDb == nil || server.blockHistory == nil {
		return historyReadStamp{}, transactionhistory.ErrUnavailable
	}
	version, _ := server.acctsDb.CommittedAccountVersion()
	stamp := historyReadStamp{bank: server.rootedBank.Load(), version: version, durable: server.acctsDb.DurableThrough()}
	if stamp.bank == nil || !server.historyStampValid(stamp) {
		return historyReadStamp{}, server.historyReadChange(stamp)
	}
	return stamp, nil
}

// Pin finality before opening the receipt snapshot. During a fold the two
// publications must agree before we extend the durable range.
func (server *RpcServer) historyTail(ctx context.Context, stamp historyReadStamp) (*bankview.Read, error) {
	current, _, err := server.bankViews.Current(bankview.Finalized)
	if err != nil || !current.Replayable || current.Slot <= stamp.bank.Slot {
		return nil, nil
	}
	var tail *bankview.Read
	err = server.bankViews.Do(ctx, bankview.Finalized, 0, func(r *bankview.Read) error {
		if r.DurableSlot() != stamp.durable || (stamp.durable != 0 && stamp.bank.Slot != stamp.durable) {
			return errHistoryViewChanged
		}
		if stamp.durable == 0 && stamp.bank.Slot != 0 {
			// Before the first fold replay starts at the snapshot, not slot zero.
			root := stamp.bank
			if !root.executionReady || root.executionVersion != stamp.version || root.executionBank == nil ||
				root.executionBank.LastBlockhash.IsZero() || r.StartParent != root.Slot {
				return transactionhistory.ErrUnavailable
			}
		}
		tail = r
		return nil
	})
	if errors.Is(err, bankview.ErrInconsistent) || errors.Is(err, bankview.ErrNotReady) {
		return nil, errHistoryViewChanged
	}
	if err != nil {
		return nil, err
	}
	return tail, nil
}

func finalizedReceipt(stamp historyReadStamp, view, parent *bankview.View, h transactionhistory.BlockHeader) (blockhistory.Record, error) {
	// Replay starts with the root's child. Only its published execution
	// state can substitute for the absent parent view.
	if root := stamp.bank; parent == nil && view.ParentSlot == root.Slot && root.executionReady &&
		root.executionVersion == stamp.version && root.executionBank != nil {
		parent = &bankview.View{Slot: root.Slot, Blockhash: root.executionBank.LastBlockhash, Bankhash: root.executionBank.Bankhash}
	}
	if parent == nil || parent.Blockhash.IsZero() || parent.Bankhash.IsZero() || view.Bankhash.IsZero() ||
		h.CaptureVersion != transactionhistory.CaptureVersion || h.ID.Slot != view.Slot || h.ID.Blockhash != view.Blockhash ||
		h.Bankhash != view.Bankhash || h.ParentSlot != parent.Slot || h.ParentBankhash != parent.Bankhash || h.PreviousBlockhash != parent.Blockhash {
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	summary := blockhistory.Record{Slot: view.Slot, BlockHeight: view.BlockHeight, ParentSlot: parent.Slot,
		NumRewardPartitions: view.NumRewardPartitions,
		Blockhash:           view.Blockhash.String(), PreviousBlockhash: parent.Blockhash.String()}
	if view.BlockTime != 0 {
		summary.BlockTime = new(view.BlockTime)
	}
	return summary, nil
}

// selectTransactionHistoryBlock reuses the published durable branch. A history
// completion record or an AccountsDB bankhash alone does not choose that branch.
// Optional storage reads stay outside the recovery gate. Selection is fenced
// before payload reads; an acquired view may finish after a later rewind.
func (server *RpcServer) selectTransactionHistoryBlock(snapshot *transactionhistory.ReadSnapshot, id transactionhistory.BlockID) (blockhistory.Record, error) {
	return server.selectTransactionHistoryBlockWithHeader(snapshot, id, nil)
}

func (server *RpcServer) selectTransactionHistoryBlockWithHeader(snapshot *transactionhistory.ReadSnapshot, id transactionhistory.BlockID, prechecked *transactionhistory.BlockHeader) (blockhistory.Record, error) {
	server.historyRecoveryMu.RLock()
	if server.historyRecoveryPending || server.blockHistory == nil || server.acctsDb == nil {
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
	blockhash, ok := summary.BlockhashBytes()
	if !ok || blockhash != id.Blockhash {
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	var header transactionhistory.BlockHeader
	if prechecked != nil && prechecked.ID == id {
		header = *prechecked
	} else {
		header, err = snapshot.BlockHeader(id)
		if err != nil {
			return blockhistory.Record{}, err
		}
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
	blockhash, ok = summary.BlockhashBytes()
	if !ok || blockhash != id.Blockhash {
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	previous, ok := summary.PreviousBlockhashBytes()
	if !ok || header.ParentSlot != summary.ParentSlot || header.PreviousBlockhash != previous ||
		header.CaptureVersion != transactionhistory.CaptureVersion {
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	if !server.historyStampValid(stamp) {
		return blockhistory.Record{}, server.historyReadChange(stamp)
	}
	return summary, nil
}

func (server *RpcServer) readSelectedHistoryBlock(ctx context.Context, slot uint64, allowTail bool, read func(*transactionhistory.ReadSnapshot, transactionhistory.BlockID) error) (blockhistory.Record, error) {
	return server.readSelectedHistoryBlockSummary(ctx, slot, allowTail, func(snapshot *transactionhistory.ReadSnapshot, id transactionhistory.BlockID, _ blockhistory.Record) error {
		return read(snapshot, id)
	})
}

func (server *RpcServer) readSelectedHistoryBlockSummary(ctx context.Context, slot uint64, allowTail bool, read func(*transactionhistory.ReadSnapshot, transactionhistory.BlockID, blockhistory.Record) error) (blockhistory.Record, error) {
	start := time.Now()
	for attempt := 0; ; attempt++ {
		if err := server.waitForHistoryRead(ctx, start, attempt != 0); err != nil {
			return blockhistory.Record{}, err
		}
		summary, err := server.readTransactionHistoryBlockOnce(ctx, slot, allowTail, read)
		if err != errHistoryViewChanged {
			return summary, err
		}
		if attempt == 1 {
			return blockhistory.Record{}, transactionhistory.ErrUnavailable
		}
	}
}

func (server *RpcServer) readTransactionHistoryBlockOnce(ctx context.Context, slot uint64, allowTail bool, read func(*transactionhistory.ReadSnapshot, transactionhistory.BlockID, blockhistory.Record) error) (summary blockhistory.Record, err error) {
	var stamp historyReadStamp
	var tail *bankview.Read
	if allowTail && !server.hasPublishedHistorySlot(slot) {
		stamp, err = server.receiptStamp()
		if err != nil {
			return summary, err
		}
		tail, err = server.historyTail(ctx, stamp)
		if err != nil {
			return summary, err
		}
	}
	snapshot, release, err := server.acquireTransactionHistory(ctx)
	if err != nil {
		return summary, err
	}
	defer func() {
		if releaseErr := release(); releaseErr != nil {
			err = errors.Join(err, releaseErr)
		}
	}()
	if view, parent := finalizedPair(tail, slot); view != nil {
		id := transactionhistory.BlockID{Slot: slot, Blockhash: view.Blockhash}
		header, err := snapshot.BlockHeader(id)
		if err != nil {
			return summary, err
		}
		summary, err = finalizedReceipt(stamp, view, parent, header)
		if err != nil {
			return summary, err
		}
		server.historyRecoveryMu.RLock()
		if !server.historyStampValid(stamp) {
			err = server.historyReadChange(stamp)
		}
		server.historyRecoveryMu.RUnlock()
		if err != nil {
			return summary, err
		}
		if !tail.Valid() {
			return summary, errHistoryViewChanged
		}
		return summary, read(snapshot, id, summary)
	}
	server.historyRecoveryMu.RLock()
	if server.historyRecoveryPending || server.blockHistory == nil || server.acctsDb == nil {
		server.historyRecoveryMu.RUnlock()
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	bank := server.rootedBank.Load()
	version, stable := server.acctsDb.CommittedAccountVersion()
	stamp = historyReadStamp{bank: bank, version: version, durable: server.acctsDb.DurableThrough()}
	summary, err = server.blockHistory.Get(slot)
	if errors.Is(err, blockhistory.ErrSlotSkipped) && !server.hasPublishedHistorySlot(slot) {
		err = blockhistory.ErrNotAvailable
	}
	if err == nil {
		if bank == nil || slot > bank.Slot || slot > stamp.durable {
			err = transactionhistory.ErrUnavailable
		} else if !stable || !server.historyStampValid(stamp) {
			err = server.historyReadChange(stamp)
		}
	}
	server.historyRecoveryMu.RUnlock()
	if err != nil {
		return blockhistory.Record{}, err
	}
	hash, ok := summary.BlockhashBytes()
	if !ok {
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	id := transactionhistory.BlockID{Slot: slot, Blockhash: hash}
	header, err := snapshot.BlockHeader(id)
	if err != nil {
		return blockhistory.Record{}, err
	}
	bankhash, err := server.acctsDb.GetBankHashForSlot(slot)
	if err != nil || !bytes.Equal(bankhash, header.Bankhash[:]) {
		return blockhistory.Record{}, transactionhistory.ErrUnavailable
	}
	server.historyRecoveryMu.RLock()
	if server.historyRecoveryPending || server.blockHistory == nil {
		err = transactionhistory.ErrUnavailable
	} else {
		summary, err = server.blockHistory.Get(slot)
		if err != nil {
			err = transactionhistory.ErrUnavailable
		} else {
			curHash, hOK := summary.BlockhashBytes()
			prevHash, pOK := summary.PreviousBlockhashBytes()
			if !hOK || curHash != id.Blockhash || !pOK || header.ParentSlot != summary.ParentSlot ||
				header.PreviousBlockhash != prevHash || header.CaptureVersion != transactionhistory.CaptureVersion {
				err = transactionhistory.ErrUnavailable
			} else if !server.historyStampValid(stamp) {
				err = server.historyReadChange(stamp)
			}
		}
	}
	server.historyRecoveryMu.RUnlock()
	if err != nil {
		return blockhistory.Record{}, err
	}
	if err := read(snapshot, id, summary); err != nil {
		return blockhistory.Record{}, err
	}
	return summary, nil
}
