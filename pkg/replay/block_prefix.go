package replay

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/gagliardetto/solana-go"
)

// Simulating inside a folded block: a transaction that was never in the block
// runs as if it stood at a position in it, after the block's first
// transactions and before the rest.
//
// The state at a position is the block's parent state with the writes of the
// earlier transactions applied. There are two ways to it, and both are used:
//
//   - Run only what matters. Only the accounts the new transaction can read
//     matter, so only their cone runs: the earlier transactions that write
//     one of them, the ones that write what those read, and so on
//     (cone_replay.go without a target). Each executed transaction is held
//     to the outcome and the compute the node recorded for it
//     (hintUse.strict). This costs the same on every call, more the deeper
//     the position and the busier the accounts.
//   - Look it up. The block is replayed whole once and what each of its
//     transactions wrote is kept (block_writes.go). This costs a whole-block
//     replay once and next to nothing after.
//
// A call into a block that is kept is a lookup. A call into one that is not
// runs its cone, and asks for the block, and the blocks next to it, to be
// replayed in the background for the calls that follow. So a single question
// about a block is answered at the cone's price, and a block asked about
// repeatedly at the lookup's. With PrefixLogMB below zero nothing is kept
// and every call runs its cone.
//
// PrefixBank gives the bank the block's transactions ran on. PrefixAccounts
// gives the accounts as they stand at the position, for the ones that differ
// from the parent state. The caller simulates on the first with the second
// in place of the parent's accounts.

// ErrPositionNotInBlock means the position is past the end of the block.
var ErrPositionNotInBlock = errors.New("the position is not in the block at the slot")

// BlockPrefix is the state of some accounts after the first Position
// transactions of the folded block at Slot.
type BlockPrefix struct {
	Slot, ParentSlot uint64
	// Position transactions of the block's Transactions come before it.
	Position, Transactions int
	// Changed holds the asked accounts an earlier transaction of the block
	// changed, as they stand at the position: nil for one that is closed
	// there. An asked account that is not in it is as the parent left it.
	// The accounts are shared and must not be changed.
	Changed map[solana.PublicKey]*accounts.Account
	// FromKept is set when the block's kept writes answered and nothing ran.
	// Otherwise Executed and Skipped count the earlier transactions that ran
	// in full and the recorded failures of which only the fee was applied.
	FromKept          bool
	Executed, Skipped int
	// Queued is the wait for an execution turn and Total the whole call.
	Queued, Total time.Duration
}

// PrefixBank returns the bank the transactions of the folded block at slot
// ran on: the parent's HistoryBank, whose Next is the block's own bank (its
// slot and slot hashes, the parent's timestamps and blockhash queue) and
// whose Read returns accounts as the parent left them. It returns
// ErrCheckpointReplayCrossesEpoch for the first block of an epoch.
func (q *CheckpointQuerier) PrefixBank(ctx context.Context, slot uint64) (*HistoryBank, error) {
	if err := q.readyAt(ctx, slot); err != nil {
		return nil, err
	}
	source, err := q.historySource(slot)
	if err != nil {
		return nil, historyBankError(err, slot)
	}
	target, err := source.store.BankAt(slot)
	if err != nil {
		if errors.Is(err, history.ErrViewChanged) || source.stale() {
			return nil, historyBankError(fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer), slot)
		}
		if errors.Is(err, history.ErrNoBank) {
			if exists := q.folded(slot); exists != nil {
				return nil, exists
			}
		}
		return nil, historyBankError(err, slot)
	}
	if target.Parent == 0 || target.Parent >= slot {
		return nil, fmt.Errorf("%w: slot %d: its bank record names no parent", ErrSlotNotCheckpointed, slot)
	}
	bank, err := q.BankAt(ctx, target.Parent)
	if err != nil {
		return nil, err
	}
	if bank.Next == nil {
		schedule, ok := bankEpochScheduleFromState(q.Persisted)
		if ok && schedule.GetEpoch(target.Parent) != schedule.GetEpoch(slot) {
			return nil, ErrCheckpointReplayCrossesEpoch
		}
		return nil, fmt.Errorf("%w: slot %d: the bank its transactions ran on cannot be rebuilt", ErrSlotNotCheckpointed, slot)
	}
	if !bank.NextRecorded || bank.Next.Slot != slot {
		return nil, fmt.Errorf("%w: slot %d: history does not hold it as the block after slot %d", ErrSlotNotCheckpointed, slot, target.Parent)
	}
	return bank, nil
}

// PrefixAccounts returns keys as they stand after the first position
// transactions of the folded block at slot. position may be anything from 0
// (the parent's state) to the number of transactions in the block (after the
// last one, before the block's end-of-block phases).
func (q *CheckpointQuerier) PrefixAccounts(ctx context.Context, slot uint64, position int, keys []solana.PublicKey) (*BlockPrefix, error) {
	if err := q.readyAt(ctx, slot); err != nil {
		return nil, err
	}
	start := time.Now()
	// A block whose writes are kept answers by lookup: nothing runs, and no
	// execution turn is needed.
	if w := q.keptWrites(slot); w != nil {
		if position < 0 || position > w.transactions {
			return nil, fmt.Errorf("%w: the block at slot %d has %d transactions", ErrPositionNotInBlock, slot, w.transactions)
		}
		out := &BlockPrefix{Slot: slot, ParentSlot: w.parent, Position: position, Transactions: w.transactions,
			Changed: make(map[solana.PublicKey]*accounts.Account), FromKept: true}
		for _, key := range keys {
			if acct, written := w.at(position, key); written {
				out.Changed[key] = acct
			}
		}
		out.Total = time.Since(start)
		return out, nil
	}
	// Not kept: this call runs its cone, and the block is replayed in the
	// background for the calls that follow.
	q.wantWrites(slot, true)
	if err := q.takeTurn(ctx); err != nil {
		return nil, err
	}
	defer q.endTurn()
	queued := time.Since(start)
	if store := q.DB.History(); store != nil && storedHints.store.Load() != store {
		UseStoredReplayHints(store)
	}
	from, err := q.startFromHistory(ctx, slot, q.Workers)
	if err != nil {
		if errors.Is(err, errHistoryCannotAnswer) {
			if exists := q.folded(slot); exists != nil {
				return nil, exists
			}
			return nil, fmt.Errorf("%w: slot %d: %v", ErrSlotNotCheckpointed, slot, err)
		}
		return nil, err
	}
	txs := from.block.Transactions
	if position < 0 || position > len(txs) {
		return nil, fmt.Errorf("%w: the block at slot %d has %d transactions", ErrPositionNotInBlock, slot, len(txs))
	}
	out := &BlockPrefix{Slot: slot, ParentSlot: from.parent.Slot, Position: position, Transactions: len(txs),
		Changed: make(map[solana.PublicKey]*accounts.Account)}
	finish := func() (*BlockPrefix, error) {
		out.Queued, out.Total = queued, time.Since(start)
		return out, nil
	}
	if position == 0 || len(keys) == 0 {
		return finish()
	}
	cone := &blockCone{prefix: true, index: position, seed: keys}
	slotCtx, err := from.replay.partial(from.block, nil, cone)
	if err != nil {
		if errors.Is(err, errNoCone) {
			return nil, fmt.Errorf("%w (slot %d)", errNoHints, slot)
		}
		if errors.Is(err, errHistoryCannotAnswer) {
			return nil, fmt.Errorf("%w: slot %d: %v", ErrSlotNotCheckpointed, slot, err)
		}
		return nil, err
	}
	out.Executed, out.Skipped = cone.executed, cone.skipped
	for key := range cone.wrote {
		acct, err := slotCtx.GetAccountShared(key)
		if err != nil || acct == nil || acct.Lamports == 0 {
			out.Changed[key] = nil
			continue
		}
		owned := acct.Clone()
		owned.Key = key
		out.Changed[key] = owned
	}
	return finish()
}
