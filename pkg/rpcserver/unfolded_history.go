package rpcserver

import (
	"context"
	"errors"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

// Past-slot answers for finalized slots the node has not folded yet.
//
// Account history describes a slot once its fold is written, which trails the
// finalized tip by up to a fold. Until then the slot's bank is still retained
// by the bank views and its accounts are in the working set, so the methods
// that need only a bank and accounts (simulation on a past slot, block time,
// a block's header) are answered from there. The answer is the one account
// history gives after the fold: the same accounts and the same bank.
//
// Only finalized slots are served: a slot above the finalized bank can still
// be replaced by another fork.

// unfoldedSlot finds the retained bank of slot in a finalized read, and the
// bank of the block after it when that is finalized too. ok is false when the
// slot is not an unfolded finalized one (already folded, not finalized yet,
// skipped, or no longer retained); the caller then asks account history,
// which names the reason.
func unfoldedSlot(r *bankview.Read, slot uint64) (view, next *bankview.View, ok bool) {
	if r == nil || r.View == nil || slot <= r.DurableSlot() || slot > r.View.Slot {
		return nil, nil, false
	}
	// A retained bank is not necessarily an ancestor of the finalized tip.
	view = r.View
	for view.Slot > slot {
		if view.ParentSlot < slot || view.ParentSlot >= view.Slot {
			return nil, nil, false
		}
		next = view
		view, _, ok = r.ViewAtSlot(view.ParentSlot)
		if !ok {
			return nil, nil, false
		}
	}
	return view, next, true
}

// viewAtSlotSimulationSource reads simulation accounts at an earlier slot of
// a bank view read.
type viewAtSlotSimulationSource struct {
	ctx  context.Context
	r    *bankview.Read
	slot uint64
}

func (source viewAtSlotSimulationSource) GetAccountHeader(key solana.PublicKey) (*accounts.AccountHeader, error) {
	return source.r.AccountHeaderAtSlot(key, source.slot)
}

func (source viewAtSlotSimulationSource) GetAccountWithDataLimit(_ uint64, key solana.PublicKey, limit uint64) (*accounts.Account, error) {
	ctx := source.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	found, err := source.r.AccountsAtSlot(ctx, []solana.PublicKey{key}, source.slot, limit)
	if err != nil {
		return nil, err
	}
	if found[0] == nil {
		return nil, accountsdb.ErrNoAccount
	}
	if uint64(len(found[0].Data)) > limit {
		return nil, accountsdb.ErrAccountDataLimit
	}
	out := found[0].Clone()
	out.Key = key
	return out, nil
}

// unfoldedExecutionBank is the bank a past-slot simulation runs on for an
// unfolded slot, with replay.HistoryBank's meaning: the slot's own bank when
// frozenClock is set, otherwise the bank as a transaction of the following
// block sees it (that block's slot and slot hashes when it is finalized, the
// next slot number when not), falling back to the slot's own bank where the
// following one cannot be built.
func unfoldedExecutionBank(ctx context.Context, r *bankview.Read, view, next *bankview.View, frozenClock bool) (*replay.ChainTipSnapshot, error) {
	bank, err := viewExecutionBankAt(ctx, r, view)
	if err != nil || frozenClock {
		return bank, err
	}
	schedule, ok := bank.BankSysvars.EpochSchedule()
	if !ok {
		return bank, nil
	}
	childSlot := view.Slot + 1
	var updates []*accounts.Account
	if next != nil && next.ParentSlot == view.Slot {
		// Slot hashes are written when a bank starts, so the following
		// block's are what its transactions saw.
		found, err := r.AccountsAtSlot(ctx, []solana.PublicKey{sealevel.SysvarSlotHashesAddr}, next.Slot, bankview.NoDataLimit)
		if err != nil {
			return nil, err
		}
		if found[0] != nil {
			owned := found[0].Clone()
			owned.Key = sealevel.SysvarSlotHashesAddr
			updates = append(updates, owned)
			childSlot = next.Slot
		}
	}
	if advanced := replay.NextBlockBank(bank, childSlot, &schedule, updates...); advanced != nil {
		return advanced, nil
	}
	return bank, nil
}

func finalizedPair(r *bankview.Read, slot uint64) (*bankview.View, *bankview.View) {
	view, _, ok := unfoldedSlot(r, slot)
	if !ok || !view.Replayable || view.ParentSlot >= slot || view.Blockhash == (solana.Hash{}) {
		return nil, nil
	}
	parent, _, _ := r.ViewAtSlot(view.ParentSlot)
	return view, parent
}

// unfoldedBlockHeader describes an unfolded finalized block without its
// signatures, for getBlockTime and a getBlock that asks for no transactions.
// It returns nil, nil when the slot is not one the bank views can describe.
func (server *RpcServer) unfoldedBlockHeader(ctx context.Context, slot uint64) (*replay.BlockReplay, error) {
	var result *replay.BlockReplay
	answered, err := server.readFinalizedTail(ctx, func(r *bankview.Read) error {
		result = nil
		view, parent := finalizedPair(r, slot)
		if view == nil || parent == nil || parent.Blockhash == (solana.Hash{}) {
			return nil
		}
		// Match the source that will answer after the fold. Account
		// history records the bank clock; block history records the block.
		var at *int64
		if server.blockHistory == nil {
			found, err := r.AccountsAtSlot(ctx, []solana.PublicKey{sealevel.SysvarClockAddr}, slot, bankview.NoDataLimit)
			if err != nil {
				return err
			}
			at = clockTimeAtSlot(found[0], slot)
		} else if t := view.BlockTime; t != 0 {
			at = &t
		}
		result = &replay.BlockReplay{
			Slot: view.Slot, ParentSlot: view.ParentSlot, BlockHeight: view.BlockHeight,
			Blockhash: view.Blockhash, PreviousBlockhash: parent.Blockhash,
			BlockTime: at, SignaturesMissing: true, FromHistory: true,
		}
		return nil
	})
	if !answered {
		return nil, err
	}
	return result, nil
}

// tailBlock describes view's block to the querier: the bank of its parent and
// a reader of accounts as of either slot, all within read r. ok is false when
// the views cannot describe it: the bank or its parent was not published by
// replay (a bank the node started from), or the parent is no longer retained.
func tailBlock(ctx context.Context, r *bankview.Read, view *bankview.View) (*replay.TailBlock, bool, error) {
	selected, parent := finalizedPair(r, view.Slot)
	if selected != view || parent == nil || !parent.Replayable {
		return nil, false, nil
	}
	bank, err := viewExecutionBankAt(ctx, r, parent)
	if err != nil {
		return nil, false, err
	}
	return &replay.TailBlock{
		Slot: view.Slot, ParentSlot: view.ParentSlot, BlockHeight: view.BlockHeight,
		Blockhash: view.Blockhash, PreviousBlockhash: parent.Blockhash,
		ParentBank: bank, ParentNumSignatures: parent.NumSignatures,
		Accounts: func(ctx context.Context, slot uint64, keys []solana.PublicKey) ([]*accounts.Account, error) {
			found, err := r.AccountsAtSlot(ctx, keys, slot, bankview.NoDataLimit)
			if err != nil {
				return nil, err
			}
			// The querier executes on these accounts, on goroutines of
			// its own. A fold or fork switch since the read began would
			// mix two states: the run is stopped here with an error, and
			// the read, no longer valid, is asked again.
			if !r.Valid() {
				return nil, errTailReadChanged
			}
			return found, nil
		},
	}, true, nil
}

// errTailReadChanged stops a tail query whose bank view read is no longer
// valid before it executes on accounts of two different states.
var errTailReadChanged = errors.New("the node's state changed while an unfolded block was being read")

// tailUnanswerable reports an error that means the tail cannot answer for a
// block it does describe, as opposed to a failure: the block's shreds are
// not held, or it is the first block of an epoch. Account history answers
// once the block is folded.
func tailUnanswerable(err error) bool {
	return errors.Is(err, replay.ErrTailBlockNotHeld) || errors.Is(err, replay.ErrCheckpointReplayCrossesEpoch)
}

// tailReplayedBlock answers getBlock for an unfolded finalized block: its
// signatures from the shreds, or the whole block executed again. It returns
// nil, nil when the slot is not one the tail can answer for.
func (server *RpcServer) tailReplayedBlock(ctx context.Context, slot uint64, execute bool) (*replay.BlockReplay, error) {
	var result *replay.BlockReplay
	var release func()
	defer func() {
		if release != nil {
			release()
		}
	}()
	answered, err := server.readFinalizedTail(ctx, func(r *bankview.Read) (err error) {
		defer func() {
			if p := recover(); p != nil {
				mlog.Log.Errorf("unfolded block query at slot %d panicked: %v", slot, p)
				err = errors.New("unfolded block query failed")
			}
		}()
		result = nil
		view, _, ok := r.ViewAtSlot(slot)
		if !ok {
			return nil
		}
		block, ok, err := tailBlock(ctx, r, view)
		if err != nil || !ok {
			return err
		}
		if execute {
			if release == nil {
				if release, err = server.transactionReplayer.AcquireTurn(ctx); err != nil {
					return err
				}
			}
			got, err := server.transactionReplayer.ReplayTailBlock(ctx, block)
			if err != nil {
				if tailUnanswerable(err) {
					return nil
				}
				return err
			}
			result = got
			return nil
		}
		signatures, err := server.transactionReplayer.TailBlockSignatures(block)
		if err != nil {
			if tailUnanswerable(err) {
				return nil
			}
			return err
		}
		found, err := r.AccountsAtSlot(ctx, []solana.PublicKey{sealevel.SysvarClockAddr}, slot, bankview.NoDataLimit)
		if err != nil {
			return err
		}
		result = &replay.BlockReplay{
			Slot: block.Slot, ParentSlot: block.ParentSlot, BlockHeight: block.BlockHeight,
			Blockhash: block.Blockhash, PreviousBlockhash: block.PreviousBlockhash,
			BlockTime: clockTimeAtSlot(found[0], slot), Signatures: signatures,
		}
		return nil
	})
	if !answered {
		return nil, err
	}
	return result, nil
}

// tailTransaction answers getTransaction for a transaction of an unfolded
// finalized block. It returns nil, nil when no such block holds it.
func (server *RpcServer) tailTransaction(ctx context.Context, signature solana.Signature) (*replay.TransactionReplay, error) {
	var result *replay.TransactionReplay
	// The turn is taken lazily, before the first read that finds a block to
	// execute, and kept across retries: the wait behind other queries is
	// then not spent inside a read that a fold would discard.
	var release func()
	defer func() {
		if release != nil {
			release()
		}
	}()
	answered, err := server.readFinalizedTailStrict(ctx, func(r *bankview.Read) error {
		result = nil
		var failure error
		r.TailWithSignature(signature[:], func(view *bankview.View, _ int) bool {
			block, ok, err := tailBlock(ctx, r, view)
			if err != nil {
				failure = err
				return false
			}
			if !ok {
				failure = errTailUndescribed
				return false
			}
			if release == nil {
				// Waiting here can outlast the read; it is then retried
				// with the turn already held.
				if release, err = server.transactionReplayer.AcquireTurn(ctx); err != nil {
					failure = err
					return false
				}
			}
			got, err := server.transactionReplayer.ReplayTailTransaction(ctx, block, signature)
			switch {
			case err == nil:
				result = got
				return false
			case errors.Is(err, replay.ErrTransactionNotInBlock):
				return true // another signature with the same first bytes
			default:
				// Also when the block's shreds are not held: the block may
				// hold the transaction, so "not found" would be a guess.
				failure = err
				return false
			}
		})
		return failure
	})
	if !answered {
		return nil, err
	}
	return result, nil
}

// tailStatuses fills in the outcome of every signature that an unfolded
// finalized block holds, and returns the finalized slot the answer is for.
// known is false when the node has no finalized tail to look in.
func (server *RpcServer) tailStatuses(ctx context.Context, signatures []solana.Signature, results []txstatus.CachedResult) (contextSlot uint64, known bool, err error) {
	found := make([]txstatus.CachedResult, len(signatures))
	answered, err := server.readFinalizedTailStrict(ctx, func(r *bankview.Read) error {
		clear(found)
		contextSlot = r.View.Slot
		for i, signature := range signatures {
			if err := ctx.Err(); err != nil {
				return err
			}
			var failure error
			r.TailWithSignature(signature[:], func(view *bankview.View, _ int) bool {
				block, ok, err := tailBlock(ctx, r, view)
				if err != nil {
					failure = err
					return false
				}
				if !ok {
					failure = errTailUndescribed
					return false
				}
				status, err := server.transactionReplayer.TailStatus(ctx, block, signature)
				if err != nil {
					failure = err
					return false
				}
				if status == nil {
					return true
				}
				found[i] = txstatus.CachedResult{Slot: status.Slot, Found: true, Finalized: true, Error: status.Error}
				return false
			})
			if failure != nil {
				return failure
			}
		}
		return nil
	})
	if !answered {
		return 0, false, err
	}
	for i, result := range found {
		if result.Found {
			results[i] = result
		}
	}
	return contextSlot, true, nil
}

// errTailUndescribed means a finalized block that is not folded yet lists a
// transaction under the signature's first bytes, but the bank views cannot
// describe that block to the querier (its parent's bank is one the node
// started from, not one it replayed). The block may hold the transaction,
// so the answer is "not available", never "not found".
var errTailUndescribed = errors.New("an unfolded block that may hold the transaction cannot be replayed yet")

// readFinalizedTailStrict is readFinalizedTail for a question whose "no" the
// caller reports as "does not exist": when the node's state changed during
// every attempt the tail was not looked in, and that is an error to retry,
// not a no. A node that has published no finalized bank has no unfolded
// finalized block, which is a true no. A panic in fn is turned into an
// error: fn executes on a working set that a fold may tear under it, and
// such a run is discarded and asked again, not allowed to end the request.
func (server *RpcServer) readFinalizedTailStrict(ctx context.Context, fn func(*bankview.Read) error) (answered bool, err error) {
	err = server.bankViews.Do(ctx, bankview.Finalized, 0, func(r *bankview.Read) (err error) {
		defer func() {
			if p := recover(); p != nil {
				mlog.Log.Errorf("unfolded tail query panicked: %v", p)
				err = errors.New("unfolded tail query failed")
			}
		}()
		return fn(r)
	})
	if errors.Is(err, bankview.ErrNotReady) {
		return false, nil
	}
	return err == nil, err
}

// readFinalizedTail runs fn in a read of the finalized bank, for answering
// from the unfolded tail. answered is false when the node has published no
// finalized bank or its state changed during every attempt: whatever fn left
// behind is then from a read that was not valid and must be dropped, and the
// caller asks account history instead.
func (server *RpcServer) readFinalizedTail(ctx context.Context, fn func(*bankview.Read) error) (answered bool, err error) {
	for round := 1; ; round++ {
		err = server.bankViews.Do(ctx, bankview.Finalized, 0, fn)
		if !errors.Is(err, bankview.ErrInconsistent) || round == tailReadRounds {
			break
		}
		// A fold or fork switch outlasted Do's few milliseconds of
		// attempts. A block still in the tail is in no other place.
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(tailReadPause):
		}
	}
	if errors.Is(err, bankview.ErrNotReady) || errors.Is(err, bankview.ErrInconsistent) {
		return false, nil
	}
	return err == nil, err
}

const (
	tailReadRounds = 3
	tailReadPause  = 20 * time.Millisecond
)

// clockTimeAtSlot is the block time in a Clock account written at slot, nil
// when the account is not that slot's clock.
func clockTimeAtSlot(acct *accounts.Account, slot uint64) *int64 {
	clock := clockAtSlot(acct, slot)
	if clock == nil {
		return nil
	}
	return &clock.UnixTimestamp
}

func clockAtSlot(acct *accounts.Account, slot uint64) *sealevel.SysvarClock {
	if acct == nil {
		return nil
	}
	var clock sealevel.SysvarClock
	if clock.UnmarshalWithDecoder(bin.NewBinDecoder(acct.Data)) != nil || clock.Slot != slot {
		return nil
	}
	return &clock
}
