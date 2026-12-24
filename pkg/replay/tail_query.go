package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/gagliardetto/solana-go"
)

// Queries about finalized blocks the node has not folded yet.
//
// Account history describes a block once its fold is written, up to a fold
// behind the finalized tip. Until then the node still holds everything a
// query needs: the block's shreds are in the spool, the bank of its parent
// is retained by the bank views, and every account version since the last
// fold is in the working set. A TailBlock hands those to the querier, which
// then runs the block or one transaction of it exactly as it does for a
// folded block, and checks what the run wrote against the working set's
// state of the slot in place of account history's.
//
// The caller reads the parent bank and the accounts inside one validated
// bank view read and discards the answer if that read did not stay valid
// (a fold or a fork switch overlapped it), so a TailBlock never outlives the
// state it describes.

// TailBlock is a finalized block that is not folded yet, as the bank views
// describe it.
type TailBlock struct {
	Slot, ParentSlot, BlockHeight uint64
	Blockhash, PreviousBlockhash  [32]byte
	// ParentBank is the completed bank the block ran on, and
	// ParentNumSignatures the signatures that bank's block processed.
	ParentBank          *ChainTipSnapshot
	ParentNumSignatures uint64
	// Accounts reads accounts as of slot, which is ParentSlot or Slot: nil
	// for an account that did not exist or held no lamports then.
	Accounts func(ctx context.Context, slot uint64, keys []solana.PublicKey) ([]*accounts.Account, error)
}

// ErrTailBlockNotHeld means the node does not hold the shreds of the block
// the bank views describe at the slot: they are gone, or another block's.
var ErrTailBlockNotHeld = errors.New("the node does not hold this block's shreds")

type tailAccounts struct {
	read func(ctx context.Context, slot uint64, keys []solana.PublicKey) ([]*accounts.Account, error)
}

func (t tailAccounts) at(ctx context.Context, slot uint64, keys []solana.PublicKey) ([]*accounts.Account, error) {
	return t.read(ctx, slot, keys)
}

func (tb *TailBlock) valid() error {
	if tb == nil || tb.ParentBank == nil || tb.ParentBank.BankSysvars == nil || tb.Accounts == nil ||
		tb.ParentSlot >= tb.Slot || tb.ParentBank.Slot != tb.ParentSlot || tb.Blockhash == ([32]byte{}) {
		return errors.New("incomplete description of an unfolded block")
	}
	return nil
}

// startFromTail is startFromHistory for an unfolded block: a replay standing
// on the parent bank the views retain, with the block decoded from its
// shreds.
func (q *CheckpointQuerier) startFromTail(ctx context.Context, tb *TailBlock, workers int) (*historyStart, error) {
	if err := tb.valid(); err != nil {
		return nil, err
	}
	schedule, ok := bankEpochScheduleFromState(q.Persisted)
	if !ok {
		value, found := tb.ParentBank.BankSysvars.EpochSchedule()
		if !found {
			return nil, errors.New("no epoch schedule")
		}
		schedule = &value
	}
	epoch := schedule.GetEpoch(tb.Slot)
	if schedule.GetEpoch(tb.ParentSlot) != epoch {
		return nil, ErrCheckpointReplayCrossesEpoch
	}
	packets, err := ReadSpooledSlot(tb.Slot, q.ShredDir, q.BlockDir, q.ArchiveDir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, ErrTailBlockNotHeld
		}
		return nil, fmt.Errorf("read spooled slot %d: %w", tb.Slot, err)
	}
	block, err := turbine.BlockFromSpooledPackets(tb.Slot, packets)
	if err != nil {
		return nil, fmt.Errorf("decode spooled slot %d: %w", tb.Slot, err)
	}
	// The spool can hold another fork's block at the slot: only the block
	// the node finalized runs on its parent's bank.
	if block.Blockhash != tb.Blockhash {
		return nil, ErrTailBlockNotHeld
	}
	source := tailAccounts{read: tb.Accounts}
	tail := &checkpointTail{overlay: accounts.NewWorkingSet(), preloaded: map[solana.PublicKey]*accounts.Account{},
		load: func(ctx context.Context, keys []solana.PublicKey) ([]*accounts.Account, error) {
			return accountsAtInParts(ctx, source, tb.ParentSlot, keys, workers)
		}}
	// The bank's sysvar accounts in one batch, as the history path does.
	var bankKeys []solana.PublicKey
	if err := sealevel.RangeBankSysvarAddresses(func(key solana.PublicKey) error { bankKeys = append(bankKeys, key); return nil }); err != nil {
		return nil, err
	}
	bankAccounts, err := source.at(ctx, tb.ParentSlot, bankKeys)
	if err != nil {
		return nil, err
	}
	tail.preload(bankKeys, bankAccounts)
	replay := newReplayOnBank(q.DB, tail, schedule, workers, tb.ParentBank, epoch, tb.ParentNumSignatures)
	return &historyStart{
		replay: replay, block: block, source: source,
		parent: history.SlotBank{Slot: tb.ParentSlot, BlockHeight: tb.ParentBank.BlockHeight, Blockhash: tb.PreviousBlockhash, NumSignatures: tb.ParentNumSignatures},
		target: history.SlotBank{Slot: tb.Slot, Parent: tb.ParentSlot, BlockHeight: tb.BlockHeight, Blockhash: tb.Blockhash},
	}, nil
}

func (q *CheckpointQuerier) tailReady() error {
	if q == nil || q.DB == nil || q.Persisted == nil || q.ShredDir == "" || q.Workers <= 0 {
		return errors.New("checkpoint query needs a store, the node's persisted state, a shred directory and workers")
	}
	return nil
}

// ReplayTailBlock is ReplayBlock for a finalized block that is not folded
// yet. Every account the run wrote is checked against the working set's
// state of the slot. The caller holds an execution turn (AcquireTurn).
func (q *CheckpointQuerier) ReplayTailBlock(ctx context.Context, tb *TailBlock) (*BlockReplay, error) {
	if err := q.tailReady(); err != nil {
		return nil, err
	}
	start := time.Now()
	from, err := q.startFromTail(ctx, tb, q.blockWorkers())
	if err != nil {
		return nil, err
	}
	result, err := q.blockFromStart(ctx, from, tb.Slot, start)
	if err != nil {
		return nil, err
	}
	result.FromHistory = false
	result.Total = time.Since(start)
	return result, nil
}

// AcquireTurn waits for one of the querier's execution turns and returns the
// function that gives it back. ReplayTailBlock and ReplayTailTransaction run
// inside a bank view read, which is discarded if the node's state changes
// while it is open; their caller takes the turn first, so the wait behind
// other queries is not spent inside that read.
func (q *CheckpointQuerier) AcquireTurn(ctx context.Context) (func(), error) {
	if err := q.takeTurn(ctx); err != nil {
		return nil, err
	}
	return q.endTurn, nil
}

// TailBlockSignatures returns the signatures of an unfolded finalized block
// from its shreds, without executing it.
func (q *CheckpointQuerier) TailBlockSignatures(tb *TailBlock) ([]solana.Signature, error) {
	if q == nil || q.ShredDir == "" || tb == nil {
		return nil, ErrTailBlockNotHeld
	}
	packets, err := ReadSpooledSlot(tb.Slot, q.ShredDir, q.BlockDir, q.ArchiveDir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, ErrTailBlockNotHeld
		}
		return nil, fmt.Errorf("read spooled slot %d: %w", tb.Slot, err)
	}
	block, err := turbine.BlockFromSpooledPackets(tb.Slot, packets)
	if err != nil {
		return nil, fmt.Errorf("decode spooled slot %d: %w", tb.Slot, err)
	}
	if block.Blockhash != tb.Blockhash {
		return nil, ErrTailBlockNotHeld
	}
	return blockSignatures(block), nil
}

// ReplayTailTransaction is ReplayTransaction for a transaction of a
// finalized block that is not folded yet. With the hints the node recorded
// when it executed the block, only the transaction's cone runs; without
// them the whole block does. It returns ErrTransactionNotInBlock when the
// block does not hold the signature. The caller holds an execution turn
// (AcquireTurn).
func (q *CheckpointQuerier) ReplayTailTransaction(ctx context.Context, tb *TailBlock, signature solana.Signature) (*TransactionReplay, error) {
	if err := q.tailReady(); err != nil {
		return nil, err
	}
	start := time.Now()
	finish := func(result *TransactionReplay) *TransactionReplay {
		result.FromHistory = false
		result.Total = time.Since(start)
		return result
	}
	if !q.NoHints {
		from, err := q.startFromTail(ctx, tb, q.Workers)
		if err != nil {
			return nil, err
		}
		result, err := q.coneFromHistory(ctx, from, tb.Slot, signature, start, nil)
		if err == nil {
			return finish(result), nil
		}
		// No hints for the block, or hints that did not hold: the whole
		// block answers. Anything else is the answer.
		if ctx.Err() != nil || !(errors.Is(err, errHistoryCannotAnswer) || errors.Is(err, ErrReplayHintsDisagree) || errors.Is(err, errConeDisagrees) || errors.Is(err, errBlockDisagrees)) {
			return nil, err
		}
	}
	// A run changes the block it decodes, so the whole-block run starts
	// from a fresh one.
	from, err := q.startFromTail(ctx, tb, q.Workers)
	if err != nil {
		return nil, err
	}
	position := -1
	for i, tx := range from.block.Transactions {
		if tx != nil && len(tx.Signatures) > 0 && tx.Signatures[0] == signature {
			position = i
			break
		}
	}
	if position < 0 {
		return nil, ErrTransactionNotInBlock
	}
	result := &TransactionReplay{Slot: tb.Slot, Signature: signature, Boundary: tb.ParentSlot, BlocksReplayed: 1, Setup: time.Since(start)}
	result.Index, result.IndexKnown = position, true
	replayStart := time.Now()
	capture := &blockMetadataCapture{watch: watchSignature(signature)}
	from.block.PrivateNoBankhash = true
	slotCtx, err := from.replay.next(from.block, capture, &signature)
	if err != nil {
		return nil, err
	}
	if _, err := q.checkWrites(ctx, from, tb.Slot); err != nil {
		return nil, err
	}
	if err := result.take(capture); err != nil {
		return nil, err
	}
	result.stamp(slotCtx)
	result.Replay = time.Since(replayStart)
	result.BlockTransactions = len(from.block.Transactions)
	return finish(result), nil
}

// TailStatus is FindStatus for a transaction of an unfolded finalized block:
// the outcome the node recorded when it executed the block, when it kept
// one, otherwise a replay. It returns nil, nil when the block does not hold
// the signature.
func (q *CheckpointQuerier) TailStatus(ctx context.Context, tb *TailBlock, signature solana.Signature) (*TransactionStatus, error) {
	if recorded := replayHints.get(tb.Slot); recorded != nil && recorded.blockhash == tb.Blockhash && recorded.blockhash != ([32]byte{}) {
		if built := recorded.build(); built == nil {
			// Recorded, but with nothing to read back: replay answers.
		} else if hint, ok := built.bySig[signature]; ok {
			if !hint.failed {
				return &TransactionStatus{Slot: tb.Slot}, nil
			}
			if hint.err != nil {
				encoded, err := json.Marshal(hint.err)
				if err != nil {
					return nil, err
				}
				return &TransactionStatus{Slot: tb.Slot, Error: encoded}, nil
			}
		}
	}
	// No recorded outcome: the transaction is executed again, which takes a
	// turn. With hints on this is rare, so the turn is taken here and not by
	// every status call.
	result, err := func() (*TransactionReplay, error) {
		release, err := q.AcquireTurn(ctx)
		if err != nil {
			return nil, err
		}
		// Deferred: the caller recovers a panic of this run, and a turn
		// not given back would stall every later query.
		defer release()
		return q.ReplayTailTransaction(ctx, tb, signature)
	}()
	if errors.Is(err, ErrTransactionNotInBlock) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &TransactionStatus{Slot: result.Slot, Error: result.Error, Replayed: true}, nil
}
