package replay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/gagliardetto/solana-go"
)

// FoldReplay holds one fold replayed privately once and kept: every account
// version its blocks produced, and the bank after each block. A query for any
// transaction of the fold then executes only that transaction's block, on the
// state the kept replay had just before it, instead of replaying up to it.
//
// A kept fold is read-only once built, so any number of queries may use it at
// once. It holds about as much memory as the fold's blocks changed (every
// version of every changed account).
type FoldReplay struct {
	boundary uint64
	base     *CheckpointReplay
	// banks[i] is the bank after slots[i-1]; banks[0] is the boundary bank.
	slots    []uint64
	recorded [][32]byte
	banks    []foldBank
	position map[uint64]int

	// Built is how long the replay of the whole fold took; Bytes estimates
	// the memory the kept versions hold.
	Built time.Duration
	Bytes uint64
}

type foldBank struct {
	slotCtx     *sealevel.SlotCtx
	sysvars     *sealevel.BankSysvars
	blockHeight uint64
}

// bankShell copies what a child block takes from its parent bank. Two things
// in a bank are changed in place by the block built on it, the running
// account hash and the vote timestamps, so a kept bank and every use of it
// need their own copies; the rest is shared and never written.
func bankShell(bank *sealevel.SlotCtx) *sealevel.SlotCtx {
	shell := &sealevel.SlotCtx{
		Slot:                   bank.Slot,
		Epoch:                  bank.Epoch,
		FinalBankhash:          bank.FinalBankhash,
		VoteTimestamps:         maps.Clone(bank.VoteTimestamps),
		VoteAccts:              bank.VoteAccts,
		TotalEpochStake:        bank.TotalEpochStake,
		LatestEvictedBlockhash: bank.LatestEvictedBlockhash,
		FeeRateGovernor:        bank.FeeRateGovernor,
		NumSignatures:          bank.NumSignatures,
		Blockhash:              bank.Blockhash,
		Features:               bank.Features,
	}
	if bank.AcctsLtHash != nil {
		shell.AcctsLtHash = bank.AcctsLtHash.Clone()
	}
	if bank.FeeRateGovernor != nil {
		governor := *bank.FeeRateGovernor
		shell.FeeRateGovernor = &governor
	}
	return shell
}

// Boundary is the fold boundary the kept replay started from.
func (fold *FoldReplay) Boundary() uint64 { return fold.boundary }

// buildFold replays the whole fold after boundary and keeps it. Every bank
// hash is compared with the recorded one.
func (q *CheckpointQuerier) buildFold(ctx context.Context, boundary uint64, hints bool) (*FoldReplay, error) {
	start := time.Now()
	view, err := q.DB.OpenCheckpointView(boundary)
	if err != nil {
		if errors.Is(err, accountsdb.ErrCheckpointExpired) {
			return nil, ErrSlotNotCheckpointed
		}
		return nil, err
	}
	fold, err := view.FoldAfter()
	if err != nil {
		if errors.Is(err, accountsdb.ErrCheckpointExpired) {
			return nil, ErrSlotNotCheckpointed
		}
		return nil, err
	}
	if fold == nil || len(fold.Bankhashes) == 0 {
		return nil, ErrSlotNotCheckpointed
	}
	kept := &FoldReplay{boundary: boundary, position: make(map[uint64]int, len(fold.Bankhashes))}
	for i, block := range fold.Bankhashes {
		kept.slots = append(kept.slots, block.Slot)
		kept.recorded = append(kept.recorded, block.Bankhash)
		kept.position[block.Slot] = i
	}
	work, stop := context.WithCancel(ctx)
	var warming sync.WaitGroup
	var decoded <-chan SpooledBlock
	defer func() {
		stop()
		if decoded != nil {
			for range decoded {
			}
		}
		warming.Wait()
	}()
	decoded = DecodeSpooledBlocksAhead(work, q.ShredDir, kept.slots, spooledDecodeAhead, q.BlockDir, q.ArchiveDir)
	replay, err := NewCheckpointReplay(ctx, q.DB, view, q.Persisted, q.Workers)
	if err != nil {
		if errors.Is(err, accountsdb.ErrCheckpointExpired) {
			return nil, ErrSlotNotCheckpointed
		}
		return nil, err
	}
	replay.UseHints(hints)
	replay.tail.versions = make(map[solana.PublicKey][]accountVersion, len(fold.Keys))
	warming.Add(1)
	go func() {
		defer warming.Done()
		replay.tail.warm(work, fold.Keys, queryWarmChunk, queryWarmWorkers)
	}()
	kept.banks = append(kept.banks, foldBank{bankShell(replay.parent), replay.parentSysvars, replay.blockHeight})
	for i, slot := range kept.slots {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		next, open := <-decoded
		if !open {
			return nil, ctx.Err()
		}
		if next.Err != nil {
			return nil, next.Err
		}
		slotCtx, err := replay.Next(next.Block)
		if err != nil {
			if errors.Is(err, accountsdb.ErrCheckpointExpired) {
				return nil, ErrSlotNotCheckpointed
			}
			return nil, err
		}
		if !bytes.Equal(slotCtx.FinalBankhash, kept.recorded[i][:]) {
			return nil, fmt.Errorf("slot %d: %w", slot, errBankHashDiffers)
		}
		// Copied now: the next block changes parts of this bank in place.
		kept.banks = append(kept.banks, foldBank{bankShell(replay.parent), replay.parentSysvars, replay.blockHeight})
	}
	kept.base = replay
	kept.Bytes = replay.tail.overlay.RetainedBytes()
	kept.Built = time.Since(start)
	return kept, nil
}

// transaction returns what the transaction did in the block at slot, executed
// on the kept state before that block. With hints it first runs only the
// transaction's cone (cone_replay.go); if that cannot be done or does not
// reproduce what the node recorded, it executes the whole block and compares
// the bank hash.
func (fold *FoldReplay) transaction(ctx context.Context, q *CheckpointQuerier, slot uint64, signature solana.Signature, hints bool) (*TransactionReplay, error) {
	start := time.Now()
	at, ok := fold.position[slot]
	if !ok {
		return nil, ErrNoBlockAtSlot
	}
	packets, err := ReadSpooledSlot(slot, q.ShredDir, q.BlockDir, q.ArchiveDir)
	if err != nil {
		return nil, fmt.Errorf("read spooled slot %d: %w", slot, err)
	}
	// Decoded afresh for every run: a replay changes the block it is given.
	decode := func() (*b.Block, error) {
		block, err := turbine.BlockFromSpooledPackets(slot, packets)
		if err != nil {
			return nil, fmt.Errorf("decode spooled slot %d: %w", slot, err)
		}
		return block, nil
	}
	// Each run gets its own copy of the parent bank and its own view of the
	// kept state.
	replayOn := func() *CheckpointReplay {
		parent := fold.banks[at]
		return &CheckpointReplay{
			db: fold.base.db, tail: fold.base.tail.viewAfter(parent.slotCtx.Slot),
			epochSchedule: fold.base.epochSchedule, workers: q.Workers,
			statuses: NewTransactionStatusCache(), hashes: &persistedTracker{},
			parent: bankShell(parent.slotCtx), parentSysvars: parent.sysvars, blockHeight: parent.blockHeight, epoch: fold.base.epoch,
			useHints: hints,
		}
	}
	result := &TransactionReplay{Slot: slot, Signature: signature, Boundary: fold.boundary, FromKeptFold: true, BlocksReplayed: 1}

	if hints {
		block, err := decode()
		if err != nil {
			return nil, err
		}
		result.Setup = time.Since(start)
		replayStart := time.Now()
		cone := &blockCone{target: signature}
		capture := &blockMetadataCapture{watch: watchSignature(signature)}
		slotCtx, err := replayOn().partial(block, capture, cone)
		if err == nil {
			err = cone.check(slotCtx, block, fold.base.tail.recordedAt(slot))
		}
		if err == nil {
			err = result.take(capture)
			if clock, ok := fold.base.tail.recordedAt(slot)(sealevel.SysvarClockAddr); ok {
				result.BlockTime = clockTimeAt(clock, slot)
			}
			if result.BlockTime == nil {
				result.stamp(slotCtx)
			}
		}
		switch {
		case err == nil:
			result.Replay = time.Since(replayStart)
			result.UsedHints, result.FromCone = true, true
			result.BlockTransactions, result.ConeExecuted, result.ConeSkipped = len(block.Transactions), cone.executed, cone.skipped
			result.ConeUnchecked, result.ConeUncheckedDiffer = cone.unchecked, cone.uncheckedDiffer
			return result, nil
		case errors.Is(err, ErrTransactionNotInBlock), errors.Is(err, ErrCheckpointReplayCrossesEpoch), ctx.Err() != nil:
			return nil, err
		case errors.Is(err, accountsdb.ErrCheckpointExpired):
			return nil, ErrSlotNotCheckpointed
		case errors.Is(err, errNoCone):
		default:
			// Not reproduced: the whole block, checked by its bank hash, answers.
			result.ConeFellBack = true
		}
		if cone.index < 0 && errors.Is(err, errNoCone) && hintsFor(block) != nil {
			return nil, ErrTransactionNotInBlock
		}
		start = time.Now()
	}

	block, err := decode()
	if err != nil {
		return nil, err
	}
	replay := replayOn()
	result.Setup += time.Since(start)
	replayStart := time.Now()
	capture := &blockMetadataCapture{watch: watchSignature(signature)}
	slotCtx, err := replay.next(block, capture, &signature)
	if err != nil {
		if errors.Is(err, accountsdb.ErrCheckpointExpired) {
			return nil, ErrSlotNotCheckpointed
		}
		return nil, err
	}
	if !bytes.Equal(slotCtx.FinalBankhash, fold.recorded[at][:]) {
		return nil, fmt.Errorf("slot %d: %w", slot, errBankHashDiffers)
	}
	if err := result.take(capture); err != nil {
		return nil, fmt.Errorf("slot %d: %w", slot, err)
	}
	result.stamp(slotCtx)
	result.Replay += time.Since(replayStart)
	result.UsedHints = replay.HintedBlocks > 0
	result.BlockTransactions = len(block.Transactions)
	return result, nil
}

// keptFolds is a small most-recently-used set of kept folds. A fold is built
// once even if several queries ask for it at the same time.
type keptFolds struct {
	mu      sync.Mutex
	epoch   uint64
	entries map[uint64]*keptFold
	order   []uint64 // least recently used first
}

type keptFold struct {
	once sync.Once
	fold *FoldReplay
	err  error
}

func (kept *keptFolds) get(epoch, boundary uint64, limit int, build func() (*FoldReplay, error)) (fold *FoldReplay, built bool, err error) {
	kept.mu.Lock()
	if kept.entries != nil && epoch < kept.epoch {
		kept.mu.Unlock()
		return nil, false, ErrSlotNotCheckpointed
	}
	if kept.entries == nil || epoch > kept.epoch {
		kept.entries = make(map[uint64]*keptFold)
		kept.order = nil
		kept.epoch = epoch
	}
	entry := kept.entries[boundary]
	if entry == nil {
		entry = &keptFold{}
		kept.entries[boundary] = entry
		for len(kept.order) >= limit && len(kept.order) > 0 {
			delete(kept.entries, kept.order[0])
			kept.order = kept.order[1:]
		}
	} else {
		for i, other := range kept.order {
			if other == boundary {
				kept.order = append(kept.order[:i], kept.order[i+1:]...)
				break
			}
		}
	}
	kept.order = append(kept.order, boundary)
	kept.mu.Unlock()

	entry.once.Do(func() {
		built = true
		entry.fold, entry.err = build()
		if entry.err != nil {
			// Do not keep a failure: the next query tries again.
			kept.mu.Lock()
			if kept.epoch == epoch && kept.entries[boundary] == entry {
				delete(kept.entries, boundary)
				for i, other := range kept.order {
					if other == boundary {
						kept.order = append(kept.order[:i], kept.order[i+1:]...)
						break
					}
				}
			}
			kept.mu.Unlock()
		}
	})
	return entry.fold, built, entry.err
}

func (kept *keptFolds) evict(epoch, boundary uint64, fold *FoldReplay) {
	kept.mu.Lock()
	defer kept.mu.Unlock()
	if kept.epoch != epoch {
		return
	}
	entry := kept.entries[boundary]
	if entry == nil || entry.fold != fold {
		return
	}
	delete(kept.entries, boundary)
	for i, other := range kept.order {
		if other == boundary {
			kept.order = append(kept.order[:i], kept.order[i+1:]...)
			break
		}
	}
}
