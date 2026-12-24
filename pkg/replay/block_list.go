package replay

import (
	"context"
	"errors"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
)

func (q *CheckpointQuerier) accountHistory() *history.Store {
	if q == nil || q.DB == nil {
		return nil
	}
	return q.DB.History()
}

// FoldedBlocks lists the slots from through to that have a folded block,
// ascending. It returns ErrSlotNotCheckpointed when the records cannot tell
// for the whole range: a slot is left out only when it was skipped.
func (q *CheckpointQuerier) FoldedBlocks(ctx context.Context, from, to uint64) ([]uint64, error) {
	return q.FoldedBlocksLimit(ctx, from, to, 0)
}

// FoldedBlocksLimit permits a complete page before the end of retained coverage.
func (q *CheckpointQuerier) FoldedBlocksLimit(ctx context.Context, from, to, limit uint64) ([]uint64, error) {
	store := q.accountHistory()
	if store == nil {
		return nil, ErrSlotNotCheckpointed
	}
	slots, complete, err := store.BlockSlotsLimit(ctx, from, to, limit)
	if err != nil {
		return nil, err
	}
	if !complete {
		return nil, ErrSlotNotCheckpointed
	}
	return slots, nil
}

// FoldedThrough returns the last slot account history covers.
func (q *CheckpointQuerier) FoldedThrough() (uint64, bool) {
	store := q.accountHistory()
	if store == nil {
		return 0, false
	}
	return store.Through()
}

// firstHeld is FirstHeldBlock's last answer. Finding it lists directories of
// thousands of files, and the block it names moves by a slot at a time.
type firstHeld struct {
	mu          sync.Mutex
	at          time.Time
	slot        uint64
	ok          bool
	version     uint64
	gen         uint64
	rewindEpoch uint64
	store       *history.Store
}

const firstHeldFor = 5 * time.Second

// FirstHeldBlock returns the first folded block whose transactions this node
// still holds, and false when there is none. The answer can be a few seconds
// old.
func (q *CheckpointQuerier) FirstHeldBlock(ctx context.Context) (uint64, bool, error) {
	store := q.accountHistory()
	if store == nil {
		return 0, false, nil
	}
	q.firstHeld.mu.Lock()
	defer q.firstHeld.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	version, stable := q.DB.CommittedAccountVersion()
	gen := store.Generation()
	rewindEpoch := q.DB.RewindEpoch()
	if stable && q.firstHeld.store == store && q.firstHeld.version == version && q.firstHeld.gen == gen && q.firstHeld.rewindEpoch == rewindEpoch && time.Since(q.firstHeld.at) < firstHeldFor {
		return q.firstHeld.slot, q.firstHeld.ok, nil
	}
	var (
		slot uint64
		ok   bool
		err  error
	)
	for attempt := 0; attempt < 3; attempt++ {
		version, stable = q.DB.CommittedAccountVersion()
		gen = store.Generation()
		rewindEpoch = q.DB.RewindEpoch()
		slot, ok, err = q.findFirstHeldBlock(ctx, store)
		afterVer, afterStable := q.DB.CommittedAccountVersion()
		afterGen := store.Generation()
		afterRewind := q.DB.RewindEpoch()
		changed := afterGen != gen || afterRewind != rewindEpoch || (stable && (!afterStable || afterVer != version))
		if errors.Is(err, history.ErrViewChanged) || (changed && (err == nil || errors.Is(err, errHistoryCannotAnswer))) {
			continue
		}
		if err == nil && stable && afterStable && afterVer == version && afterGen == gen && afterRewind == rewindEpoch {
			q.firstHeld.store, q.firstHeld.version, q.firstHeld.gen, q.firstHeld.rewindEpoch = store, version, gen, rewindEpoch
			q.firstHeld.at, q.firstHeld.slot, q.firstHeld.ok = time.Now(), slot, ok
		}
		return slot, ok, err
	}
	if errors.Is(err, history.ErrViewChanged) || errors.Is(err, errHistoryCannotAnswer) || err == nil {
		return 0, false, ErrSlotNotCheckpointed
	}
	return 0, false, err
}

func (q *CheckpointQuerier) findFirstHeldBlock(ctx context.Context, store *history.Store) (uint64, bool, error) {
	var held []uint64
	for _, dir := range []string{q.ShredDir, q.BlockDir, q.ArchiveDir} {
		if dir == "" {
			continue
		}
		entries, err := os.ReadDir(dir)
		if err != nil && !os.IsNotExist(err) {
			return 0, false, err
		}
		for _, entry := range entries {
			slot, ok := turbine.SpoolSlotFromName(entry.Name())
			if !ok {
				slot, ok = turbine.CompactSlotFromName(entry.Name())
			}
			if ok {
				held = append(held, slot)
			}
		}
	}
	slices.Sort(held)
	held = slices.Compact(held)
	for _, slot := range held {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		// A spooled slot can be another fork's, not folded yet, or one whose
		// parent account history does not have: then it is not replayable.
		gen := store.Generation()
		bank, err := store.BankAt(slot)
		if err != nil && !errors.Is(err, history.ErrNoBank) {
			return 0, false, err
		}
		if bank.Parent == 0 || bank.Parent >= slot {
			continue
		}
		parent, err := store.BankAt(bank.Parent)
		if errors.Is(err, history.ErrNoBank) {
			continue
		}
		if err != nil {
			return 0, false, err
		}
		if err := followsByHeight(parent, bank); err != nil {
			if store.Generation() != gen {
				return 0, false, history.ErrViewChanged
			}
			continue
		}
		packets, err := ReadSpooledSlot(slot, q.ShredDir, q.BlockDir, q.ArchiveDir)
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, turbine.ErrCorruptSpool) {
			continue
		}
		if err != nil {
			return 0, false, err
		}
		block, err := turbine.BlockFromSpooledPackets(slot, packets)
		if err != nil {
			// Skip incomplete or unassembled shred spools (e.g., partial
			// reception for a slot folded via RPC fallback).
			continue
		}
		if block.Blockhash == bank.Blockhash && block.SourceParentSlot == bank.Parent {
			return slot, true, nil
		}
	}
	return 0, false, nil
}
