package blockhistory

import (
	"context"
	"fmt"
)

// MaxBlocksRange is the maximum difference between inclusive range endpoints.
const MaxBlocksRange = 500_000

// blocksChunkSlots is how many slots Blocks reads under one hold of the read
// lock.
const blocksChunkSlots = 4096

// Blocks returns produced slots only when every slot has retained, rooted
// coverage. On ErrNotAvailable, unavailable is the first unknown slot, or start
// when the expected root changed. It does not certify transaction payloads.
func (s *Store) Blocks(ctx context.Context, start, end, rooted uint64) (slots []uint64, unavailable uint64, err error) {
	return s.BlocksLimit(ctx, start, end, rooted, 0)
}

// BlocksLimit requires coverage through the last requested block, or through
// end when there are fewer than limit blocks. Zero requests the entire range.
func (s *Store) BlocksLimit(ctx context.Context, start, end, rooted, limit uint64) (slots []uint64, unavailable uint64, err error) {
	if err := ctx.Err(); err != nil {
		return nil, start, err
	}
	if end < start {
		return []uint64{}, 0, nil
	}
	if end-start > MaxBlocksRange {
		return nil, start, fmt.Errorf("slot range exceeds %d", MaxBlocksRange)
	}
	// The read lock is taken per chunk so that a long range does not hold
	// RecordBlock, which runs in the replay loop, behind it. Records at or below
	// a root change only when the root changes (setRooted stores the new root
	// before it takes mu), so checking the root under each chunk's lock keeps
	// the answer to one root.
	slots = make([]uint64, 0)
	for from := start; ; from += blocksChunkSlots {
		var r chunkResult
		slots, r = s.blocksChunk(ctx, slots, from, end, rooted, limit)
		switch {
		case r.err != nil:
			return nil, r.at, r.err
		case r.rootChanged:
			return nil, start, ErrNotAvailable
		case r.missing:
			return nil, r.at, ErrNotAvailable
		}
		if r.done {
			break
		}
	}
	// setRooted publishes its atomic root before acquiring mu. The read lock
	// protects the maps, but cannot alone freeze the selected root.
	if s.rooted.Load() != rooted {
		return nil, start, ErrNotAvailable
	}
	return slots, 0, nil
}

type chunkResult struct {
	done        bool   // end or the block limit was reached
	missing     bool   // at has no rooted coverage
	rootChanged bool   // the store's root is no longer the expected one
	err         error  // ctx ended at slot 'at'
	at          uint64 // the slot missing or err refers to
}

// blocksChunk appends the produced slots of [from, min(end, from+chunk-1)]
// under one read lock.
func (s *Store) blocksChunk(ctx context.Context, slots []uint64, from, end, rooted, limit uint64) ([]uint64, chunkResult) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.rooted.Load() != rooted || end > rooted {
		return slots, chunkResult{rootChanged: true}
	}
	for n := uint64(0); n < blocksChunkSlots; n++ {
		slot := from + n
		if err := ctx.Err(); err != nil {
			return slots, chunkResult{err: err, at: slot}
		}
		record, ok := s.persisted[slot]
		if !ok || s.sourceBatch[slot] > rooted {
			return slots, chunkResult{missing: true, at: slot}
		}
		if !record.Skipped {
			slots = append(slots, slot)
			if uint64(len(slots)) == limit {
				return slots, chunkResult{done: true}
			}
		}
		if slot == end {
			return slots, chunkResult{done: true}
		}
	}
	return slots, chunkResult{}
}
