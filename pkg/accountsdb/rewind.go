package accountsdb

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/cockroachdb/pebble/v2"
)

// Rewind support (types + discovery). RewindToBatchBoundary — applying undo
// pointers in reverse to restore the index to an earlier batch boundary —
// lands with the compactor, which shares the pin rule that keeps every
// in-horizon Prev target alive.

// RewindPoint is a batch boundary the store can be rewound to: every fold
// manifest still on disk is one (its undo pointers and their target files are
// retained until GC'd past the rewind horizon).
type RewindPoint struct {
	BatchSeq    uint64
	ThroughSlot uint64
	Bankhash    [32]byte
}

// ListRewindPoints returns the available batch boundaries, ascending. Only
// committed batches qualify (BatchSeq <= the fold meta watermark).
func (db *AccountsDb) ListRewindPoints() ([]RewindPoint, error) {
	db.foldMu.LockAs("list_rewind_points")
	defer db.foldMu.Unlock()

	meta, haveMeta, err := db.readFoldMeta()
	if err != nil {
		return nil, err
	}
	if !haveMeta {
		return nil, nil
	}
	floor, err := db.readCompactionHistoryFloor()
	if err != nil {
		return nil, err
	}
	if floor.BatchSeq > meta.BatchSeq {
		return nil, fmt.Errorf("compaction history boundary exceeds committed head")
	}
	headers, err := ListFoldManifests(db.AcctsDir)
	if err != nil {
		return nil, err
	}
	out := make([]RewindPoint, 0, len(headers))
	for _, h := range headers {
		if h.BatchSeq == 0 || h.BatchSeq > meta.BatchSeq || h.BatchSeq < floor.BatchSeq {
			continue
		}
		pt := RewindPoint{BatchSeq: h.BatchSeq, ThroughSlot: h.ThroughSlot}
		if m, err := ReadSegmentManifest(h.Path); err == nil {
			for _, bh := range m.Bankhashes {
				if bh.Slot == m.ThroughSlot {
					pt.Bankhash = bh.Bankhash
				}
			}
		}
		out = append(out, pt)
	}
	return out, nil
}

// RewindResult reports a completed rewind.
type RewindResult struct {
	NewThrough    uint64
	ResumeCtx     []byte // manifest-carried resume context at the target boundary
	UndoneBatches int
	UndoneKeys    int
}

// manifestPathEither returns the manifest path for a segment, accepting the
// parked ".rewound" form (an interrupted rewind's leftovers) so re-running a
// rewind resumes cleanly.
func (db *AccountsDb) manifestPathEither(throughSlot, fileId uint64) (string, bool) {
	p := segmentManifestPath(db.AcctsDir, throughSlot, fileId)
	if _, err := os.Stat(p); err == nil {
		return p, true
	}
	rp := p + ".rewound"
	// segmentManifestPath ends in ".manifest"; the parked form is ".manifest.rewound".
	if _, err := os.Stat(rp); err == nil {
		return rp, true
	}
	return "", false
}

// finalizeParkedRewindLeftoversLocked moves any parked ".rewound" fold manifests
// (and their segments) ABOVE throughSlot into rewound/ — the Step 3 that an
// interrupted rewind may have skipped after already rolling the meta back to
// this boundary. Hash removal is required; forensic moves are best-effort.
// Caller holds foldMu.
func (db *AccountsDb) finalizeParkedRewindLeftoversLocked(throughSlot uint64) error {
	entries, err := os.ReadDir(db.AcctsDir)
	if err != nil {
		return err
	}
	rewoundDir := filepath.Join(db.AcctsDir, "rewound")
	madeDir := false
	moved := false
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, segManifestRewoundSuffix) {
			continue
		}
		path := filepath.Join(db.AcctsDir, name)
		m, rerr := ReadSegmentManifest(path)
		if rerr != nil {
			return rerr
		}
		if m.Kind != ManifestKindFold || m.ThroughSlot <= throughSlot {
			continue // keep anything at/below the boundary
		}
		// Older writers could roll back the meta without clearing the hashes.
		if err := db.deleteRewoundBankhashes(throughSlot, m); err != nil {
			return err
		}
		if !madeDir {
			if mkerr := os.MkdirAll(rewoundDir, 0o755); mkerr != nil {
				return mkerr
			}
			madeDir = true
		}
		dataName := SegmentDataName(m.ThroughSlot, m.FileId)
		if merr := os.Rename(filepath.Join(db.AcctsDir, dataName), filepath.Join(rewoundDir, dataName)); merr != nil && !os.IsNotExist(merr) {
			mlog.Log.Warnf("accountsdb: rewind finalize: could not move %s aside: %v", dataName, merr)
		}
		if merr := os.Rename(path, filepath.Join(rewoundDir, name)); merr != nil && !os.IsNotExist(merr) {
			return fmt.Errorf("accountsdb: rewind finalize: move parked manifest %s aside: %w", name, merr)
		}
		moved = true
	}
	if moved {
		_ = fsyncDir(db.AcctsDir)
	}
	return nil
}

// Delete only the discarded manifests' hashes. Slot keys are little-endian,
// so a Pebble range delete would also remove unrelated slots.
func (db *AccountsDb) deleteRewoundBankhashes(throughSlot uint64, manifests ...*SegmentManifest) error {
	batch := db.BankHashStore.NewBatch()
	defer batch.Close()
	var key [8]byte
	for _, m := range manifests {
		for _, bh := range m.Bankhashes {
			if bh.Slot <= throughSlot || bh.Slot > m.ThroughSlot {
				return fmt.Errorf("accountsdb: rewind: invalid bankhash slot %d in fold sequence %d", bh.Slot, m.BatchSeq)
			}
			binary.LittleEndian.PutUint64(key[:], bh.Slot)
			if err := batch.Delete(key[:], nil); err != nil {
				return err
			}
		}
	}
	if batch.Empty() {
		return nil
	}
	return batch.Commit(pebble.Sync)
}

// RewindToBatchBoundary restores the index to the state as of the fold batch
// whose ThroughSlot == throughSlot by applying the undo pointers of every
// LATER fold manifest in reverse order. The store must be quiesced (no
// replay, no folds) — callers are node startup (--rewind-to-slot) and the
// halt-path recovery loop.
//
// Crash-safe and idempotent: suffix manifests are parked as ".rewound" first
// (recovery ignores them; a re-run picks them back up), then ONE index batch
// applies all undo pointers + the meta rollback atomically, then the undone
// segment files move to rewound/ for forensics. This low-level method does
// not reconcile an external state file; node callers must use
// RewindToBatchBoundaryAndPersist.
func (db *AccountsDb) RewindToBatchBoundary(throughSlot uint64) (RewindResult, error) {
	db.foldMu.LockAs("rewind")
	defer db.foldMu.Unlock()
	// History recording takes history.mu before reading account files.
	db.history.mu.Lock()
	defer db.history.mu.Unlock()
	db.appendVecReadMu.LockAs("rewind")
	defer db.appendVecReadMu.Unlock()
	// Run before appendVecReadMu.Unlock() (LIFO) so foldManifests.forget()
	// executes before readers can observe post-rewind state.
	defer db.invalidateCompactionInventoryLocked()

	intent, err := db.readRewindIntentLocked()
	if err != nil {
		return RewindResult{}, err
	}
	if intent != nil || db.rewindPending {
		return RewindResult{}, fmt.Errorf("accountsdb: pending rewind requires durable state persistence")
	}

	return db.rewindToBatchBoundaryLocked(throughSlot)
}

func (db *AccountsDb) rewindToBatchBoundaryLocked(throughSlot uint64) (RewindResult, error) {
	res := RewindResult{}
	meta, haveMeta, err := db.readFoldMeta()
	if err != nil {
		return res, err
	}
	if !haveMeta {
		return res, fmt.Errorf("accountsdb: rewind: store has no fold meta (nothing folded)")
	}
	floor, err := db.readCompactionHistoryFloor()
	if err != nil {
		return res, err
	}
	if floor.BatchSeq > meta.BatchSeq {
		return res, fmt.Errorf("compaction history boundary exceeds committed head")
	}
	if meta.ThroughSlot == throughSlot {
		finish := db.beginAccountChange()
		success := false
		defer func() { finish(nil, db.durableThrough.Load(), success, true) }() // Derived indexes must rebuild, including on partial failures.

		// This also repairs the in-memory publication state after a prior
		// WAL-less commit succeeded but its explicit Flush reported an error.
		db.readCacheEpochMu.LockAs("rewind")
		db.readCacheEpoch++
		db.rewindEpoch.Add(1)
		db.publishedThrough = meta.ThroughSlot
		db.resetReadCachesLocked()
		db.readCacheEpochMu.Unlock()
		if db.IndexWALDisabled {
			if err := db.Index.Flush(); err != nil {
				return res, err
			}
		}
		db.lastBatchSeq = meta.BatchSeq
		db.publishRewindLocked(meta.ThroughSlot)
		res.NewThrough = throughSlot
		if path, ok := db.manifestPathEither(throughSlot, meta.FileId); ok {
			if m, rerr := ReadSegmentManifest(path); rerr == nil {
				res.ResumeCtx = m.ResumeCtx
			}
		}
		// A prior rewind may have rolled the meta back to this boundary but
		// crashed before moving the undone files aside — finalize any leftover
		// parked manifests now so recovery stops reporting a rewind in progress.
		if err := db.finalizeParkedRewindLeftoversLocked(throughSlot); err != nil {
			return res, err
		}
		success = true
		return res, nil // already at the target boundary
	}

	// Collect every fold manifest (including parked ones) by seq.
	type seqManifest struct {
		manifest *SegmentManifest
		path     string
	}
	bySeq := make(map[uint64]*seqManifest)
	entries, err := os.ReadDir(db.AcctsDir)
	if err != nil {
		return res, err
	}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() {
			continue
		}
		if !strings.HasSuffix(name, segManifestSuffix) && !strings.HasSuffix(name, segManifestRewoundSuffix) {
			continue
		}
		if strings.HasSuffix(name, segManifestTmpSuffix) {
			continue
		}
		m, rerr := ReadSegmentManifest(filepath.Join(db.AcctsDir, name))
		if rerr != nil || m.Kind != ManifestKindFold {
			continue
		}
		if existing := bySeq[m.BatchSeq]; existing != nil {
			return res, fmt.Errorf("accountsdb: rewind: duplicate fold sequence %d (%s and %s)", m.BatchSeq, filepath.Base(existing.path), name)
		}
		bySeq[m.BatchSeq] = &seqManifest{manifest: m, path: filepath.Join(db.AcctsDir, name)}
	}

	target, ok := func() (*seqManifest, bool) {
		for _, sm := range bySeq {
			if sm.manifest.ThroughSlot == throughSlot {
				return sm, true
			}
		}
		return nil, false
	}()
	if !ok {
		return res, fmt.Errorf("accountsdb: rewind: no fold boundary at slot %d within the retained horizon (see ListRewindPoints)", throughSlot)
	}
	seqT := target.manifest.BatchSeq
	if seqT < floor.BatchSeq {
		return res, fmt.Errorf("rewind target %d is below expired-history boundary %d", seqT, floor.BatchSeq)
	}
	if seqT >= meta.BatchSeq {
		return res, fmt.Errorf("accountsdb: rewind: boundary seq %d is not below the committed head seq %d", seqT, meta.BatchSeq)
	}
	// Every batch in (seqT, head] must be present to unwind completely.
	for seq := seqT + 1; seq <= meta.BatchSeq; seq++ {
		if bySeq[seq] == nil {
			return res, fmt.Errorf("accountsdb: rewind: fold manifest seq %d missing — cannot unwind past it (horizon GC'd?)", seq)
		}
	}

	finish := db.beginAccountChange()
	success := false
	defer func() { finish(nil, db.durableThrough.Load(), success, true) }() // Derived indexes must rebuild, including on partial failures.

	// Step 1: park suffix manifests (ascending) so recovery treats the
	// batches as undone even if we crash mid-rewind.
	for seq := seqT + 1; seq <= meta.BatchSeq; seq++ {
		sm := bySeq[seq]
		if strings.HasSuffix(sm.path, segManifestRewoundSuffix) {
			continue // already parked by an interrupted rewind
		}
		parked := sm.path + ".rewound"
		if err := os.Rename(sm.path, parked); err != nil {
			return res, fmt.Errorf("accountsdb: rewind: park manifest seq %d: %w", seq, err)
		}
		sm.path = parked
		fire(db.rewindHooks.afterPark)
	}
	if err := fsyncDir(db.AcctsDir); err != nil {
		return res, err
	}

	// Step 2: ONE index batch applying undo pointers newest-batch-first (a
	// key overwritten in several undone batches ends at its pre-suffix
	// entry) + the meta rollback. Atomic under Pebble.
	batch := db.Index.NewBatch()
	defer batch.Close()
	var idxBuf [24]byte
	var restored []*ManifestRecord
	var discarded []*SegmentManifest
	for seq := meta.BatchSeq; seq > seqT; seq-- {
		m := bySeq[seq].manifest
		discarded = append(discarded, m)
		restored = restored[:0]
		for i := range m.Records {
			r := &m.Records[i]
			if r.PrevValid {
				r.Prev.Marshal(&idxBuf)
				if err := batch.Set(r.Pubkey[:], idxBuf[:], nil); err != nil {
					return res, err
				}
				// Later undo targets are themselves in the discarded suffix.
				if r.Prev.Slot <= throughSlot {
					restored = append(restored, r)
				}
			} else {
				if err := batch.Delete(r.Pubkey[:], nil); err != nil {
					return res, err
				}
			}
			res.UndoneKeys++
		}
		if err := db.restoreRewindVoteCandidates(batch, restored); err != nil {
			return res, fmt.Errorf("accountsdb: rewind: restore vote candidates for batch %d: %w", seq, err)
		}
		res.UndoneBatches++
	}
	if err := batch.Set(metaKeyLastBatch, encodeFoldMeta(foldMeta{
		BatchSeq:    seqT,
		ThroughSlot: target.manifest.ThroughSlot,
		FileId:      target.manifest.FileId,
	}), nil); err != nil {
		return res, err
	}
	// A replacement fork may skip an abandoned slot and never overwrite it.
	// Sync before lowering the meta; until then the parked suffix can retry.
	if err := db.deleteRewoundBankhashes(throughSlot, discarded...); err != nil {
		return res, fmt.Errorf("accountsdb: rewind: remove abandoned bankhashes: %w", err)
	}
	db.readCacheEpochMu.LockAs("rewind")
	writeOpts := pebble.Sync
	if db.IndexWALDisabled {
		writeOpts = pebble.NoSync // the explicit Flush below provides durability
	}
	commitErr := batch.Commit(writeOpts)
	if commitErr == nil {
		db.readCacheEpoch++
		db.rewindEpoch.Add(1)
		db.publishedThrough = target.manifest.ThroughSlot
		db.resetReadCachesLocked()
	}
	db.readCacheEpochMu.Unlock()
	if commitErr != nil {
		return res, commitErr
	}
	fire(db.rewindHooks.beforeIndexFlush)
	if db.IndexWALDisabled {
		if err := db.Index.Flush(); err != nil {
			return res, err
		}
	}

	fire(db.rewindHooks.afterIndex)

	// Step 3: move the undone segments + parked manifests aside (forensics).
	rewoundDir := filepath.Join(db.AcctsDir, "rewound")
	if err := os.MkdirAll(rewoundDir, 0o755); err != nil {
		return res, err
	}
	for seq := seqT + 1; seq <= meta.BatchSeq; seq++ {
		sm := bySeq[seq]
		dataName := SegmentDataName(sm.manifest.ThroughSlot, sm.manifest.FileId)
		if err := os.Rename(filepath.Join(db.AcctsDir, dataName), filepath.Join(rewoundDir, dataName)); err != nil && !os.IsNotExist(err) {
			mlog.Log.Warnf("accountsdb: rewind: could not move %s aside: %v", dataName, err)
		}
		if err := os.Rename(sm.path, filepath.Join(rewoundDir, filepath.Base(sm.path))); err != nil && !os.IsNotExist(err) {
			return res, fmt.Errorf("accountsdb: rewind: move parked manifest %s aside: %w", filepath.Base(sm.path), err)
		}
	}
	_ = fsyncDir(db.AcctsDir)

	db.lastBatchSeq = seqT
	db.publishRewindLocked(target.manifest.ThroughSlot)

	res.NewThrough = target.manifest.ThroughSlot
	res.ResumeCtx = target.manifest.ResumeCtx
	mlog.Log.Warnf("accountsdb: REWOUND %d fold batch(es) (%d keys) — durable state restored to slot %d", res.UndoneBatches, res.UndoneKeys, res.NewThrough)
	success = true
	return res, nil
}

// Legacy stores may lack the candidate for a restored vote account. Check
// only the restored headers, grouped by file, in the same batch as the undo.
func (db *AccountsDb) restoreRewindVoteCandidates(batch *pebble.Batch, records []*ManifestRecord) error {
	slices.SortFunc(records, func(a, b *ManifestRecord) int {
		return cmp.Or(cmp.Compare(a.Prev.FileId, b.Prev.FileId), cmp.Compare(a.Prev.Offset, b.Prev.Offset))
	})
	for len(records) > 0 {
		first := records[0].Prev
		f, err := os.Open(db.appendVecPath(first.Slot, first.FileId))
		if err != nil {
			return err
		}
		info, err := f.Stat()
		if err != nil {
			f.Close()
			return err
		}
		for len(records) > 0 && records[0].Prev.FileId == first.FileId && records[0].Prev.Slot == first.Slot {
			r := records[0]
			vote, err := readVoteFlag(f, uint64(info.Size()), r.Prev.Offset, r.Pubkey)
			if err == nil && vote {
				err = batch.Set(voteIndexKey(r.Pubkey), nil, nil)
			}
			if err != nil {
				f.Close()
				return err
			}
			records = records[1:]
		}
		f.Close()
	}
	return nil
}
