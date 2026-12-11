package accountsdb

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/stretchr/testify/require"
)

func TestSnapshotBoundaryPinsProtectFromCompaction(t *testing.T) {
	db, dir := newFoldTestDb(t)
	defer func() { _ = dir }()
	defer db.CloseDb()

	a1 := foldAcct(1, 100, make([]byte, 512))
	a2 := foldAcct(2, 200, make([]byte, 512))

	r1, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{a1, a2}},
	}, 10, map[uint64][32]byte{10: {1}}, []byte(`{"slot":10}`))
	require.NoError(t, err)

	// Overwrite both accounts in fold 2 so fold 1's file is 100% dead.
	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 20, Delta: []*accounts.Account{
			foldAcct(1, 150, make([]byte, 512)),
			foldAcct(2, 250, make([]byte, 512)),
		}},
	}, 20, map[uint64][32]byte{20: {2}}, []byte(`{"slot":20}`))
	require.NoError(t, err)

	// Extra batch so fold 1 falls outside RewindHorizonBatches=1.
	r3, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 30, Delta: []*accounts.Account{foldAcct(3, 300, make([]byte, 64))}},
	}, 30, map[uint64][32]byte{30: {3}}, []byte(`{"slot":30}`))
	require.NoError(t, err)

	boundary, err := db.PinFullSnapshotFiles(20)
	require.NoError(t, err)
	require.Equal(t, 1, db.SnapshotPinCount(r1.FileId))
	for _, f := range boundary.Files {
		require.LessOrEqual(t, f.Slot, uint64(20), "boundary must exclude later fold slot 30")
		require.NotEqual(t, r3.FileId, f.FileId)
	}

	// Compaction must NOT delete fold 1 while pinned even though it is 100% dead and outside horizon=1.
	_, err = db.CompactOnce(CompactionConfig{RewindHorizonBatches: 1, MinDeadFraction: 0.1})
	require.NoError(t, err)
	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 40, Delta: []*accounts.Account{foldAcct(4, 400, make([]byte, 64))}},
	}, 40, map[uint64][32]byte{40: {4}}, []byte(`{"slot":40}`))
	require.NoError(t, err)
	require.FileExists(t, boundary.Files[0].Path)

	// Release pins: next compaction should reclaim the dead pinned file.
	boundary.Release()
	boundary.Release() // idempotent
	require.Equal(t, 0, db.SnapshotPinCount(r1.FileId))

	stats, err := db.CompactOnce(CompactionConfig{RewindHorizonBatches: 1, MinDeadFraction: 0.1})
	require.NoError(t, err)
	require.GreaterOrEqual(t, stats.FilesDeleted+stats.FilesCompacted, 1)
}

func TestSnapshotIncrementalPinFoldSegments(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()

	_, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 100, Delta: []*accounts.Account{foldAcct(1, 10, []byte("a"))}},
	}, 100, map[uint64][32]byte{100: {1}}, []byte(`{"slot":100}`))
	require.NoError(t, err)

	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 110, Delta: []*accounts.Account{foldAcct(2, 20, []byte("b"))}},
	}, 110, map[uint64][32]byte{110: {2}}, []byte(`{"slot":110}`))
	require.NoError(t, err)

	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 120, Delta: []*accounts.Account{foldAcct(3, 30, []byte("c"))}},
	}, 120, map[uint64][32]byte{120: {3}}, []byte(`{"slot":120}`))
	require.NoError(t, err)

	// Base at 100 with skipped slots before 110 must succeed (BatchSeq=1 ends at 100).
	inc, err := db.PinFoldSegmentsSince(100, 120)
	require.NoError(t, err)
	require.Len(t, inc.Files, 2)
	require.Equal(t, uint64(110), inc.Files[0].Slot)
	require.Equal(t, uint64(120), inc.Files[1].Slot)
	require.Equal(t, 1, db.SnapshotPinCount(inc.Files[0].FileId))
	inc.Release()

	// Base at 98 collects BatchSeq=1..3 (contiguous from BatchSeq=1).
	incFromBefore, err := db.PinFoldSegmentsSince(98, 120)
	require.NoError(t, err)
	require.Len(t, incFromBefore.Files, 3)
	incFromBefore.Release()

	// Base past BatchSeq=1 (105) is fine if BatchSeq=1 ended at 100 <= 105, but if fold 1 manifest is gone it must fail.
	require.NoError(t, removeFoldManifestForTest(db, 100))
	_, err = db.PinFoldSegmentsSince(105, 120)
	require.Error(t, err)
}

func TestBeginFullSnapshotPinDeferredResolveAndCompactBarrier(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()

	a1 := foldAcct(1, 100, make([]byte, 512))
	_, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{a1}},
	}, 10, map[uint64][32]byte{10: {1}}, []byte(`{"slot":10}`))
	require.NoError(t, err)

	b, err := db.BeginFullSnapshotPin(10)
	require.NoError(t, err)
	require.Nil(t, b.Files, "BeginFullSnapshotPin must not scan files synchronously under foldMu")

	// Overwrite in slot 20 makes slot 10 dead, but deferred barrier must protect slot 10.
	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 20, Delta: []*accounts.Account{foldAcct(1, 200, make([]byte, 512))}},
	}, 20, map[uint64][32]byte{20: {2}}, []byte(`{"slot":20}`))
	require.NoError(t, err)
	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 30, Delta: []*accounts.Account{foldAcct(3, 300, make([]byte, 512))}},
	}, 30, map[uint64][32]byte{30: {3}}, []byte(`{"slot":30}`))
	require.NoError(t, err)

	stats, err := db.CompactOnce(CompactionConfig{RewindHorizonBatches: 1})
	require.NoError(t, err)
	require.Zero(t, stats.FilesDeleted, "slot <= fullPinSlot must stay protected before Resolve")

	require.NoError(t, b.Resolve(context.Background()))
	require.Len(t, b.Files, 1)
	require.Equal(t, uint64(10), b.Files[0].Slot)

	b.Release()
	statsAfter, err := db.CompactOnce(CompactionConfig{RewindHorizonBatches: 1})
	require.NoError(t, err)
	require.Equal(t, 1, statsAfter.FilesDeleted, "slot 10 should reclaim after full pin release")
}

func TestSnapshotIncrBaseProtectsFoldFromCompaction(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()

	a1 := foldAcct(1, 100, make([]byte, 512))
	_, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 100, Delta: []*accounts.Account{a1}},
	}, 100, map[uint64][32]byte{100: {1}}, []byte(`{"slot":100}`))
	require.NoError(t, err)

	db.AddSnapshotIncrBase(100)

	// Add a fold at slot 110 (> baseSlot 100), overwrite account 1 so fold 110 is dead, then push past horizon.
	r110, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 110, Delta: []*accounts.Account{foldAcct(1, 110, make([]byte, 512))}},
	}, 110, map[uint64][32]byte{110: {2}}, []byte(`{"slot":110}`))
	require.NoError(t, err)
	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 120, Delta: []*accounts.Account{foldAcct(1, 120, make([]byte, 512))}},
	}, 120, map[uint64][32]byte{120: {3}}, []byte(`{"slot":120}`))
	require.NoError(t, err)
	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 130, Delta: []*accounts.Account{foldAcct(2, 130, make([]byte, 64))}},
	}, 130, map[uint64][32]byte{130: {4}}, []byte(`{"slot":130}`))
	require.NoError(t, err)

	// While base 100 is registered, fold 110 must stay intact for PinFoldSegmentsSince(100, 120).
	stats, err := db.CompactOnce(CompactionConfig{RewindHorizonBatches: 1, MinDeadFraction: 0.1})
	require.NoError(t, err)
	require.Zero(t, stats.FilesCompacted, "fold > incrBaseSlot must not be compacted while base is active")
	_ = r110

	inc, err := db.PinFoldSegmentsSince(100, 120)
	require.NoError(t, err)
	require.Len(t, inc.Files, 2)
	inc.Release()

	// After base 100 is released, compaction reclaims dead fold 110.
	db.ReleaseSnapshotIncrBase(100)
	statsAfter, err := db.CompactOnce(CompactionConfig{RewindHorizonBatches: 1, MinDeadFraction: 0.1})
	require.NoError(t, err)
	require.GreaterOrEqual(t, statsAfter.FilesDeleted+statsAfter.FilesCompacted, 1)
}

func removeFoldManifestForTest(db *AccountsDb, throughSlot uint64) error {
	headers, err := ListFoldManifests(db.AcctsDir)
	if err != nil {
		return err
	}
	for _, h := range headers {
		if h.ThroughSlot == throughSlot {
			db.foldMu.LockAs("test")
			db.invalidateCompactionInventoryLocked()
			db.foldMu.Unlock()
			return os.Remove(h.Path)
		}
	}
	return nil
}

func TestCompactOnceAbortsWhenSnapshotPinArrivesDuringUnlockedScan(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	source, retained := seedConcurrentCompactionCandidate(t, db)
	sourcePath := db.appendVecPath(source.ThroughSlot, source.FileId)

	var boundary *SnapshotBoundary
	cfg := CompactionConfig{RewindHorizonBatches: 1, MaxFilesPerCycle: 1}
	stats := compactDuringCandidateMutation(t, db, cfg, func() error {
		var err error
		boundary, err = db.BeginFullSnapshotPin(source.ThroughSlot)
		return err
	})
	defer boundary.Release()

	require.Equal(t, 1, stats.CandidatesScanned)
	require.Equal(t, 1, stats.StalePlans)
	require.Zero(t, stats.FilesCompacted)
	require.Zero(t, stats.FilesSparsified)
	require.Zero(t, stats.FilesDeleted)
	require.FileExists(t, sourcePath)
	require.Equal(t, retained.Data, mustColdRead(t, db, 140, retained.Key).Data)
}

func TestResolveFailsOnCorruptPinnedManifest(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()

	r10, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{foldAcct(1, 100, make([]byte, 256))}},
	}, 10, map[uint64][32]byte{10: {1}}, []byte(`{"slot":10}`))
	require.NoError(t, err)

	r20, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 20, Delta: []*accounts.Account{foldAcct(2, 200, make([]byte, 256))}},
	}, 20, map[uint64][32]byte{20: {2}}, []byte(`{"slot":20}`))
	require.NoError(t, err)

	// Corrupt a later (> ThroughSlot) manifest first: Resolve(10) skips slot 20 manifests
	// so concurrent compaction above ThroughSlot cannot fail the pinned export.
	m20Path := segmentManifestPath(db.AcctsDir, 20, r20.FileId)
	require.NoError(t, os.WriteFile(m20Path, []byte("bad"), 0o644))

	bOK, err := db.PinFullSnapshotFiles(10)
	require.NoError(t, err)
	require.Len(t, bOK.Files, 1)
	bOK.Release()

	// Corrupt a pinned (<= ThroughSlot) manifest: Resolve must fail loudly rather than
	// dropping live account data as an undecided orphan.
	m10Path := segmentManifestPath(db.AcctsDir, 10, r10.FileId)
	require.NoError(t, os.WriteFile(m10Path, []byte("bad"), 0o644))

	_, err = db.PinFullSnapshotFiles(10)
	require.Error(t, err)
	require.Contains(t, err.Error(), "read manifests for full snapshot")
}

func TestResolveMarksSparseManifestAndConcurrentReleaseRace(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()

	r10, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{foldAcct(1, 100, make([]byte, 256))}},
	}, 10, map[uint64][32]byte{10: {1}}, []byte(`{"slot":10}`))
	require.NoError(t, err)

	mPath := segmentManifestPath(db.AcctsDir, 10, r10.FileId)
	m, err := ReadSegmentManifest(mPath)
	require.NoError(t, err)
	m.Kind, m.BatchSeq, m.DataCRC = ManifestKindSparse, 0, 0
	m.Bankhashes, m.ResumeCtx = nil, nil
	require.NoError(t, WriteSegmentManifest(db.AcctsDir, m))

	b, err := db.PinFullSnapshotFiles(10)
	require.NoError(t, err)
	require.Len(t, b.Files, 1)
	require.True(t, b.Files[0].IsSparse)
	require.Equal(t, filepath.Clean(mPath), filepath.Clean(b.Files[0].ManifestPath))
	b.Release()
	require.Zero(t, db.SnapshotPinCount(r10.FileId))

	// Exercise concurrent Resolve + Release under -race; pins must end completely released.
	for i := 0; i < 16; i++ {
		boundary, berr := db.BeginFullSnapshotPin(10)
		require.NoError(t, berr)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = boundary.Resolve(context.Background())
		}()
		go func() {
			defer wg.Done()
			boundary.Release()
		}()
		wg.Wait()
		boundary.Release()
	}
	require.Zero(t, db.SnapshotPinCount(r10.FileId))
	db.foldMu.LockAs("test_check_pins")
	fullPins := len(db.snapshotPinnedFullSlots)
	db.foldMu.Unlock()
	require.Zero(t, fullPins)
}
