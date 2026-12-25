package accountsdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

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
	require.Equal(t, 1, db.FullSnapshotPinCount(20))
	_ = r1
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
	require.Equal(t, 0, db.FullSnapshotPinCount(20))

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
	db.snapshotPinMu.Lock()
	fullPins := len(db.snapshotPinnedFullSlots)
	db.snapshotPinMu.Unlock()
	require.Zero(t, fullPins)
}

func TestSnapshotExportPinAndManifestValidation(t *testing.T) {
	// !haveFold in BeginFullSnapshotPin must be rejected.
	emptyDb, _ := newFoldTestDb(t)
	_, err := emptyDb.BeginFullSnapshotPin(10)
	require.Error(t, err)
	emptyDb.CloseDb()

	// Missing or truncated active data file must fail Resolve().
	db, _ := newFoldTestDb(t)
	r10, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{foldAcct(1, 100, make([]byte, 256))}},
	}, 10, map[uint64][32]byte{10: {1}}, []byte(`{"slot":10}`))
	require.NoError(t, err)

	avPath := db.appendVecPath(10, r10.FileId)
	require.NoError(t, os.Truncate(avPath, 16))
	_, err = db.PinFullSnapshotFiles(10)
	require.Error(t, err, "truncated active fold data file must fail Resolve")
	require.Zero(t, db.SnapshotPinCount(r10.FileId))

	require.NoError(t, os.Remove(avPath))
	_, err = db.PinFullSnapshotFiles(10)
	require.Error(t, err, "missing active fold data file must fail Resolve")
	require.Zero(t, db.SnapshotPinCount(r10.FileId))
	db.CloseDb()

	// Absent bootstrap_high_file_id must not wrap StartFileID in PinFoldSegmentsSince.
	noBootDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(noBootDir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(noBootDir, "largest_file_id"), make([]byte, 8), 0o644))
	noBootDb, err := OpenDb(noBootDir)
	require.NoError(t, err)
	noBootDb.InitCaches()
	_, err = noBootDb.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{foldAcct(1, 10, []byte("a"))}},
	}, 10, map[uint64][32]byte{10: {1}}, []byte(`{}`))
	require.NoError(t, err)
	_, err = noBootDb.CommitBatch([]accounts.SlotDelta{
		{Slot: 20, Delta: []*accounts.Account{foldAcct(2, 20, []byte("b"))}},
	}, 20, map[uint64][32]byte{20: {2}}, []byte(`{}`))
	require.NoError(t, err)
	incB, err := noBootDb.PinFoldSegmentsSince(10, 20)
	require.NoError(t, err)
	require.Len(t, incB.Files, 1)
	require.Equal(t, uint64(20), incB.Files[0].Slot)
	incB.Release()
	noBootDb.CloseDb()

	// Multi-dir (AcctsDirs[1]) bootstrap + active fold data resolves cleanly across all shards.
	multiDb, _ := newMultiDirTestDb(t, 2, 1)
	defer multiDb.CloseDb()
	writeBootstrapAppendVec(t, multiDb, 5, 1, []*accounts.Account{foldAcct(99, 55, []byte("dir1"))}, 0)
	_, err = multiDb.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{foldAcct(1, 10, []byte("d0"))}},
	}, 10, map[uint64][32]byte{10: {1}}, []byte(`{}`))
	require.NoError(t, err)
	mb, err := multiDb.PinFullSnapshotFiles(10)
	require.NoError(t, err)
	require.Len(t, mb.Files, 2)
	seenDirs := make(map[string]bool)
	for _, f := range mb.Files {
		seenDirs[filepath.Dir(f.Path)] = true
	}
	require.True(t, seenDirs[multiDb.AcctsDirs[0]] && seenDirs[multiDb.AcctsDirs[1]], "expected resolved files in both AcctsDirs shards, got %v", seenDirs)
	mb.Release()

	// AppendVecAccount.Unmarshal rejects a short stream claiming huge DataLen before 128 MiB alloc.
	var hdr [hdrLen]byte
	binary.LittleEndian.PutUint64(hdr[8:16], 100<<20) // DataLen = 100 MiB
	short := append(hdr[:], make([]byte, 32)...)
	var ava AppendVecAccount
	err = ava.Unmarshal(bytes.NewReader(short))
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestWarmSnapshotInventoryAndPrewarmedResolve(t *testing.T) {
	db, _ := newMultiDirTestDb(t, 2, 2)
	defer db.CloseDb()

	writeBootstrapAppendVec(t, db, 5, 1, []*accounts.Account{foldAcct(1, 10, []byte("b1"))}, 0)
	writeBootstrapAppendVec(t, db, 6, 2, []*accounts.Account{foldAcct(2, 20, []byte("b2"))}, 0)

	// Pre-warm before any folds
	require.NoError(t, db.WarmSnapshotInventory(context.Background()))
	db.foldMu.Lock()
	require.Len(t, db.snapshotBootstrapFiles, 2)
	db.foldMu.Unlock()

	// Commit a fold after pre-warming
	_, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{foldAcct(3, 30, []byte("f10"))}},
	}, 10, map[uint64][32]byte{10: {10}}, []byte(`{}`))
	require.NoError(t, err)

	// Resolve via pre-warmed fast path must include both bootstrap files and the new fold segment
	b, err := db.BeginFullSnapshotPin(10)
	require.NoError(t, err)
	require.NoError(t, b.Resolve(context.Background()))
	require.Equal(t, 3, b.FileCount())
	require.Equal(t, uint64(5), b.FileAt(0).Slot)
	require.Equal(t, uint64(6), b.FileAt(1).Slot)
	require.Equal(t, uint64(10), b.FileAt(2).Slot)
	require.FileExists(t, b.FileAt(0).Path)
	require.FileExists(t, b.FileAt(2).Path)
	b.Release()

	// Simulate compaction removing bootstrap fileId 1
	db.foldMu.Lock()
	db.trackRemovedLocked(db.appendVecPath(5, 1), "")
	db.foldMu.Unlock()

	b2, err := db.BeginFullSnapshotPin(10)
	require.NoError(t, err)
	require.NoError(t, b2.Resolve(context.Background()))
	require.Equal(t, 2, b2.FileCount())
	require.Equal(t, uint64(6), b2.FileAt(0).Slot)
	require.Equal(t, uint64(10), b2.FileAt(1).Slot)
	b2.Release()

	// Invalidation clears pre-warmed cache and Resolve falls back to directory scan cleanly
	db.foldMu.Lock()
	db.invalidateCompactionInventoryLocked()
	require.Nil(t, db.snapshotBootstrapFiles)
	db.foldMu.Unlock()

	b3, err := db.BeginFullSnapshotPin(10)
	require.NoError(t, err)
	require.NoError(t, b3.Resolve(context.Background()))
	require.Equal(t, 3, b3.FileCount())
	b3.Release()
}

func TestResolveFromPrewarmedSkipsUnpinnedFutureManifests(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()

	require.NoError(t, db.WarmSnapshotInventory(context.Background()))
	_, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{foldAcct(1, 100, []byte("s10"))}},
	}, 10, map[uint64][32]byte{10: {10}}, []byte(`{}`))
	require.NoError(t, err)
	r20, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 20, Delta: []*accounts.Account{foldAcct(2, 200, []byte("s20"))}},
	}, 20, map[uint64][32]byte{20: {20}}, []byte(`{}`))
	require.NoError(t, err)

	// Pin at slot 10; remove unpinned slot 20 manifest from disk without updating inventory
	// (simulating concurrent compaction/rewind above ThroughSlot).
	b, err := db.BeginFullSnapshotPin(10)
	require.NoError(t, err)
	defer b.Release()

	m20 := segmentManifestPath(db.AcctsDir, 20, r20.FileId)
	require.NoError(t, os.Remove(m20))

	require.NoError(t, b.Resolve(context.Background()))
	require.Equal(t, 1, b.FileCount())
	require.Equal(t, uint64(10), b.FileAt(0).Slot)
}

func TestBeginFullSnapshotPinAndIncrBaseDoNotBlockOnFoldMu(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()

	_, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{foldAcct(1, 100, []byte("s10"))}},
	}, 10, map[uint64][32]byte{10: {10}}, []byte(`{}`))
	require.NoError(t, err)

	db.foldMu.Lock()
	done := make(chan error, 1)
	go func() {
		b, berr := db.BeginFullSnapshotPin(10)
		if berr != nil {
			done <- berr
			return
		}
		db.AddSnapshotIncrBase(10)
		db.ReleaseSnapshotIncrBase(10)
		b.Release()
		done <- nil
	}()
	select {
	case err := <-done:
		db.foldMu.Unlock()
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		db.foldMu.Unlock()
		t.Fatal("BeginFullSnapshotPin / AddSnapshotIncrBase blocked on foldMu")
	}
}

func TestWarmSnapshotInventoryTracksRewoundManifests(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()

	r10, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{foldAcct(1, 100, []byte("s10"))}},
	}, 10, map[uint64][32]byte{10: {10}}, []byte(`{}`))
	require.NoError(t, err)

	// Park a fake rewound manifest in AcctsDir before WarmSnapshotInventory.
	parkedName := fmt.Sprintf("99.%d%s", r10.FileId+99, segManifestRewoundSuffix)
	parkedPath := filepath.Join(db.AcctsDir, parkedName)
	require.NoError(t, os.WriteFile(parkedPath, []byte("parked"), 0o644))

	db.foldMu.Lock()
	db.invalidateCompactionInventoryLocked()
	db.foldMu.Unlock()

	require.NoError(t, db.WarmSnapshotInventory(context.Background()))
	_, parked, err := db.FoldAndParkedManifests()
	require.NoError(t, err)
	require.Contains(t, parked, parkedPath)
}

func TestCompactOnceProtectsAnchorFoldBelowIncrBase(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()

	// Fold 1 at slot 100, then overwrite same account at 110, 120, 130 so fold 1 is 100% dead and past horizon.
	r100, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 100, Delta: []*accounts.Account{foldAcct(1, 10, make([]byte, 512))}},
	}, 100, map[uint64][32]byte{100: {1}}, []byte(`{}`))
	require.NoError(t, err)
	for _, s := range []uint64{110, 120, 130} {
		_, err = db.CommitBatch([]accounts.SlotDelta{
			{Slot: s, Delta: []*accounts.Account{foldAcct(1, s, make([]byte, 512))}},
		}, s, map[uint64][32]byte{s: {byte(s)}}, []byte(`{}`))
		require.NoError(t, err)
	}

	// Register incremental base at 105 (between fold 1 at 100 and fold 2 at 110).
	// Fold 1 is the anchor fold (ThroughSlot=100 <= baseSlot=105) and MUST survive CompactOnce.
	db.AddSnapshotIncrBase(105)
	defer db.ReleaseSnapshotIncrBase(105)

	_, err = db.CompactOnce(CompactionConfig{
		RewindHorizonBatches: 1,
		MinDeadFraction:      0.5,
	})
	require.NoError(t, err)
	require.FileExists(t, segmentManifestPath(db.AcctsDir, 100, r100.FileId))

	// PinFoldSegmentsSince(105, 130) must succeed using anchor fold 100 to verify continuity.
	inc, err := db.PinFoldSegmentsSince(105, 130)
	require.NoError(t, err)
	defer inc.Release()
	require.Len(t, inc.Files, 3)
}

func TestPinFoldSegmentsSinceRejectsEmptyDeltasGapAndBumpsMutationGen(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()

	// Fold 1 at 100 (base), fold 2 at 110, empty-deltas fold 3 at 120 (FromSlot == 0).
	_, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 100, Delta: []*accounts.Account{foldAcct(1, 10, []byte("a"))}},
	}, 100, map[uint64][32]byte{100: {1}}, []byte(`{}`))
	require.NoError(t, err)
	r110, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 110, Delta: []*accounts.Account{foldAcct(2, 20, []byte("b"))}},
	}, 110, map[uint64][32]byte{110: {2}}, []byte(`{}`))
	require.NoError(t, err)
	_, err = db.CommitBatch(nil, 120, map[uint64][32]byte{120: {3}}, []byte(`{}`))
	require.NoError(t, err)

	// Delete fold 2 (BatchSeq=2) to simulate a missing fold right before empty-deltas fold 3.
	m110 := segmentManifestPath(db.AcctsDir, 110, r110.FileId)
	av110 := db.appendVecPath(110, r110.FileId)
	require.NoError(t, removeSourceFiles(av110, m110))
	db.foldMu.Lock()
	genBefore := db.manifestMutationGen
	compGenBefore := db.compactGeneration
	db.trackRemovedLocked(av110, m110)
	genAfter := db.manifestMutationGen
	compGenAfter := db.compactGeneration
	db.foldMu.Unlock()
	require.Greater(t, genAfter, genBefore, "trackRemovedLocked must bump manifestMutationGen")
	require.Equal(t, compGenBefore, compGenAfter, "trackRemovedLocked must not disturb compactGeneration")

	// PinFoldSegmentsSince(100, 120) must reject the missing BatchSeq=2 even though BatchSeq=3 has FromSlot==0.
	_, err = db.PinFoldSegmentsSince(100, 120)
	require.ErrorContains(t, err, "fold sequence gap")
}

func TestScanAccountsDirLargeDirectoryAndUnfoldedPinZero(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()

	// Unfolded DB must reject BeginFullSnapshotPin(0) rather than matching durableThrough==0.
	_, err := db.BeginFullSnapshotPin(0)
	require.ErrorContains(t, err, "no durable fold")

	// Populate >3,000 files spanning multiple 64 KiB getdents64 buffers on Linux
	// (exercising unaligned reclen parsing under -race / -d=checkptr) alongside
	// active, parked, temp manifests and an overflowing uint64 filename.
	const numFiles = 3200
	for i := 1; i <= numFiles; i++ {
		name := fmt.Sprintf("10.%d", i)
		f, cerr := os.Create(filepath.Join(db.AcctsDir, name))
		require.NoError(t, cerr)
		require.NoError(t, f.Close())
	}
	require.NoError(t, os.WriteFile(filepath.Join(db.AcctsDir, "10.1.manifest"), []byte("x"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(db.AcctsDir, "99.2.manifest.rewound"), []byte("x"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(db.AcctsDir, "10.3.manifest.tmp"), []byte("x"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(db.AcctsDir, "99999999999999999999999999.1"), []byte("x"), 0o644))

	manifests := make(map[string]struct{})
	data, err := db.scanAccountsDir(context.Background(), db.AcctsDir, 10, true, manifests, nil)
	require.NoError(t, err)
	require.Len(t, data, numFiles)
	require.Contains(t, manifests, "10.1.manifest")
	require.Contains(t, manifests, "99.2.manifest.rewound")
	require.NotContains(t, manifests, "10.3.manifest.tmp")
}
