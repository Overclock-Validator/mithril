package accountsdb

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/stretchr/testify/require"
)

func TestCompactionScanAllowsFoldAndDiscardsStalePlan(t *testing.T) {
	db, dir := newFoldTestDb(t)
	defer func() { db.CloseDb() }()

	source, old := seedConcurrentCompactionCandidate(t, db)
	sourcePath := db.appendVecPath(source.ThroughSlot, source.FileId)
	oldLocation := snapshotIndex(t, db)[old.Key]
	require.Equal(t, source.FileId, oldLocation.FileId)

	cfg := CompactionConfig{RewindHorizonBatches: 1, MaxFilesPerCycle: 1}
	newer := foldAcct(2, 21, []byte("new value"))
	var fold BatchCommitResult
	stats := compactDuringCandidateMutation(t, db, cfg, func() error {
		// The fold adds a rewind reference to the source record it overwrites.
		var err error
		fold, err = commitConcurrentCompactionFold(db, newer)
		return err
	})
	require.Equal(t, 1, stats.CandidatesScanned)
	require.Zero(t, stats.FilesCompacted)
	require.Zero(t, stats.FilesDeleted)
	require.FileExists(t, sourcePath)
	require.Equal(t, fold.FileId, snapshotIndex(t, db)[old.Key].FileId)
	manifest, err := ReadSegmentManifest(segmentManifestPath(db.AcctsDir, 150, fold.FileId))
	require.NoError(t, err)
	require.Len(t, manifest.Records, 1)
	require.True(t, manifest.Records[0].PrevValid)
	require.Equal(t, oldLocation, manifest.Records[0].Prev)

	db = reopenFoldTestDb(t, db, dir)
	recovered, err := db.RecoverFoldState()
	require.NoError(t, err)
	require.Equal(t, uint64(150), recovered.DurableThrough)
	require.Equal(t, bh(150), recovered.RootedBankhash)
	require.Equal(t, newer.Data, mustColdRead(t, db, 150, old.Key).Data)

	rewound, err := db.RewindToBatchBoundaryAndPersist(140, func(RewindResult) error { return nil })
	require.NoError(t, err)
	require.Equal(t, uint64(140), rewound.NewThrough)
	require.Equal(t, oldLocation, snapshotIndex(t, db)[old.Key])
	require.Equal(t, old.Data, mustColdRead(t, db, 140, old.Key).Data)

	// The source is eligible again once the fold and its undo pointer are gone.
	stats, err = db.CompactOnce(cfg)
	require.NoError(t, err)
	require.Equal(t, 1, stats.FilesCompacted)
	require.NoFileExists(t, sourcePath)
	db = reopenFoldTestDb(t, db, dir)
	recovered, err = db.RecoverFoldState()
	require.NoError(t, err)
	require.Equal(t, uint64(140), recovered.DurableThrough)
	require.Equal(t, old.Data, mustColdRead(t, db, 140, old.Key).Data)
}

func TestCompactionScanPublishesAcrossUnrelatedFold(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	source, retained := seedConcurrentCompactionCandidate(t, db)

	cfg := CompactionConfig{RewindHorizonBatches: 1, MaxFilesPerCycle: 1}
	newer := foldAcct(1, 14, []byte("other file"))
	stats := compactDuringCandidateMutation(t, db, cfg, func() error {
		_, err := commitConcurrentCompactionFold(db, newer)
		return err
	})
	require.Equal(t, 1, stats.FilesCompacted)
	require.NoFileExists(t, db.appendVecPath(source.ThroughSlot, source.FileId))
	require.Equal(t, retained.Data, mustColdRead(t, db, 150, retained.Key).Data)
	require.Equal(t, newer.Data, mustColdRead(t, db, 150, newer.Key).Data)
}

func TestCompactionScanDiscardsPlanAfterRewind(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	source, retained := seedConcurrentCompactionCandidate(t, db)

	cfg := CompactionConfig{RewindHorizonBatches: 1, MaxFilesPerCycle: 1}
	stats := compactDuringCandidateMutation(t, db, cfg, func() error {
		_, err := db.RewindToBatchBoundaryAndPersist(130, func(RewindResult) error { return nil })
		return err
	})
	require.Equal(t, 1, stats.CandidatesScanned)
	require.Zero(t, stats.FilesCompacted)
	require.Zero(t, stats.FilesDeleted)
	require.FileExists(t, db.appendVecPath(source.ThroughSlot, source.FileId))
	require.Equal(t, retained.Data, mustColdRead(t, db, 130, retained.Key).Data)
}

func seedConcurrentCompactionCandidate(t *testing.T, db *AccountsDb) (BatchCommitResult, *accounts.Account) {
	t.Helper()
	retained := foldAcct(2, 20, []byte("old value"))
	source := commitTestBatch(t, db, 110, retained, foldAcct(1, 10, make([]byte, 4096)))
	commitTestBatch(t, db, 120, foldAcct(1, 11, nil))
	commitTestBatch(t, db, 130, foldAcct(1, 12, nil))
	commitTestBatch(t, db, 140, foldAcct(1, 13, nil))
	return source, retained
}

func commitConcurrentCompactionFold(db *AccountsDb, acct *accounts.Account) (BatchCommitResult, error) {
	return db.CommitBatch(
		foldDeltas(accounts.SlotDelta{Slot: 150, Delta: []*accounts.Account{acct}}),
		150, map[uint64][32]byte{150: bh(150)}, []byte("new head"),
	)
}

func compactDuringCandidateMutation(t *testing.T, db *AccountsDb, cfg CompactionConfig, mutate func() error) CompactStats {
	t.Helper()
	gate, releaseScan := context.WithCancel(t.Context())
	var workers sync.WaitGroup
	defer func() {
		releaseScan()
		workers.Wait()
		db.compactHooks.beforeCandidateScan = nil
	}()

	scanStarted, scanDone := make(chan struct{}), make(chan struct{})
	var pause sync.Once
	db.compactHooks.beforeCandidateScan = func() {
		pause.Do(func() {
			close(scanStarted)
			<-gate.Done()
		})
	}
	var stats CompactStats
	var scanErr error
	workers.Go(func() {
		defer close(scanDone)
		stats, scanErr = db.CompactOnce(cfg)
	})
	select {
	case <-scanStarted:
	case <-scanDone:
		t.Fatalf("compaction returned before scanning the candidate: %v", scanErr)
	case <-time.After(5 * time.Second):
		t.Fatal("compaction did not start scanning the candidate")
	}

	mutationDone := make(chan error, 1)
	workers.Go(func() { mutationDone <- mutate() })
	select {
	case err := <-mutationDone:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("store mutation could not finish while compaction's candidate scan was paused")
	}

	releaseScan()
	select {
	case <-scanDone:
		require.NoError(t, scanErr)
	case <-time.After(5 * time.Second):
		t.Fatal("compaction did not finish after the scan was released")
	}
	return stats
}
