//go:build linux

package accountsdb

import (
	"os"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/stretchr/testify/require"
)

func TestSparseRelocationDiscardsConcurrentOverwriteAndRetries(t *testing.T) {
	db, dir, source, cfg, _ := fragmentedSparseFixture(t)
	defer func() { db.CloseDb() }()
	key := sparseRelocationKey(3)
	old := mustColdRead(t, db, 150, key).Clone()
	oldLocation := snapshotIndex(t, db)[key]
	manifestPath := source + segManifestSuffix
	oldManifest, err := os.ReadFile(manifestPath)
	require.NoError(t, err)

	newer := foldAcct(1, 21, []byte("new sparse account value"))
	newer.Key = key
	stats := compactDuringCandidateMutation(t, db, cfg, func() error {
		_, err := db.CommitBatch(
			foldDeltas(accounts.SlotDelta{Slot: 160, Delta: []*accounts.Account{newer}}),
			160, map[uint64][32]byte{160: bh(160)}, []byte("new head"),
		)
		return err
	})
	require.Equal(t, 1, stats.CandidatesScanned)
	require.Zero(t, stats.FilesCompacted)
	require.Zero(t, stats.FilesSparsified)
	require.Zero(t, stats.FilesDeleted)
	manifest, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	require.Equal(t, oldManifest, manifest)
	newLocation := snapshotIndex(t, db)[key]
	require.Equal(t, uint64(160), newLocation.Slot)

	// Retrying relocates the other live records and preserves the overwritten
	// record at the exact source offset referenced by the newer fold's undo.
	stats, err = db.CompactOnce(cfg)
	require.NoError(t, err)
	require.Equal(t, 1, stats.FilesCompacted)
	require.Equal(t, newLocation, snapshotIndex(t, db)[key])
	db = reopenFoldTestDb(t, db, dir)
	recovered, err := db.RecoverFoldState()
	require.NoError(t, err)
	require.Equal(t, uint64(160), recovered.DurableThrough)
	require.Equal(t, newer.Data, mustColdRead(t, db, 160, key).Data)
	_, err = db.RewindToBatchBoundaryAndPersist(150, func(RewindResult) error { return nil })
	require.NoError(t, err)
	require.Equal(t, oldLocation, snapshotIndex(t, db)[key])
	require.Equal(t, old.Data, mustColdRead(t, db, 150, key).Data)
}
