package accountsdb

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestCommittedBankhashRecoveryRejectsInvalidAuthority(t *testing.T) {
	for _, kind := range []string{"crc", "duplicate-sequence", "overlap", "unsorted-hashes", "above-frontier"} {
		t.Run(kind, func(t *testing.T) {
			db, _ := newFoldTestDb(t)
			defer db.CloseDb()
			commitTestBatch(t, db, 110)
			second := commitTestBatch(t, db, 120)
			path := segmentManifestPath(db.AcctsDir, 120, second.FileId)
			manifest, err := ReadSegmentManifest(path)
			require.NoError(t, err)
			switch kind {
			case "crc":
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				data[len(data)-1] ^= 1
				require.NoError(t, os.WriteFile(path, data, 0o600))
			case "duplicate-sequence":
				manifest.FileId += 100
				require.NoError(t, WriteSegmentManifest(db.AcctsDir, manifest))
			case "overlap":
				manifest.Bankhashes = []SlotBankhash{{Slot: 110, Bankhash: [32]byte{99}}}
				require.NoError(t, WriteSegmentManifest(db.AcctsDir, manifest))
			case "unsorted-hashes":
				manifest.Bankhashes = []SlotBankhash{{Slot: 120, Bankhash: bh(120)}, {Slot: 119, Bankhash: bh(119)}}
				require.NoError(t, WriteSegmentManifest(db.AcctsDir, manifest))
			case "above-frontier":
				manifest.Bankhashes = []SlotBankhash{{Slot: 121, Bankhash: bh(121)}}
				require.NoError(t, WriteSegmentManifest(db.AcctsDir, manifest))
			}
			before := snapshotIndex(t, db)
			_, err = db.RecoverFoldState()
			require.Error(t, err)
			require.Equal(t, before, snapshotIndex(t, db))
			require.FileExists(t, path)
		})
	}
}

func TestCompactionBankhashBarrierFailurePreservesManifests(t *testing.T) {
	db, dir := newFoldTestDb(t)
	defer db.CloseDb()
	for _, slot := range []uint64{110, 120, 130} {
		commitTestBatch(t, db, slot)
	}
	before := make(map[string][]byte)
	entries, err := os.ReadDir(db.AcctsDir)
	require.NoError(t, err)
	for _, entry := range entries {
		path := filepath.Join(db.AcctsDir, entry.Name())
		before[path], err = os.ReadFile(path)
		require.NoError(t, err)
	}
	require.NoError(t, db.BankHashStore.Close())
	store, err := pebble.Open(filepath.Join(dir, "bankhash_db"), &pebble.Options{ReadOnly: true, Logger: silentLogger{}})
	require.NoError(t, err)
	db.BankHashStore = store
	stats, err := db.CompactOnce(CompactionConfig{RewindHorizonBatches: 1})
	require.ErrorIs(t, err, pebble.ErrReadOnly)
	require.Zero(t, stats.CandidatesScanned)
	entries, err = os.ReadDir(db.AcctsDir)
	require.NoError(t, err)
	require.Len(t, entries, len(before))
	for path, want := range before {
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}
