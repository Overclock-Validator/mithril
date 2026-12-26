package accountsdb

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// Compaction must not touch a file a snapshot depends on, including when the
// hold is set after compaction has already scanned the file.
func TestSnapshotHoldStopsCompaction(t *testing.T) {
	for _, late := range []bool{false, true} {
		db, _ := newFoldTestDb(t)
		big := bytes.Repeat([]byte{0xa5}, 16<<20)
		r1 := commitTestBatch(t, db, 110, foldAcct(1, 10, big), foldAcct(3, 30, []byte("live")))
		commitTestBatch(t, db, 120, foldAcct(1, 11, []byte("newer")))
		commitTestBatch(t, db, 130, foldAcct(1, 12, []byte("newer still")))
		commitTestBatch(t, db, 140, foldAcct(1, 13, []byte("head")))
		source := filepath.Join(db.AcctsDir, SegmentDataName(110, r1.FileId))
		before, err := os.ReadFile(source)
		require.NoError(t, err)

		if late {
			db.compactHooks.beforeCandidateScan = func() { db.HoldSnapshotFiles(140) }
		} else {
			db.HoldSnapshotFiles(140)
		}
		cfg := CompactionConfig{RewindHorizonBatches: 1}
		for range 3 {
			_, err := db.CompactOnce(cfg)
			require.NoError(t, err)
		}
		after, err := os.ReadFile(source)
		require.NoError(t, err)
		require.True(t, bytes.Equal(before, after))
		files, seq, err := db.SnapshotFiles(140)
		require.NoError(t, err)
		require.EqualValues(t, 4, seq)
		require.Len(t, files, 4)
		require.True(t, files[0].HasCRC)
		_, _, err = db.SnapshotFiles(130)
		require.ErrorContains(t, err, "not held")

		db.compactHooks.beforeCandidateScan = nil
		db.ReleaseSnapshotFiles()
		_, err = db.CompactOnce(cfg)
		require.NoError(t, err)
		if sparseCompactionSupported {
			db.HoldSnapshotFiles(140)
			files, _, err = db.SnapshotFiles(140)
			require.NoError(t, err)
			require.NotNil(t, files[0].Records, "only the live records of a sparse file may be copied")
			records, err := files[0].Records()
			require.NoError(t, err)
			require.Len(t, records, 1)
		}
		db.CloseDb()
	}
}

func TestSnapshotFoldsAreCompleteAndChecked(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	commitTestBatch(t, db, 110, foldAcct(1, 10, nil))
	_, err := db.SnapshotFolds(110, 1, 110)
	require.ErrorContains(t, err, "not held")
	db.HoldFoldsAfter(110)
	commitTestBatch(t, db, 120, foldAcct(1, 11, []byte("abc")), foldAcct(2, 20, nil), foldAcct(9, 0, nil))
	commitTestBatch(t, db, 130, foldAcct(2, 21, bytes.Repeat([]byte{7}, 700_000)))
	commitTestBatch(t, db, 140, foldAcct(2, 22, nil))
	for range 3 {
		_, err := db.CompactOnce(CompactionConfig{RewindHorizonBatches: 1})
		require.NoError(t, err)
	}
	folds, err := db.SnapshotFolds(110, 1, 130)
	require.NoError(t, err)
	require.Len(t, folds, 2)
	_, err = db.SnapshotFolds(110, 1, 125)
	require.Error(t, err)

	r, err := OpenFold(folds[0], db.FoldDataPath(folds[0]), 64<<10, nil)
	require.NoError(t, err)
	var all []byte
	keys := 0
	for {
		ok, err := r.Next()
		require.NoError(t, err)
		if !ok {
			break
		}
		keys++
		all, err = r.Append(all)
		require.NoError(t, err)
	}
	r.Close()
	data, err := os.ReadFile(db.FoldDataPath(folds[0]))
	require.NoError(t, err)
	require.Equal(t, 3, keys)
	require.True(t, bytes.Equal(data, all))

	// A flipped byte in a skipped record is still found.
	path := db.FoldDataPath(folds[1])
	data, err = os.ReadFile(path)
	require.NoError(t, err)
	data[500_000] ^= 1
	require.NoError(t, os.WriteFile(path, data, 0o644))
	r, err = OpenFold(folds[1], path, 64<<10, nil)
	require.NoError(t, err)
	defer r.Close()
	ok, err := r.Next()
	require.True(t, ok)
	require.NoError(t, err)
	require.NoError(t, r.Skip())
	_, err = r.Next()
	require.ErrorContains(t, err, "checksum")

	require.NoError(t, os.Remove(folds[0].Path))
	_, err = db.SnapshotFolds(110, 1, 130)
	require.ErrorContains(t, err, "not complete")
}
