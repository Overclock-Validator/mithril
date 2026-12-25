package accountsdb

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func commitBankhashFold(t *testing.T, db *AccountsDb, from, through uint64, tag byte) {
	t.Helper()
	hashes := make(map[uint64][32]byte)
	for slot := from; slot <= through; slot++ {
		h := bh(slot)
		h[31] = tag
		hashes[slot] = h
	}
	_, err := db.CommitBatch(foldDeltas(
		accounts.SlotDelta{Slot: from, Delta: []*accounts.Account{foldAcct(1, through, nil)}},
	), through, hashes, []byte("ctx"))
	require.NoError(t, err)
}

func requireBankhash(t *testing.T, db *AccountsDb, slot uint64, tag byte) {
	t.Helper()
	got, err := db.GetBankHashForSlot(slot)
	require.NoError(t, err, "slot %d", slot)
	want := bh(slot)
	want[31] = tag
	require.Equal(t, want[:], got, "slot %d", slot)
}

func requireNoBankhash(t *testing.T, db *AccountsDb, slot uint64) {
	t.Helper()
	_, err := db.GetBankHashForSlot(slot)
	require.ErrorIs(t, err, pebble.ErrNotFound, "slot %d", slot)
}

// A crash can lose the bank hash rows of several folds, not only the newest.
func TestRecoverFoldStateRestoresEveryRetainedBankhash(t *testing.T) {
	db, dir := newFoldTestDb(t)
	for through := uint64(105); through <= 120; through += 5 {
		commitBankhashFold(t, db, through-4, through, 'a')
	}
	for slot := uint64(108); slot <= 120; slot++ {
		key := bankhashKey(slot)
		require.NoError(t, db.BankHashStore.Delete(key[:], pebble.Sync))
	}
	// A row an older version left from a fork that was rewound.
	key, stale := bankhashKey(104), bh(999)
	require.NoError(t, db.BankHashStore.Set(key[:], stale[:], pebble.Sync))

	db = reopenFoldTestDb(t, db, dir)
	defer db.CloseDb()
	res, err := db.RecoverFoldState()
	require.NoError(t, err)
	require.Empty(t, res.ReplayedBatches)
	require.Equal(t, uint64(120), res.DurableThrough)
	for slot := uint64(101); slot <= 120; slot++ {
		requireBankhash(t, db, slot, 'a')
	}
}

// The rows only answer queries, so an old manifest that cannot be read must
// not stop a node whose newest state is intact, nor put bad rows in place.
func TestRecoverFoldStateSkipsUnreadableOldManifest(t *testing.T) {
	for _, damage := range []string{"truncated", "corrupt"} {
		t.Run(damage, func(t *testing.T) {
			db, dir := newFoldTestDb(t)
			commitBankhashFold(t, db, 101, 105, 'a')
			commitBankhashFold(t, db, 106, 110, 'a')
			headers, err := ListFoldManifests(db.AcctsDir)
			require.NoError(t, err)
			require.Equal(t, uint64(105), headers[0].ThroughSlot)
			data, err := os.ReadFile(headers[0].Path)
			require.NoError(t, err)
			if damage == "truncated" {
				data = data[:80] // the header still parses, the hashes are cut off
			} else {
				data[100] ^= 1 // inside the hashes: only the CRC notices
			}
			require.NoError(t, os.WriteFile(headers[0].Path, data, 0o644))
			for slot := uint64(101); slot <= 110; slot++ {
				key := bankhashKey(slot)
				require.NoError(t, db.BankHashStore.Delete(key[:], pebble.Sync))
			}

			db = reopenFoldTestDb(t, db, dir)
			defer db.CloseDb()
			res, err := db.RecoverFoldState()
			require.NoError(t, err)
			require.Equal(t, uint64(110), res.DurableThrough)
			requireBankhash(t, db, 110, 'a')
			requireNoBankhash(t, db, 102)
		})
	}
}

// After a rewind, a slot the replacement fork skips has no bank hash.
func TestRewindRemovesUndoneBankhashes(t *testing.T) {
	db, dir := newFoldTestDb(t)
	for through := uint64(105); through <= 120; through += 5 {
		commitBankhashFold(t, db, through-4, through, 'a')
	}
	_, err := db.RewindToBatchBoundary(110)
	require.NoError(t, err)
	requireBankhash(t, db, 110, 'a')
	for slot := uint64(111); slot <= 120; slot++ {
		requireNoBankhash(t, db, slot)
	}

	commitBankhashFold(t, db, 113, 118, 'b') // the new fork skips 111 and 112
	db = reopenFoldTestDb(t, db, dir)
	defer db.CloseDb()
	_, err = db.RecoverFoldState()
	require.NoError(t, err)
	requireNoBankhash(t, db, 112)
	requireBankhash(t, db, 118, 'b')
	requireNoBankhash(t, db, 120)
}

// A crash between the index rollback and the removal leaves the undone
// manifests parked; finishing the rewind removes their rows.
func TestFinishedRewindRemovesUndoneBankhashes(t *testing.T) {
	db, dir := newFoldTestDb(t)
	for through := uint64(105); through <= 120; through += 5 {
		commitBankhashFold(t, db, through-4, through, 'a')
	}
	db.rewindHooks.afterIndex = func() { panic("crash") }
	require.PanicsWithValue(t, "crash", func() { _, _ = db.RewindToBatchBoundary(110) })
	db.rewindHooks.afterIndex = nil
	requireBankhash(t, db, 115, 'a')

	db = reopenFoldTestDb(t, db, dir)
	defer db.CloseDb()
	res, err := db.RecoverFoldState()
	require.NoError(t, err)
	require.True(t, res.RewindInProgress)
	require.Equal(t, uint64(110), res.DurableThrough)
	_, err = db.RewindToBatchBoundary(110)
	require.NoError(t, err)
	requireBankhash(t, db, 110, 'a')
	for slot := uint64(111); slot <= 120; slot++ {
		requireNoBankhash(t, db, slot)
	}
	parked, err := filepath.Glob(filepath.Join(db.AcctsDir, "*"+segManifestRewoundSuffix))
	require.NoError(t, err)
	require.Empty(t, parked)
}

func TestRecoveryReportsUnwritableBankhashStore(t *testing.T) {
	db, dir := newFoldTestDb(t)
	defer db.CloseDb()
	commitTestBatch(t, db, 110)
	key := bankhashKey(110)
	require.NoError(t, db.BankHashStore.Delete(key[:], pebble.Sync))
	require.NoError(t, db.BankHashStore.Close())
	store, err := pebble.Open(filepath.Join(dir, "bankhash_db"), &pebble.Options{ReadOnly: true, Logger: silentLogger{}})
	require.NoError(t, err)
	db.BankHashStore = store
	_, err = db.RecoverFoldState()
	require.ErrorIs(t, err, pebble.ErrReadOnly)
}

// A parked manifest that cannot be read still ends the interrupted rewind: the
// rows it wrote are gone, the store no longer reports a rewind in progress and
// compaction works again.
func TestRewindFinishesPastADamagedParkedManifest(t *testing.T) {
	db, dir := newFoldTestDb(t)
	r1 := commitTestBatch(t, db, 110, foldAcct(1, 100, []byte("v1")))
	r2 := commitTestBatch(t, db, 120, foldAcct(1, 111, []byte("v2")))
	parked := segmentManifestPath(db.AcctsDir, r2.ThroughSlot, r2.FileId) + ".rewound"
	data, err := os.ReadFile(strings.TrimSuffix(parked, ".rewound"))
	require.NoError(t, err)
	data[len(data)-1] ^= 0xff
	require.NoError(t, os.WriteFile(parked, data, 0o600))
	require.NoError(t, os.Remove(strings.TrimSuffix(parked, ".rewound")))
	require.NoError(t, db.Index.Set(metaKeyLastBatch,
		encodeFoldMeta(foldMeta{BatchSeq: 1, ThroughSlot: 110, FileId: r1.FileId}), pebble.Sync))

	db = reopenFoldTestDb(t, db, dir)
	defer func() { db.CloseDb() }()
	rec, err := db.RecoverFoldState()
	require.NoError(t, err)
	require.True(t, rec.RewindInProgress)
	_, err = db.RewindToBatchBoundaryAndPersist(110, func(RewindResult) error { return nil })
	require.NoError(t, err)

	db = reopenFoldTestDb(t, db, dir)
	rec, err = db.RecoverFoldState()
	require.NoError(t, err)
	require.False(t, rec.RewindInProgress)
	_, err = db.GetBankHashForSlot(120)
	require.Error(t, err)
	_, err = db.GetBankHashForSlot(110)
	require.NoError(t, err)
	require.NoFileExists(t, parked)
	require.FileExists(t, filepath.Join(db.AcctsDir, "rewound", filepath.Base(parked)))
	_, err = db.CompactOnce(CompactionConfig{RewindHorizonBatches: 1})
	require.NoError(t, err)
}
