package transactionhistory

import (
	"errors"

	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

type retentionTestFS struct {
	vfs.FS
	available atomic.Uint64
	checks    atomic.Uint64
	failure   atomic.Pointer[error]
}

func (fs *retentionTestFS) GetDiskUsage(string) (vfs.DiskUsage, error) {
	fs.checks.Add(1)
	var err error
	if failure := fs.failure.Load(); failure != nil {
		err = *failure
	}
	return vfs.DiskUsage{AvailBytes: fs.available.Load()}, err
}

func retentionFixture(t *testing.T) (*retentionTestFS, Limits, Retention) {
	t.Helper()
	fs := &retentionTestFS{FS: vfs.NewMem()}
	fs.available.Store(1 << 30)
	limits := DefaultLimits()
	limits.MaxBatchBytes = 1024
	return fs, limits, Retention{Slots: 1000, MaxBytes: 1024, MinFreeBytes: 10000}
}

func openRetentionFixture(t *testing.T, fs vfs.FS, limits Limits, retention Retention) *Store {
	t.Helper()
	store, err := openStoreWithRetention("history", [32]byte{9}, limits, fs, &retention)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func requireHistoryStats(t *testing.T, store *Store, want Stats) {
	t.Helper()
	got, err := store.Stats()
	require.NoError(t, err)
	require.Equal(t, want, got)
}

func TestRetentionDiskPressureDoesNotAssumeReclamation(t *testing.T) {
	fs, limits, retention := retentionFixture(t)
	fs.available.Store(retention.MinFreeBytes + limits.MaxBatchBytes)
	store := openRetentionFixture(t, fs, limits, retention)
	for slot := uint64(1); slot <= 4; slot++ {
		require.NoError(t, store.WriteBlock(testBlock(t, slot, 0, solana.MessageVersionLegacy)))
	}
	requireHistoryStats(t, store, Stats{4, 948, 1, 4})
	old, err := store.Snapshot()
	require.NoError(t, err)
	defer func() { require.NoError(t, old.Close()) }()
	commit := store.commit
	store.commit = func(batch *pebble.Batch) error {
		err := commit(batch)
		// Emulate concurrent disk consumption after a successful deletion. Its
		// tombstones have not returned any filesystem capacity to the caller.
		fs.available.Store(retention.MinFreeBytes + limits.MaxBatchBytes - 1)
		return err
	}
	err = store.WriteBlock(testBlock(t, 5, 1, solana.MessageVersionLegacy))
	require.ErrorIs(t, err, ErrRetention)
	require.Nil(t, store.poison)
	requireHistoryStats(t, store, Stats{3, 711, 2, 4})
	_, err = old.Block(testBlock(t, 1, 0, solana.MessageVersionLegacy).ID)
	require.NoError(t, err)
	removed, err := store.PruneBefore(5, 1)
	require.ErrorIs(t, err, ErrRetention)
	require.Zero(t, removed)
	failure := errors.New("statfs failed")
	fs.failure.Store(&failure)
	require.ErrorIs(t, store.WriteBlock(testBlock(t, 6, 0, solana.MessageVersionLegacy)), failure)
	require.Nil(t, store.poison)
	fs.failure.Store(nil)
	fs.available.Store(retention.MinFreeBytes + limits.MaxBatchBytes)
	store.commit = commit
	require.NoError(t, store.WriteBlock(testBlock(t, 5, 1, solana.MessageVersionLegacy)))
}

func TestRetentionAccountingRequiresAcknowledgement(t *testing.T) {
	for _, deletion := range []bool{false, true} {
		t.Run(map[bool]string{false: "write", true: "delete"}[deletion], func(t *testing.T) {
			fs, limits, retention := retentionFixture(t)
			store := openRetentionFixture(t, fs, limits, retention)
			block := testBlock(t, 8, 0, solana.MessageVersionLegacy)
			if deletion {
				require.NoError(t, store.WriteBlock(block))
			}
			beforeBlocks, beforeBytes := store.blocks, store.bytes
			failure := errors.New("ambiguous acknowledgement")
			store.commit = func(batch *pebble.Batch) error {
				require.NoError(t, batch.Commit(pebble.Sync))
				return failure
			}
			var err error
			if deletion {
				_, err = store.PruneBefore(9, 1)
			} else {
				err = store.WriteBlock(block)
			}
			require.ErrorIs(t, err, failure)
			require.Equal(t, beforeBlocks, store.blocks)
			require.Equal(t, beforeBytes, store.bytes)
			_, err = store.Stats()
			require.ErrorIs(t, err, ErrUnavailable)
			require.NoError(t, store.Close())
			reopened := openRetentionFixture(t, fs, limits, retention)
			want := Stats{1, 237, 8, 8}
			if deletion {
				want = Stats{}
			}
			requireHistoryStats(t, reopened, want)
		})
	}
}
