package blockhistory

import (
	"errors"

	"testing"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestStoreOnlyPublishesRootedHistoryAndReplacesFork(t *testing.T) {
	store, err := Open(t.TempDir(), 100)
	require.NoError(t, err)

	firstHash := solana.Hash{1}
	secondHash := solana.Hash{2}
	require.NoError(t, store.RecordBlock(&b.Block{Slot: 10, Blockhash: firstHash}))
	_, err = store.Get(10)
	require.ErrorIs(t, err, ErrNotAvailable)

	require.NoError(t, store.RecordBlock(&b.Block{Slot: 10, Blockhash: secondHash}))
	require.NoError(t, store.Prepare(10))
	require.NoError(t, store.SetRooted(10))
	record, err := store.Get(10)
	require.NoError(t, err)
	require.Equal(t, secondHash.String(), record.Blockhash)
}

func TestStoreHidesPreparedBatchUntilItsFoldCommits(t *testing.T) {
	store, err := Open(t.TempDir(), 100)
	require.NoError(t, err)
	require.NoError(t, store.RecordBlock(&b.Block{Slot: 11}))
	require.NoError(t, store.Prepare(12))
	store.rooted.Store(11) // The account fold through slot 12 has not committed.
	_, err = store.Get(11)
	require.ErrorIs(t, err, ErrNotAvailable)
	_, err = store.FirstAvailableBlock()
	require.ErrorIs(t, err, ErrNotAvailable)
	require.NoError(t, store.SetRooted(12))
	_, err = store.Get(11)
	require.NoError(t, err)
}

func TestStoreUsesAlpenglowFooterBlockTime(t *testing.T) {
	store, err := Open(t.TempDir(), 100)
	require.NoError(t, err)
	require.NoError(t, store.RecordBlock(&b.Block{Slot: 1, FooterProducerTimeNanos: 1_790_110_767_123_456_789}))
	require.NoError(t, store.Prepare(1))
	require.NoError(t, store.SetRooted(1))
	record, err := store.Get(1)
	require.NoError(t, err)
	require.NotNil(t, record.BlockTime)
	require.Equal(t, int64(1_790_110_767), *record.BlockTime)
}

func TestStoreRetentionPrunesOldRecords(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir, 2)
	require.NoError(t, err)
	for slot := uint64(1); slot <= 4; slot++ {
		require.NoError(t, store.RecordBlock(&b.Block{Slot: slot}))
		require.NoError(t, store.Prepare(slot))
		require.NoError(t, store.SetRooted(slot))
	}
	_, err = store.Get(1)
	require.True(t, errors.Is(err, ErrNotAvailable))
	minimum, err := store.MinimumLedgerSlot()
	require.NoError(t, err)
	require.Equal(t, uint64(3), minimum)

	reopened, err := Open(dir, 2)
	require.NoError(t, err)
	require.NoError(t, reopened.SetRooted(4))
	first, err := reopened.FirstAvailableBlock()
	require.NoError(t, err)
	require.Equal(t, uint64(3), first)
}
