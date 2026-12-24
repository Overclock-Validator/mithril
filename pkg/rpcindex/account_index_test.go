package rpcindex

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestAccountIndexSeedReplayAndRewind(t *testing.T) {
	off, stop := (AccountSelectors{}).Start(t.Context(), nil)
	stop()
	require.Nil(t, off)

	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "accounts"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o600))
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	t.Cleanup(db.CloseDb)
	commit := func(slot uint64, changed ...*accounts.Account) {
		t.Helper()
		_, err := db.CommitBatch([]accounts.SlotDelta{{Slot: slot, Delta: changed}}, slot, nil, nil)
		require.NoError(t, err)
	}

	mint, delegate := solana.PublicKey{1}, solana.PublicKey{2}
	selectors, err := ParseAccountSelectors([]string{
		"program:" + SPLTokenProgram.String(), "mint:" + mint.String(), "delegate:" + delegate.String(), "largest:1000", "supply",
	})
	require.NoError(t, err)
	seed := tokenAcct(solana.PublicKey{3}, mint, delegate, SPLTokenProgram, 0)
	seed.Data[72] = 1
	copy(seed.Data[76:108], delegate[:])
	unrelated := &accounts.Account{Key: solana.PublicKey{8}, Lamports: 1000}
	stake := sealevel.StakeStateV2{Status: sealevel.StakeStateV2StatusStake}
	stake.Stake.Meta.Lockup.Epoch = 2
	data, err := sealevel.MarshalStakeStake(&stake)
	require.NoError(t, err)
	locked := &accounts.Account{Key: solana.PublicKey{9}, Owner: solana.StakeProgramID, Lamports: 1, Data: data}
	short := &accounts.Account{Key: solana.PublicKey{10}, Owner: solana.StakeProgramID, Lamports: 1, Data: data[:12]}
	commit(10, seed, unrelated, locked, short)
	x, stop := selectors.Start(t.Context(), db)
	t.Cleanup(stop)
	// Replay can add a match before the initial scan has finished.
	replayed := tokenAcct(solana.PublicKey{4}, mint, delegate, Token2022Program, 1)
	x.Add([]*accounts.Account{replayed})
	waitSeed := func() {
		t.Helper()
		require.Eventually(t, func() bool {
			_, err := x.Candidates("mint", mint)
			return err == nil
		}, 5*time.Second, time.Millisecond)
	}
	waitSeed()
	rich, err := x.Candidates("largest", solana.PublicKey{})
	require.NoError(t, err)
	require.Contains(t, rich, unrelated.Key, "a program selector must not restrict a balance scan")
	supply, err := x.Candidates("supply", solana.PublicKey{})
	require.NoError(t, err)
	require.Contains(t, supply, locked.Key)
	require.NotContains(t, supply, short.Key)
	require.False(t, NonCirculating(locked.Key, locked, sealevel.SysvarClock{Epoch: 2}))
	keys, err := x.Candidates("mint", mint)
	require.NoError(t, err)
	require.ElementsMatch(t, []solana.PublicKey{seed.Key, replayed.Key}, keys)

	// Only the durable observer sees this new key. Keep the closed key for
	// earlier banks and do not double-count the replayed account on fold.
	durable := tokenAcct(solana.PublicKey{5}, mint, delegate, SPLTokenProgram, 0)
	commit(11, &accounts.Account{Key: seed.Key}, replayed, durable)
	keys, err = x.Candidates("mint", mint)
	require.NoError(t, err)
	require.ElementsMatch(t, []solana.PublicKey{seed.Key, replayed.Key, durable.Key}, keys)
	keys, err = x.Candidates("program", SPLTokenProgram)
	require.NoError(t, err)
	require.ElementsMatch(t, []solana.PublicKey{seed.Key, durable.Key}, keys)
	keys, err = x.Candidates("delegate", delegate)
	require.NoError(t, err)
	require.Equal(t, []solana.PublicKey{seed.Key}, keys)

	_, err = db.RewindToBatchBoundary(10)
	require.NoError(t, err)
	keys, err = x.Candidates("mint", mint)
	require.ErrorIs(t, err, ErrIndexNotReady)
	require.Nil(t, keys)
	x, stop = selectors.Start(t.Context(), db)
	t.Cleanup(stop)
	waitSeed()
	keys, err = x.Candidates("mint", mint)
	require.NoError(t, err)
	require.Equal(t, []solana.PublicKey{seed.Key}, keys)
	stop()
	commit(11, durable)
	keys, err = x.Candidates("mint", mint)
	require.ErrorIs(t, err, ErrIndexNotReady, "a detached index no longer observes writes")
	require.Nil(t, keys)
}

func TestAccountIndexOverflowWithholdsWholeBucket(t *testing.T) {
	a, b := solana.PublicKey{1}, solana.PublicKey{2}
	x := (AccountSelectors{programs: []solana.PublicKey{a, b}}).newIndex()
	x.count = MaxIndexKeys - 1
	key := solana.PublicKey{3}
	x.visit(key, a, 1, nil)
	keys, err := x.Candidates("program", a)
	require.ErrorIs(t, err, ErrIndexNotReady)
	require.Nil(t, keys)
	x.ready = true
	x.visit(key, a, 1, nil)
	prefix, err := x.Candidates("program", a)
	require.NoError(t, err)
	x.visit(solana.PublicKey{4}, a, 1, nil)
	keys, err = x.Candidates("program", a)
	require.ErrorIs(t, err, ErrIndexTooLarge)
	require.Nil(t, keys)
	require.Equal(t, []solana.PublicKey{key}, prefix)
	x.visit(key, b, 1, nil)
	keys, err = x.Candidates("program", b)
	require.NoError(t, err)
	require.Equal(t, []solana.PublicKey{key}, keys)
}
