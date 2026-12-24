package replay

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// A kept replay's tail gives back the state after any slot it replayed, and a
// view of it never writes into it.
func TestCheckpointTailReadsBackAnySlot(t *testing.T) {
	key, untouched := solana.PublicKey{1}, solana.PublicKey{2}
	base := &checkpointTail{overlay: accounts.NewWorkingSet(), versions: make(map[solana.PublicKey][]accountVersion)}
	base.fetched.Store(key, &accounts.Account{Key: key, Lamports: 1})
	base.fetched.Store(untouched, &accounts.Account{Key: untouched, Lamports: 7})
	base.Add(10, []*accounts.Account{{Key: key, Lamports: 10}}, nil)
	base.Add(12, []*accounts.Account{{Key: key, Lamports: 12}}, nil)
	base.Add(15, []*accounts.Account{{Key: key, Lamports: 15}}, nil)

	for through, want := range map[uint64]uint64{9: 1, 10: 10, 11: 10, 12: 12, 14: 12, 15: 15, 99: 15} {
		view := base.viewAfter(through)
		acct, err := view.GetAccountShared(0, key)
		require.NoError(t, err)
		require.Equal(t, want, acct.Lamports, "as of slot %d", through)
		batch, err := view.GetAccountsBatchShared(t.Context(), 0, []solana.PublicKey{key, untouched})
		require.NoError(t, err)
		require.Equal(t, want, batch[0].Lamports)
		require.Equal(t, uint64(7), batch[1].Lamports, "an account no block changed comes from the boundary")
	}

	// A query's own block writes only to its own view.
	view := base.viewAfter(11)
	view.Add(12, []*accounts.Account{{Key: key, Lamports: 999}}, nil)
	acct, err := view.GetAccountShared(0, key)
	require.NoError(t, err)
	require.Equal(t, uint64(999), acct.Lamports)
	other, err := base.viewAfter(12).GetAccountShared(0, key)
	require.NoError(t, err)
	require.Equal(t, uint64(12), other.Lamports, "another query still sees the kept replay's version")
	require.Len(t, base.versions[key], 3)
}

func TestKeptFoldsBuildOnceAndForgetTheOldest(t *testing.T) {
	var kept keptFolds
	builds := 0
	build := func(boundary uint64) func() (*FoldReplay, error) {
		return func() (*FoldReplay, error) {
			builds++
			return &FoldReplay{boundary: boundary}, nil
		}
	}
	var wait sync.WaitGroup
	for range 8 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			fold, _, err := kept.get(1, 100, 2, build(100))
			require.NoError(t, err)
			require.Equal(t, uint64(100), fold.Boundary())
		}()
	}
	wait.Wait()
	require.Equal(t, 1, builds, "queries arriving together share one replay")

	_, built, _ := kept.get(1, 200, 2, build(200))
	require.True(t, built)
	_, built, _ = kept.get(1, 100, 2, build(100))
	require.False(t, built, "still kept")
	kept.get(1, 300, 2, build(300)) // 200 is now the least recently used
	_, built, _ = kept.get(1, 100, 2, build(100))
	require.False(t, built)
	_, built, _ = kept.get(1, 200, 2, build(200))
	require.True(t, built, "the least recently used fold was dropped")

	// A failed build is not kept.
	failing := errors.New("no shreds")
	_, _, err := kept.get(1, 400, 2, func() (*FoldReplay, error) { return nil, failing })
	require.ErrorIs(t, err, failing)
	fold, built, err := kept.get(1, 400, 2, build(400))
	require.NoError(t, err)
	require.True(t, built)
	require.Equal(t, uint64(400), fold.Boundary())

	// A rewind epoch change invalidates cached folds even for the same boundary slot.
	fold, built, err = kept.get(2, 400, 2, build(400))
	require.NoError(t, err)
	require.True(t, built, "rewind epoch bump must invalidate kept folds")
	require.Equal(t, uint64(400), fold.Boundary())

	// A stale epoch must be rejected without rolling back or wiping newer cached folds.
	_, _, err = kept.get(1, 400, 2, build(400))
	require.ErrorIs(t, err, ErrSlotNotCheckpointed)
	fold, built, err = kept.get(2, 400, 2, build(400))
	require.NoError(t, err)
	require.False(t, built, "epoch 2 fold must remain cached after stale epoch 1 request")
	require.Equal(t, uint64(400), fold.Boundary())
}

// Queries take turns: a second one waits for the first, and gives up with its
// context.
func TestCheckpointQueriesRunOneAtATime(t *testing.T) {
	q := &CheckpointQuerier{DB: &accountsdb.AccountsDb{}, Persisted: &state.MithrilState{}, ShredDir: "x", Workers: 1}
	require.NoError(t, q.takeTurn(t.Context())) // a query is running

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err := q.ReplayTransaction(ctx, 1, solana.Signature{1})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Len(t, q.turn, 1, "the running query still holds the turn")
}

// With ConcurrentReplays above one, that many queries hold a turn together
// and the next one waits.
func TestCheckpointQueriesRunSideBySideWhenAllowed(t *testing.T) {
	q := &CheckpointQuerier{ConcurrentReplays: 3}
	for range 3 {
		require.NoError(t, q.takeTurn(t.Context()))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, q.takeTurn(ctx), context.DeadlineExceeded)
	q.endTurn()
	require.NoError(t, q.takeTurn(t.Context()), "a finished query frees a turn")
}
