package replay

import (
	"sync"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// A node fresh from a snapshot drops the manifest's epoch stakes after its
// first block. A query that builds a bank from the state afterwards, once a
// fold has rooted a context, must still find the epoch's stakes.
func TestQueryBankHasStakesAfterManifestStakesRetire(t *testing.T) {
	const epoch = 7
	cache := epochstakes.NewEpochStakesCache()
	cache.PutEntry(epoch+1, solana.PublicKey{1}, 500, &epochstakes.VoteAccount{})
	cache.PutTotalEpochStake(epoch+1, 500)
	serialized, err := cache.SerializeEpoch(epoch + 1)
	require.NoError(t, err)

	fresh := func() *state.MithrilState {
		return &state.MithrilState{
			ManifestEpochStakes: map[uint64]string{epoch + 1: string(serialized)},
			LastRootedContext:   &state.ResumeContext{},
		}
	}
	// As before the fix: cleared, nothing computed yet.
	cleared := fresh()
	cleared.ClearManifestEpochStakes()
	_, err = rpcExecutionStakes(cleared, nil, 100, epoch, epoch)
	require.ErrorContains(t, err, "manifest_epoch_stakes")

	retired := fresh()
	retired.RetireManifestEpochStakes(map[uint64][]byte{epoch + 1: serialized})
	require.Nil(t, retired.ManifestEpochStakes)
	view, err := rpcExecutionStakes(retired, nil, 100, epoch, epoch)
	require.NoError(t, err)
	require.EqualValues(t, 500, view.TotalStake)

	// Stakes the node computed itself are not replaced by what it retires.
	own := fresh()
	own.ComputedEpochStakes = map[uint64]string{epoch + 1: "mine"}
	own.RetireManifestEpochStakes(map[uint64][]byte{epoch + 1: serialized})
	require.Equal(t, "mine", own.ComputedEpochStakes[epoch+1])
}

// Queries read the stakes while the node's replay replaces them. Run with
// -race: before the lock this was a concurrent map read and write.
func TestQueryStakesReadDuringReplayUpdates(t *testing.T) {
	const epoch = 7
	cache := epochstakes.NewEpochStakesCache()
	cache.PutEntry(epoch+1, solana.PublicKey{1}, 500, &epochstakes.VoteAccount{})
	cache.PutTotalEpochStake(epoch+1, 500)
	serialized, err := cache.SerializeEpoch(epoch + 1)
	require.NoError(t, err)
	s := &state.MithrilState{ComputedEpochStakes: map[uint64]string{epoch + 1: string(serialized)}, LastRootedContext: &state.ResumeContext{}}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			next := map[uint64]string{epoch + 1: string(serialized), uint64(100 + i): "x"}
			s.UpdateForQueries(func() { s.ComputedEpochStakes, s.LastRootedContext = next, &state.ResumeContext{} })
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			if _, err := rpcExecutionStakes(s, nil, 100, epoch, epoch); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	wg.Wait()
}
