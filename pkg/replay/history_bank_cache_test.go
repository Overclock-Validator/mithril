package replay

import (
	"reflect"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func serializedStakes(t *testing.T, generation, stake uint64) []byte {
	t.Helper()
	cache := epochstakes.NewEpochStakesCache()
	cache.PutEntry(generation, solana.PublicKey{1}, stake, &epochstakes.VoteAccount{})
	cache.PutTotalEpochStake(generation, stake)
	serialized, err := cache.SerializeEpoch(generation)
	require.NoError(t, err)
	return serialized
}

// The decoded stakes of an epoch are kept between queries, and a kept decode
// is never used once the node's stakes for that generation are other bytes:
// after an epoch boundary replaces them, and when a fresh node's manifest
// stakes retire into the computed ones.
func TestHistoryBankStakesFollowTheState(t *testing.T) {
	const epoch = 7
	first := serializedStakes(t, epoch+1, 500)
	s := &state.MithrilState{ComputedEpochStakes: map[uint64]string{epoch + 1: string(first)}, LastRootedContext: &state.ResumeContext{}}
	q := &CheckpointQuerier{}

	view, err := q.epochStakesSnapshot(s, 100, epoch, epoch)
	require.NoError(t, err)
	require.EqualValues(t, 500, view.TotalStake)
	again, err := q.epochStakesSnapshot(s, 101, epoch, epoch)
	require.NoError(t, err)
	// Same decode: the shared map is the one kept.
	require.Equal(t, mapIdentity(view.Stakes), mapIdentity(again.Stakes))

	// The node replaces the generation's stakes.
	second := serializedStakes(t, epoch+1, 900)
	s.UpdateForQueries(func() { s.ComputedEpochStakes = map[uint64]string{epoch + 1: string(second)} })
	changed, err := q.epochStakesSnapshot(s, 102, epoch, epoch)
	require.NoError(t, err)
	require.EqualValues(t, 900, changed.TotalStake)

	// It matches what the uncached selection gives, in every case above.
	want, err := rpcExecutionStakes(s, nil, 102, epoch, epoch)
	require.NoError(t, err)
	require.Equal(t, want.TotalStake, changed.TotalStake)
	require.Equal(t, want.Stakes, changed.Stakes)

	// A generation the node does not have is an error, not an old decode.
	s.UpdateForQueries(func() { s.ComputedEpochStakes = map[uint64]string{epoch + 5: string(second)} })
	_, err = q.epochStakesSnapshot(s, 103, epoch, epoch)
	require.Error(t, err)

	// A fresh node: the manifest's stakes, then the same bytes retired into
	// the computed ones. The answer does not change and no error appears.
	fresh := &state.MithrilState{ManifestEpochStakes: map[uint64]string{epoch + 1: string(first)}, LastRootedContext: &state.ResumeContext{}}
	fresh.RetireManifestEpochStakes(map[uint64][]byte{epoch + 1: first})
	retired, err := (&CheckpointQuerier{}).epochStakesSnapshot(fresh, 100, epoch, epoch)
	require.NoError(t, err)
	require.EqualValues(t, 500, retired.TotalStake)
}

func mapIdentity(m map[solana.PublicKey]uint64) uintptr {
	return reflect.ValueOf(m).Pointer()
}
