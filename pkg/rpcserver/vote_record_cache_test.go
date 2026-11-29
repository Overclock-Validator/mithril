package rpcserver

import (
	"context"

	"math"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"

	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func recordTestAccount(t testing.TB, slot uint64) *accounts.Account {
	v := &sealevel.VoteStateVersions{Type: sealevel.VoteStateVersionV4}
	v.V4.NodePubkey = solana.PublicKey{2}
	v.V4.AuthorizedVoters.AuthorizedVoters.Set(0, v.V4.NodePubkey)
	v.V4.Votes.PushBack(sealevel.LandedVote{Lockout: sealevel.VoteLockout{Slot: slot}})
	v.V4.EpochCredits = []sealevel.EpochCredits{{Epoch: 0, Credits: slot}}
	v.V4.RootSlot = &slot
	v.V4.InflationRewardsCommissionBps = 755
	return voteAccountForRPC(t, solana.PublicKey{1}, v)
}

func TestVoteRecordCacheResponseOwnershipAndPublication(t *testing.T) {
	s := seedStakeCacheServer(t, recordTestAccount(t, 10), cacheStakeAccount(t, 21, 1, 100, math.MaxUint64, math.MaxUint64))
	previous, present := global.EpochStakesSnapshot(0)
	global.PutEpochStakes(0, map[solana.PublicKey]uint64{{1}: 1}, map[solana.PublicKey]*epochstakes.VoteAccount{}, 1)
	t.Cleanup(func() {
		if present {
			global.PutEpochStakes(0, previous.Stakes, previous.VoteAccounts, previous.TotalStake)
		} else {
			global.ClearEpochStakes(0)
		}
	})
	params := mustRawParams(t, []interface{}{})
	first, err := s.GetVoteAccounts(t.Context(), params)
	require.NoError(t, err)
	require.Len(t, first.Current, 1)
	first.Current[0].EpochCredits[0][1] = 999
	first.Current[0].NodePubkey = "mutated"
	next, err := s.GetVoteAccounts(t.Context(), params)
	require.NoError(t, err)
	require.Equal(t, uint64(10), next.Current[0].EpochCredits[0][1])
	require.Equal(t, (solana.PublicKey{2}).String(), next.Current[0].NodePubkey)
	record := s.voteRecords.records[solana.PublicKey{1}]
	// Root-relative classification is not cached with the account record.
	_, err = s.GetVoteAccounts(t.Context(), mustRawParams(t, []interface{}{map[string]interface{}{"delinquentSlotDistance": 0}}))
	require.NoError(t, err)
	_, err = s.acctsDb.CommitBatch([]accounts.SlotDelta{{Slot: 90, Delta: []*accounts.Account{cacheStakeAccount(t, 21, 1, 200, math.MaxUint64, math.MaxUint64)}}}, 90, nil, nil)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err = s.GetVoteAccounts(ctx, params)
	require.ErrorIs(t, err, context.DeadlineExceeded, "cached records must not bypass rooted publication")
	s.SetRootedBankState(90, 90, 0)
	next, err = s.GetVoteAccounts(t.Context(), mustRawParams(t, []interface{}{map[string]interface{}{"delinquentSlotDistance": 20}}))
	require.NoError(t, err)
	require.Empty(t, next.Current)
	require.Len(t, next.Delinquent, 1)
	require.Equal(t, uint64(200), next.Delinquent[0].ActivatedStake)
	require.Same(t, record, s.voteRecords.records[solana.PublicKey{1}])
}
