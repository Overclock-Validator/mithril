package rpcserver

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/leaderschedule"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestGetLeaderScheduleKeysBySelectedVoteAccount(t *testing.T) {
	epochSchedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32}
	const epoch = 13
	firstSlot := epochSchedule.FirstSlotInEpoch(epoch)
	node := solana.PublicKey{31}
	other := solana.PublicKey{32}
	votes := map[solana.PublicKey]*epochstakes.VoteAccount{
		{41}: {NodePubkey: node},
		{42}: {NodePubkey: node},
		{43}: {NodePubkey: other},
	}
	schedule := leaderschedule.New(votes, map[solana.PublicKey]uint64{{41}: 100, {42}: 100, {43}: 100}, epochSchedule, epoch, 32, 1)
	global.SetLeaderScheduleForEpoch(epoch, schedule)
	t.Cleanup(func() { global.SetLeaderScheduleForEpoch(epoch, nil) })
	server := &RpcServer{epochSchedule: epochSchedule}
	server.SetRootedBankState(firstSlot, firstSlot, 0)
	for _, identity := range []string{"", node.String(), other.String()} {
		config := map[string]interface{}{"keyByVoteAccount": true}
		if identity != "" {
			config["identity"] = identity
		}
		want := make(map[string][]uint64)
		for index := uint64(0); index < 32; index++ {
			leader, vote, ok := schedule.LeaderForSlotWithVoteAccount(firstSlot + index)
			require.True(t, ok)
			if identity == "" || leader.String() == identity {
				want[vote.String()] = append(want[vote.String()], index)
			}
		}
		got, err := server.GetLeaderSchedule(t.Context(), mustRawParams(t, []interface{}{nil, config}))
		require.NoError(t, err)
		require.Equal(t, want, got)
		if identity == node.String() {
			require.Len(t, got, 2, "two vote accounts sharing an identity must stay distinct")
		}
	}
	missing := solana.PublicKey{9}.String()
	params := mustRawParams(t, []interface{}{nil, map[string]interface{}{"keyByVoteAccount": true, "identity": missing}})
	got, err := server.GetLeaderSchedule(t.Context(), params)
	require.EqualError(t, err, "Node "+missing+" was not in the leader schedule for specified epoch")
	require.ErrorAs(t, err, new(leaderScheduleIdentityNotFound))
	require.Nil(t, got)
	global.SetLeaderScheduleForEpoch(epoch, leaderschedule.NewLeaderScheduleFromKeyedSlots(map[solana.PublicKey][]uint64{node: {0}}, firstSlot))
	got, err = server.GetLeaderSchedule(t.Context(), params)
	require.ErrorContains(t, err, "vote-account leader schedule unavailable")
	require.Nil(t, got, "node-keyed compatibility schedules must not invent vote accounts")
	global.SetLeaderScheduleForEpoch(epoch, nil)
	got, err = server.GetLeaderSchedule(t.Context(), params)
	require.NoError(t, err)
	require.Nil(t, got, "missing epochs keep the standard null result")
}
