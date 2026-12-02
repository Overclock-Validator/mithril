package consensus

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/alpenglow"
	"github.com/Overclock-Validator/mithril/pkg/rewardcerts"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestDurableRootPreservesPendingRewardVotes(t *testing.T) {
	const rewardSlot = uint64(100)
	const leaderSlot = rewardSlot + rewardcerts.SlotsForReward
	const rootSlot = leaderSlot - 1
	const expiredSlot = rootSlot - rewardcerts.SlotsForReward

	identity := voterTestKey(11)
	engine, err := NewEngine(Config{
		AlpenglowIdentity:     identityHolder(t, identity),
		AlpenglowShredVersion: 0x1234,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	set := voterTestValidatorSet(t, identity, identity, solana.PublicKey{1})
	engine.SetAlpenglowEpochLookup(func(uint64) uint64 { return set.Epoch })
	require.NoError(t, engine.SetAlpenglowValidatorSet(set))
	engine.SetAlpenglowRoot(alpenglow.BlockID{Slot: expiredSlot - 1, Hash: solana.Hash{8}})

	builder := rewardcerts.NewBuilder(rewardcerts.BuilderConfig{BeforeBuild: engine.FlushAlpenglowRewardVotes})
	var rewardVotes []alpenglow.VoteMessageKey
	engine.SetRewardVoteHook(func(vote alpenglow.VerifiedVote) {
		rewardVotes = append(rewardVotes, vote.Message.Key())
		builder.AddVerifiedVote(vote)
	})
	var consensusVotes []alpenglow.VoteMessageKey
	engine.SetVerifiedVoteHook(func(vote alpenglow.VerifiedVote) {
		consensusVotes = append(consensusVotes, vote.Message.Key())
	})

	signedMessage := func(vote alpenglow.Vote, rank uint16) alpenglow.Message {
		peer := signedVerifiedVoterPeerVote(t, engine, set, voterTestKey(byte(20+rank)), rank, vote)
		return alpenglow.NewVoteMessage(vote, peer.Message.Signature, rank)
	}
	buffered := signedMessage(alpenglow.NewNotarizationVote(rewardSlot, solana.Hash{1}), 1)
	engine.observeVotorMessage(buffered)
	engine.observeVotorMessage(signedMessage(alpenglow.NewSkipVote(expiredSlot), 1))
	require.Equal(t, 2, engine.certPool.Snapshot().PendingTotal, "low-stake votes should await lazy verification")

	engine.PruneAlpenglowBefore(rootSlot)
	require.Equal(t, rootSlot, engine.ensurePool().Snapshot().RootSlot)
	require.Equal(t, 1, engine.certPool.Snapshot().PendingTotal, "only the still payable reward slot should remain buffered")
	late := signedMessage(alpenglow.NewSkipVote(rewardSlot), 2)
	engine.observeVotorMessage(late)
	engine.observeVotorMessage(signedMessage(alpenglow.NewFinalizationVote(rewardSlot), 1))
	engine.observeVotorMessage(signedMessage(alpenglow.NewSkipVote(expiredSlot), 2))
	forged := signedMessage(alpenglow.NewNotarizationVote(rewardSlot+1, solana.Hash{1}), 2)
	forged.Vote.Vote.Slot = rewardSlot
	engine.observeVotorMessage(forged)

	engine.FlushAlpenglowRewardVotes(expiredSlot)
	certificates := builder.BuildForLeaderSlot(leaderSlot)
	require.ElementsMatch(t, []alpenglow.VoteMessageKey{buffered.Vote.Key(), late.Vote.Key()}, rewardVotes)
	require.Empty(t, consensusVotes, "rooted reward votes must not reach consensus consumers")
	snapshot := engine.ensurePool().Snapshot()
	require.Equal(t, rootSlot, snapshot.RootSlot)
	require.Zero(t, snapshot.TrackedSlots)
	require.Zero(t, snapshot.Certificates)
	require.NoError(t, engine.AlpenglowSafetyError())

	validated, err := rewardcerts.ValidateRewardCertificates(leaderSlot, certificates.Skip, certificates.Notar, set, engine.shredVersion)
	require.NoError(t, err)
	require.NotNil(t, validated)
	require.Equal(t, rewardSlot, validated.RewardSlot)
	require.Len(t, validated.Validators, 2)
	require.Contains(t, validated.Validators, set.Validators[1].VoteAccount)
	require.Contains(t, validated.Validators, set.Validators[2].VoteAccount)

	engine.PruneAlpenglowBefore(leaderSlot)
	engine.observeVotorMessage(signedMessage(alpenglow.NewSkipVote(rewardSlot), 1))
	engine.FlushAlpenglowRewardVotes(rewardSlot)
	require.Len(t, rewardVotes, 2, "votes expire once their reward block's slot is rooted")
	require.Zero(t, engine.certPool.Snapshot().Slots)
}
