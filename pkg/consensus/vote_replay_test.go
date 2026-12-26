package consensus

import (
	"crypto/ed25519"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/alpenglow"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// After every validator stopped, only their recorded votes can rebuild the
// certificates between the durable root and the newest ParentReady.
func TestReplayVotesFromRootRebuildsCertificates(t *testing.T) {
	for _, replayVotes := range []bool{true, false} {
		identity, authorized := voterTestKey(91), voterTestKey(92)
		voteAccount := solana.PublicKey(voterTestKey(93).Public().(ed25519.PublicKey))
		set := voterTestValidatorSet(t, identity, authorized, voteAccount)
		set.Validators, set.TotalStake = set.Validators[:1], set.Validators[0].Stake
		root := alpenglow.BlockID{Slot: 39, Hash: solana.Hash{0x39}}
		dir := t.TempDir()
		history := alpenglow.NewVoteHistory(solana.PublicKey(identity.Public().(ed25519.PublicKey)), root.Slot)
		for slot := uint64(40); slot < 44; slot++ {
			require.NoError(t, history.AddVote(alpenglow.NewSkipVote(slot)))
		}
		history.AddParentReady(48, alpenglow.BlockID{Slot: 46, Hash: solana.Hash{0x46}})
		require.NoError(t, alpenglow.SaveVoteHistory(dir, history, identity))

		engine, err := NewEngine(Config{AlpenglowShredVersion: 0x1234, AlpenglowIdentity: identityHolder(t, identity)})
		require.NoError(t, err)
		t.Cleanup(func() { _ = engine.Close() })
		engine.SetAlpenglowEpochLookup(func(uint64) uint64 { return set.Epoch })
		require.NoError(t, engine.SetAlpenglowValidatorSet(set))
		engine.SetAlpenglowRoot(root)
		require.NoError(t, engine.EnableVoting(VotingConfig{
			AuthorizedVoter:     authorized,
			VoteAccount:         voteAccount,
			HistoryDir:          dir,
			EpochForSlot:        func(uint64) uint64 { return set.Epoch },
			Peers:               func([]alpenglow.ValidatorStake) []alpenglow.VotorPeer { return nil },
			ReadyToVote:         func(uint64) bool { return true },
			ReplayVotesFromRoot: replayVotes,
		}))
		if !replayVotes {
			require.Equal(t, uint64(46), engine.alpenglowVoteActionFloor())
			continue
		}
		require.Equal(t, root.Slot, engine.alpenglowVoteActionFloor())
		require.Eventually(t, func() bool {
			return engine.SkipCertifiedAt(40) && engine.SkipCertifiedAt(43)
		}, 5*time.Second, 5*time.Millisecond)
		require.NoError(t, engine.AlpenglowSafetyError())
	}
}
