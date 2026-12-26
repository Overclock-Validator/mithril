package consensus

import (
	"context"
	"crypto/ed25519"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/alpenglow"
	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// Four equal validators with one offline hold 75% of the stake, enough for slow
// finality. Each live node hears only two peers (50%), so it finalizes only if
// its own vote counts when deciding whether the peers' votes are worth
// verifying.
func TestSlowFinalityCountsOwnVote(t *testing.T) {
	const slot = uint64(40)
	for name, peersFinalizeFirst := range map[string]bool{
		"own finalize vote arrives last":  true,
		"peer finalize votes arrive last": false,
	} {
		t.Run(name, func(t *testing.T) {
			identity, authorized := voterTestKey(51), voterTestKey(52)
			voteAccount := solana.PublicKey(voterTestKey(53).Public().(ed25519.PublicKey))
			set := voterTestValidatorSet(t, identity, authorized, voteAccount)
			peerKeys := []ed25519.PrivateKey{voterTestKey(21), voterTestKey(22), voterTestKey(23)}
			offline, err := alpenglow.DeriveBLSSigner(peerKeys[2])
			require.NoError(t, err)
			set.Validators = append(set.Validators, alpenglow.ValidatorStake{
				Rank:                3,
				VoteAccount:         solana.PublicKey(voterTestKey(33).Public().(ed25519.PublicKey)),
				NodePubkey:          solana.PublicKey(voterTestKey(43).Public().(ed25519.PublicKey)),
				BlsPubkeyCompressed: offline.PublicKeyCompressed(),
			})
			for i := range set.Validators {
				set.Validators[i].Stake = 25
			}
			root := alpenglow.BlockID{Slot: slot - 1, Hash: solana.Hash{0x39}}
			historyDir := t.TempDir()

			engine, err := NewEngine(Config{AlpenglowShredVersion: 0x1234, AlpenglowIdentity: identityHolder(t, identity)})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, engine.Close()) })
			engine.SetAlpenglowEpochLookup(func(uint64) uint64 { return set.Epoch })
			require.NoError(t, engine.SetAlpenglowValidatorSet(set))
			engine.SetAlpenglowRoot(root)
			require.NoError(t, engine.EnableVoting(VotingConfig{
				AuthorizedVoter: authorized,
				VoteAccount:     voteAccount,
				HistoryDir:      historyDir,
				EpochForSlot:    func(uint64) uint64 { return set.Epoch },
				Peers:           func([]alpenglow.ValidatorStake) []alpenglow.VotorPeer { return nil },
				ReadyToVote:     func(uint64) bool { return true },
			}))
			history := func() *alpenglow.VoteHistory {
				h, err := alpenglow.LoadVoteHistory(historyDir, solana.PublicKey(identity.Public().(ed25519.PublicKey)))
				require.NoError(t, err)
				return h
			}
			receive := func(vote alpenglow.Vote) {
				payload, err := alpenglow.EncodeVotePayloadToSign(vote, 0x1234)
				require.NoError(t, err)
				for i, key := range peerKeys[:2] {
					signer, err := alpenglow.DeriveBLSSigner(key)
					require.NoError(t, err)
					signature, err := signer.Sign(payload)
					require.NoError(t, err)
					engine.admitVotorMessage(alpenglow.Message{Vote: &alpenglow.VoteMessage{Vote: vote, Signature: signature, Rank: uint16(i + 1)}})
				}
			}

			blockID := solana.Hash{0x40}
			if peersFinalizeFirst {
				receive(alpenglow.NewFinalizationVote(slot))
			}
			require.NoError(t, engine.ObserveBlock(context.Background(), BlockObservation{Source: "test", Block: &block.Block{
				Slot:                      slot,
				ParentSlot:                root.Slot,
				AlpenglowBlockID:          [32]byte(blockID),
				HasAlpenglowBlockID:       true,
				AlpenglowParentBlockID:    [32]byte(root.Hash),
				HasAlpenglowParentBlockID: true,
			}}))
			require.NoError(t, engine.OnReplayResult(context.Background(), SlotReplayResult{Slot: slot, Source: "test"}))
			receive(alpenglow.NewNotarizationVote(slot, blockID))
			require.Eventually(t, func() bool { return history().IsOver(slot) }, 5*time.Second, 5*time.Millisecond, "no own finalize vote")
			if !peersFinalizeFirst {
				receive(alpenglow.NewFinalizationVote(slot))
			}

			require.Eventually(t, func() bool {
				return engine.ensureChain().Snapshot().LatestDirectFinalizedBlock.Slot == slot
			}, 2*time.Second, 5*time.Millisecond, "75%% of the stake voted to finalize slot %d", slot)
			require.NoError(t, engine.AlpenglowSafetyError())
		})
	}
}
