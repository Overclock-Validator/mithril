package alpenglow

import (
	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// newLocalVotePool returns a pool over four equal validators and a function
// that counts rank's own vote the way the voting engine does.
func newLocalVotePool(t *testing.T) (pool *CertPool, set ValidatorSet, peer func(Vote, uint16), local func(Vote, uint16), certs *[]Certificate, sunk *[]VerifiedVote) {
	t.Helper()
	set, keys := testBLSValidatorSet(100, 25, 25, 25, 25)
	verifier := NewCertificateVerifier()
	require.NoError(t, verifier.SetValidatorSet(set))
	certs, sunk = new([]Certificate), new([]VerifiedVote)
	pool = NewCertPool(DefaultCertPoolConfig(), verifier, func(c Certificate) { *certs = append(*certs, c) })
	pool.SetEpochLookup(func(uint64) uint64 { return set.Epoch })
	pool.SetVerifiedVoteSink(func(v VerifiedVote) { *sunk = append(*sunk, v) })
	pool.NoteLiveSlot(2000)
	peer = func(vote Vote, rank uint16) { addVote(t, pool, vote, rank, keys[rank]) }
	local = func(vote Vote, rank uint16) {
		msg := VoteMessage{Vote: vote, Rank: rank, Signature: signTestVote(t, vote, keys[rank])}
		result, err := verifier.VerifyVoteMessageForEpoch(set.Epoch, msg)
		require.NoError(t, err)
		pool.AddLocalVote(VerifiedVote{Message: msg, Result: result, Local: true})
	}
	return
}

func TestCertPoolCountsLocalVoteTowardQuorum(t *testing.T) {
	vote := NewFinalizationVote(700)
	for name, order := range map[string][]uint16{"local first": {0, 1, 2}, "local between": {1, 0, 2}, "local last": {1, 2, 0}} {
		t.Run(name, func(t *testing.T) {
			_, set, peer, local, certs, sunk := newLocalVotePool(t)
			for i, rank := range order {
				require.Empty(t, *sunk, "votes verified with %d of 4 validators", i)
				if rank == 0 {
					local(vote, rank)
				} else {
					peer(vote, rank)
				}
			}
			require.Len(t, *certs, 1)
			require.Equal(t, CertificateFinalize, (*certs)[0].Type)
			_, result, err := verifyCertificateWithSet(set, (*certs)[0], true)
			require.NoError(t, err)
			require.EqualValues(t, 75, result.IncludedStake)
			// The consensus pool already holds the local vote.
			require.Len(t, *sunk, 2)
			for _, v := range *sunk {
				require.NotZero(t, v.Message.Rank)
			}
		})
	}
}

func TestCertPoolLocalVoteCountsOnce(t *testing.T) {
	pool, _, peer, local, certs, sunk := newLocalVotePool(t)
	vote := NewFinalizationVote(700)
	local(vote, 0)
	local(vote, 0)
	peer(vote, 0) // the same vote coming back from a peer
	peer(vote, 1)
	require.Empty(t, *certs, "two validators are not a quorum")
	require.Empty(t, *sunk)

	// A vote without a matching verified signature is not counted.
	msg := VoteMessage{Vote: vote, Rank: 2, Signature: make([]byte, BLSSignatureSize)}
	pool.AddLocalVote(VerifiedVote{Message: msg, Result: VoteVerifyResult{Epoch: 1, Rank: 2, Stake: 25, TotalStake: 100}, Local: true})
	require.Empty(t, *certs)
	require.Empty(t, *sunk)

	// Nor is one at or below the finalized floor.
	pool.ObserveFloor(700)
	local(NewFinalizationVote(700), 0)
	require.Zero(t, pool.Snapshot().Slots)
}

func TestCertPoolLocalVoteCountsTowardFallbackTriggers(t *testing.T) {
	_, _, peer, local, _, sunk := newLocalVotePool(t)
	hash := solana.Hash{7}
	local(NewNotarizationVote(700, hash), 0)
	require.Empty(t, *sunk)
	// 50% including this node passes the 40% safe-to-notar trigger; the peer's
	// 25% alone does not.
	peer(NewNotarizationVote(700, hash), 1)
	require.Len(t, *sunk, 1)
}
