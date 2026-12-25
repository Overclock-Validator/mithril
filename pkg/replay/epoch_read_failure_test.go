package replay

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// An account that cannot be read is not a closed account: leaving it out would
// compute the epoch's stakes without it.
func TestEpochStakeReadFailureIsNotAMissingAccount(t *testing.T) {
	db, _, _ := epochScanReuseFixture(t, 3)
	visit := func(solana.PublicKey, *sealevel.Delegation, uint64) {}
	stored, closed := solana.PublicKey{0xa0}, solana.PublicKey{43}
	rebuild := func(key solana.PublicKey) error {
		return RebuildVoteCacheFromAccountsDB(db, 100, map[solana.PublicKey]uint64{key: 1}, 1)
	}

	global.EnqueuePendingStakePubkey(101, closed)
	n, err := global.StreamStakeAccounts(db, 100, visit)
	require.NoError(t, err, "a closed account is skipped")
	require.Equal(t, 3, n)
	err = rebuild(closed)
	require.Error(t, err)
	require.NotErrorIs(t, err, errVoteAccountRead)

	_, err = global.StreamStakeAccounts(db, 100, func(solana.PublicKey, *sealevel.Delegation, uint64) { panic("broken visitor") })
	require.ErrorContains(t, err, "broken visitor")

	// A panic is not a missing account either.
	vote := solana.PublicKey{44}
	data, err := sealevel.MarshalVersionedVoteState(&sealevel.VoteStateVersions{Type: sealevel.VoteStateVersionV4, V4: sealevel.VoteState4{NodePubkey: vote}})
	require.NoError(t, err)
	seedDurableAccounts(t, db, []*accounts.Account{{Key: vote, Owner: addresses.VoteProgramAddr, Lamports: 1, Data: data}}, 101)
	t.Cleanup(func() { global.DeleteVoteCacheItem(vote) })
	require.NoError(t, rebuild(vote))
	err = rebuildVoteCacheFromAccountsDB(db, 101, map[solana.PublicKey]uint64{vote: 1}, 1, func(solana.PublicKey, *accounts.Account) { panic("broken vote account") })
	require.ErrorIs(t, err, errVoteAccountRead)
	require.ErrorContains(t, err, "broken vote account")

	db.CommonAcctsCache.Clear()
	files, err := filepath.Glob(filepath.Join(db.AcctsDir, "*"))
	require.NoError(t, err)
	for _, f := range files {
		require.NoError(t, os.RemoveAll(f))
	}
	_, err = global.StreamStakeAccounts(db, 100, visit)
	require.ErrorContains(t, err, "reading stake account")
	require.ErrorIs(t, rebuild(stored), errVoteAccountRead)
}
