package replay

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// A vote account that cannot be read is not a closed one: leaving it out would
// compute the epoch's stakes without it.
func TestVoteAccountReadFailureIsNotAMissingAccount(t *testing.T) {
	db, _, _ := epochScanReuseFixture(t, 3)
	rebuild := func(key solana.PublicKey) error {
		return RebuildVoteCacheFromAccountsDB(db, 101, map[solana.PublicKey]uint64{key: 1}, 1)
	}

	err := rebuild(solana.PublicKey{43})
	require.Error(t, err)
	require.NotErrorIs(t, err, errVoteAccountRead, "a closed account is only missing")

	vote := solana.PublicKey{44}
	data, err := sealevel.MarshalVersionedVoteState(&sealevel.VoteStateVersions{Type: sealevel.VoteStateVersionV4, V4: sealevel.VoteState4{NodePubkey: vote}})
	require.NoError(t, err)
	seedDurableAccounts(t, db, []*accounts.Account{{Key: vote, Owner: addresses.VoteProgramAddr, Lamports: 1, Data: data}}, 101)
	t.Cleanup(func() { global.DeleteVoteCacheItem(vote) })
	require.NoError(t, rebuild(vote))

	err = rebuildVoteCacheFromAccountsDB(replayEpochBoundary(db), 101, map[solana.PublicKey]uint64{vote: 1}, 1, func(solana.PublicKey, *accounts.Account) { panic("broken vote account") })
	require.ErrorIs(t, err, errVoteAccountRead)
	require.ErrorContains(t, err, "broken vote account")

	db.CommonAcctsCache.Clear()
	db.VoteAcctCache.Clear()
	files, err := filepath.Glob(filepath.Join(db.AcctsDir, "*"))
	require.NoError(t, err)
	for _, f := range files {
		require.NoError(t, os.RemoveAll(f))
	}
	require.ErrorIs(t, rebuild(vote), errVoteAccountRead)

	// The boundary must not go on without its stake.
	defer func() {
		cause, _ := recover().(error)
		require.ErrorIs(t, cause, errVoteAccountRead)
	}()
	stakes := map[solana.PublicKey]uint64{vote: 1}
	updateEpochStakesAndRefreshVoteCache(1, &block.Block{Slot: 102}, replayEpochBoundary(db), 101,
		&BoundaryStakeScanResult{VoteAcctStakes: stakes, EffectiveStakes: stakes},
		features.NewFeaturesDefault(), &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 432000})
}
