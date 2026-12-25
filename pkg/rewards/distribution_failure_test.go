package rewards

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// The worker pool swallows a panic, so a failure inside a worker has to reach
// the caller some other way: returning normally would leave a reward unpaid.
func TestDistributionReportsWorkerFailures(t *testing.T) {
	disk := errors.New("disk read failed")
	for _, tc := range []struct {
		name   string
		loader RewardAccountLoader
		want   string
	}{
		{"read error", func(solana.PublicKey) (*accounts.Account, error) { return nil, disk }, disk.Error()},
		{"no account and no error", func(solana.PublicKey) (*accounts.Account, error) { return nil, nil }, "nil"},
		{"panic", func(solana.PublicKey) (*accounts.Account, error) { panic("broken loader") }, "broken loader"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spool := NewPartitionedSpoolWriters(t.TempDir(), 10, 1)
			for i := byte(1); i <= 3; i++ {
				require.NoError(t, spool.WriteRecord(&SpoolRecord{StakePubkey: solana.PublicKey{i}, RewardLamports: 5}))
			}
			require.NoError(t, spool.Close())
			updated, parents, paid, burned, _, err := DistributeStakingRewardsFromSpool(
				&accountsdb.AccountsDb{}, spool.SpoolDir(), spool.Slot(), 0, 11, tc.loader, nil, StakeRewardDistributionConfig{})
			require.ErrorContains(t, err, tc.want)
			require.Empty(t, updated)
			require.Empty(t, parents)
			require.Zero(t, paid)
			require.Zero(t, burned)

			reward := &atomic.Uint64{}
			reward.Store(5)
			defer func() {
				failure, ok := recover().(error)
				require.True(t, ok, "voting distribution must not return")
				require.ErrorContains(t, failure, tc.want)
			}()
			DistributeVotingRewards(&accountsdb.AccountsDb{}, map[solana.PublicKey]*atomic.Uint64{{1}: reward}, 11, tc.loader)
		})
	}
}

// A missing stake account still burns its reward and pays the others.
func TestStakingDistributionBurnsMissingAccount(t *testing.T) {
	spool := NewPartitionedSpoolWriters(t.TempDir(), 10, 1)
	require.NoError(t, spool.WriteRecord(&SpoolRecord{StakePubkey: solana.PublicKey{1}, RewardLamports: 5}))
	require.NoError(t, spool.Close())
	_, _, paid, burned, _, err := DistributeStakingRewardsFromSpool(
		&accountsdb.AccountsDb{}, spool.SpoolDir(), spool.Slot(), 0, 11,
		func(solana.PublicKey) (*accounts.Account, error) { return nil, accountsdb.ErrNoAccount }, nil, StakeRewardDistributionConfig{})
	require.NoError(t, err)
	require.Zero(t, paid)
	require.Equal(t, uint64(5), burned)
}
