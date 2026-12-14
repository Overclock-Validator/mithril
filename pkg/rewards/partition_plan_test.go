package rewards

import (
	"os"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func testReusableRewardPlan(t *testing.T) *PartitionedRewardPlan {
	t.Helper()
	spool := NewPartitionedSpoolWriters(t.TempDir(), 100, 2)
	require.NoError(t, spool.WriteRecord(&SpoolRecord{StakePubkey: solana.PublicKey{1}, RewardLamports: 7}))
	require.NoError(t, spool.Close())
	p, err := NewPartitionedRewardPlan(spool.SpoolDir(), spool.Slot(), sealevel.SysvarEpochRewards{Active: true, NumPartitions: 2, TotalRewards: 7}, nil)
	require.NoError(t, err)
	return p
}

func TestRewardPlanDistinguishesMissingAndEmptyPartitions(t *testing.T) {
	p := testReusableRewardPlan(t)
	loader := func(solana.PublicKey) (*accounts.Account, error) { return nil, accountsdb.ErrNoAccount }
	_, _, paid, burned, _, err := p.Distribute(nil, 1, 101, loader, StakeRewardDistributionConfig{})
	require.NoError(t, err, "a partition recorded empty is legitimate")
	require.Zero(t, paid)
	require.Zero(t, burned)
	require.NoError(t, os.Remove(partitionFilePath(p.spoolDir, p.spoolSlot, 0)))
	_, _, _, _, _, err = p.Distribute(nil, 0, 101, loader, StakeRewardDistributionConfig{})
	require.Error(t, err, "a lost nonempty partition must not silently distribute zero rewards")
}

func TestRewardPlanRetirementWaitsForSpeculativeReaders(t *testing.T) {
	p := testReusableRewardPlan(t)
	reading, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, _, _, _, _, err := p.Distribute(nil, 0, 101, func(solana.PublicKey) (*accounts.Account, error) {
			close(reading)
			<-release
			return nil, accountsdb.ErrNoAccount
		}, StakeRewardDistributionConfig{})
		done <- err
	}()
	<-reading
	retired := make(chan struct{})
	go func() { p.Retire(); close(retired) }()
	select {
	case <-retired:
		t.Fatal("retired a plan with an active producer reader")
	case <-time.After(10 * time.Millisecond):
	}
	_, err := os.Stat(partitionFilePath(p.spoolDir, p.spoolSlot, 0))
	require.NoError(t, err)
	close(release)
	require.NoError(t, <-done)
	<-retired
	_, err = os.Stat(p.spoolDir)
	require.True(t, os.IsNotExist(err))
	p.Discard() // cleanup is idempotent across durable/abandoned ownership paths
}

func TestInMemoryRewardPlanDistributeBatchAndRetirement(t *testing.T) {
	key := solana.PublicKey{42}
	voter := solana.PublicKey{7}
	st := &sealevel.StakeStateV2{Status: sealevel.StakeStateV2StatusStake}
	st.Stake.Stake.Delegation = sealevel.Delegation{
		VoterPubkey:     voter,
		StakeLamports:   1_000_000,
		ActivationEpoch: 10,
	}
	st.Stake.Stake.CreditsObserved = 5
	data := make([]byte, 200)
	require.NoError(t, sealevel.MarshalStakeStakeInto(st, data))
	parent := &accounts.Account{Key: key, Owner: solana.MustPublicKeyFromBase58("Stake11111111111111111111111111111111111111"), Lamports: 2_000_000, Data: data}

	partitions := [][]PartitionRewardRecord{
		{{StakePubkey: key, VotePubkey: voter, StakeLamports: 1_000_000, CreditsObserved: 9, RewardLamports: 500}},
		nil,
	}
	plan, err := NewInMemoryPartitionedRewardPlan(partitions, sealevel.SysvarEpochRewards{Active: true, NumPartitions: 2, TotalRewards: 500}, map[solana.PublicKey]uint8{voter: 5})
	require.NoError(t, err)

	// Empty partition returns nil without error.
	u, p, paid, burned, _, err := plan.Distribute(nil, 1, 101, func(solana.PublicKey) (*accounts.Account, error) {
		return nil, accountsdb.ErrNoAccount
	}, StakeRewardDistributionConfig{})
	require.NoError(t, err)
	require.Nil(t, u)
	require.Nil(t, p)
	require.Zero(t, paid)
	require.Zero(t, burned)

	// Single-account loader and BatchLoader produce identical updates.
	singleUpdated, singleParents, singlePaid, singleBurned, singleComm, err := plan.Distribute(nil, 0, 101,
		func(pk solana.PublicKey) (*accounts.Account, error) {
			require.Equal(t, key, pk)
			return parent.Clone(), nil
		}, StakeRewardDistributionConfig{})
	require.NoError(t, err)

	batchUpdated, batchParents, batchPaid, batchBurned, batchComm, err := plan.Distribute(nil, 0, 101, nil,
		StakeRewardDistributionConfig{
			BatchLoader: func(keys []solana.PublicKey) ([]*accounts.Account, error) {
				require.Equal(t, []solana.PublicKey{key}, keys)
				return []*accounts.Account{parent.Clone()}, nil
			},
		})
	require.NoError(t, err)
	require.Equal(t, singlePaid, batchPaid)
	require.Equal(t, uint64(500), batchPaid)
	require.Equal(t, singleBurned, batchBurned)
	require.Equal(t, singleComm, batchComm)
	require.Equal(t, singleUpdated, batchUpdated)
	require.Equal(t, singleParents, batchParents)

	// Retirement clears partitions and refuses further Distribute calls.
	plan.Retire()
	_, _, _, _, _, err = plan.Distribute(nil, 0, 101, nil, StakeRewardDistributionConfig{})
	require.Error(t, err)
	plan.Discard()
}
