package rewards

import (
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestParityRewardWorkerPanic(t *testing.T) {
	good, bad := solana.PublicKey{80}, solana.PublicKey{81}
	for _, kind := range []string{"staking", "voting"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				parent := &accounts.Account{Key: good, Owner: addresses.VoteProgramAddr, Lamports: 1_000_000, Data: []byte{}}
				if kind == "staking" {
					parent.Owner = addresses.StakeProgramAddr
					parent.Data = make([]byte, 200)
					state := &sealevel.StakeStateV2{Status: sealevel.StakeStateV2StatusStake}
					require.NoError(t, sealevel.MarshalStakeStakeInto(state, parent.Data))
				}
				before := parent.Clone()
				release := make(chan struct{})
				caller := make(chan any, 1)
				var started, failed bool
				load := func(key solana.PublicKey) (*accounts.Account, error) {
					if key == bad {
						failed = true
						panic("synthetic loader failure")
					}
					started = true
					<-release
					return parent, nil
				}
				go func() {
					defer func() { caller <- recover() }()
					if kind == "staking" {
						records := []PartitionRewardRecord{{StakePubkey: good, RewardLamports: 5}, {StakePubkey: bad, RewardLamports: 7}}
						DistributeStakingRewardsFromRecords(nil, records, 12, load, nil, StakeRewardDistributionConfig{})
					} else {
						commissions := map[solana.PublicKey]*atomic.Uint64{good: {}, bad: {}}
						commissions[good].Store(5)
						commissions[bad].Store(7)
						DistributeVotingRewards(nil, commissions, 12, load)
					}
				}()

				// Let one task panic while its sibling is still reading the parent.
				synctest.Wait()
				waiting := started && failed && len(caller) == 0
				close(release)
				cause := <-caller
				require.True(t, waiting, "the caller must wait for all in-flight reward tasks")
				err, ok := cause.(error)
				require.True(t, ok, "expected a worker failure, got %v", cause)
				require.EqualError(t, err, fmt.Sprintf("%s reward worker for %s at slot 12 panicked: synthetic loader failure", kind, bad))
				require.Equal(t, before, parent)
			})
		})
	}
}

func TestRewardBatchLoaderFailures(t *testing.T) {
	records := []PartitionRewardRecord{{StakePubkey: solana.PublicKey{81}, RewardLamports: 7}}
	distribute := func(batch RewardAccountBatchLoader) {
		DistributeStakingRewardsFromRecords(nil, records, 12, nil, nil, StakeRewardDistributionConfig{BatchLoader: batch})
	}
	require.PanicsWithValue(t, "synthetic batch failure", func() {
		distribute(func([]solana.PublicKey) ([]*accounts.Account, error) {
			panic("synthetic batch failure")
		})
	})
	require.PanicsWithError(t, "spool distribution: batch load 1 accounts in slot 12 failed: unexpected EOF", func() {
		distribute(func([]solana.PublicKey) ([]*accounts.Account, error) {
			return nil, io.ErrUnexpectedEOF
		})
	})
	require.PanicsWithError(t, "spool distribution: batch load returned 0 accounts for 1 records in slot 12", func() {
		distribute(func([]solana.PublicKey) ([]*accounts.Account, error) {
			return nil, nil
		})
	})
}
