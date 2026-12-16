package rewards

import (
	"io"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestStakeRewardRecipientEligibility(t *testing.T) {
	key, voter := solana.PublicKey{3}, solana.PublicKey{5}
	st := &sealevel.StakeStateV2{Status: sealevel.StakeStateV2StatusStake}
	st.Stake.Stake.Delegation = sealevel.Delegation{VoterPubkey: voter, StakeLamports: 2_000_000}
	live := &accounts.Account{Key: key, Owner: addresses.StakeProgramAddr, Lamports: 3_000_000, Data: make([]byte, 200)}
	require.NoError(t, sealevel.MarshalStakeStakeInto(st, live.Data))
	closed := live.Clone()
	closed.Lamports = 0
	foreign := live.Clone()
	foreign.Owner = solana.PublicKey{11}
	records := []PartitionRewardRecord{{StakePubkey: key, VotePubkey: voter, StakeLamports: 2_000_000, CreditsObserved: 15, RewardLamports: 7}}
	for name, acct := range map[string]*accounts.Account{"funded": live, "drained": closed, "reassigned": foreign} {
		for _, kind := range []string{"single", "batch"} {
			t.Run(name+"/"+kind, func(t *testing.T) {
				before := acct.Clone()
				var cfg StakeRewardDistributionConfig
				load := func(solana.PublicKey) (*accounts.Account, error) { return acct, nil }
				if kind == "batch" {
					cfg.BatchLoader = func([]solana.PublicKey) ([]*accounts.Account, error) { return []*accounts.Account{acct}, nil }
				}
				updated, _, paid, burned, _ := DistributeStakingRewardsFromRecords(nil, records, 11, load, nil, cfg)
				require.Equal(t, before, acct)
				require.Equal(t, uint64(7), paid+burned)
				if acct == live {
					require.Equal(t, uint64(7), paid)
					require.Equal(t, acct.Lamports+7, updated[0].Lamports)
				} else {
					require.Zero(t, paid)
					require.Nil(t, updated[0])
				}
			})
		}
	}
}

func TestStakeRewardReadErrorStopsDistribution(t *testing.T) {
	records := []PartitionRewardRecord{{StakePubkey: solana.PublicKey{12}, RewardLamports: 7}}
	require.Panics(t, func() {
		DistributeStakingRewardsFromRecords(nil, records, 12, func(solana.PublicKey) (*accounts.Account, error) {
			return nil, io.ErrUnexpectedEOF
		}, nil, StakeRewardDistributionConfig{})
	})
}
