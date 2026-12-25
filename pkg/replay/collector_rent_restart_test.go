package replay

import (
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/fees"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// A closed external collector needs to be rent exempt after its first deposit.
// The 850,000 lamport commission falls between the old and new rent floors.
func TestCollectorRentRestartParity(t *testing.T) {
	const parentSlot, childSlot = uint64(7099), uint64(7100)
	const capitalization, commission = uint64(17_000_000_000), uint64(850_000)
	oldCache := sealevel.SysvarCache
	t.Cleanup(func() { sealevel.SysvarCache = oldCache })
	voter, collector := solana.PublicKey{96}, solana.PublicKey{95}
	prevVote := global.VoteCacheItem(voter)
	t.Cleanup(func() {
		if prevVote != nil {
			global.PutVoteCacheItem(voter, prevVote)
		} else {
			global.DeleteVoteCacheItem(voter)
		}
	})
	global.PutVoteCacheItem(voter, &sealevel.VoteStateVersions{Type: sealevel.VoteStateVersionV4, V4: sealevel.VoteState4{
		InflationRewardsCollector: collector, InflationRewardsCommissionBps: 10_000, EpochCredits: []sealevel.EpochCredits{{Epoch: 70, Credits: 100}},
	}})
	shards := [][]rewards.StakeDelegationRecord{{{
		Pubkey: solana.PublicKey{100}, AccountLamports: 1_003_000_000, DataLen: 200,
		Delegation: sealevel.Delegation{
			VoterPubkey: voter, StakeLamports: 1_000_000_000, ActivationEpoch: math.MaxUint64, DeactivationEpoch: math.MaxUint64,
		},
	}}}
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100, LeaderScheduleSlotOffset: 100}
	for _, tc := range []struct {
		name        string
		rate        uint64
		pending     bool
		relaxAndBPS bool
		expected    uint64
	}{
		{"before", 6960, false, true, 0},
		{"activation", 6960, true, true, commission},
		{"activation_without_relax_or_bps", 6960, true, false, commission},
		{"after", 6333, false, true, commission},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
			db, err := accountsdb.OpenDb(dir)
			require.NoError(t, err)
			db.InitCaches()
			t.Cleanup(db.CloseDb)
			rent := &sealevel.SysvarRent{LamportsPerUint8Year: tc.rate, ExemptionThreshold: 1.0}
			rentAccount := &accounts.Account{Key: sealevel.SysvarRentAddr, Lamports: 2_000_000, Data: rent.MustMarshal()}
			epochAccount := &accounts.Account{Key: sealevel.SysvarEpochRewardsAddr, Lamports: 2_000_000, Data: encodeEpochRewardsForTest(t, sealevel.SysvarEpochRewards{})}
			seed := []*accounts.Account{rentAccount, epochAccount}
			gates := []features.FeatureGate{
				features.EnablePartitionedEpochRewardsSuperfeature, features.VoteStateV4,
				features.CustomCommissionCollector, features.DeprecateRentExemptionThreshold,
			}
			if tc.relaxAndBPS {
				gates = append(gates, features.RelaxPostExecMinBalanceCheck, features.CommissionRateInBasisPoints)
			}
			if tc.rate == 6333 {
				gates = append(gates, features.SetLamportsPerByteTo6333)
			}
			var zero uint64
			active, err := features.MarshalFeatureAcct(&features.FeatureAcct{ActivatedAt: &zero})
			require.NoError(t, err)
			for _, gate := range gates {
				seed = append(seed, &accounts.Account{Key: gate.Address, Owner: a.FeatureAddr, Lamports: 2_000_000, Data: active})
			}
			if tc.pending {
				seed = append(seed, &accounts.Account{Key: features.SetLamportsPerByteTo6333.Address, Owner: a.FeatureAddr, Lamports: 2_000_000, Data: make([]byte, 9)})
			}
			seedDurableAccounts(t, db, seed, parentSlot)
			parentBank, err := sealevel.NewBankSysvars(parentSlot, rentAccount, epochAccount)
			require.NoError(t, err)
			parentFeatures, _, _ := scanAndEnableFeatures(replayEpochBoundary(db), &ReplayCtx{}, parentSlot, false)
			require.Equal(t, tc.rate == 6333, parentFeatures.IsActive(features.SetLamportsPerByteTo6333))
			type outcome struct {
				deposited, capitalized uint64
				records                int
			}
			run := func(path string, bank *sealevel.BankSysvars, staleCache bool) outcome {
				// 5% annual inflation, 100 slots per epoch and 100,000 slots per year.
				ctx := &ReplayCtx{Capitalization: capitalization, SlotsPerYear: 100_000, Inflation: rewards.Inflation{Initial: 0.05, Terminal: 0.05}}
				require.NoError(t, prepareEpochBoundaryFeatureScan(ctx, capitalization, parentSlot, bank, replayEpochBoundary(db)))
				f, _, _ := scanAndEnableFeatures(replayEpochBoundary(db), ctx, childSlot, true)
				ctx.CurrentFeatures = f
				require.Equal(t, tc.relaxAndBPS, f.IsActive(features.RelaxPostExecMinBalanceCheck))
				require.Equal(t, tc.relaxAndBPS, f.IsActive(features.CommissionRateInBasisPoints))
				for _, gate := range gates {
					require.True(t, f.IsActive(gate), gate.Name)
				}
				require.Equal(t, tc.rate == 6333 || tc.pending, f.IsActive(features.SetLamportsPerByteTo6333))
				child := &block.Block{ParentSlot: parentSlot, Slot: childSlot, Epoch: 71, BlockHeight: childSlot}
				parent := epochBoundaryParentCtx(db, child, 70, f)
				if bank != nil {
					parent.Features = parentFeatures
					require.NoError(t, parent.PublishBankSysvars(bank))
				}
				target := sealevel.SysvarCache.Rent.Sysvar.MinimumBalance(0)
				if staleCache {
					// Neither an activation nor an unchanged parent may be
					// replaced by another bank's global Rent.
					if tc.expected == 0 {
						sealevel.SysvarCache.Rent.Sysvar.LamportsPerUint8Year = 6333
					} else {
						sealevel.SysvarCache.Rent.Sysvar.LamportsPerUint8Year = 6960
					}
				}
				selected := fees.RentForSlot(parent)
				// Production appends the feature scan writes after handling rewards.
				_, writes, _, _ := beginPartitionedEpochRewardsDistributionFromShards(
					replayEpochBoundary(db), parent, &sealevel.SysvarStakeHistory{}, ctx, schedule,
					child, f, 71, childSlot, nil, nil, rewards.RewardCalculationMode{},
					child.EpochUpdatedAccts, shards,
				)
				result := outcome{capitalized: ctx.Capitalization - capitalization, records: len(child.Rewards)}
				for _, acct := range writes {
					if acct != nil && acct.Key == collector {
						result.deposited = acct.Lamports
					}
				}
				calculated := sealevel.SysvarCache.EpochRewards.Sysvar.DistributedRewards
				t.Logf("%s parentLookupMin=%d childMin=%d distributed=%d deposited=%d capDelta=%d records=%d", path, selected.MinimumBalance(0), target, calculated, result.deposited, result.capitalized, result.records)
				require.Equal(t, commission, calculated)
				return result
			}
			continuous := run("continuous", parentBank, false)
			synthetic := run("restart", nil, false)
			want := outcome{deposited: tc.expected, capitalized: tc.expected}
			if tc.expected > 0 {
				want.records = 1
			}
			require.Equal(t, want, synthetic, "the distribution bank's rent must apply")
			require.Equal(t, synthetic, continuous, "same bank and parent state must produce the same collector account, capitalization and reward records")
			require.Equal(t, want, run("restart_with_stale_cache", nil, true))
		})
	}
}

func TestBoundaryRewardRentPrecedence(t *testing.T) {
	const slot = uint64(71)
	oldCache := sealevel.SysvarCache
	t.Cleanup(func() { sealevel.SysvarCache = oldCache })
	account := func(rate uint64) *accounts.Account {
		rent := sealevel.SysvarRent{LamportsPerUint8Year: rate, ExemptionThreshold: 1}
		return &accounts.Account{Key: sealevel.SysvarRentAddr, Lamports: 2_000_000, Data: rent.MustMarshal()}
	}
	parent := &sealevel.SlotCtx{Slot: slot - 1}
	bank, err := sealevel.NewBankSysvars(parent.Slot, account(6960))
	require.NoError(t, err)
	require.NoError(t, parent.PublishBankSysvars(bank))
	ctx := &ReplayCtx{activatedRent: &rentActivation{
		slot: slot, rent: sealevel.SysvarRent{LamportsPerUint8Year: 6333, ExemptionThreshold: 1},
	}}
	explicit := &sealevel.SysvarRent{LamportsPerUint8Year: 5080, ExemptionThreshold: 1}
	check := func(targetSlot uint64, supplied *sealevel.SysvarRent, want uint64, staged ...*accounts.Account) {
		t.Helper()
		loader := epochRewardAccountLoader(nil, targetSlot, parent, staged)
		got, err := ctx.boundaryRewardRent(targetSlot, staged, supplied, loader)
		require.NoError(t, err)
		require.Equal(t, want, got.LamportsPerUint8Year)
	}
	check(slot, nil, 6333)
	check(slot, explicit, 5080)
	check(slot, explicit, 1322, account(2575), nil, account(1322))
	check(slot+1, nil, 6960) // An earlier activation cannot override a different bank.

	// Malformed staged Rent cannot fall through to an otherwise valid value.
	bad := []*accounts.Account{{Key: sealevel.SysvarRentAddr, Data: []byte{1}}}
	_, err = ctx.boundaryRewardRent(slot, bad, explicit, epochRewardAccountLoader(nil, slot, parent, bad))
	require.ErrorContains(t, err, "decode boundary Rent")

	// Retrying the same slot from a sibling parent discards tentative activations.
	require.NoError(t, prepareEpochBoundaryFeatureScan(ctx, 10_000_000, parent.Slot, bank, replayEpochBoundary(nil)))
	check(slot, nil, 6960)

	// Missing bank data must never silently select the global value.
	empty, err := sealevel.NewBankSysvars(parent.Slot)
	require.NoError(t, err)
	require.NoError(t, parent.PublishBankSysvars(empty))
	_, err = ctx.boundaryRewardRent(slot, nil, nil, epochRewardAccountLoader(nil, slot, parent, nil))
	require.ErrorContains(t, err, "load boundary Rent")
}
