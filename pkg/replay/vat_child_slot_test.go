package replay

import (
	"encoding/hex"
	"math"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestVATAdmissionUsesChildSlotAtSlotTimeChange(t *testing.T) {
	// The 200 ms gate activates in epoch 10. Its slot parameters apply from
	// epoch 11. The vote balance covers only the reduced burn plus rent.
	const activationSlot = uint64(1000)
	const stake = uint64(10_000_000_000)
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100, LeaderScheduleSlotOffset: 100}
	rent := sealevel.NewDefaultRentSysvar()
	oldRent := sealevel.SysvarCache.Rent.Sysvar
	sealevel.SysvarCache.Rent.Sysvar = &rent
	t.Cleanup(func() { sealevel.SysvarCache.Rent.Sysvar = oldRent })
	reserve := rent.MinimumBalance(sealevel.VoteStateV4Size)
	key := solana.PublicKey{71}
	// Use a valid compressed G1 generator.
	bls, err := hex.DecodeString("97f1d3a73197d7942695638c4fa9ac0fc3688c4f9774b905a14e3a3f171bac586c55e83ff97a1aeffb3af00adb22c6bb")
	require.NoError(t, err)

	for _, tc := range []struct {
		name       string
		reduceTime bool
		parentSlot uint64
		childSlot  uint64
		wantBurn   uint64
		wantStake  uint64
	}{
		{"gate disabled", false, 1099, 1100, 1_600_000_000, 0},
		{"activation epoch", true, 999, 1000, 1_600_000_000, 0},
		{"first effective slot", true, 1099, 1100, 800_000_000, stake},
		{"skipped slots across boundary", true, 1097, 1103, 800_000_000, stake},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := features.NewFeaturesDefault()
			f.EnableFeature(features.Alpenglow, 1)
			f.EnableFeature(features.ValidatorAdmissionTicket, 1)
			if tc.reduceTime {
				f.EnableFeature(features.ReduceSlotTimeTo200ms, activationSlot)
			}
			parentMinimum, err := minimumVoteAccountBalanceForVAT(sealevel.SysvarCache.Rent.Sysvar, f, schedule, tc.parentSlot)
			require.NoError(t, err)
			childMinimum, err := minimumVoteAccountBalanceForVAT(sealevel.SysvarCache.Rent.Sysvar, f, schedule, tc.childSlot)
			require.NoError(t, err)
			require.Equal(t, reserve+1_600_000_000, parentMinimum)
			require.Equal(t, reserve+tc.wantBurn, childMinimum)

			parentEpoch := schedule.GetEpoch(tc.parentSlot)
			childEpoch := schedule.GetEpoch(tc.childSlot)
			db := epochBoundaryStakeDB(t, tc.parentSlot, []sealevel.Delegation{
				{VoterPubkey: key, StakeLamports: stake, ActivationEpoch: math.MaxUint64, DeactivationEpoch: math.MaxUint64},
			})
			vote := makeTestVoteV4Account(t, true, 1, 1, parentEpoch, tc.parentSlot-19, tc.parentSlot-1, 1)
			vote.Key, vote.Lamports = key, reserve+1_000_000_000
			state, err := sealevel.UnmarshalVersionedVoteState(vote.Data)
			require.NoError(t, err)
			state.V4.BlsPubkeyCompressed = (*[48]byte)(bls)
			state.V4.PendingDelegatorRewards = 0
			require.NoError(t, sealevel.WriteVersionedVoteStateInPlace(vote.Data, state))
			seedDurableAccounts(t, db, []*accounts.Account{vote}, tc.parentSlot)

			shards, err := collectShardsFromDB(db, tc.parentSlot)
			require.NoError(t, err)
			history := sealevel.SysvarStakeHistory{}
			scan := scanStakesFromShards(shards, parentEpoch, childEpoch, &history, schedule, f)
			require.Equal(t, stake, scan.EffectiveStakes[key])
			b := &block.Block{Slot: tc.childSlot, Epoch: childEpoch}
			generation := schedule.LeaderScheduleEpoch(tc.childSlot)
			global.ClearEpochStakes(generation)
			t.Cleanup(func() { global.ClearEpochStakes(generation) })
			updateEpochStakesAndRefreshVoteCache(generation, b, replayEpochBoundary(db), tc.parentSlot, scan, f, schedule)
			loaded := global.VoteCacheItem(key)
			require.NotNil(t, loaded)
			require.NotNil(t, loaded.BlsPubkeyCompressed())
			require.Equal(t, tc.wantStake, b.TotalEpochStake, "VAT admission must use the same child slot parameters as the burn")
			require.Equal(t, tc.wantStake, global.EpochTotalStake(generation))
			if tc.wantStake == 0 {
				require.NotContains(t, b.EpochStakesPerVoteAcct, key)
				require.NotContains(t, global.EpochStakes(generation), key)
			} else {
				require.Equal(t, stake, b.EpochStakesPerVoteAcct[key])
				require.Equal(t, stake, global.EpochStakes(generation)[key])
			}
		})
	}
}
