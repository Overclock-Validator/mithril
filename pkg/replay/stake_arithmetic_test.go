package replay

import (
	"context"
	"math"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestStakeArithmeticAtEpochBoundary(t *testing.T) {
	// Nine percent of 500 billion exactly covers both cooling accounts.
	// The first account's floating-point allowance truncates one lamport
	// short. Agave stake_v2 and Firedancer both fully cool it in epoch 11.
	const (
		first     = uint64(1_000_000_010)
		total     = uint64(500_000_000_000)
		cooling   = uint64(45_000_000_000)
		remaining = total - cooling
		never     = uint64(math.MaxUint64)
	)
	voter := solana.PublicKey{91}
	db := epochBoundaryStakeDB(t, 1099, []sealevel.Delegation{
		{VoterPubkey: voter, StakeLamports: first, ActivationEpoch: 5, DeactivationEpoch: 10},
		{VoterPubkey: solana.PublicKey{92}, StakeLamports: cooling - first, ActivationEpoch: never, DeactivationEpoch: 10},
		{VoterPubkey: solana.PublicKey{93}, StakeLamports: remaining, ActivationEpoch: never, DeactivationEpoch: never},
	})
	cache := StartStakesCacheHydration(context.Background(), db)
	t.Cleanup(cache.Close)
	shards, err := cache.SnapshotShards(1099)
	require.NoError(t, err)
	cold, err := collectShardsFromDB(db, 1099)
	require.NoError(t, err)
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}
	for _, tc := range []struct {
		name                     string
		activationSlot, residual uint64
	}{
		{"before SIMD-0391", never, 1},
		{"activating at epoch 11", 1100, 0},
		{"already active", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := features.NewFeaturesDefault()
			f.EnableFeature(features.ReduceStakeWarmupCooldown, 0)
			if tc.activationSlot != never {
				f.EnableFeature(features.UpgradeBpfStakeProgramToV5_1, tc.activationSlot)
			}
			var history sealevel.SysvarStakeHistory
			for epoch := uint64(0); epoch < 10; epoch++ {
				entry := sealevel.StakeHistoryEntry{Effective: total}
				if epoch <= 5 {
					entry.Effective -= first
				}
				if epoch == 5 {
					entry.Activating = first
				}
				history.Update(epoch, entry)
			}
			scan := func(epoch uint64) *BoundaryStakeScanResult {
				t.Helper()
				got := scanStakesFromShards(shards, epoch, epoch+1, &history, schedule, f)
				require.Equal(t, got, scanStakesFromShards(cold, epoch, epoch+1, &history, schedule, f))
				require.Equal(t, got, scanStakesForEpochBoundary(db, 1099, epoch, epoch+1, &history, schedule, f))
				return got
			}
			// Check both entering-epoch weights and the same epoch's history
			// and reward denominators when it becomes the outgoing epoch.
			b := scan(10)
			require.Equal(t, total, b.StakeHistoryEffective)
			require.Equal(t, cooling, b.StakeHistoryDeactivating)
			require.Equal(t, tc.residual, b.EffectiveStakes[voter])
			require.Equal(t, remaining+tc.residual, b.TotalEffectiveStake)
			history.Update(10, sealevel.StakeHistoryEntry{Effective: total, Deactivating: cooling})
			next := scan(11)
			require.Equal(t, b.EffectiveStakes, next.RewardEpochEffectiveStakes)
			require.Equal(t, remaining+tc.residual, next.StakeHistoryEffective)
			require.Equal(t, tc.residual, next.StakeHistoryDeactivating)
			if tc.residual == 0 {
				require.NotContains(t, b.EffectiveStakes, voter)
			}
		})
	}
}
