package sealevel

import (
	"math"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/stretchr/testify/require"
)

func TestStakeStatusV2UsesExactCooldown(t *testing.T) {
	delegation := Delegation{StakeLamports: 13, ActivationEpoch: 5, DeactivationEpoch: 10}
	history := SysvarStakeHistory{{Epoch: 10, Entry: StakeHistoryEntry{Effective: 500, Deactivating: 45}}}
	activationEpoch := uint64(11)
	require.Equal(t, StakeHistoryEntry{Effective: 1, Deactivating: 1}, delegation.StakeActivatingAndDeactivating(11, &history, &activationEpoch))
	require.Equal(t, StakeHistoryEntry{}, delegation.StakeActivatingAndDeactivatingV2(11, &history, &activationEpoch))
}

func TestStakeActivationArithmeticAndRateAreIndependent(t *testing.T) {
	// Each cluster is activating exactly twice its allowance. Both rates
	// have cases where the old arithmetic truncates below half the stake.
	rateEpoch := uint64(11)
	for _, tc := range []struct {
		name                     string
		epoch, stake, activating uint64
	}{
		{"25 percent", 10, 1_000_000_022, 250_000_000_000},
		{"9 percent", 11, 1_000_000_010, 90_000_000_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := Delegation{StakeLamports: tc.stake, ActivationEpoch: tc.epoch - 1, DeactivationEpoch: math.MaxUint64}
			h := SysvarStakeHistory{{Epoch: d.ActivationEpoch, Entry: StakeHistoryEntry{
				Effective: 500_000_000_000, Activating: tc.activating,
			}}}
			f := features.NewFeaturesDefault()
			legacy := NewStakeActivationParams(f, &rateEpoch)
			f.EnableFeature(features.UpgradeBpfStakeProgramToV5_1, 1200)
			fixed := NewStakeActivationParams(f, &rateEpoch)
			half := tc.stake / 2
			require.Equal(t, StakeHistoryEntry{Effective: half - 1, Activating: half + 1}, legacy.Status(&d, tc.epoch, &h))
			require.Equal(t, StakeHistoryEntry{Effective: half, Activating: half}, fixed.Status(&d, tc.epoch, &h))
		})
	}
}

func TestIntegerStakeChangeAllowance(t *testing.T) {
	activationEpoch := uint64(10)
	require.Equal(t, uint64(50), integerStakeChangeAllowance(9, 100, 500, 1000, &activationEpoch))
	require.Equal(t, uint64(18), integerStakeChangeAllowance(10, 100, 500, 1000, &activationEpoch))
	require.Equal(t, uint64(900), integerStakeChangeAllowance(10, 10_000, math.MaxUint64, math.MaxUint64, &activationEpoch))
	require.Equal(t, uint64(1_844_674_407_370_955), integerStakeChangeAllowance(10, math.MaxUint64, math.MaxUint64, math.MaxUint64, &activationEpoch))
	require.Equal(t, uint64(1<<62), integerStakeChangeAllowance(10, 1<<62, 1, math.MaxUint64, &activationEpoch))
}
