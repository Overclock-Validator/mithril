package sealevel

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStakeHistoryLookupOwnsOnlyMatch(t *testing.T) {
	history := make(SysvarStakeHistory, SysvarStakeHistoryMaxEntries)
	history[len(history)-1] = StakeHistoryPair{Epoch: 1, Entry: StakeHistoryEntry{Effective: 42}}
	var match *StakeHistoryEntry
	allocs := testing.AllocsPerRun(10, func() { match = history.Get(1) })
	require.LessOrEqual(t, allocs, 1.0)
	require.Equal(t, uint64(42), match.Effective)
	match.Effective = 0
	require.Equal(t, uint64(42), history.Get(1).Effective)
	require.Nil(t, history.Get(2))
}

func TestStakeStatusV2UsesExactCooldown(t *testing.T) {
	delegation := Delegation{StakeLamports: 13, ActivationEpoch: 5, DeactivationEpoch: 10}
	history := SysvarStakeHistory{{Epoch: 10, Entry: StakeHistoryEntry{Effective: 500, Deactivating: 45}}}
	activationEpoch := uint64(11)
	require.Equal(t, StakeHistoryEntry{Effective: 1, Deactivating: 1}, delegation.StakeActivatingAndDeactivating(11, &history, &activationEpoch))
	require.Equal(t, StakeHistoryEntry{}, delegation.StakeActivatingAndDeactivatingV2(11, &history, &activationEpoch))
}

func TestIntegerStakeChangeAllowance(t *testing.T) {
	activationEpoch := uint64(10)
	require.Equal(t, uint64(50), integerStakeChangeAllowance(9, 100, 500, 1000, &activationEpoch))
	require.Equal(t, uint64(18), integerStakeChangeAllowance(10, 100, 500, 1000, &activationEpoch))
	require.Equal(t, uint64(900), integerStakeChangeAllowance(10, 10_000, math.MaxUint64, math.MaxUint64, &activationEpoch))
	require.Equal(t, uint64(1_844_674_407_370_955), integerStakeChangeAllowance(10, math.MaxUint64, math.MaxUint64, math.MaxUint64, &activationEpoch))
	require.Equal(t, uint64(1<<62), integerStakeChangeAllowance(10, 1<<62, 1, math.MaxUint64, &activationEpoch))
}
