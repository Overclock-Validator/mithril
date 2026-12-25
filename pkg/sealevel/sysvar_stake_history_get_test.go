package sealevel

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStakeHistoryGetDoesNotAllocate(t *testing.T) {
	var history SysvarStakeHistory
	for epoch := uint64(SysvarStakeHistoryMaxEntries); epoch > 0; epoch-- {
		history = append(history, StakeHistoryPair{Epoch: epoch, Entry: StakeHistoryEntry{Effective: epoch * 10}})
	}
	require.Equal(t, uint64(5120), history.Get(512).Effective)
	require.Equal(t, uint64(10), history.Get(1).Effective)
	require.Nil(t, history.Get(0))
	require.Nil(t, history.Get(513))
	require.Nil(t, (&SysvarStakeHistory{}).Get(1))

	var sum uint64
	require.Zero(t, testing.AllocsPerRun(100, func() { sum += history.Get(1).Effective }))
	require.Positive(t, sum)
}
