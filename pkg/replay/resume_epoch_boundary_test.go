package replay

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/stretchr/testify/require"
)

func TestInitialReplayEpochUsesRootedParentAcrossSkippedBoundary(t *testing.T) {
	schedule := &sealevel.SysvarEpochSchedule{
		SlotsPerEpoch:            100,
		LeaderScheduleSlotOffset: 100,
	}

	require.Equal(t, uint64(0), initialReplayEpoch(
		schedule, 100, 0, &ResumeState{ParentSlot: 99},
	))
	require.Equal(t, uint64(0), initialReplayEpoch(
		schedule, 100, 99, nil,
	))
	require.Equal(t, uint64(1), initialReplayEpoch(
		schedule, 100, 0, nil,
	))
}

// A crash while replay computed the first boundary after the snapshot leaves a
// store that ends on the old epoch's last slot, with no computed stakes.
func TestResumeAtEpochEndBeforeItsBoundaryWasComputed(t *testing.T) {
	const epoch = uint64(91_001)
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100, LeaderScheduleSlotOffset: 100}
	t.Cleanup(func() {
		global.ClearEpochStakes(epoch)
		global.ClearEpochStakes(epoch + 1)
	})
	lastSlot := epoch*100 + 99
	ms := &state.MithrilState{ManifestParentSlot: epoch*100 + 5, ManifestEpochStakes: map[uint64]string{
		epoch: persistedEpochStakeJSON(t, epoch), epoch + 1: persistedEpochStakeJSON(t, epoch+1),
	}}
	resume := &ResumeState{ParentSlot: lastSlot}
	require.NoError(t, LoadInitialEpochStakesCache(ms, resume, StartupStakesEpoch(schedule, lastSlot+1, resume), epoch))
	require.True(t, global.HasEpochStakes(epoch))
	require.True(t, global.HasEpochStakes(epoch+1))

	// Past the boundary its computed stakes are still required.
	resume.ParentSlot = lastSlot + 1
	require.ErrorContains(t, LoadInitialEpochStakesCache(ms, resume, StartupStakesEpoch(schedule, lastSlot+2, resume), epoch), "no persisted epoch stakes")
}

func TestEpochBoundaryParentCtxUsesConfiguredParentState(t *testing.T) {
	lastBlockhash := [32]byte{1, 2, 3}
	ctx := epochBoundaryParentCtx(nil, &block.Block{
		ParentSlot:    99,
		LastBlockhash: lastBlockhash,
	}, 0, nil)

	require.Equal(t, uint64(99), ctx.Slot)
	require.Equal(t, uint64(0), ctx.Epoch)
	require.Equal(t, lastBlockhash, ctx.Blockhash)
	require.NotNil(t, ctx.Accounts)
}

func TestEpochBoundaryRequiresDurableParentBeforeAccountScans(t *testing.T) {
	require.NoError(t, requireDurableEpochBoundaryParent(100, 99, 99))
	require.NoError(t, requireDurableEpochBoundaryParent(102, 99, 101))

	err := requireDurableEpochBoundaryParent(100, 99, 98)
	require.EqualError(t, err,
		"epoch boundary at slot 100 requires durable parent 99 before AccountsDB-wide scans; durable state is only at slot 98")
}
