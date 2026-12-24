package replay

import (
	"testing"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/stretchr/testify/require"
)

// A transaction of the next block sees that block's slot with its parent's
// timestamps: the block's own time is written from its footer after its
// transactions. A simulation "after slot N" must use the same clock, not the
// one the next block ends with.
func TestNextBlockClockKeepsTheParentTimestamp(t *testing.T) {
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 432000, LeaderScheduleSlotOffset: 432000}
	parent := sealevel.SysvarClock{Slot: 1000, EpochStartTimestamp: 1_700_000_000, Epoch: 0, LeaderScheduleEpoch: schedule.LeaderScheduleEpoch(1000), UnixTimestamp: 1_700_000_400}
	// The child is three slots on (two skipped), and its footer second differs.
	got := nextBlockClock(parent, 1003, schedule)
	require.Equal(t, uint64(1003), got.Slot)
	require.Equal(t, parent.UnixTimestamp, got.UnixTimestamp, "the parent's time, not the child's footer time")
	require.Equal(t, parent.EpochStartTimestamp, got.EpochStartTimestamp)
	require.Equal(t, parent.Epoch, got.Epoch)
	require.Equal(t, schedule.LeaderScheduleEpoch(1003), got.LeaderScheduleEpoch)

	// The same fields the node's own replay sets at bank start.
	want := parent
	require.NoError(t, updateClockSysvarForMode(&want, &b.Block{Slot: 1003, Epoch: 0}, schedule, true))
	require.Equal(t, want, got)
}
