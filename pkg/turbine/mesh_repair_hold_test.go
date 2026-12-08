package turbine

import (
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/stretchr/testify/require"
)

func headRequest(a *SlotAssembler, at time.Time, frontier uint64) (SlotRepairRequest, bool) {
	priority, _, _ := a.repairRequestsTiered(4, 64, at, frontier)
	if len(priority) == 0 {
		return SlotRepairRequest{}, false
	}
	return priority[0], true
}

// The set hold raises the live-tip FEC grace; without it the default applies.
func TestMeshRepairSetHold(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		hold   meshRepairHold
		after  time.Duration
		wanted bool
	}{
		{meshRepairHold{}, liveTipFECGrace + time.Millisecond, true},
		{meshRepairHold{set: 50 * time.Millisecond}, liveTipFECGrace + time.Millisecond, false},
		{meshRepairHold{set: 50 * time.Millisecond}, 51 * time.Millisecond, true},
		// A hold shorter than the default grace does not shorten it.
		{meshRepairHold{set: time.Millisecond}, liveTipFirstFECGrace / 2, false},
	} {
		a := NewSlotAssembler()
		a.setMeshRepairHold(tc.hold)
		fillingSlot(a, 900, now)
		req, ok := headRequest(a, now.Add(tc.after), 899)
		require.Equal(t, tc.wanted, ok && len(req.MissingDataShreds) > 0, "hold %+v after %s", tc.hold, tc.after)
	}
}

// Indices with no coding layout and the highest-index probe wait under the slot
// hold while the feeds are still delivering the slot, and only at the tip.
func TestMeshRepairSlotHold(t *testing.T) {
	now := time.Now()
	setup := func(h meshRepairHold) *SlotAssembler {
		a := NewSlotAssembler()
		a.setMeshRepairHold(h)
		a.slots[900] = &slotState{
			slot: 900, shreds: map[uint32]*Shred{0: {Slot: 900}, 5: {Slot: 900}},
			fecSets: map[uint32]*fecState{}, firstShredAt: now, lastTurbineAt: now,
		}
		a.maxObservedSlot = 900
		a.PrioritizeRepairSlot(900)
		return a
	}
	hold := meshRepairHold{slot: 40 * time.Millisecond}

	req, ok := headRequest(setup(meshRepairHold{}), now.Add(5*time.Millisecond), 899)
	require.True(t, ok)
	require.Equal(t, []uint32{1, 2, 3, 4}, req.MissingDataShreds)
	require.True(t, req.NeedHighestDataShred)

	_, ok = headRequest(setup(hold), now.Add(5*time.Millisecond), 899)
	require.False(t, ok, "held while the feeds are delivering")

	req, ok = headRequest(setup(hold), now.Add(41*time.Millisecond), 899)
	require.True(t, ok)
	require.Equal(t, []uint32{1, 2, 3, 4}, req.MissingDataShreds)
	require.True(t, req.NeedHighestDataShred)

	// Catch-up (replay far behind) ignores the hold.
	req, ok = headRequest(setup(hold), now.Add(5*time.Millisecond), 900-liveTipMaxLag-1)
	require.True(t, ok)
	require.NotEmpty(t, req.MissingDataShreds)
}

func TestMeshRepairHoldFromEnv(t *testing.T) {
	t.Setenv("MITHRIL_MESH_REPAIR_SET_HOLD_MS", "30")
	t.Setenv("MITHRIL_MESH_REPAIR_SLOT_HOLD_MS", "nope")
	require.Equal(t, meshRepairHold{set: 30 * time.Millisecond}, meshRepairHoldFromEnv())
	t.Setenv("MITHRIL_MESH_REPAIR_SET_HOLD_MS", "5000")
	t.Setenv("MITHRIL_MESH_REPAIR_SLOT_HOLD_MS", "20")
	require.Equal(t, meshRepairHold{slot: 20 * time.Millisecond}, meshRepairHoldFromEnv())
}

// A highest-index follow-up obeys the hold at the live tip, and only under it.
func TestMeshRepairHoldGatesHighestFollowup(t *testing.T) {
	defer func(f uint64) { global.SetReplayFrontier(f) }(global.ReplayFrontier())
	global.SetReplayFrontier(899)
	now := time.Now()
	follow := func(h meshRepairHold, at time.Time) int {
		a := NewSlotAssembler()
		a.setMeshRepairHold(h)
		fillingSlot(a, 900, at)
		req, ok := a.highestRepairFollowup(900)
		if !ok {
			return 0
		}
		return len(req.MissingDataShreds)
	}
	// The set took a feed shred 20 ms ago: past the default grace.
	recent := now.Add(-20 * time.Millisecond)
	require.NotZero(t, follow(meshRepairHold{}, recent), "no hold: unchanged")
	require.Zero(t, follow(meshRepairHold{set: 40 * time.Millisecond}, recent))
	require.NotZero(t, follow(meshRepairHold{set: 40 * time.Millisecond}, now.Add(-50*time.Millisecond)))
	// Catch-up: replay far behind the newest slot ignores the hold.
	global.SetReplayFrontier(800)
	require.NotZero(t, follow(meshRepairHold{set: 40 * time.Millisecond}, recent))
}
