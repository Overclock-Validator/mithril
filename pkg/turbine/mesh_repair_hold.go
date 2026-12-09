package turbine

import (
	"os"
	"strconv"
	"time"
)

// meshRepairHold delays live-tip repair while trusted shred sources (a shred
// mesh) are configured, so copies already on their way are not raced by repair.
// Both holds are off unless set:
//
//   - set: a FEC set with a known layout is left alone while any non-repair
//     shred of it arrived within this window (raises the live-tip FEC grace);
//   - slot: data indices without a known layout, and the highest-index probe,
//     wait while any non-repair shred of the slot arrived within this window.
//
// MITHRIL_MESH_REPAIR_SET_HOLD_MS and MITHRIL_MESH_REPAIR_SLOT_HOLD_MS set them.
// They apply only at the live tip and only to the two newest observed slots,
// the same scope as the existing FEC grace.
type meshRepairHold struct {
	set, slot time.Duration
}

func meshRepairHoldFromEnv() meshRepairHold {
	ms := func(name string) time.Duration {
		v, err := strconv.Atoi(os.Getenv(name))
		if err != nil || v <= 0 || v > 1000 {
			return 0
		}
		return time.Duration(v) * time.Millisecond
	}
	return meshRepairHold{set: ms("MITHRIL_MESH_REPAIR_SET_HOLD_MS"), slot: ms("MITHRIL_MESH_REPAIR_SLOT_HOLD_MS")}
}

func (h meshRepairHold) slotHeld(s *slotState, liveNow time.Time) bool {
	return h.slot > 0 && !liveNow.IsZero() && !s.lastTurbineAt.IsZero() && liveNow.Sub(s.lastTurbineAt) < h.slot
}

// setMeshRepairHold installs the hold; the receiver calls it only when trusted
// sources are configured.
func (a *SlotAssembler) setMeshRepairHold(h meshRepairHold) {
	a.mu.Lock()
	a.meshHold = h
	a.mu.Unlock()
}
