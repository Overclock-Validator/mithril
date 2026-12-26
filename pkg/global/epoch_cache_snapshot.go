package global

import (
	"maps"

	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/leaderschedule"
	"github.com/gagliardetto/solana-go"
)

// EpochCacheSnapshot retains only small outer maps. Epoch stake payloads and
// completed leader schedules are immutable and shared across all banks until
// a transition publishes a replacement. Capture/restore is replay-loop owned.
type EpochCacheSnapshot struct {
	stakes         epochstakes.CacheView
	schedules      map[uint64]*leaderschedule.LeaderSchedule
	legacySchedule *leaderschedule.LeaderSchedule
}

func CaptureEpochCaches() *EpochCacheSnapshot {
	view := &EpochCacheSnapshot{stakes: instance.epochStakes.CaptureView()}
	instance.leaderScheduleMutex.RLock()
	view.schedules = maps.Clone(instance.leaderSchedules)
	view.legacySchedule = instance.leaderSchedule
	instance.leaderScheduleMutex.RUnlock()
	return view
}

// EpochStakesSnapshots returns the immutable epoch-stakes views pinned in snapshot.
func (s *EpochCacheSnapshot) EpochStakesSnapshots() []epochstakes.Snapshot {
	if s == nil {
		return nil
	}
	return s.stakes.Epochs()
}

// LeaderForSlot returns the leader of slot in the schedules pinned in snapshot.
func (s *EpochCacheSnapshot) LeaderForSlot(slot uint64) (solana.PublicKey, bool) {
	if s == nil {
		return solana.PublicKey{}, false
	}
	if s.legacySchedule != nil {
		return s.legacySchedule.LeaderForSlot(slot)
	}
	for _, schedule := range s.schedules {
		if leader, ok := schedule.LeaderForSlot(slot); ok {
			return leader, true
		}
	}
	return solana.PublicKey{}, false
}

func RestoreEpochCaches(view *EpochCacheSnapshot) {
	if view == nil {
		return
	}
	instance.epochStakes.RestoreView(view.stakes)
	instance.leaderScheduleMutex.Lock()
	instance.leaderSchedules = maps.Clone(view.schedules)
	instance.leaderSchedule = view.legacySchedule
	instance.leaderScheduleMutex.Unlock()
}
