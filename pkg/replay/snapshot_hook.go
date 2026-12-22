package replay

import (
	"context"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/snapshotbuild"
	"github.com/Overclock-Validator/mithril/pkg/state"
)

// SnapshotBuilder makes snapshots of the running node; nil when that is off.
// Set it before ReplayBlocks.
var SnapshotBuilder *snapshotbuild.Builder

// startDueSnapshot starts a snapshot if one is due at the fold that just ended
// at slot through. It runs on the replay loop, where the account index is
// exactly at that slot until the next fold is submitted. Unless a snapshot is
// due it only compares slots.
func startDueSnapshot(ctx context.Context, through uint64, rooted *state.ResumeContext, statuses *TransactionStatusCache, tail *unrootedTail) {
	if !SnapshotBuilder.Due(rooted) || rooted.Slot != through || ctx.Err() != nil {
		return
	}
	started := time.Now()
	file, err := statuses.CaptureStatusCacheFile(through)
	if err != nil {
		// Resolves itself once the node has seen enough roots; ask again at the
		// next fold.
		mlog.Log.FileOnlyf("snapshot: not at slot %d: %v", through, err)
		return
	}
	SnapshotBuilder.Start(snapshotbuild.Bank{
		Context: rooted, EpochStakes: tail.rootEpochCaches.EpochStakesSnapshots(), Statuses: file, Capture: time.Since(started),
	})
}
