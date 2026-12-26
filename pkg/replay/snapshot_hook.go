package replay

import (
	"context"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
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
func startDueSnapshot(ctx context.Context, through uint64, rooted *state.ResumeContext, f *features.Features, statuses *TransactionStatusCache, tail *unrootedTail) {
	if !SnapshotBuilder.Due(rooted) || rooted.Slot != through || ctx.Err() != nil {
		return
	}
	started := time.Now()
	leader, ok := tail.rootEpochCaches.LeaderForSlot(through)
	if !ok {
		mlog.Log.Warnf("snapshot: not at slot %d: its leader is not known", through)
		return
	}
	file, err := statuses.CaptureStatusCacheFile(through)
	if err != nil {
		// Resolves itself once the node has seen enough roots; ask again at the
		// next fold.
		mlog.Log.FileOnlyf("snapshot: not at slot %d: %v", through, err)
		return
	}
	SnapshotBuilder.Start(snapshotbuild.Bank{
		Context: rooted, Leader: leader, Features: f.Clone(), EpochStakes: tail.rootEpochCaches.EpochStakesSnapshots(),
		Statuses: file, Capture: time.Since(started),
	})
}

// saveEpochVoteContents records the vote accounts behind epoch's stakes, which
// were just computed. Only snapshots need them, so replay does not wait.
func saveEpochVoteContents(root string, epoch uint64) {
	stakes, ok := global.EpochStakesSnapshot(epoch)
	votes := stakes.Contents()
	if !ok || votes == nil {
		mlog.Log.Warnf("snapshot: the vote accounts behind epoch %d's stakes were not kept", epoch)
		return
	}
	go func() {
		if err := epochstakes.SaveVoteContents(root, epoch, votes); err != nil {
			mlog.Log.Warnf("snapshot: %v", err)
		}
	}()
}
