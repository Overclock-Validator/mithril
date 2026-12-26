package blockprod

import (
	"context"
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/replay"
)

// epochBoundaryJob computes an epoch's opening state for one slot on one
// replay parent. It runs beside the leader loop: on a large network the scan
// of every stake account takes longer than the loop may block.
type epochBoundaryJob struct {
	slot     uint64
	parent   ParentContext
	cancel   context.CancelFunc
	done     chan struct{}
	boundary *replay.LeaderEpochBoundary
	err      error
}

// epochBoundaryLocked returns the opening state for slot, the first of a new
// epoch, on parent. While that is being computed it returns errParentNotReady
// and wakes the loop when it is done, so the slot's deadline still applies.
func (l *LeaderLoop) epochBoundaryLocked(slot uint64, parent ParentContext) (*replay.LeaderEpochBoundary, error) {
	if l.accountsDb == nil || parent.Runtime == nil {
		return nil, fmt.Errorf("%w: parent slot %d has no epoch state", errEpochTransitionProductionUnsupported, parent.ParentSlot)
	}
	job := l.epochBoundary
	if job == nil || job.slot != slot || !sameReplayParentSnapshot(job.parent, parent) {
		l.cancelEpochBoundaryLocked()
		job = l.startEpochBoundaryLocked(slot, parent)
	}
	select {
	case <-job.done:
	default:
		return nil, fmt.Errorf("%w: epoch boundary state for slot %d is still being computed", errParentNotReady, slot)
	}
	if job.err != nil {
		return nil, fmt.Errorf("%w: %v", errEpochTransitionProductionUnsupported, job.err)
	}
	return job.boundary, nil
}

func (l *LeaderLoop) startEpochBoundaryLocked(slot uint64, parent ParentContext) *epochBoundaryJob {
	ctx, cancel := context.WithCancel(context.Background())
	job := &epochBoundaryJob{slot: slot, parent: parent, cancel: cancel, done: make(chan struct{})}
	l.epochBoundary = job
	blockhash := parent.ParentLastBlockhash
	if blockhash.IsZero() {
		blockhash = parent.ParentLastEntryHash
	}
	db, wake := l.accountsDb, l.epochBoundaryDone
	l.epochBoundaryJobs.Add(1)
	go func() {
		defer l.epochBoundaryJobs.Done()
		defer cancel()
		job.boundary, job.err = replay.PrepareLeaderEpochBoundary(ctx, db, replay.LeaderEpochBoundaryParent{
			Slot: parent.ParentSlot, BlockHeight: parent.ParentBlockHeight, Blockhash: blockhash,
			Features: parent.Features, BankSysvars: parent.BankSysvars, UnrootedRead: parent.UnrootedRead,
			Runtime: parent.Runtime,
		}, slot)
		close(job.done)
		select {
		case wake <- struct{}{}:
		default:
		}
	}()
	return job
}

func (l *LeaderLoop) cancelEpochBoundaryLocked() {
	if l.epochBoundary != nil {
		l.epochBoundary.cancel()
		l.epochBoundary = nil
	}
}

// stopEpochBoundary ends any computation before AccountsDB can close.
func (l *LeaderLoop) stopEpochBoundary() {
	l.mu.Lock()
	l.cancelEpochBoundaryLocked()
	l.mu.Unlock()
	l.epochBoundaryJobs.Wait()
}
