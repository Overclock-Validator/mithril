package accountsdb

import (
	"context"
	"time"
)

const (
	awaitFoldPoll = time.Millisecond
	awaitFoldMax  = 5 * time.Second
)

// AwaitFold waits while slot is inside a fold that is published but not
// committed yet. A fold's accounts become visible to readers before its index
// commit, so for that time (tens of milliseconds) the slot is no longer in
// the unfolded tail and cannot be read as a folded one either. It returns at
// once for any other slot, when the fold is withdrawn, and, with nothing
// decided, after a few seconds: the caller then finds the slot not folded.
func (accountsDb *AccountsDb) AwaitFold(ctx context.Context, slot uint64) error {
	waiting := func() bool {
		if slot <= accountsDb.DurableThrough() {
			return false
		}
		_, published := accountsDb.ReadPublication()
		// The watermark again: a fold that commits between the two reads
		// covers the slot.
		return slot <= published && slot > accountsDb.DurableThrough()
	}
	if !waiting() {
		return nil
	}
	limit := time.NewTimer(awaitFoldMax)
	defer limit.Stop()
	poll := time.NewTicker(awaitFoldPoll)
	defer poll.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-limit.C:
			return nil
		case <-poll.C:
			if !waiting() {
				return nil
			}
		}
	}
}
