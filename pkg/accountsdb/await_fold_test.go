package accountsdb

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/stretchr/testify/require"
)

// Between a fold's publication and its commit a slot it covers is waited for;
// slots on either side are not.
func TestAwaitFoldWaitsForAPublishedFold(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	commitTestBatch(t, db, 100, foldAcct(50, 1, nil))
	require.NoError(t, db.AwaitFold(context.Background(), 100))
	require.NoError(t, db.AwaitFold(context.Background(), 105), "no fold covers the slot")

	reached, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	db.foldHooks.afterPublicationStart = func() { close(reached); <-release }
	done := make(chan error, 1)
	go func() {
		_, err := db.CommitBatch([]accounts.SlotDelta{{Slot: 110, Delta: []*accounts.Account{foldAcct(43, 17, nil)}}}, 110, nil, nil)
		done <- err
	}()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("fold did not publish")
	}
	require.NoError(t, db.AwaitFold(context.Background(), 100))
	require.NoError(t, db.AwaitFold(context.Background(), 111))
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, db.AwaitFold(short, 105), context.DeadlineExceeded)

	// The slot's fold is committed when the wait ends.
	waited := make(chan uint64, 1)
	go func() {
		if db.AwaitFold(context.Background(), 105) == nil {
			waited <- db.DurableThrough()
		}
	}()
	select {
	case <-waited:
		t.Fatal("did not wait for the commit")
	case <-time.After(20 * time.Millisecond):
	}
	once.Do(func() { close(release) })
	require.NoError(t, <-done)
	require.EqualValues(t, 110, <-waited)
	db.foldHooks.afterPublicationStart = nil
}
