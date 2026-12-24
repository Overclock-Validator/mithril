package rpcserver

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type waitingLister struct {
	listingReplayer
	reached, release chan struct{}
}

func (f *waitingLister) FirstHeldBlock(context.Context) (uint64, bool, error) {
	close(f.reached)
	<-f.release
	return 5, true, nil
}

// Finding the first block lists directories: replay must not wait for it at
// the recovery gate, and a recovery during it refuses the answer even when
// it is over by the end.
func TestFirstBlockDoesNotHoldTheRecoveryGate(t *testing.T) {
	for _, name := range []string{"getFirstAvailableBlock", "minimumLedgerSlot"} {
		for _, recovery := range []bool{false, true} {
			b, _ := newTailBank(t)
			require.NoError(t, b.server.EnableEpochRewards(t.TempDir(), 1000, 0))
			f := &waitingLister{reached: make(chan struct{}), release: make(chan struct{})}
			b.server.transactionReplayer = f
			done := make(chan error, 1)
			go func() {
				var err error
				if name == "getFirstAvailableBlock" {
					_, err = b.server.GetFirstAvailableBlock(context.Background(), nil)
				} else {
					_, err = b.server.MinimumLedgerSlot(context.Background(), nil)
				}
				done <- err
			}()
			select {
			case <-f.reached:
			case err := <-done:
				t.Fatalf("%s answered without reading: %v", name, err)
			}
			published := make(chan struct{})
			go func() {
				b.server.PublishEpochRewards(1)
				if recovery {
					b.server.SetHistoryRecoveryPending(true)
					b.server.SetHistoryRecoveryPending(false)
				}
				close(published)
			}()
			select {
			case <-published:
			case <-time.After(2 * time.Second):
				t.Errorf("replay waited for %s", name)
			}
			close(f.release)
			err := <-done
			<-published
			if recovery {
				require.ErrorIs(t, err, errHistoryRecovering)
			} else {
				require.NoError(t, err)
			}
		}
	}
}
