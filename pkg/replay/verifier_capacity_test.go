package replay

import (
	"context"

	"testing"

	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/stretchr/testify/require"
)

func TestVerifierCapacityWaitPreservesCommitFailure(t *testing.T) {
	fc := &fakeCommitter{durable: accounts.NewMemAccounts(), failOn: 1}
	tail := newUnrootedTail(&fakeDurable{}, fc, 2, 2, "")
	for slot := uint64(1); slot <= 3; slot++ {
		tail.Add(slot, nil, testHashBytes(byte(slot)))
		tail.SetContext(slot, &state.ResumeContext{Slot: slot})
	}
	p := newAsyncPromoter(fc)
	defer p.stop()
	over, err := waitForVerifierProgress(context.Background(), time.Second, 4*time.Second, func() uint64 { return 2 }, func() (bool, error) {
		over := settleFoldsAtCapacity(tail, p, 3, func(res *foldResult) {
			if res != nil && res.err == nil {
				tail.applyFoldJob(res.job)
			}
		}, func() bool {
			job, err := tail.buildFoldJob(2, false)
			require.NoError(t, err)
			require.NoError(t, p.enqueue(job))
			return false
		})
		return over, p.failure
	})
	require.Error(t, err)
	require.True(t, over)
	require.Equal(t, 3, tail.overlay.HeldSlots())
	require.Empty(t, fc.committed)
}
