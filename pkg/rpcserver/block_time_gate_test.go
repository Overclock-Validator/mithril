package rpcserver

import (
	"context"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// waitingHeaderReplayer is a querier whose header read waits, as one does for
// a fold that is published but not committed.
type waitingHeaderReplayer struct {
	fakeTransactionReplayer
	reached, release chan struct{}
}

func (f *waitingHeaderReplayer) BlockHeaderOnly(_ context.Context, slot uint64) (*replay.BlockReplay, error) {
	close(f.reached)
	<-f.release
	at := int64(1700000000)
	return &replay.BlockReplay{Slot: slot, BlockTime: &at}, nil
}

// Replay takes the recovery gate for every finalized prefix it publishes: a
// block time that waits in account history must not hold it. A recovery that
// starts meanwhile refuses the answer.
func TestBlockTimeWaitDoesNotHoldTheRecoveryGate(t *testing.T) {
	for _, recovery := range []bool{false, true} {
		b, _ := newTailBank(t)
		require.NoError(t, b.server.EnableEpochRewards(t.TempDir(), 1000, 0))
		f := &waitingHeaderReplayer{
			fakeTransactionReplayer: func(solana.Signature) (*replay.TransactionReplay, error) { return nil, nil },
			reached:                 make(chan struct{}), release: make(chan struct{}),
		}
		b.server.transactionReplayer = f
		answer := make(chan error, 1)
		go func() {
			_, err := b.server.GetBlockTime(context.Background(), mustRawParams(t, []interface{}{1}))
			answer <- err
		}()
		<-f.reached
		published := make(chan struct{})
		go func() {
			b.server.PublishEpochRewards(1)
			b.server.SetHistoryRecoveryPending(recovery)
			close(published)
		}()
		select {
		case <-published:
		case <-time.After(2 * time.Second):
			t.Error("replay waited for a block time query")
		}
		close(f.release)
		err := <-answer
		<-published
		if recovery {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
	}
}
