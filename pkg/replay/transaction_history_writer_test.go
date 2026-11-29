package replay

import (
	"context"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/stretchr/testify/require"
)

func requireHistorySessionStopped(t *testing.T, writer *TransactionHistorySession, want error) {
	t.Helper()
	joined, err := writer.Stop(context.Background())
	require.True(t, joined)
	if want == nil {
		require.NoError(t, err)
	} else {
		require.ErrorIs(t, err, want)
	}
}

func TestTransactionHistoryWriterStopTimeoutAndJoin(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	released := false
	writer := &TransactionHistorySession{write: func(transactionhistory.Block) error {
		close(entered)
		<-release
		return nil
	}}
	defer func() {
		if !released {
			close(release)
		}
		requireHistorySessionStopped(t, writer, nil)
	}()
	capture := writer.begin()
	capture.Record = &blockMetadata{Slot: 8}
	writer.finish(capture, true)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("writer did not reach the blocked write")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	joined, err := writer.Stop(ctx)
	require.False(t, joined)
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, writer.pending)
	require.Nil(t, writer.begin())
	close(release)
	released = true
	requireHistorySessionStopped(t, writer, nil)
	require.Nil(t, writer.pending)
	requireHistorySessionStopped(t, writer, nil)
}
