package rpcserver

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/stretchr/testify/require"
)

// gatedBlockReplayer holds every whole-block replay until released.
type gatedBlockReplayer struct {
	fakeTransactionReplayer
	entered chan struct{}
	release chan struct{}
}

func (f *gatedBlockReplayer) block(slot uint64) *replay.BlockReplay {
	return &replay.BlockReplay{Slot: slot, ParentSlot: slot - 1, BlockHeight: 9, Blockhash: [32]byte{5}, PreviousBlockhash: [32]byte{4}, SignaturesMissing: true}
}

func (f *gatedBlockReplayer) ReplayBlock(ctx context.Context, slot uint64) (*replay.BlockReplay, error) {
	f.entered <- struct{}{}
	select {
	case <-f.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	block := f.block(slot)
	block.Executed, block.SignaturesMissing = true, false
	return block, nil
}

func (f *gatedBlockReplayer) BlockHeaderOnly(_ context.Context, slot uint64) (*replay.BlockReplay, error) {
	return f.block(slot), nil
}

// While every response permit is held by a block being replayed, a header
// and a block time are still answered (they take no permit), and another
// whole-block call waits for a permit instead of being refused at once.
func TestReplayedAnswersQueueForAPermit(t *testing.T) {
	server, _, endpoint := getBlockHistoryHTTPFixture(t)
	server.transactionHistory, server.blockHistory = nil, nil
	replayer := &gatedBlockReplayer{entered: make(chan struct{}, 8), release: make(chan struct{})}
	server.InitTransactionReplayer(replayer)
	server.transactionHistoryResponses = make(chan struct{}, 2)
	server.historyResponseWait = 300 * time.Millisecond

	var held sync.WaitGroup
	for range 2 {
		held.Add(1)
		go func() {
			defer held.Done()
			body := getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[15]`)
			if _, failed := body["error"]; failed {
				t.Errorf("held block call failed: %s", body["error"])
			}
		}()
	}
	for range 2 {
		select {
		case <-replayer.entered:
		case <-time.After(2 * time.Second):
			t.Fatal("block calls did not start")
		}
	}
	require.Equal(t, 2, len(server.transactionHistoryResponses))

	require.NotContains(t, getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[15,{"transactionDetails":"none","rewards":false}]`), "error")
	require.NotContains(t, getBlockHistoryHTTPCall(t, endpoint, "getBlockTime", `[15]`), "error")

	// No permit frees within the wait: refused, after waiting.
	started := time.Now()
	require.Contains(t, getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[15]`), "error")
	require.GreaterOrEqual(t, time.Since(started), 250*time.Millisecond)

	// A permit frees within the wait: answered.
	waited := make(chan map[string]any, 1)
	go func() {
		body := getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[15]`)
		_, failed := body["error"]
		waited <- map[string]any{"failed": failed}
	}()
	time.Sleep(50 * time.Millisecond)
	close(replayer.release)
	held.Wait()
	select {
	case got := <-waited:
		require.False(t, got["failed"].(bool), "the queued call was refused")
	case <-time.After(3 * time.Second):
		t.Fatal("the queued call did not return")
	}
	require.Eventually(t, func() bool { return len(server.transactionHistoryResponses) == 0 }, time.Second, time.Millisecond)
}
