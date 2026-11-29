package rpcserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

type blocksCommitBarrier struct{ entered, release chan struct{} }

func (barrier *blocksCommitBarrier) AccountsChanged(uint64, []*accounts.Account, bool) {
	close(barrier.entered)
	<-barrier.release
}

// Done is reached by the existing publication wait after query admission.
type blocksReadinessContext struct {
	context.Context
	owner  *historyResponseOwner
	onWait func()
	waits  int
}

func (ctx *blocksReadinessContext) Done() <-chan struct{} {
	if ctx.owner.acquired {
		ctx.waits++
		if ctx.onWait != nil {
			action := ctx.onWait
			ctx.onWait = nil
			action()
		}
	}
	return ctx.Context.Done()
}

type blocksReadinessResult struct {
	body []byte
	err  error
}

func blocksReadinessRequest(t *testing.T, server *RpcServer, params string, onWait func()) (<-chan blocksReadinessResult, <-chan [2]int) {
	t.Helper()
	finished := make(chan [2]int, 1)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		base := r.Context()
		owner := newResponseOwner(base, w, server.queryResponses, time.Now().Add(historyResponseTimeout))
		ctx := &blocksReadinessContext{Context: context.WithValue(base, queryResponseKey{}, owner), owner: owner, onWait: onWait}
		server.rpcService.ServeHTTP(w, r.WithContext(ctx))
		if err := owner.release(); err != nil {
			t.Errorf("release query response: %v", err)
		}
		finished <- [2]int{owner.calls, ctx.waits}
	}))
	t.Cleanup(endpoint.Close)
	result := make(chan blocksReadinessResult, 1)
	go func() {
		body, err := historyHTTPPost(endpoint.URL, `{"jsonrpc":"2.0","id":1,"method":"getBlocks","params":`+params+`}`)
		result <- blocksReadinessResult{body: body, err: err}
	}()
	return result, finished
}

func requireBlocksReadinessResult(t *testing.T, result blocksReadinessResult, want string) {
	t.Helper()
	require.NoError(t, result.err)
	var body map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(result.body, &body))
	require.NotContains(t, body, "error", "%s", result.body)
	require.JSONEq(t, want, string(body["result"]))
}

func prepareBlocksReadinessTip(t *testing.T, server *RpcServer) {
	t.Helper()
	require.NoError(t, server.RecordBlockHistory(&b.Block{Slot: 13, ParentSlot: 12, Blockhash: solana.Hash{13}}))
	require.NoError(t, server.PrepareBlockHistory(13))
}

func TestGetBlocksWaitsForInitialAccountPublication(t *testing.T) {
	server, original := getBlocksFixture(t)
	original.Close()
	prepareBlocksReadinessTip(t, server)
	barrier := &blocksCommitBarrier{entered: make(chan struct{}), release: make(chan struct{})}
	unobserve := server.acctsDb.ObserveAccountState(barrier)
	defer unobserve()
	var release sync.Once
	unblock := func() { release.Do(func() { close(barrier.release) }) }
	defer unblock()
	committed := make(chan error, 1)
	go func() {
		_, err := server.acctsDb.CommitBatch([]accounts.SlotDelta{{Slot: 13}}, 13, nil, nil)
		if err == nil {
			err = server.SetRootedBlockHistorySlot(13)
			server.SetRootedBankState(13, 3, 0)
		}
		committed <- err
	}()
	<-barrier.entered
	version, stable := server.acctsDb.CommittedAccountVersion()
	require.False(t, stable)
	require.Equal(t, uint64(1), version&1, "the real CommitBatch must still own its publication fence")
	waited := make(chan struct{})
	result, finished := blocksReadinessRequest(t, server, `[10,13,{"minContextSlot":13}]`, func() { close(waited) })
	var early *blocksReadinessResult
	select {
	case <-waited:
		select {
		case value := <-result:
			early = &value
			t.Error("request returned while the actual account commit remained odd")
		case <-time.After(20 * time.Millisecond):
		}
	case value := <-result:
		early = &value
		t.Error("request refused before waiting for the active CommitBatch")
	}
	unblock()
	require.NoError(t, <-committed)
	if early == nil {
		value := <-result
		early = &value
	}
	requireBlocksReadinessResult(t, *early, `[10,12,13]`)
	counts := <-finished
	require.Equal(t, 1, counts[0], "publication waits must not consume another query call")
	require.Greater(t, counts[1], 1, "one 1ms retry cannot cover this 20ms real commit")
	require.Zero(t, len(server.queryResponses))
}
