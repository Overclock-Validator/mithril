package rpcserver

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// These callbacks run on the HTTP handler's goroutine. Err calls 3 and 7
// reach the first slot probe of each three-slot attempt. Done reaches the
// publication wait only after the first read has completed five Err calls.
type blocksReselectionContext struct {
	*blocksReadContext
	onSecondRead func()
	onWait       func()
	waitChecks   int
}

func (ctx *blocksReselectionContext) Err() error {
	err := ctx.blocksReadContext.Err()
	if ctx.checks == 7 && ctx.onSecondRead != nil {
		action := ctx.onSecondRead
		ctx.onSecondRead = nil
		action()
	}
	return err
}

func (ctx *blocksReselectionContext) Done() <-chan struct{} {
	if ctx.checks == 5 && ctx.onWait != nil {
		action := ctx.onWait
		ctx.onWait = nil
		ctx.waitChecks = ctx.checks
		action()
	}
	return ctx.blocksReadContext.Context.Done()
}

func TestGetBlocksHTTPReselectionStaysBounded(t *testing.T) {
	server, original := getBlocksFixture(t)
	original.Close()
	changes, waits := 0, 0
	finished := make(chan *blocksReselectionContext, 1)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		change := func() {
			changes++
			server.SetRootedBankState(12, 2, 0)
		}
		ctx := &blocksReselectionContext{
			blocksReadContext: &blocksReadContext{Context: r.Context(), action: change},
			onSecondRead:      change,
			onWait:            func() { waits++ },
		}
		server.ServeHTTP(w, r.WithContext(ctx))
		finished <- ctx
	}))
	t.Cleanup(endpoint.Close)
	endpoint.Client().Timeout = 5 * time.Second
	body := getBlockHistoryHTTPCall(t, endpoint, "getBlocks", `[10,12]`)
	ctx := <-finished
	requireGetBlockHistoryError(t, body, -32004, "Block not available for slot 10")
	require.Equal(t, 2, changes)
	require.Equal(t, 1, waits)
	require.Equal(t, 9, ctx.checks, "the second invalidation must not admit a third selection")
}
