package rpcserver

import (
	"context"
	"errors"

	"net"

	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"

	"github.com/stretchr/testify/require"
)

type lifecycleRPCProbe struct {
	call func(context.Context) (string, error)
	work atomic.Int32
}

func activationCache(t *testing.T) *txstatus.ResultCache {
	t.Helper()
	cache, err := txstatus.NewResultCache(txstatus.ResultBankID{Slot: 20, Blockhash: solana.Hash{20}})
	require.NoError(t, err)
	return cache
}

func (probe *lifecycleRPCProbe) GetBankHash(ctx context.Context) (string, error) {
	probe.work.Add(1)
	if probe.call != nil {
		return probe.call(ctx)
	}
	return "ok", nil
}

type lifecycleProfile struct {
	name              string
	history, statuses bool
}

var lifecycleProfiles = []lifecycleProfile{
	{name: "history", history: true},
	{name: "statuses", statuses: true},
	{name: "both", history: true, statuses: true},
}

func newLifecycleRPCProfile(t *testing.T, probe *lifecycleRPCProbe, profile lifecycleProfile, wantShutdownError ...error) *RpcServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	rpc := jsonrpc.NewServer()
	rpc.Register("Lifecycle", probe)
	rpc.AliasMethod("getBankHash", "Lifecycle.GetBankHash")
	server := &RpcServer{listener: listener, rpcService: rpc}
	if profile.history {
		store, err := transactionhistory.Open(t.TempDir(), [32]byte{1}, transactionhistory.DefaultLimits())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close()) })
		server.InitTransactionHistory(store)
	}
	if profile.statuses {
		require.NoError(t, server.InitTransactionResults(activationCache(t)))
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		joined, err := server.Shutdown(ctx)
		require.True(t, joined, "test must join handlers before closing its store")
		if len(wantShutdownError) == 0 {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, wantShutdownError[0])
		}
	})
	return server
}

func TestHistoryHTTPShutdownJoinsHandlers(t *testing.T) {
	for _, profile := range lifecycleProfiles {
		t.Run(profile.name, func(t *testing.T) { testHTTPShutdownJoinsHandlers(t, profile) })
	}
}

func testHTTPShutdownJoinsHandlers(t *testing.T, profile lifecycleProfile) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	probe := &lifecycleRPCProbe{}
	server := newLifecycleRPCProfile(t, probe, profile)
	probe.call = func(context.Context) (string, error) {
		closeView := func() error { return nil }
		if server.transactionHistory != nil {
			view, err := server.transactionHistory.Snapshot()
			if err != nil {
				return "", err
			}
			closeView = view.Close
		}
		close(entered)
		<-release
		return "ok", closeView()
	}
	require.NoError(t, server.Start())
	lifecycle := server.lifecycle
	require.NoError(t, server.Start())
	require.Same(t, lifecycle, server.lifecycle, "Start must not create another refresh or Serve goroutine")
	endpoint := "http://" + server.listener.Addr().String()
	done := make(chan error, 1)
	go func() {
		body, err := historyHTTPPost(endpoint, `{"jsonrpc":"2.0","id":1,"method":"getBankHash"}`)
		if err == nil && !strings.Contains(string(body), `"result":"ok"`) {
			err = errors.New("missing RPC response")
		}
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("HTTP handler did not enter")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	joined, err := server.Shutdown(ctx)
	require.False(t, joined)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Error(t, server.Start(), "shutdown cannot restart the listener")
	if server.transactionHistory != nil {
		require.ErrorIs(t, server.transactionHistory.Close(), transactionhistory.ErrSnapshotsOpen, "blocked handler still owns a live snapshot")
	}
	select {
	case err := <-done:
		t.Fatalf("active handler was not joined or finished: %v", err)
	default:
	}
	_, err = historyHTTPPost(endpoint, `{"jsonrpc":"2.0","id":2,"method":"getBankHash"}`)
	require.Error(t, err, "shutdown must refuse new connections")
	unblock.Do(func() { close(release) })
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("released handler did not finish")
	}
	ctx, cancel = context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	joined, err = server.Shutdown(ctx)
	require.True(t, joined)
	require.NoError(t, err)
	joined, err = server.Shutdown(ctx)
	require.True(t, joined)
	require.NoError(t, err)
	select {
	case <-server.lifecycle.refreshDone:
	default:
		t.Fatal("shutdown must join refresh too")
	}
	if server.transactionHistory != nil {
		view, err := server.transactionHistory.Snapshot()
		require.NoError(t, err, "Shutdown borrows but never closes the history store")
		require.NoError(t, view.Close())
	}
}
