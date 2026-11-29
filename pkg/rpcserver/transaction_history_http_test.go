package rpcserver

import (
	"context"

	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"

	"sync/atomic"
	"testing"
	"time"

	"github.com/filecoin-project/go-jsonrpc"

	"github.com/stretchr/testify/require"
)

type historyHTTPProbe struct {
	payload func(context.Context) any
	work    atomic.Int32
}

func (probe *historyHTTPProbe) Payload(ctx context.Context) (any, error) {
	if err := acquireHistoryResponse(ctx); err != nil {
		return nil, err
	}
	probe.work.Add(1)
	return probe.payload(ctx), nil
}

func (*historyHTTPProbe) Cheap(context.Context) (string, error) { return "cheap", nil }

func newHistoryHTTPRPC(probe *historyHTTPProbe) *jsonrpc.RPCServer {
	rpc := jsonrpc.NewServer()
	rpc.Register("Probe", probe)
	return rpc
}

func historyHTTPPost(endpoint, body string) ([]byte, error) {
	client := &http.Client{Timeout: 3 * time.Second}
	response, err := client.Post(endpoint, "application/json", strings.NewReader(body))
	if err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(response.Body)
	return data, errors.Join(readErr, response.Body.Close())
}

type historyHTTPMarshalProbe struct {
	entered chan<- struct{}
	release <-chan struct{}
}

func (probe historyHTTPMarshalProbe) MarshalJSON() ([]byte, error) {
	probe.entered <- struct{}{}
	<-probe.release
	return []byte(`"payload"`), nil
}

func TestHistoryHTTPResponseSlowWriteExpires(t *testing.T) {
	slots := make(chan struct{}, 2)
	probe := &historyHTTPProbe{payload: func(context.Context) any { return strings.Repeat("x", 2<<20) }}
	rpc := newHistoryHTTPRPC(probe)
	entered, done := make(chan struct{}), make(chan error, 1)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, owner := historyResponseContext(r.Context(), w, slots)
		owner.deadline = time.Now().Add(250 * time.Millisecond)
		defer func() { done <- owner.release() }()
		close(entered)
		rpc.ServeHTTP(w, r.WithContext(ctx))
	}))
	server.Config.ConnState = func(connection net.Conn, state http.ConnState) {
		if state == http.StateNew {
			if tcp, ok := connection.(*net.TCPConn); ok {
				if err := tcp.SetWriteBuffer(1024); err != nil {
					t.Errorf("set small test write buffer: %v", err)
				}
			}
		}
	}
	server.Start()
	defer server.Close()
	connection, err := net.Dial("tcp", server.Listener.Addr().String())
	require.NoError(t, err)
	defer connection.Close()
	require.NoError(t, connection.(*net.TCPConn).SetReadBuffer(1024))
	body := `{"jsonrpc":"2.0","id":1,"method":"Probe.Payload"}`
	_, err = io.WriteString(connection, "POST / HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nContent-Length: "+fmt.Sprint(len(body))+"\r\n\r\n"+body)
	require.NoError(t, err)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("slow-client request did not start")
	}
	require.Eventually(t, func() bool { return len(slots) == 1 }, time.Second, time.Millisecond)
	select {
	case err := <-done:
		require.Error(t, err, "unread large response must hit its write deadline")
	case <-time.After(2 * time.Second):
		t.Fatal("write deadline did not release slow client")
	}
	require.Zero(t, len(slots))
	require.Equal(t, int32(1), probe.work.Load())
}
