package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Synthetic end-to-end feed and reader check; run only with loopback isolation.
func TestFastExecutedFeedReaderWSAndGET(t *testing.T) {
	core := replayDetailLiveCore(0)
	genesis := "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d"
	core.Binding.GenesisHash = &genesis
	now := time.Now().UTC()
	value := FastExecuted{SchemaVersion: 1, Family: "recent_executed", Scope: "locally_executed", State: "fresh", Sequence: 1,
		SampledAt: now, Binding: FastExecutedBinding{RunID: core.Binding.RunID, GenesisHash: &genesis,
			NodeStartedAt: core.Binding.NodeStartedAt, Attempt: core.Binding.Attempt, Rewinds: core.Binding.Rewinds,
			AttemptStartedAt: core.Binding.AttemptStartedAt},
		Records: []ExecutedSlot{{At: now, Slot: 3, Bankhash: "11111111111111111111111111111111"}}}
	path := socketPath(t)
	feed, err := ListenFeedWithDetails(context.Background(), path, "", func() Snapshot {
		s := replayDetailLiveStatus(core)
		s.Replay.SampledAt = time.Now().UTC()
		s.Replay.Completed = &CompletedBlock{At: now, Slot: 3, Bankhash: value.Records[0].Bankhash}
		return s
	}, DetailSamplers{Replay: func(at time.Time) (ReplayDetailCore, error) {
		copy := core
		copy.CapturedAt = at.UTC()
		return copy, nil
	}, FastExecuted: func() (FastExecuted, bool) { return value, true }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(feed.Close)
	address, cancel, done := replayDetailPublicServer(t, path, PublicOptions{Resources: true, ReplayDetails: true, FastExecuted: true})
	t.Cleanup(func() { replayDetailStopPublic(t, cancel, done) })
	dialer := websocket.Dialer{HandshakeTimeout: time.Second, NetDialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", strings.TrimPrefix(address, "http://"))
	}}
	conn, _, err := dialer.Dial("ws://stats.example/websocket?"+advancedProfileQuery, http.Header{"Origin": {"https://stats.example"}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetReadDeadline(time.Now().Add(4 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for {
		_, frame, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("waiting for fast hint: %v", err)
		}
		var hint struct {
			Topic string `json:"topic"`
			Key   string `json:"key"`
			Value any    `json:"value"`
		}
		if json.Unmarshal(frame, &hint) == nil && hint.Topic == "mithril" && hint.Key == "recent_executed" && hint.Value == true {
			break
		}
	}
	status, body, headers := replayDetailPublicRequest(t, address, "/api/v1/details/recent-executed", "stats.example", "https://stats.example")
	var got FastExecuted
	if status != http.StatusOK || json.Unmarshal(body, &got) != nil || got.Sequence != value.Sequence || len(got.Records) != 1 || got.Records[0].Slot != 3 || headers.Get(statusRemainingHeader) == "" || headers.Get(replayDetailRemainingHeader) == "" {
		t.Fatalf("invalid fast response: status=%d body=%s", status, body)
	}
	statusCode, _, statusHeaders := replayDetailPublicRequest(t, address, "/api/v1/status?"+advancedProfileQuery, "stats.example", "https://stats.example")
	if statusCode != http.StatusOK || statusHeaders.Get(statusRemainingHeader) == "" {
		t.Fatalf("invalid parent status: %d", statusCode)
	}
}

type observedWriteConn struct {
	net.Conn
	started chan struct{}
	once    sync.Once
}

func (c *observedWriteConn) Write(b []byte) (int, error) {
	c.once.Do(func() { close(c.started) })
	return c.Conn.Write(b)
}

func TestFastResponseInvalidationDuringBufferedFlush(t *testing.T) {
	server, client := net.Pipe()
	defer client.Close()
	conn := &observedWriteConn{Conn: server, started: make(chan struct{})}
	listener := &pipeListener{connections: make(chan net.Conn, 1), done: make(chan struct{})}
	listener.connections <- conn
	defer listener.Close()
	invalidated, handled := make(chan struct{}), make(chan struct{})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(handled)
		writeFastResponse(w, r, []byte(`{"x":1}`), time.Time{}, time.Now().Add(3*time.Second), invalidated, nil, func() bool { return true })
	})
	httpServer := &http.Server{Handler: h}
	defer httpServer.Close()
	go httpServer.Serve(listener)
	if _, err := client.Write([]byte("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-conn.started:
	case <-time.After(time.Second):
		t.Fatal("response did not reach blocked connection")
	}
	close(invalidated)
	select {
	case <-handled:
	case <-time.After(time.Second):
		t.Fatal("invalidation did not interrupt flush")
	}
	client.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	buf := make([]byte, 4096)
	if n, _ := client.Read(buf); n != 0 {
		t.Fatalf("invalidated response sent %d bytes", n)
	}
}

func TestFastExecutedRouteOptIn(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "disabled", true: "enabled"}[enabled], func(t *testing.T) {
			path := socketPath(t)
			core := replayDetailLiveCore(0)
			details := DetailSamplers{Replay: func(time.Time) (ReplayDetailCore, error) { return core, nil }}
			if enabled {
				details.FastExecuted = func() (FastExecuted, bool) { return FastExecuted{}, false }
			}
			feed, err := ListenFeedWithDetails(context.Background(), path, "", func() Snapshot { return replayDetailLiveStatus(core) }, details)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(feed.Close)
			c := newCollector(path)
			t.Cleanup(c.client.CloseIdleConnections)
			resp, err := c.client.Get("http://node/details/recent-executed")
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			want := http.StatusNotFound
			if enabled {
				want = http.StatusServiceUnavailable
			}
			if resp.StatusCode != want {
				t.Fatalf("private route: got %d want %d", resp.StatusCode, want)
			}

			address, cancel, done := replayDetailPublicServer(t, path, PublicOptions{Resources: true, ReplayDetails: true, FastExecuted: enabled})
			defer replayDetailStopPublic(t, cancel, done)
			status, _, _ := replayDetailPublicRequest(t, address, "/api/v1/details/recent-executed", "stats.example", "https://stats.example")
			if status != want {
				t.Fatalf("public route: got %d want %d", status, want)
			}
		})
	}
	_, err := ListenFeedWithDetails(context.Background(), socketPath(t), "", func() Snapshot { return Snapshot{} }, DetailSamplers{
		FastExecuted: func() (FastExecuted, bool) { return FastExecuted{}, false },
	})
	if err == nil {
		t.Fatal("private fast route accepted without replay details")
	}
}

func TestFastExecutedPublicBurstAndSustainedRate(t *testing.T) {
	for _, viewers := range []int{3, 4} {
		t.Run(strconv.Itoa(viewers)+"_viewers", func(t *testing.T) {
			now := time.Now()
			value, gate := fastExecutedFixture(now)
			c := &collector{clockOrigin: now}
			c.detailGate.Store(&gate)
			frame := &frameSet{freshUntil: now.Add(StaleAfter), clockOrigin: now, clockUncertain: &c.clockUncertain}
			frame.fence.nodeEpoch, frame.fence.families[statusReplay] = 1, 1
			c.latest.Store(frame)
			body, err := json.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
			r := newFastExecutedReader(&http.Client{Transport: &http.Transport{}}, &c.detailGate)
			defer r.client.CloseIdleConnections()
			r.latest.Store(&fastExecutedPublication{value: value, body: body, stamp: gate.stamp,
				freshUntil: now.Add(StaleAfter), invalidated: make(chan struct{})})
			configuredRate := r.limit.Limit()
			// Pause refill so even slow race builds exercise one synchronized burst.
			r.limit.SetLimitAt(now, 0)
			request := func() *httptest.ResponseRecorder {
				w := httptest.NewRecorder()
				r.serveHTTP(fastRecorder{w}, httptest.NewRequest(http.MethodGet, "/api/v1/details/recent-executed", nil), c)
				return w
			}
			start := make(chan struct{})
			responses := make(chan *httptest.ResponseRecorder, viewers)
			for range viewers {
				go func() { <-start; responses <- request() }()
			}
			close(start)
			for range viewers {
				w := <-responses
				if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), body) ||
					w.Header().Get(statusRemainingHeader) == "" || w.Header().Get(replayDetailRemainingHeader) == "" {
					t.Errorf("%d-viewer cached burst: status=%d body=%s", viewers, w.Code, w.Body.String())
				}
			}
			if t.Failed() || viewers != 4 {
				return
			}
			if w := request(); w.Code != http.StatusTooManyRequests {
				t.Fatalf("fifth burst request escaped the bound: %d", w.Code)
			}
			// Restore the constructor's rate, then offer 20/s on a virtual clock.
			// A fresh burst is consumed first, so only sustained refill can admit.
			at := time.Now()
			r.limit.SetLimitAt(at, configuredRate)
			at = at.Add(time.Second)
			if !r.limit.AllowN(at, 4) {
				t.Fatal("burst did not recover after an idle second")
			}
			accepted := 0
			for i := 1; i <= 200; i++ {
				if r.limit.AllowN(at.Add(time.Duration(i)*50*time.Millisecond), 1) {
					accepted++
				}
			}
			if accepted < 119 || accepted > 120 {
				t.Fatalf("sustained admission changed: accepted %d/200 requests over ten seconds", accepted)
			}
			t.Logf("four cached viewers admitted; fifth rejected; sustained accepted=%d/200 over ten seconds", accepted)
		})
	}
}
