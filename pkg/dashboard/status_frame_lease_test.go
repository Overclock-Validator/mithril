package dashboard

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestStatusCapIndependentClockBounds(t *testing.T) {
	now := time.Now()
	lease := newStatusFrameLease(now.Add(4 * time.Second))
	old := lease.value.Load()
	lease.tighten(now.Add(3*time.Second), now.Round(0).Add(2*time.Second))
	select {
	case <-old.changed:
	default:
		t.Fatal("shortening did not signal existing frame users")
	}
	value := lease.value.Load()
	lease.tighten(now.Add(5*time.Second), now.Round(0).Add(5*time.Second))
	if lease.value.Load() != value {
		t.Fatal("later bounds extended or needlessly changed a cap")
	}
	frame := &frameSet{freshUntil: now.Add(4 * time.Second), lease: lease, clockOrigin: now, clockUncertain: &atomic.Bool{}}
	remaining, ok := frame.remainingStatus(0, now)
	if !ok || remaining != 2*time.Second {
		t.Fatalf("earlier wall bound ignored: %v", remaining)
	}
	lease.tighten(now.Add(time.Second), now.Round(0).Add(5*time.Second))
	remaining, ok = frame.remainingStatus(0, now)
	if !ok || remaining != time.Second {
		t.Fatalf("earlier monotonic bound ignored: %v", remaining)
	}
}

func TestStatusCapBoundedRetirement(t *testing.T) {
	now := time.Now()
	c, _ := statusLeaseFixture(t, statusLeaseFixtureValue{sample: testSnapshot(now.UTC()), headers: []string{"5000"}})
	c.poll(context.Background(), now)
	old := c.latest.Load()
	for range 16 {
		c.poll(context.Background(), time.Now().UTC())
	}
	if len(c.statusLeases) != 16 {
		t.Fatalf("lease set exceeded its bound: %d", len(c.statusLeases))
	}
	if _, ok := old.remainingStatus(0, time.Now()); ok {
		t.Fatal("evicted old frame retained a live deadline")
	}
	if _, ok := c.latest.Load().remainingStatus(0, time.Now()); !ok {
		t.Fatal("retirement invalidated the newest fresh frame")
	}
}

func TestStatusCapRepeatedSampleKeepsWallBound(t *testing.T) {
	now := time.Now()
	c, _ := statusLeaseFixture(t, statusLeaseFixtureValue{sample: testSnapshot(now.UTC()), headers: []string{"5000"}})
	c.poll(context.Background(), now)
	if c.statusSampleEnd.IsZero() {
		t.Fatal("first sample did not establish a bound")
	}
	// Simulate a wall-only expiry while the monotonic component is still live.
	c.statusSampleWall = time.Now().Round(0).Add(-time.Millisecond)
	c.poll(context.Background(), time.Now().UTC())
	if frame := c.latest.Load(); frame == nil || !frame.freshUntil.IsZero() || c.statusSampleWall.After(time.Now().Round(0)) {
		t.Fatal("repeated sample renewed its earlier wall deadline")
	}
}

func TestStatusCapBlockedWebSocket(t *testing.T) {
	for _, profile := range []int{0, 3, 4} {
		t.Run(strconv.Itoa(profile), func(t *testing.T) {
			now := time.Now()
			c := newCollector("/unused")
			c.public = true
			snapshot := testSnapshot(now.UTC())
			frame, err := c.encode(&snapshot, "fresh", now)
			if err != nil {
				t.Fatal(err)
			}
			frame.freshUntil, frame.clockOrigin, frame.clockUncertain = now.Add(5*time.Second), c.clockOrigin, &c.clockUncertain
			frame.lease = newStatusFrameLease(frame.freshUntil)
			c.latest.Store(frame)
			entered := make(chan struct{})
			handlerDone := make(chan struct{})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(handlerDone)
				conn, err := upgrader.Upgrade(delayedStatusResponse{ResponseWriter: w, entered: entered}, r, nil)
				if err == nil {
					streamProfile(ctx, conn, c, profile)
				}
			}))
			defer server.Close()
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("status write did not block")
			}
			deadline := time.Now().Add(150 * time.Millisecond)
			frame.lease.tighten(deadline, deadline.Round(0))
			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			if _, _, err := conn.ReadMessage(); err == nil {
				t.Fatal("blocked frame succeeded after its status lease shortened")
			} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
				t.Fatal("client timed out without observing a server-side close")
			}
			select {
			case <-handlerDone:
			case <-time.After(2 * time.Second):
				t.Fatal("blocked stream handler did not exit")
			}
		})
	}
}

func TestStatusCapUnavailableProfiles(t *testing.T) {
	now := time.Now()
	frame := &frameSet{freshUntil: now.Add(time.Second), safetyUnavailable: true, advancedUnavailable: true, lease: newStatusFrameLease(now.Add(time.Second)),
		clockOrigin: now, clockUncertain: &atomic.Bool{}}
	frame.lease.tighten(now.Add(-time.Second), now.Round(0).Add(-time.Second))
	if _, ok := frame.remainingStatus(0, now); ok {
		t.Fatal("expired default profile remained fresh")
	}
	if remaining, ok := frame.remainingStatus(3, now); !ok || remaining != 0 {
		t.Fatal("unavailable v3 profile inherited a fresh lease")
	}
	if remaining, ok := frame.remainingStatus(4, now); !ok || remaining != 0 {
		t.Fatal("unavailable advanced profile inherited a fresh lease")
	}
	legacy := &frameSet{}
	if remaining, ok := legacy.remainingStatus(0, now); !ok || remaining != 0 {
		t.Fatal("legacy unavailable frame behavior changed")
	}
}

func TestStatusCapHealthyWebSocketUpdate(t *testing.T) {
	for _, profile := range []int{0, 3, 4} {
		t.Run(strconv.Itoa(profile), func(t *testing.T) {
			now := time.Now()
			c := newCollector("/unused")
			c.public = true
			snapshot := testSnapshot(now.UTC())
			first, err := c.encode(&snapshot, "fresh", now)
			if err != nil {
				t.Fatal(err)
			}
			first.freshUntil, first.clockOrigin, first.clockUncertain = now.Add(4*time.Second), c.clockOrigin, &c.clockUncertain
			first.lease = newStatusFrameLease(first.freshUntil)
			c.publishStatusFrame(first)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			handlerDone := make(chan struct{})
			upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(handlerDone)
				conn, err := upgrader.Upgrade(w, r, nil)
				if err == nil {
					streamProfile(ctx, conn, c, profile)
				}
			}))
			defer server.Close()
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				_ = conn.Close()
				cancel()
				select {
				case <-handlerDone:
				case <-time.After(2 * time.Second):
					t.Error("healthy stream did not exit")
				}
			}()
			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			if _, _, err := conn.ReadMessage(); err != nil {
				t.Fatal("initial status was not delivered", err)
			}
			snapshot.SampledAt = snapshot.SampledAt.Add(100 * time.Millisecond)
			next, err := c.encode(&snapshot, "fresh", time.Now())
			if err != nil {
				t.Fatal(err)
			}
			next.freshUntil, next.clockOrigin, next.clockUncertain = time.Now().Add(4*time.Second), c.clockOrigin, &c.clockUncertain
			next.lease = newStatusFrameLease(next.freshUntil)
			shorter := time.Now().Add(1500 * time.Millisecond)
			first.lease.tighten(shorter, shorter.Round(0))
			priorUpdate := c.statusUpdate.Load()
			c.publishStatusFrame(next)
			select {
			case <-priorUpdate.changed:
			default:
				t.Fatal("new status did not notify existing streams")
			}
			_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			if _, _, err := conn.ReadMessage(); err != nil {
				t.Fatal("healthy new sample disconnected instead of updating", err)
			}
		})
	}
}

func TestStatusCapTransientSourceFailureReconnects(t *testing.T) {
	now := time.Now()
	snapshot := testSnapshot(now.UTC())
	var source atomic.Pointer[Snapshot]
	source.Store(&snapshot)
	var failed atomic.Bool
	path := replayDetailReaderServer(t, func(w http.ResponseWriter, _ *http.Request) {
		if failed.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set(statusRemainingHeader, "5000")
		_ = json.NewEncoder(w).Encode(source.Load())
	})
	c := newCollector(path)
	defer c.client.CloseIdleConnections()
	c.public = true
	c.poll(context.Background(), now)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	finished := make(chan struct{}, 2)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() { finished <- struct{}{} }()
		conn, err := upgrader.Upgrade(w, r, nil)
		if err == nil {
			streamProfile(ctx, conn, c, 0)
		}
	}))
	defer server.Close()
	dial := func() *websocket.Conn {
		t.Helper()
		conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, _, err := conn.ReadMessage(); err != nil {
			conn.Close()
			t.Fatal("fresh status not delivered", err)
		}
		return conn
	}
	first := dial()
	defer first.Close()
	oldLease := c.latest.Load().lease.value.Load()
	done := make(chan struct{})
	failed.Store(true)
	go func() { defer close(done); c.poll(context.Background(), time.Now().UTC()) }()
	defer func() {
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("failed status poll did not exit")
		}
	}()
	select {
	case <-oldLease.changed:
	case <-time.After(3 * time.Second):
		t.Fatal("failed source did not invalidate the old status")
	}
	_ = first.SetReadDeadline(time.Now().Add(2 * time.Second))
	resolved := false
	// A failure can either close the stream or replace it with a stale status.
	// Frames written before invalidation may already be in the socket buffer.
	for range 16 {
		_, body, err := first.ReadMessage()
		if err != nil {
			if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
				t.Fatal("stream neither closed nor reported the failed source")
			}
			resolved = true
			break
		}
		var frame struct {
			Value struct {
				SourceState string `json:"source_state"`
			} `json:"value"`
		}
		if json.Unmarshal(body, &frame) == nil && frame.Value.SourceState != "" && frame.Value.SourceState != "fresh" {
			resolved = true
			break
		}
	}
	if !resolved {
		t.Fatal("failed stream retained fresh status through buffered frames")
	}
	_ = first.Close()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("failed stream did not exit after client close")
	}
	<-done
	failed.Store(false)
	recovered := snapshot
	recovered.SampledAt = time.Now().UTC()
	if !recovered.SampledAt.After(snapshot.SampledAt) {
		recovered.SampledAt = snapshot.SampledAt.Add(time.Nanosecond)
	}
	source.Store(&recovered)
	c.poll(context.Background(), time.Now().UTC())
	second := dial()
	_ = second.Close()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("reconnected stream did not exit")
	}
}

type statusLeaseFixtureValue struct {
	sample  Snapshot
	headers []string
	delay   time.Duration
}

func statusLeaseFixture(t *testing.T, value statusLeaseFixtureValue) (*collector, *atomic.Pointer[statusLeaseFixtureValue]) {
	c, current, _ := statusLeaseFixturePath(t, value)
	return c, current
}

func statusLeaseFixturePath(t *testing.T, value statusLeaseFixtureValue) (*collector, *atomic.Pointer[statusLeaseFixtureValue], string) {
	t.Helper()
	path := socketPath(t)
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	current := new(atomic.Pointer[statusLeaseFixtureValue])
	current.Store(&value)
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v := current.Load()
		for _, header := range v.headers {
			w.Header().Add(statusRemainingHeader, header)
		}
		if v.delay > 0 {
			time.Sleep(v.delay)
		}
		if err := json.NewEncoder(w).Encode(v.sample); err != nil {
			t.Error(err)
		}
	})}
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	c := newCollector(path)
	t.Cleanup(func() { c.client.CloseIdleConnections(); _ = server.Close(); _ = listener.Close(); <-done })
	return c, current, path
}

func TestCollectorDoesNotRefreshExpiredPrivateStatus(t *testing.T) {
	now := time.Now().UTC()
	c, _ := statusLeaseFixture(t, statusLeaseFixtureValue{sample: testSnapshot(now), headers: []string{"0"}})
	c.poll(context.Background(), now)
	if got := statusFields(t, c.latest.Load())["source_state"]; got != "stale" {
		t.Fatalf("expired private status reported %v, want stale", got)
	}
}

func TestStatusLeaseHeader(t *testing.T) {
	for _, tc := range []struct {
		values    []string
		remaining time.Duration
		present   bool
		valid     bool
	}{
		{nil, 0, false, true}, {[]string{"0"}, 0, true, true},
		{[]string{"1"}, time.Millisecond, true, true}, {[]string{"5000"}, 5 * time.Second, true, true},
		{[]string{"5001"}, 0, true, false}, {[]string{"01"}, 0, true, false},
		{[]string{"+1"}, 0, true, false}, {[]string{"-1"}, 0, true, false},
		{[]string{" 1"}, 0, true, false}, {[]string{"1, 2"}, 0, true, false},
		{[]string{"1", "1"}, 0, true, false},
	} {
		h := make(http.Header)
		for _, v := range tc.values {
			h.Add(statusRemainingHeader, v)
		}
		remaining, present, valid := statusLease(h)
		if remaining != tc.remaining || present != tc.present || valid != tc.valid {
			t.Errorf("header %q: got %v, %v, %v", tc.values, remaining, present, valid)
		}
	}
}

func TestCollectorStatusLeaseRepeatsAndLegacyReplacement(t *testing.T) {
	now := time.Now().UTC()
	value := statusLeaseFixtureValue{sample: testSnapshot(now), headers: []string{"5000"}}
	c, current := statusLeaseFixture(t, value)
	update := func(v statusLeaseFixtureValue) { current.Store(&v) }
	poll := func(want string) {
		t.Helper()
		c.poll(context.Background(), now)
		if got := statusFields(t, c.latest.Load())["source_state"]; got != want {
			t.Fatalf("source state: got %v, want %s", got, want)
		}
	}
	poll("fresh")
	value.headers = []string{"0"}
	update(value)
	poll("stale")
	value.headers = []string{"5000"}
	update(value)
	poll("stale") // Re-reading the same sample must not extend its lease.
	value.headers = nil
	update(value)
	poll("stale") // A leased run cannot silently become a legacy source.
	value.sample.RunID = "replacement-run"
	update(value)
	poll("fresh") // A different legacy run remains supported.
}

func TestCollectorRejectsChangedStatusAtSameSampleTime(t *testing.T) {
	for _, headers := range [][]string{nil, {"5000"}} {
		t.Run(fmt.Sprintf("leased=%t", headers != nil), func(t *testing.T) {
			now := time.Now().UTC()
			value := statusLeaseFixtureValue{sample: testSnapshot(now), headers: headers}
			c, current := statusLeaseFixture(t, value)
			c.poll(context.Background(), now)
			if c.last == nil || c.last.Phase != "replaying" {
				t.Fatal("initial status not accepted")
			}
			value.sample.Phase = "stopping"
			current.Store(&value)
			c.poll(context.Background(), now)
			if c.last == nil || c.last.Phase != "replaying" || statusFields(t, c.latest.Load())["source_state"] != "stale" {
				t.Fatal("changed status at the same sample time was accepted as fresh")
			}
			value.sample.SampledAt = now.Add(time.Millisecond)
			current.Store(&value)
			c.poll(context.Background(), value.sample.SampledAt)
			if c.last == nil || c.last.Phase != "stopping" || statusFields(t, c.latest.Load())["source_state"] != "fresh" {
				t.Fatal("newer valid status did not restore freshness")
			}
		})
	}
}

func TestPrivateFeedRejectsChangedCachedSampleAtSameTime(t *testing.T) {
	path := socketPath(t)
	var sample atomic.Pointer[Snapshot]
	good := testSnapshot(time.Now().UTC())
	sample.Store(&good)
	feed, err := ListenFeed(context.Background(), path, func() Snapshot { return *sample.Load() })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(feed.Close)
	bad := good
	bad.Mode = "invalid"
	sample.Store(&bad) // Keep later ticker samples from replacing the test body.
	original := feed.latest.Load()
	var changed Snapshot
	if err := json.Unmarshal(original.body, &changed); err != nil {
		t.Fatal(err)
	}
	c := newCollector(path)
	t.Cleanup(c.client.CloseIdleConnections)
	c.poll(context.Background(), time.Now())
	if c.last == nil || c.last.Phase != "replaying" {
		t.Fatal("initial private-feed sample not accepted")
	}
	changed.Phase = "stopping"
	body, err := json.Marshal(changed)
	if err != nil {
		t.Fatal(err)
	}
	feed.latest.Store(&feedStatus{body: body, freshUntil: original.freshUntil})
	c.poll(context.Background(), time.Now())
	if c.last == nil || c.last.Phase != "replaying" || statusFields(t, c.latest.Load())["source_state"] != "stale" {
		t.Fatal("changed cached body was accepted under the earlier sample time")
	}
}

func TestCollectorStatusLeaseIncludesResponseDelay(t *testing.T) {
	now := time.Now().UTC()
	c, _ := statusLeaseFixture(t, statusLeaseFixtureValue{sample: testSnapshot(now), headers: []string{"1"}, delay: 10 * time.Millisecond})
	c.poll(context.Background(), now)
	if got := statusFields(t, c.latest.Load())["source_state"]; got != "stale" {
		t.Fatalf("delayed response reported %v, want stale", got)
	}
}

func TestPrivateFeedPublishesOriginalStatusLease(t *testing.T) {
	path := socketPath(t)
	var sample atomic.Pointer[Snapshot]
	good := testSnapshot(time.Now().UTC())
	sample.Store(&good)
	feed, err := ListenFeed(context.Background(), path, func() Snapshot { return *sample.Load() })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(feed.Close)
	bad := good
	bad.Mode = "invalid"
	sample.Store(&bad)
	c := newCollector(path)
	t.Cleanup(c.client.CloseIdleConnections)
	response, err := c.client.Get("http://node/snapshot")
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	remaining, present, valid := statusLease(response.Header)
	if !present || !valid || remaining <= 0 || remaining > StaleAfter {
		t.Fatalf("live feed lease: remaining %v, present %v, valid %v", remaining, present, valid)
	}
	accepted := feed.latest.Load()
	feed.latest.Store(&feedStatus{body: accepted.body, freshUntil: time.Now().Add(-time.Second)})
	response, err = c.client.Get("http://node/snapshot")
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if got := response.Header.Get(statusRemainingHeader); got != "0" {
		t.Fatalf("expired feed lease: got %q, want 0", got)
	}
	c.poll(context.Background(), time.Now().UTC())
	if got := statusFields(t, c.latest.Load())["source_state"]; got != "stale" {
		t.Fatalf("expired feed reported %v, want stale", got)
	}
}
