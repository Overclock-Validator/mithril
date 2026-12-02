package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Short paths also work on macOS, whose Unix socket path limit is 104 bytes.
func socketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "mithril-dashboard-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	return filepath.Join(dir, "node.sock")
}

func TestFeedIsPrivateCachedAndReusable(t *testing.T) {
	path := socketPath(t)
	var calls atomic.Int64
	feed, err := ListenFeed(context.Background(), path, func() Snapshot {
		calls.Add(1)
		return testSnapshot(time.Now().UTC())
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(feed.Close)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("socket mode: %v", info.Mode())
	}
	c := newCollector(path)
	t.Cleanup(c.client.CloseIdleConnections)
	before := calls.Load()
	started := time.Now()
	for range 30 {
		response, err := c.client.Get("http://node/snapshot")
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(response.Body)
		response.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		var s Snapshot
		if response.StatusCode != 200 || json.Unmarshal(b, &s) != nil || s.validate() != nil {
			t.Fatalf("invalid feed: %d %s", response.StatusCode, b)
		}
		if response.Header.Get("Cache-Control") != "no-store" {
			t.Fatal("feed may be cached")
		}
	}
	// Only the independent timer can add calls, never the 30 requests.
	if calls.Load()-before > 1+int64(time.Since(started)/SampleInterval) {
		t.Fatalf("reader requests called sampler: %d", calls.Load()-before)
	}
	feed.Close()
	feed.Close()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("closed socket remains: %v", err)
	}
	reopened, err := ListenFeed(context.Background(), path, func() Snapshot { return testSnapshot(time.Now().UTC()) })
	if err != nil {
		t.Fatal(err)
	}
	reopened.Close()
}

func TestFeedRefusesUnsafePathsAndDoesNotDeleteExistingFiles(t *testing.T) {
	path := socketPath(t)
	sample := func() Snapshot { return testSnapshot(time.Now().UTC()) }
	if _, err := ListenFeed(context.Background(), "relative.sock", sample); err == nil {
		t.Fatal("relative path accepted")
	}
	if _, err := ListenFeed(context.Background(), path, nil); err == nil {
		t.Fatal("nil sampler accepted")
	}
	if err := os.Chmod(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := ListenFeed(context.Background(), path, sample); err == nil {
		t.Fatal("public directory accepted")
	}
	if err := os.Chmod(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := ListenFeed(context.Background(), path, sample); err == nil {
		t.Fatal("existing file overwritten")
	}
	if b, err := os.ReadFile(path); err != nil || string(b) != "keep" {
		t.Fatalf("existing file changed: %q %v", b, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if _, err := ListenFeed(context.Background(), path, sample); err == nil {
		t.Fatal("live socket replaced")
	}
}

// A socket left by an exit that skipped Close (SIGKILL, OOM, os.Exit) must not
// keep the feed off after the node restarts.
func TestFeedReplacesStaleSocket(t *testing.T) {
	path := socketPath(t)
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	listener.SetUnlinkOnClose(false)
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	stale, err := os.Lstat(path)
	if err != nil || stale.Mode()&os.ModeSocket == 0 {
		t.Fatalf("stale socket: %v", err)
	}
	// Hold ownership at the point where a concurrent starter has locked the
	// path but has not probed or removed the old socket yet.
	lock, err := lockFeedSocket(path)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	sample := func() Snapshot { return testSnapshot(time.Now().UTC()) }
	if contender, err := ListenFeed(context.Background(), path, sample); err == nil {
		contender.Close()
		t.Fatal("concurrent starter took ownership")
	}
	if current, err := os.Lstat(path); err != nil || !os.SameFile(stale, current) {
		t.Fatalf("concurrent starter changed the stale socket: %v", err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	feed, err := ListenFeed(context.Background(), path, sample)
	if err != nil {
		t.Fatalf("stale socket not replaced: %v", err)
	}
	defer feed.Close()
	c := newCollector(path)
	defer c.client.CloseIdleConnections()
	response, err := c.client.Get("http://node/snapshot")
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("feed status %d", response.StatusCode)
	}
}

// Keep-alive is off and accepts are rate limited, so a feed client cannot make
// the node serve requests faster than feedRequestsPerSecond after the burst.
func TestFeedLimitsRequestRate(t *testing.T) {
	path := socketPath(t)
	feed, err := ListenFeed(context.Background(), path, func() Snapshot { return testSnapshot(time.Now().UTC()) })
	if err != nil {
		t.Fatal(err)
	}
	defer feed.Close()
	client := &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", path)
		},
	}}
	defer client.CloseIdleConnections()
	const requests = feedRequestBurst + 6
	started := time.Now()
	for range requests {
		response, err := client.Get("http://node/snapshot")
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, response.Body)
		response.Body.Close()
		if response.StatusCode != http.StatusOK || !response.Close {
			t.Fatalf("status %d, connection kept alive: %t", response.StatusCode, !response.Close)
		}
	}
	// The first feedRequestBurst are immediate; each later one waits for a token.
	floor := time.Duration(requests-feedRequestBurst-1) * time.Second / feedRequestsPerSecond
	if elapsed := time.Since(started); elapsed < floor {
		t.Fatalf("%d requests took %v, want at least %v", requests, elapsed, floor)
	}
}

func TestFeedAllowsOnlySnapshotReads(t *testing.T) {
	path := socketPath(t)
	feed, err := ListenFeed(context.Background(), path, func() Snapshot { return testSnapshot(time.Now().UTC()) })
	if err != nil {
		t.Fatal(err)
	}
	defer feed.Close()
	c := newCollector(path)
	defer c.client.CloseIdleConnections()
	for _, test := range []struct {
		method, path, body string
		status             int
	}{
		{"POST", "/snapshot", "", 400}, {"GET", "/snapshot?path=/etc/passwd", "", 400},
		{"GET", "/snapshot", "{}", 400}, {"GET", "/admin", "", 404}, {"GET", "/debug/pprof/", "", 404}, {"GET", "/details/network", "", 404},
	} {
		request, err := http.NewRequest(test.method, "http://node"+test.path, bytes.NewBufferString(test.body))
		if err != nil {
			t.Fatal(err)
		}
		response, err := c.client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != test.status {
			t.Errorf("%s %s: got %d, want %d", test.method, test.path, response.StatusCode, test.status)
		}
	}
}

func TestInvalidSamplerDoesNotPublish(t *testing.T) {
	path := socketPath(t)
	feed, err := ListenFeed(context.Background(), path, func() Snapshot { return Snapshot{} })
	if err != nil {
		t.Fatal(err)
	}
	defer feed.Close()
	c := newCollector(path)
	defer c.client.CloseIdleConnections()
	c.poll(context.Background(), time.Now().UTC())
	if statusFields(t, c.latest.Load())["source_state"] != "unavailable" {
		t.Fatal("invalid sample published")
	}
}

type feedLogBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *feedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *feedLogBuffer) records(t *testing.T) []map[string]any {
	t.Helper()
	b.mu.Lock()
	data := bytes.Clone(b.b.Bytes())
	b.mu.Unlock()
	var records []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(data), []byte{'\n'}) {
		if len(line) == 0 {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	return records
}

func captureFeedLogs(t *testing.T) *feedLogBuffer {
	t.Helper()
	b := new(feedLogBuffer)
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(b, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return b
}

func TestFeedReportsUnexpectedListenerExit(t *testing.T) {
	logs := captureFeedLogs(t)
	feed, err := ListenFeed(context.Background(), socketPath(t), func() Snapshot { return testSnapshot(time.Now().UTC()) })
	if err != nil {
		t.Fatal(err)
	}
	if err := feed.listener.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-feed.served:
	case <-time.After(time.Second):
		t.Fatal("listener did not stop")
	}
	feed.Close()
	records := logs.records(t)
	if len(records) != 1 || records[0]["msg"] != "dashboard feed listener stopped unexpectedly" || records[0]["level"] != "WARN" {
		t.Fatalf("unexpected listener exit log: %v", records)
	}
	delete(records[0], "time")
	want := map[string]any{"level": "WARN", "msg": "dashboard feed listener stopped unexpectedly", "component": "dashboard", "entrypoint": "private_feed"}
	if !reflect.DeepEqual(records[0], want) {
		t.Fatalf("unexpected listener log fields: %v", records[0])
	}
	feed, err = ListenFeed(context.Background(), socketPath(t), func() Snapshot { return testSnapshot(time.Now().UTC()) })
	if err != nil {
		t.Fatal(err)
	}
	feed.Close()
	if len(logs.records(t)) != 1 {
		t.Fatal("normal shutdown logged an unexpected failure")
	}
}

func assertFeedLog(t *testing.T, record map[string]any, reason string) {
	t.Helper()
	stamp, ok := record["time"].(string)
	if _, err := time.Parse(time.RFC3339Nano, stamp); !ok || err != nil {
		t.Fatal("log lacks a valid timestamp")
	}
	delete(record, "time")
	want := map[string]any{"component": "dashboard", "operation": "feed_sample", "entrypoint": "private_feed"}
	if reason == "" {
		want["level"], want["msg"] = "INFO", "dashboard feed sampling recovered"
	} else {
		want["level"], want["msg"], want["reason"] = "WARN", "dashboard feed sample rejected", reason
	}
	if reason == "snapshot_oversized" {
		size, ok := record["encoded_bytes"].(float64)
		if !ok || size <= MaxPrivateSnapshotBytes || record["limit_bytes"] != float64(MaxPrivateSnapshotBytes) {
			t.Fatal("oversize log lacks bounded size fields")
		}
		want["encoded_bytes"], want["limit_bytes"] = size, float64(MaxPrivateSnapshotBytes)
	}
	if !reflect.DeepEqual(record, want) {
		t.Fatalf("unexpected log fields: got %v, want %v", record, want)
	}
}

func rejectedFeedSample(reason string) Snapshot {
	s := testSnapshot(time.Now().UTC())
	s.RunID, s.Version = "private-run-do-not-log", "private-version-do-not-log"
	switch reason {
	case "sample_invalid":
		s.Mode = "private-invalid-mode-do-not-log"
	case "marshal_failed":
		nan := math.NaN()
		s.Resources = &Resources{CPUSeconds: &nan}
	case "snapshot_oversized":
		s.Version += strings.Repeat("<", MaxPrivateSnapshotBytes/6+1)
	}
	return s
}

func TestFeedRejectionInitialCategories(t *testing.T) {
	for _, reason := range []string{"sample_invalid", "marshal_failed", "snapshot_oversized"} {
		t.Run(reason, func(t *testing.T) {
			logs := captureFeedLogs(t)
			feed, err := ListenFeed(context.Background(), socketPath(t), func() Snapshot { return rejectedFeedSample(reason) })
			if err != nil {
				t.Fatal(err)
			}
			feed.Close()
			if feed.latest.Load() != nil {
				t.Fatal("initial rejection published a body")
			}
			records := logs.records(t)
			if len(records) != 1 {
				t.Fatalf("initial rejection logs: got %d, want 1", len(records))
			}
			assertFeedLog(t, records[0], reason)
		})
	}
}

func TestFeedRejectionEpisodesPreserveCache(t *testing.T) {
	logs := captureFeedLogs(t)
	var sample atomic.Pointer[Snapshot]
	var calls atomic.Int64
	good := testSnapshot(time.Now().UTC())
	sample.Store(&good)
	path := socketPath(t)
	feed, err := ListenFeed(context.Background(), path, func() Snapshot {
		calls.Add(1)
		return *sample.Load()
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(feed.Close)
	wait := func(condition func() bool) {
		t.Helper()
		deadline := time.Now().Add(4 * time.Second)
		for !condition() {
			if time.Now().After(deadline) {
				t.Fatal("feed did not reach the expected sampling state")
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	if len(logs.records(t)) != 0 {
		t.Fatal("initial success logged a recovery")
	}
	accepted := feed.latest.Load()
	before := bytes.Clone(accepted.body)
	var original Snapshot
	if err := json.Unmarshal(before, &original); err != nil {
		t.Fatal(err)
	}
	oversized := rejectedFeedSample("snapshot_oversized")
	sample.Store(&oversized)
	wait(func() bool { return len(logs.records(t)) == 1 })
	invalid := rejectedFeedSample("sample_invalid")
	sample.Store(&invalid)
	count := calls.Load()
	// Two further sampler entries ensure a changed-reason update has completed.
	wait(func() bool { return calls.Load() >= count+2 })
	if len(logs.records(t)) != 1 || feed.latest.Load() != accepted || !bytes.Equal(feed.latest.Load().body, before) {
		t.Fatal("continued rejection logged again or changed the accepted cache")
	}
	c := newCollector(path)
	t.Cleanup(c.client.CloseIdleConnections)
	c.poll(context.Background(), original.SampledAt.Add(StaleAfter+time.Second))
	if statusFields(t, c.latest.Load())["source_state"] != "stale" {
		t.Fatal("rejected samples refreshed the reader's source state")
	}
	sample.Store(&good)
	wait(func() bool { return len(logs.records(t)) == 2 })
	if feed.latest.Load() == accepted || bytes.Equal(feed.latest.Load().body, before) {
		t.Fatal("accepted recovery did not replace the cached body")
	}
	count = calls.Load()
	wait(func() bool { return calls.Load() >= count+2 })
	if len(logs.records(t)) != 2 {
		t.Fatal("continued success logged another recovery")
	}
	badMarshal := rejectedFeedSample("marshal_failed")
	sample.Store(&badMarshal)
	wait(func() bool { return len(logs.records(t)) == 3 })
	sample.Store(&good)
	wait(func() bool { return len(logs.records(t)) == 4 })
	feed.Close()
	records := logs.records(t)
	if len(records) != 4 {
		t.Fatalf("episode log count: got %d, want 4", len(records))
	}
	for i, reason := range []string{"snapshot_oversized", "", "marshal_failed", ""} {
		assertFeedLog(t, records[i], reason)
	}
}

// Exercise all independent readers against the shared, rate-limited feed.
func TestFeedDetailsShareRequestLimit(t *testing.T) {
	now := time.Now()
	snapshot, network := networkDetailFixture(now)

	peers := localPeerTestDetail(1)
	snapshot.GenesisHash = peers.Binding.GenesisHash
	network.Detail.Binding.GenesisHash = snapshot.GenesisHash
	peers.Binding = NodeNetworkBinding{RunID: snapshot.RunID, NodeStartedAt: snapshot.StartedAt, GenesisHash: snapshot.GenesisHash}
	peers.ClientGeneration, peers.RunGeneration = 1, 1
	peers.ClientStartedAt, peers.RunStartedAt = snapshot.StartedAt, snapshot.StartedAt
	peers.CapturedAt, peers.SampledAt, peers.Rows[0].ObservedAt = now.UTC(), now.UTC(), now.UTC()
	preparedPeers, err := PrepareLocalPeers(peers)
	if err != nil {
		t.Fatal(err)
	}
	path := socketPath(t)
	feed, err := ListenFeedWithDetails(context.Background(), path, "", func() Snapshot { return snapshot }, DetailSamplers{
		Network: func(time.Time) (NetworkDetailCapture, error) { return network, nil },
		LocalPeers: func(time.Time) (LocalPeerCapture, error) {
			return LocalPeerCapture{Data: preparedPeers, FreshUntil: now.Add(30 * time.Second)}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(feed.Close)
	address, cancel, done := replayDetailPublicServer(t, path, PublicOptions{Resources: true, NetworkDetails: true, LocalPeers: true})
	t.Cleanup(func() { replayDetailStopPublic(t, cancel, done) })
	allPaths := []string{"/api/v1/details/network", localPeerPublicPath}
	paths := append([]string(nil), allPaths...)
	deadline := time.Now().Add(20 * time.Second)
	for len(paths) > 0 && time.Now().Before(deadline) {
		pending := paths[:0]
		for _, path := range paths {
			status, _, _ := replayDetailPublicRequest(t, address, path, "stats.example", "")
			if status != http.StatusOK {
				pending = append(pending, path)
			}
		}
		paths = pending
		if len(paths) != 0 {
			time.Sleep(100 * time.Millisecond)
		}
	}
	if len(paths) != 0 {
		t.Fatalf("detail readers did not become available: %v", paths)
	}
	for range 3 {
		time.Sleep(time.Second)
		for _, path := range allPaths {
			status, _, _ := replayDetailPublicRequest(t, address, path, "stats.example", "")
			if status != http.StatusOK {
				t.Fatalf("%s became unavailable during polling: %d", path, status)
			}
		}
	}
}

func TestDetailFeedRequestRateIsBounded(t *testing.T) {
	path := socketPath(t)
	feed, err := ListenFeedWithReplayDetails(context.Background(), path, "", func() Snapshot {
		return testSnapshot(time.Now().UTC())
	}, func(time.Time) (ReplayDetailCore, error) { return ReplayDetailCore{}, nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(feed.Close)
	client := newCollector(path).client
	t.Cleanup(client.CloseIdleConnections)
	const requests = detailFeedRequestBurst + detailFeedRequestsPerSecond
	start := time.Now()
	for range requests {
		resp, err := client.Get("http://node/snapshot")
		if err != nil {
			t.Fatal(err)
		}
		_, readErr := io.Copy(io.Discard, resp.Body)
		closeErr := resp.Body.Close()
		if readErr != nil || closeErr != nil || resp.StatusCode != 200 {
			t.Fatalf("snapshot: status %d, read %v, close %v", resp.StatusCode, readErr, closeErr)
		}
	}
	floor := time.Duration(requests-detailFeedRequestBurst-1) * time.Second / detailFeedRequestsPerSecond
	if elapsed := time.Since(start); elapsed < floor {
		t.Fatalf("detail feed exceeded its request limit: %v < %v", elapsed, floor)
	}
}
