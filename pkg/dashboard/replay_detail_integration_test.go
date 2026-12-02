package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func replayDetailPublicServer(t *testing.T, path string, options PublicOptions) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serveProfile(ctx, path, listener, "https://stats.example", options) }()
	return "http://" + listener.Addr().String(), cancel, done
}

func replayDetailPublicRequest(t *testing.T, address, path, host, origin string) (int, []byte, http.Header) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, address+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Host = host
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	response, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, MaxSnapshotBytes+1))
	if err != nil || len(body) > MaxSnapshotBytes {
		t.Fatalf("public detail body: bytes=%d error=%v", len(body), err)
	}
	return response.StatusCode, body, response.Header
}

func replayDetailStopPublic(t *testing.T, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("dashboard did not join status and detail workers")
	}
}

func TestReplayDetailPublicRequiresResourceDisclosure(t *testing.T) {
	for _, tc := range []struct {
		origin string
		opts   PublicOptions
	}{
		{"", PublicOptions{ReplayDetails: true}},
		{"", PublicOptions{Resources: true, ReplayDetails: true}},
		{"https://stats.example", PublicOptions{ReplayDetails: true}},
	} {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		if err := serveProfile(context.Background(), "/unused.sock", listener, tc.origin, tc.opts); err == nil || !strings.Contains(err.Error(), "resource disclosure") {
			t.Fatalf("detail disclosure accepted: origin=%q options=%+v error=%v", tc.origin, tc.opts, err)
		}
	}
}

func TestReplayDetailCollectorPublishesDetachedReceiptGate(t *testing.T) {
	path, body := fixtureFeed(t)
	c := newCollector(path)
	c.public, c.publicOptions = true, PublicOptions{Resources: true, ReplayDetails: true}
	t.Cleanup(c.client.CloseIdleConnections)
	core := replayDetailLiveCore(1)
	genesis := "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
	core.Binding.GenesisHash = &genesis
	s := replayDetailLiveStatus(core)
	setFixture(t, body, s)
	c.poll(context.Background(), time.Now().UTC())
	g := c.detailGate.Load()
	if g == nil || g.State != "fresh" || g.Reason != "" || !g.matches(core.Binding) || g.failure(time.Now()) != "" {
		t.Fatalf("accepted status did not publish detail context: %+v", g)
	}
	if g.ObservedAt == g.ObservedAt.Round(0) {
		t.Fatal("detail status receipt lost its local monotonic clock")
	}
	before := *g
	*c.last.GenesisHash = "changed-after-publication"
	if *c.detailGate.Load() != before {
		t.Fatal("detail gate retained a mutable status pointer")
	}
	// Restore the published fixture before checking source-loss behaviour.
	setFixture(t, body, s)
	c.poll(context.Background(), time.Now().UTC())
	body.Store(nil)
	c.poll(context.Background(), time.Now().UTC())
	g = c.detailGate.Load()
	if g.State != "stale" || g.Reason != "source_unavailable" || !g.matches(core.Binding) {
		t.Fatalf("source failure lost dated context: %+v", g)
	}
	bad := []byte("{")
	body.Store(&bad)
	c.poll(context.Background(), time.Now().UTC())
	g = c.detailGate.Load()
	if g.State != "stale" || g.Reason != "source_invalid" {
		t.Fatalf("malformed source did not downgrade detail context: %+v", g)
	}
	s.RunID, s.Replay = "replacement-run", nil
	setFixture(t, body, s)
	c.poll(context.Background(), time.Now().UTC())
	g = c.detailGate.Load()
	if g.RunID != s.RunID || g.State != "unavailable" || g.Reason != "waiting_source" || g.matches(core.Binding) {
		t.Fatalf("new run inherited an old replay context: %+v", g)
	}
	disabled := newCollector(path)
	t.Cleanup(disabled.client.CloseIdleConnections)
	disabled.poll(context.Background(), time.Now().UTC())
	if disabled.detailGate.Load() != nil {
		t.Fatal("default collector enabled detail publication")
	}
}

func TestReplayDetailPublicRouteOptInAndCachedPages(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			core := replayDetailLiveCore(3)
			var captures atomic.Int64
			path := socketPath(t)
			feed, err := ListenFeedWithReplayDetails(context.Background(), path, "", func() Snapshot {
				return replayDetailLiveStatus(core)
			}, func(at time.Time) (ReplayDetailCore, error) {
				captures.Add(1)
				copy := core
				copy.CapturedAt = at.UTC()
				return copy, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(feed.Close)
			client := newCollector(path)
			t.Cleanup(client.client.CloseIdleConnections)
			replayDetailWaitManifest(t, client.client, "http://node/details/replay")
			address, cancel, done := replayDetailPublicServer(t, path, PublicOptions{Resources: true, ReplayDetails: enabled})
			t.Cleanup(func() { replayDetailStopPublic(t, cancel, done) })
			status, body, _ := replayDetailPublicRequest(t, address, "/api/v1/features?include=advanced_status", "stats.example", "")
			var features map[string]json.RawMessage
			if status != 200 || json.Unmarshal(body, &features) != nil || string(features["replay_details"]) != map[bool]string{false: "", true: "true"}[enabled] {
				t.Fatalf("detail discovery: %d %s", status, body)
			}
			if !enabled {
				status, _, _ = replayDetailPublicRequest(t, address, "/api/v1/details/replay", "stats.example", "")
				if status != 404 {
					t.Fatalf("default detail route is enabled: %d", status)
				}
				return
			}
			deadline := time.Now().Add(3 * time.Second)
			for {
				status, body, _ = replayDetailPublicRequest(t, address, "/api/v1/details/replay", "stats.example", "")
				if status == 200 {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("reader did not install detail family: %d %s", status, body)
				}
				time.Sleep(10 * time.Millisecond)
			}
			var manifest PublicReplayDetailManifest
			if json.Unmarshal(body, &manifest) != nil || manifest.Count != 3 || manifest.PageCount != 2 || manifest.ReaderMissedRows != 0 {
				t.Fatalf("public detail manifest: %s", body)
			}
			query := "/api/v1/details/replay?generation=" + manifest.Generation + "&page=1"
			for range 8 {
				status, body, headers := replayDetailPublicRequest(t, address, query, "stats.example", "https://stats.example")
				var page PublicReplayDetailPage
				if status != 200 || json.Unmarshal(body, &page) != nil || len(page.Records) != 1 || !replayDetailRecordsEqual(page.Records[0], core.Records[2]) || headers.Get("Cache-Control") != "no-store" {
					t.Fatalf("cached public page: %d %s", status, body)
				}
			}
			for _, tc := range []struct {
				path, host, origin string
				want               int
			}{
				{query, "attacker.example", "", 403},
				{query, "stats.example", "https://attacker.example", 403},
				{"/api/v1/details/replay?page=0", "stats.example", "", 400},
				{"/api/v1/details/replay?", "stats.example", "", 400},
				{"/api/v1/details/%72eplay", "stats.example", "", 400},
				{"/api/v1/details/replay/", "stats.example", "", 404},
			} {
				status, _, _ := replayDetailPublicRequest(t, address, tc.path, tc.host, tc.origin)
				if status != tc.want {
					t.Fatalf("%s: got %d, want %d", tc.path, status, tc.want)
				}
			}
			if captures.Load() != 1 {
				t.Fatal("public requests triggered source capture")
			}
		})
	}
}

func TestReplayDetailPublicSlowCollectionKeepsStatusAndJoins(t *testing.T) {
	core := replayDetailLiveCore(256)
	core.CapturedAt = time.Now().UTC()
	prepared, err := prepareReplayDetail(core, core.CapturedAt)
	if err != nil {
		t.Fatal(err)
	}
	var statusPolls, activePages atomic.Int64
	entered := make(chan struct{})
	hold := make(chan struct{})
	held := make(chan struct{})
	var first, firstHeld sync.Once
	path := replayDetailReaderServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/snapshot" {
			statusPolls.Add(1)
			_ = json.NewEncoder(w).Encode(replayDetailLiveStatus(core))
			return
		}
		if r.URL.Path == "/details/replay" && r.URL.RawQuery != "" {
			activePages.Add(1)
			defer activePages.Add(-1)
			first.Do(func() { close(entered) })
			select {
			case <-hold:
				firstHeld.Do(func() { close(held) })
				<-r.Context().Done()
				return
			default:
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(100 * time.Millisecond):
			}
		}
		replayDetailReaderReply(w, r, prepared)
	})
	address, cancel, done := replayDetailPublicServer(t, path, PublicOptions{Resources: true, ReplayDetails: true})
	stopped := false
	t.Cleanup(func() {
		if !stopped {
			replayDetailStopPublic(t, cancel, done)
		}
	})
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("detail collection did not start")
	}
	initial := statusPolls.Load()
	deadline := time.Now().Add(3 * time.Second)
	for statusPolls.Load() < initial+2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if statusPolls.Load() < initial+2 {
		t.Fatal("detail pages blocked independent status polling")
	}
	close(hold)
	select {
	case <-held:
	case <-time.After(3 * time.Second):
		t.Fatal("detail collection did not reach a held page")
	}
	status, body, _ := replayDetailPublicRequest(t, address, "/api/v1/status", "stats.example", "")
	var snapshot PublicSnapshot
	if status != 200 || json.Unmarshal(body, &snapshot) != nil || snapshot.SourceState != "fresh" {
		t.Fatalf("status stopped advancing during detail transfer: %d %s", status, body)
	}
	if activePages.Load() == 0 {
		t.Fatal("slow detail fixture was not still transferring")
	}
	replayDetailStopPublic(t, cancel, done)
	stopped = true
	deadline = time.Now().Add(time.Second)
	for activePages.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if activePages.Load() != 0 {
		t.Fatal("shutdown left detail requests running")
	}
}

func TestReplayDetailPublicViewersDoNotFetchSource(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(strconv.FormatBool(enabled), func(t *testing.T) {
			core := replayDetailLiveCore(2)
			core.CapturedAt = time.Now().UTC()
			prepared, err := prepareReplayDetail(core, core.CapturedAt)
			if err != nil {
				t.Fatal(err)
			}
			var replayRequests, activityRequests atomic.Int64
			path := replayDetailReaderServer(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/snapshot" {
					_ = json.NewEncoder(w).Encode(replayDetailLiveStatus(core))
					return
				}
				if r.URL.Path == "/details/activity-history" {
					activityRequests.Add(1)
				}
				if r.URL.Path != "/details/replay" {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				replayRequests.Add(1)
				replayDetailReaderReply(w, r, prepared)
			})
			address, cancel, done := replayDetailPublicServer(t, path, PublicOptions{Resources: true, ReplayDetails: enabled})
			t.Cleanup(func() { replayDetailStopPublic(t, cancel, done) })
			query := "/api/v1/details/replay"
			if enabled {
				deadline := time.Now().Add(3 * time.Second)
				for {
					status, body, _ := replayDetailPublicRequest(t, address, query, "stats.example", "")
					if status == 200 {
						var m PublicReplayDetailManifest
						if json.Unmarshal(body, &m) != nil {
							t.Fatal("invalid public manifest")
						}
						query += "?generation=" + m.Generation + "&page=0"
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("reader did not collect source")
					}
					time.Sleep(10 * time.Millisecond)
				}
			}
			// Activity history has its own worker when replay details are enabled.
			// Its unsupported endpoint is not another replay manifest/page fetch.
			deadline := time.Now().Add(3 * time.Second)
			for enabled && activityRequests.Load() == 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if (activityRequests.Load() > 0) != enabled {
				t.Fatal("activity collector opt-in differs", activityRequests.Load())
			}
			want := int64(0)
			if enabled {
				want = 2 // One manifest and one page in the initial collection.
			}
			beforeViewers := replayRequests.Load()
			if beforeViewers != want {
				t.Fatalf("initial replay collection: got %d requests, want %d", beforeViewers, want)
			}
			for range 8 {
				status, _, _ := replayDetailPublicRequest(t, address, query, "stats.example", "")
				if status != map[bool]int{false: 404, true: 200}[enabled] {
					t.Fatalf("detail page status: %d", status)
				}
			}
			if got := replayRequests.Load(); got != beforeViewers {
				t.Fatalf("viewer/default path reached Unix replay source: got %d requests, baseline %d", got, beforeViewers)
			}
		})
	}
}

// Exercise the publication leases with the source and reader on different
// phases, as they are when the reader starts after the node.
func TestReplayDetailReaderStaggeredCaptureAvailability(t *testing.T) {
	for phase := 0; phase < int(replayDetailCaptureInterval/time.Second); phase++ {
		t.Run(fmt.Sprintf("phase_%d", phase), func(t *testing.T) {
			testReplayDetailReaderPhase(t, phase)
		})
	}
}

func testReplayDetailReaderPhase(t *testing.T, phase int) {
	t.Helper()
	core := replayDetailTestCore(0)
	start := core.CapturedAt
	r := replayDetailReaderFixture(t, core, start, "/unused")
	var generation string
	for seconds := 0; seconds <= 120; seconds++ {
		now := start.Add(time.Duration(seconds) * time.Second)
		gate := replayDetailTestGate(core, now)
		r.gate.Store(&gate)
		if seconds%int(replayDetailCaptureInterval/time.Second) == 0 {
			core.CapturedAt = now.UTC()
			var err error
			generation, err = ReplayDetailGeneration(core)
			if err != nil {
				t.Fatal(err)
			}
		}
		if seconds >= phase && (seconds-phase)%int(replayDetailReaderInterval/time.Second) == 0 {
			candidate, reason := r.prepare(core, generation, gate, now, core.CapturedAt.Add(replayDetailFreshFor), now)
			if reason != "" {
				t.Fatalf("second %d: prepare: %s", seconds, reason)
			}
			if reason := r.commit(candidate, now); reason != "" {
				t.Fatalf("second %d: commit: %s", seconds, reason)
			}
		}
		if seconds >= phase {
			if reply := r.lookup("", false, now); reply.status != 200 {
				t.Fatalf("second %d: current capture unavailable: %s", seconds, reply.body)
			}
		}
	}
}

func replayDetailTestGate(c ReplayDetailCore, now time.Time) replayDetailGate {
	b := c.Binding
	g := replayDetailGate{RunID: b.RunID, NodeStartedAt: b.NodeStartedAt, Attempt: b.Attempt, Rewinds: b.Rewinds, AttemptStartedAt: b.AttemptStartedAt, ObservedAt: now, State: "fresh", stamp: statusStamp{nodeEpoch: 1, familyEpoch: 1}}
	if b.GenesisHash != nil {
		g.HasGenesis, g.GenesisHash = true, *b.GenesisHash
	}
	return g
}

func replayDetailTestPrepared(t *testing.T, c ReplayDetailCore) *replayDetailPrepared {
	t.Helper()
	p, err := prepareReplayDetail(c, c.CapturedAt)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func replayDetailAssertReply(t *testing.T, got replayDetailReply, status int, reason string) {
	t.Helper()
	if got.status != status || reason != "" && !strings.Contains(got.body, `"reason":"`+reason+`"`) || len(got.body) > MaxSnapshotBytes {
		t.Fatalf("reply status=%d body=%s, want status=%d reason=%s", got.status, got.body, status, reason)
	}
}

func TestReplayDetailCachePagesAndDetachedEncoding(t *testing.T) {
	for _, count := range []int{0, 1, 3, 256} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			core := replayDetailTestCore(count)
			key := "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
			core.Binding.GenesisHash = &key
			p := replayDetailTestPrepared(t, core)
			var cache replayDetailCache
			now := core.CapturedAt.Add(time.Second)
			gate := replayDetailTestGate(core, now)
			if !cache.canPublish(gate, now) || cache.publish(p, gate, now) != nil {
				t.Fatal("publication rejected")
			}
			got := cache.lookup("", false, gate, now)
			replayDetailAssertReply(t, got, 200, "")
			if got.remainingMilliseconds != 29000 {
				t.Fatal("capture freshness was reset at publication")
			}
			var m ReplayDetailManifest
			if err := json.Unmarshal([]byte(got.body), &m); err != nil {
				t.Fatal(err)
			}
			canonical, err := json.Marshal(m)
			if err != nil || string(canonical) != got.body || m.Count != count || m.PageCount != (count+1)/2 || m.RetainUntil != core.CapturedAt.Add(30*time.Second) {
				t.Fatal("manifest shape, count or advisory date changed")
			}
			rows := make([]ReplayDetailRecord, 0, count)
			for page := 0; page < m.PageCount; page++ {
				query := "generation=" + m.Generation + "&page=" + strconv.Itoa(page)
				response := cache.lookup(query, false, gate, now)
				replayDetailAssertReply(t, response, 200, "")
				var wire ReplayDetailPage
				if err := json.Unmarshal([]byte(response.body), &wire); err != nil {
					t.Fatal(err)
				}
				body, err := json.Marshal(wire)
				if err != nil || string(body) != response.body || wire.Page != page || wire.Offset != page*2 || wire.Generation != m.Generation || !sameReplayDetailBinding(wire.Binding, m.Binding) || len(wire.Records) != min(2, count-page*2) {
					t.Fatal("page metadata or typed canonical encoding changed")
				}
				if page+1 == m.PageCount && wire.NextPage != nil || page+1 < m.PageCount && (wire.NextPage == nil || *wire.NextPage != page+1) {
					t.Fatal("page continuation changed")
				}
				rows = append(rows, wire.Records...)
			}
			if !reflect.DeepEqual(rows, core.Records) {
				t.Fatal("pages lost or changed source rows")
			}
			key = strings.Repeat("1", 32)
			if count > 0 {
				core.Records[0].Timings.SlotReplay.Count++
			}
			if cache.lookup("", false, gate, now).body != got.body || p.binding.GenesisHash == core.Binding.GenesisHash {
				t.Fatal("caller mutation changed publication")
			}
			replayDetailAssertReply(t, cache.lookup("generation="+m.Generation+"&page="+strconv.Itoa(m.PageCount), false, gate, now), 400, "invalid_request")
		})
	}
}

func TestReplayDetailCacheLeasesAndCapacity(t *testing.T) {
	core := replayDetailTestCore(1)
	t0 := core.CapturedAt
	var cache replayDetailCache
	var prepared [3]*replayDetailPrepared
	var installed [3]*replayDetailPrepared
	for i := range prepared {
		now := t0.Add(time.Duration(i) * 10 * time.Second)
		core.CapturedAt = now
		prepared[i] = replayDetailTestPrepared(t, core)
		gate := replayDetailTestGate(core, now)
		if !cache.canPublish(gate, now) || cache.publish(prepared[i], gate, now) != nil {
			t.Fatal("three bounded captures should fit")
		}
		installed[i] = cache.items[i].prepared
	}
	now := t0.Add(25 * time.Second)
	gate := replayDetailTestGate(core, now)
	if cache.canPublish(gate, now) {
		t.Fatal("unexpired full holder advertised capacity")
	}
	core.CapturedAt = now
	if err := cache.publish(replayDetailTestPrepared(t, core), gate, now); err == nil || err.Error() != "generation_not_ready" {
		t.Fatal("commit did not recheck capacity")
	}
	if err := cache.publish(prepared[0], gate, now); err != nil {
		t.Fatal("exact-token retry failed", err)
	}
	if cache.items[0].holdUntil != t0.Add(30*time.Second) || cache.items[0].prepared != installed[0] {
		t.Fatal("retry renewed or replaced retained generation")
	}
	for i, p := range prepared {
		replayDetailAssertReply(t, cache.lookup("generation="+p.generation+"&page=0", false, gate, now), 200, "")
		if cache.items[i].prepared != installed[i] {
			t.Fatal("request replaced cached bytes")
		}
	}
	now = t0.Add(30 * time.Second)
	gate.ObservedAt = now
	replayDetailAssertReply(t, cache.lookup("generation="+prepared[0].generation+"&page=0", false, gate, now), 409, "source_generation_expired")
	if !cache.canPublish(gate, now) {
		t.Fatal("expired holder not released")
	}
	core.CapturedAt = now
	if err := cache.publish(replayDetailTestPrepared(t, core), gate, now); err != nil {
		t.Fatal(err)
	}
	if len(cache.items) != 3 || cache.items[0].prepared != installed[1] || cache.items[1].prepared != installed[2] {
		t.Fatal("catch-up publication evicted an unexpired generation")
	}
}

func TestReplayDetailCacheFreshnessAndGate(t *testing.T) {
	core := replayDetailTestCore(1)
	t0 := core.CapturedAt
	p := replayDetailTestPrepared(t, core)
	var cache replayDetailCache
	gate := replayDetailTestGate(core, t0)
	if err := cache.publish(p, gate, t0); err != nil {
		t.Fatal(err)
	}
	for _, elapsed := range []time.Duration{0, time.Millisecond, 17 * time.Second, 17*time.Second + time.Nanosecond, 30 * time.Second} {
		now := t0.Add(elapsed)
		gate.ObservedAt = now
		reply := cache.lookup("", false, gate, now)
		if elapsed <= 17*time.Second {
			replayDetailAssertReply(t, reply, 200, "")
			if reply.remainingMilliseconds != (30*time.Second - elapsed).Milliseconds() {
				t.Fatal("remaining header did not use conservative millisecond floor")
			}
		} else {
			replayDetailAssertReply(t, reply, 503, "generation_not_ready")
		}
	}
	var delayed replayDetailCache
	now := t0.Add(17*time.Second + time.Nanosecond)
	gate.ObservedAt = now
	if err := delayed.publish(p, gate, now); err == nil || delayed.items[0] != nil {
		t.Fatal("uncollectable candidate consumed a holder")
	}
	now = t0.Add(17 * time.Second)
	gate.ObservedAt = now
	if err := delayed.publish(p, gate, now); err != nil || delayed.items[0].holdUntil != now.Add(30*time.Second) {
		t.Fatal("hold did not begin after encoding at commit")
	}
	for _, reason := range []string{"", "status_stale", "source_unavailable", "source_invalid"} {
		gate.State, gate.Reason = "stale", reason
		reply := delayed.lookup("", false, gate, now)
		replayDetailAssertReply(t, reply, 200, "")
		if !strings.Contains(reply.body, `"state":"stale"`) || reply.remainingMilliseconds != 13000 {
			t.Fatal("stale metadata renewed or relabelled capture")
		}
	}
	gate = replayDetailTestGate(core, t0)
	replayDetailAssertReply(t, cache.lookup("", false, gate, t0.Add(StaleAfter+time.Nanosecond)), 503, "status_stale")
	replayDetailAssertReply(t, cache.lookup("", false, gate, t0.Add(-time.Nanosecond)), 503, "source_time_invalid")
	for _, change := range []func(*replayDetailGate){
		func(g *replayDetailGate) { g.RunID += "-new" },
		func(g *replayDetailGate) { g.NodeStartedAt = g.NodeStartedAt.Add(time.Second) },
		func(g *replayDetailGate) { g.Attempt++ },
		func(g *replayDetailGate) { g.Rewinds++ },
		func(g *replayDetailGate) { g.AttemptStartedAt = g.AttemptStartedAt.Add(time.Second) },
		func(g *replayDetailGate) { g.HasGenesis, g.GenesisHash = true, strings.Repeat("1", 32) },
	} {
		changed := gate
		change(&changed)
		replayDetailAssertReply(t, cache.lookup("generation="+p.generation+"&page=0", false, changed, t0), 409, "binding_changed")
		if err := cache.publish(p, changed, t0); err == nil {
			t.Fatal("mismatched current gate accepted at commit")
		}
	}
	gate = replayDetailTestGate(core, t0)
	core.Binding.SourceGeneration++
	core.Binding.ResetAt = t0.Add(time.Second)
	core.CapturedAt = t0.Add(time.Second)
	gate.ObservedAt = core.CapturedAt
	if err := cache.publish(replayDetailTestPrepared(t, core), gate, core.CapturedAt); err != nil {
		t.Fatal(err)
	}
	replayDetailAssertReply(t, cache.lookup("generation="+p.generation+"&page=0", false, gate, core.CapturedAt), 409, "source_generation_expired")
	if err := cache.publish(p, gate, core.CapturedAt); err == nil {
		t.Fatal("source generation regressed")
	}
}

func TestReplayDetailCacheStrictQueriesAndFailures(t *testing.T) {
	generation := strings.Repeat("a", 64)
	for _, query := range []string{"generation=" + generation + "&page=0", "page=127&generation=" + generation} {
		g, _, pageRequest, ok := parseReplayDetailQuery(query, false)
		if !ok || !pageRequest || g != generation {
			t.Fatal("valid parameter order rejected")
		}
	}
	for _, query := range []string{
		"generation=" + generation, "page=0", "generation=" + generation + "&page=00", "generation=" + generation + "&page=128",
		"generation=" + generation + "&page=-1", "generation=" + generation + "&page=+1", "generation=" + generation + "&page=%31",
		"%67eneration=" + generation + "&page=0", "generation=" + strings.ToUpper(generation) + "&page=0",
		"generation=" + generation[:63] + "/&page=0", "generation=" + generation[:63] + ":&page=0", "generation=" + generation[:63] + "g&page=0",
		"generation=" + generation + "&page=0&extra=1", "generation=" + generation + "&generation=" + generation,
		"page=0&page=1", "generation=" + generation + "&page=1;extra=1", "generation=" + generation + "&page=1.0",
		"generation=" + strings.Repeat("a", 130) + "&page=0", "generation=" + generation + "&page=", "generation=&page=0",
	} {
		if _, _, _, ok := parseReplayDetailQuery(query, false); ok {
			t.Fatalf("invalid query accepted: %q", query)
		}
	}
	if _, _, _, ok := parseReplayDetailQuery("", true); ok {
		t.Fatal("empty forced query accepted")
	}
	core := replayDetailTestCore(0)
	now := core.CapturedAt
	gate := replayDetailTestGate(core, now)
	var cache replayDetailCache
	replayDetailAssertReply(t, cache.lookup("", false, gate, now), 503, "waiting_source")
	replayDetailAssertReply(t, (*replayDetailCache)(nil).lookup("", false, gate, now), 404, "capture_disabled")
	for _, reason := range []string{"capture_disabled", "unsupported_source", "waiting_source", "source_unavailable", "source_invalid", "source_time_invalid"} {
		gate.State, gate.Reason = "unavailable", reason
		status := 503
		if reason == "capture_disabled" || reason == "unsupported_source" {
			status = 404
		}
		replayDetailAssertReply(t, cache.lookup("", false, gate, now), status, reason)
		if cache.canPublish(gate, now) {
			t.Fatal("unavailable gate allowed capture")
		}
	}
	gate.Reason = "/private/secret"
	if strings.Contains(cache.lookup("", false, gate, now).body, "secret") {
		t.Fatal("caller error leaked")
	}
	if _, err := prepareReplayDetail(core, now.Add(time.Nanosecond)); err == nil {
		t.Fatal("capture clock does not match immutable core date")
	}
	core.Records = nil
	if _, err := prepareReplayDetail(core, now); err == nil {
		t.Fatal("invalid core prepared")
	}
}

func TestReplayDetailPrivateDTOsAreConcreteAndBounded(t *testing.T) {
	core := replayDetailTestCore(256)
	maximumReplayOptionalMetadata(&core)
	core.Binding.RunID = strings.Repeat("<", 128)
	core.Binding.SourceGeneration, core.Binding.Attempt, core.Binding.Rewinds = ^uint64(0), ^uint64(0), ^uint64(0)
	core.FirstSequence, core.LastSequence, core.Evicted = ^uint64(0)-255, ^uint64(0), ^uint64(0)-256
	hash := "JEKNVnkbo3jma5nREBBJCDoXFVeKkD56V3xKrvRmWxFG"
	core.Binding.GenesisHash = &hash
	var fill func(reflect.Value)
	fill = func(v reflect.Value) {
		if v.Type() == reflect.TypeFor[time.Time]() {
			return
		}
		switch v.Kind() {
		case reflect.Struct:
			for i := range v.NumField() {
				fill(v.Field(i))
			}
		case reflect.Uint64:
			v.SetUint(^uint64(0))
		}
	}
	for i := range core.Records {
		fill(reflect.ValueOf(&core.Records[i]).Elem())
		core.Records[i].Sequence, core.Records[i].CompletedIndex = core.FirstSequence+uint64(i), core.FirstSequence+uint64(i)
		core.Records[i].Attempt, core.Records[i].Rewinds = core.Binding.Attempt, core.Binding.Rewinds
		core.Records[i].Bankhash = hash
		core.Records[i].RetentionLimits.Observed = true
		core.Records[i].Streaming.DiscardObserved = true
		core.Records[i].Streaming.LastDiscardReason = "generation_gone"
	}
	p := replayDetailTestPrepared(t, core)
	if len(p.pages) != 128 || p.bytes > replayDetailFamilyBytes {
		t.Fatal("full retained family exceeds bounds")
	}
	for _, page := range p.pages {
		if len(page) > MaxSnapshotBytes {
			t.Fatal("page exceeds existing response bound")
		}
	}
	// A whole-family response is intentionally not exposed; only bounded pages.
	if len(p.pages[0]) < 20000 || !strings.Contains(p.pages[0], `"count":"18446744073709551615"`) {
		t.Fatal("width test lost the raw timing columns")
	}
	var page ReplayDetailPage
	if err := json.Unmarshal([]byte(p.pages[0]), &page); err != nil {
		t.Fatal(err)
	}
	canonical, err := json.Marshal(page)
	if err != nil || !bytes.Equal(canonical, []byte(p.pages[0])) {
		t.Fatal("private typed page did not canonically round trip")
	}
	t.Logf("prepared pages=%d first_page_bytes=%d retained_encoding_bytes=%d", len(p.pages), len(p.pages[0]), p.bytes)
}

func TestReplayDetailCacheConcurrentLookups(t *testing.T) {
	core := replayDetailTestCore(3)
	now := core.CapturedAt
	p := replayDetailTestPrepared(t, core)
	gate := replayDetailTestGate(core, now)
	var cache replayDetailCache
	if err := cache.publish(p, gate, now); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				if cache.lookup("generation="+p.generation+"&page=0", false, gate, now).status != 200 {
					t.Error("cached lookup failed")
				}
				if err := cache.publish(p, gate, now); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if cache.items[1] != nil || cache.items[0].holdUntil != now.Add(30*time.Second) {
		t.Fatal("concurrent idempotent publish duplicated or renewed generation")
	}
	query := "generation=" + p.generation + "&page=0"
	if allocations := testing.AllocsPerRun(100, func() { cache.lookup(query, false, gate, now) }); allocations != 0 {
		t.Fatalf("cached page selection allocated %g objects", allocations)
	}
}

func TestReplayDetailCacheOwnsInstalledPublication(t *testing.T) {
	core := replayDetailTestCore(3)
	genesis := "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
	core.Binding.GenesisHash = &genesis
	now := core.CapturedAt
	p := replayDetailTestPrepared(t, core)
	gate := replayDetailTestGate(core, now)
	var cache replayDetailCache
	if err := cache.publish(p, gate, now); err != nil {
		t.Fatal(err)
	}
	query := "generation=" + p.generation + "&page=0"
	wantManifest, wantPage := cache.lookup("", false, gate, now), cache.lookup(query, false, gate, now)
	if wantManifest.status != 200 || wantPage.status != 200 {
		t.Fatal("baseline publication missing")
	}
	mutateCaller := func() {
		for i := range p.manifests {
			p.manifests[i] = `{"corrupt":true}`
		}
		for i := range p.pages {
			p.pages[i] = `{"corrupt":true}`
		}
		*p.binding.GenesisHash = strings.Repeat("1", 32)
		p.binding.RunID = "changed"
		p.binding.NodeStartedAt = p.binding.NodeStartedAt.Add(time.Second)
		p.binding.SourceGeneration++
		p.binding.Attempt++
		p.binding.Rewinds++
		p.binding.AttemptStartedAt = p.binding.AttemptStartedAt.Add(time.Second)
		p.binding.ResetAt = p.binding.ResetAt.Add(time.Second)
		p.generation = strings.Repeat("f", 64)
		p.capturedAt = p.capturedAt.Add(time.Second)
		p.lastSequence, p.bytes = 0, 0
	}
	mutateCaller()
	if got := cache.lookup("", false, gate, now); got != wantManifest {
		t.Fatal("caller mutation changed installed manifest")
	}
	if got := cache.lookup(query, false, gate, now); got != wantPage {
		t.Fatal("caller mutation changed installed page")
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 100 {
			mutateCaller()
		}
	})
	for range 4 {
		wg.Go(func() {
			for range 100 {
				if cache.lookup("", false, gate, now) != wantManifest || cache.lookup(query, false, gate, now) != wantPage {
					t.Error("installed publication retained caller-owned state")
				}
			}
		})
	}
	wg.Wait()
}

func TestReplayDetailCacheCaptureClockAndRejectedGate(t *testing.T) {
	core := replayDetailTestCore(1)
	captured := time.Now()
	core.CapturedAt = captured.UTC()
	p, err := prepareReplayDetail(core, captured)
	if err != nil || p.capturedAt != captured {
		t.Fatal("capture lost its original clock")
	}
	gate := replayDetailTestGate(core, captured)
	var cache replayDetailCache
	if err := cache.publish(p, gate, captured.Add(time.Second)); err != nil || cache.items[0].publishedAt != captured.Add(time.Second) || cache.items[0].holdUntil != captured.Add(31*time.Second) {
		t.Fatal("publication lost its original clock")
	}
	for _, change := range []func(*replayDetailGate){
		func(g *replayDetailGate) { g.RunID = "" },
		func(g *replayDetailGate) { g.RunID = string([]byte{255}) },
		func(g *replayDetailGate) { g.NodeStartedAt = time.Time{} },
		func(g *replayDetailGate) { g.AttemptStartedAt = time.Time{} },
		func(g *replayDetailGate) { g.ObservedAt = time.Time{} },
		func(g *replayDetailGate) { g.Attempt = 0 },
		func(g *replayDetailGate) { g.GenesisHash = "unmarked" },
		func(g *replayDetailGate) { g.HasGenesis, g.GenesisHash = true, "bad" },
		func(g *replayDetailGate) { g.State = "other" },
		func(g *replayDetailGate) { g.Reason = "private error" },
		func(g *replayDetailGate) { g.State, g.Reason = "stale", "private error" },
	} {
		invalid := gate
		change(&invalid)
		if cache.canPublish(invalid, captured) || cache.publish(p, invalid, captured) == nil {
			t.Fatal("invalid gate allowed publication")
		}
		replayDetailAssertReply(t, cache.lookup("", false, invalid, captured), 503, "source_invalid")
	}
	if cache.publish(nil, gate, captured) == nil {
		t.Fatal("nil candidate accepted")
	}
}

// A delayed tick must be evaluated at processing time, not before a newer gate.
func TestFastDelayedTickerDoesNotInvalidateNewerGate(t *testing.T) {
	core := replayDetailLiveCore(0)
	genesis := "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d"
	core.Binding.GenesisHash = &genesis
	at := time.Now().UTC()
	value := FastExecuted{SchemaVersion: 1, Family: "recent_executed", Scope: "locally_executed", State: "fresh", Sequence: 1,
		SampledAt: at, Binding: FastExecutedBinding{RunID: core.Binding.RunID, GenesisHash: &genesis, NodeStartedAt: core.Binding.NodeStartedAt,
			Attempt: core.Binding.Attempt, Rewinds: core.Binding.Rewinds, AttemptStartedAt: core.Binding.AttemptStartedAt},
		Records: []ExecutedSlot{{At: at, Slot: 3, Bankhash: "11111111111111111111111111111111"}}}
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	var calls atomic.Uint64
	feed, err := ListenFeedWithDetails(context.Background(), socketPath(t), "", func() Snapshot {
		if calls.Add(1) == 2 {
			close(entered)
			<-release
		}
		s := replayDetailLiveStatus(core)
		s.Replay.SampledAt = time.Now().UTC()
		return s
	}, DetailSamplers{Replay: func(at time.Time) (ReplayDetailCore, error) { c := core; c.CapturedAt = at.UTC(); return c, nil },
		FastExecuted: func() (FastExecuted, bool) { return value, true }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }); feed.Close() })
	feed.fast.update(time.Now())
	var first *fastExecutedSample
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		first = feed.fast.latest.Load()
		if first != nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if first == nil {
		t.Fatal("initial fast sample unavailable")
	}
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("status sampler did not block")
	}
	time.Sleep(220 * time.Millisecond) // Delay the ordinary status sample before it publishes its new gate.
	releaseOnce.Do(func() { close(release) })
	select {
	case <-first.invalidated:
		t.Fatal("delayed ticker incorrectly invalidated a fresh source")
	case <-time.After(80 * time.Millisecond):
	}
}

// Status refreshes sample a new sequence without waiting for a private request.
func TestFastStatusRefreshPublishesNewSequence(t *testing.T) {
	core := replayDetailLiveCore(0)
	genesis := "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d"
	core.Binding.GenesisHash = &genesis
	at := time.Now().UTC()
	value := FastExecuted{SchemaVersion: 1, Family: "recent_executed", Scope: "locally_executed", State: "fresh", Sequence: 1,
		SampledAt: at, Binding: FastExecutedBinding{RunID: core.Binding.RunID, GenesisHash: &genesis, NodeStartedAt: core.Binding.NodeStartedAt,
			Attempt: core.Binding.Attempt, Rewinds: core.Binding.Rewinds, AttemptStartedAt: core.Binding.AttemptStartedAt},
		Records: []ExecutedSlot{{At: at, Slot: 3, Bankhash: "11111111111111111111111111111111"}}}
	var sequence atomic.Uint64
	sequence.Store(1)
	feed, err := ListenFeedWithDetails(context.Background(), socketPath(t), "", func() Snapshot {
		s := replayDetailLiveStatus(core)
		s.Replay.SampledAt = time.Now().UTC()
		return s
	}, DetailSamplers{Replay: func(at time.Time) (ReplayDetailCore, error) { c := core; c.CapturedAt = at.UTC(); return c, nil },
		FastExecuted: func() (FastExecuted, bool) { v := value; v.Sequence = sequence.Load(); return v, true }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(feed.Close)
	first := feed.fast.latest.Load()
	if first == nil {
		t.Fatal("status refresh did not publish initial fast sample")
	}
	sequence.Store(2)
	select {
	case <-first.invalidated:
	case <-time.After(3 * time.Second):
		t.Fatal("status refresh did not invalidate prior sequence")
	}
	if got := feed.fast.latest.Load(); got == nil || got.value.Sequence != 2 {
		t.Fatal("status refresh did not publish the new sequence")
	}
}
