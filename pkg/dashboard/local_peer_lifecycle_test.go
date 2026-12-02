package dashboard

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
)

func localPeerLifecycleStatus(d LocalPeerDetail) Snapshot {
	// This family does not require replay progress or a connected receiver.
	return Snapshot{RunID: d.Binding.RunID, StartedAt: d.Binding.NodeStartedAt,
		GenesisHash: d.Binding.GenesisHash, Phase: "running"}
}

func TestLocalPeerSourceOriginalLeaseAndBinding(t *testing.T) {
	d := localPeerTestDetail(1)
	p, err := PrepareLocalPeers(d)
	require.NoError(t, err)
	now := time.Now()
	capture := LocalPeerCapture{Data: p, FreshUntil: now.Add(20 * time.Second)}
	calls := 0
	s := &localPeerSource{active: make(chan struct{}, 2)}
	s.sample = func(time.Time) (LocalPeerCapture, error) { calls++; return capture, nil }
	status := localPeerLifecycleStatus(d)
	s.observeStatus(status, now)
	s.poll(context.Background())
	require.NotNil(t, s.latest.Load())
	require.Equal(t, capture.FreshUntil, s.latest.Load().freshUntil)
	for range 3 {
		w := httptest.NewRecorder()
		s.serveHTTP(w, httptest.NewRequest("GET", localPeerPath, nil))
		require.Equal(t, 200, w.Code)
		require.Equal(t, p.Body(), w.Body.String())
		remaining, err := strconv.Atoi(w.Header().Get(replayDetailRemainingHeader))
		require.NoError(t, err)
		require.Positive(t, remaining)
		require.LessOrEqual(t, remaining, 20000)
	}
	require.Equal(t, 1, calls, "viewers must not sample the node")

	for _, tc := range []struct {
		name  string
		until time.Time
	}{
		{"expired", now.Add(-time.Second)},
		{"no_monotonic_clock", now.Add(time.Second).UTC()},
		{"over_lease", now.Add(time.Minute)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capture.FreshUntil = tc.until
			s.poll(context.Background())
			require.Equal(t, "source_time_invalid", s.latest.Load().reason)
			w := httptest.NewRecorder()
			s.serveHTTP(w, httptest.NewRequest("GET", localPeerPath, nil))
			require.Equal(t, 503, w.Code)
			require.Empty(t, w.Header().Get(replayDetailRemainingHeader))
		})
	}

	capture.FreshUntil = time.Now().Add(20 * time.Second)
	s.poll(context.Background())
	prior := s.latest.Load()
	s.sample = func(time.Time) (LocalPeerCapture, error) {
		other := status
		other.RunID = "replacement-node"
		s.observeStatus(other, time.Now())
		s.observeStatus(status, time.Now())
		return capture, nil
	}
	s.poll(context.Background())
	require.Same(t, prior, s.latest.Load(), "A-to-B-to-A must discard the in-flight result")
	w := httptest.NewRecorder()
	s.serveHTTP(w, httptest.NewRequest("GET", localPeerPath, nil))
	require.Equal(t, 503, w.Code)
	require.Contains(t, w.Body.String(), "binding_changed")

	status.Phase = "stopping"
	s.observeStatus(status, time.Now())
	s.sample = func(time.Time) (LocalPeerCapture, error) { t.Error("stopping node was sampled"); return capture, nil }
	s.poll(context.Background())
	w = httptest.NewRecorder()
	s.serveHTTP(w, httptest.NewRequest("GET", localPeerPath, nil))
	require.Equal(t, 503, w.Code)
	require.Empty(t, w.Header().Get(replayDetailRemainingHeader))
}

func TestLocalPeerSourceCancellationJoinsSample(t *testing.T) {
	d := localPeerTestDetail(0)
	p, err := PrepareLocalPeers(d)
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { cancel(); unblock() })
	s := &localPeerSource{done: make(chan struct{}), sample: func(time.Time) (LocalPeerCapture, error) {
		close(entered)
		<-release
		return LocalPeerCapture{Data: p, FreshUntil: time.Now().Add(time.Second)}, nil
	}}
	s.observeStatus(localPeerLifecycleStatus(d), time.Now())
	go s.run(ctx)
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("source did not start its initial sample")
	}
	cancel()
	select {
	case <-s.done:
		t.Fatal("source reported stopped while its callback was still running")
	default:
	}
	unblock()
	select {
	case <-s.done:
	case <-time.After(time.Second):
		t.Fatal("source did not join the completed callback")
	}
	require.Nil(t, s.latest.Load(), "canceled work must not publish")
}

func TestLocalPeerReaderGenerationLeaseAndBindingRealUnix(t *testing.T) {
	type reply struct {
		body      string
		remaining string
		status    int
	}
	var response atomic.Pointer[reply]
	var gate atomic.Pointer[localPeerGate]
	var requests atomic.Int64
	var changeDuring atomic.Bool
	d := localPeerTestDetail(1)
	d.ClientGeneration, d.RunGeneration = 2, 3
	d.PublicationSequence = 2
	status := localPeerLifecycleStatus(d)
	observe := func(s Snapshot, reason string) {
		g := advanceLocalPeerStatusGate(gate.Load(), &s, reason, time.Now(), 1)
		gate.Store(&g)
	}
	observe(status, "")
	path := replayDetailReaderServer(t, func(w http.ResponseWriter, request *http.Request) {
		requests.Add(1)
		if request.URL.Path != localPeerPath {
			t.Errorf("unexpected node request: %s", request.URL.Path)
		}
		if changeDuring.Swap(false) {
			other := status
			other.RunID += "-intervening"
			observe(other, "")
			observe(status, "")
		}
		v := response.Load()
		if v.remaining != "" {
			w.Header().Set(replayDetailRemainingHeader, v.remaining)
		}
		w.WriteHeader(v.status)
		_, _ = io.WriteString(w, v.body)
	})
	r, err := newLocalPeerReader(newCollector(path).client, &gate)
	require.NoError(t, err)
	r.admit = func(localPeerReply) (time.Duration, bool) { return time.Second, true }
	t.Cleanup(r.client.CloseIdleConnections)
	set := func(value LocalPeerDetail, remaining string) {
		t.Helper()
		p, err := PrepareLocalPeers(value)
		require.NoError(t, err)
		response.Store(&reply{p.Body(), remaining, 200})
	}
	collect := func() { r.collect(context.Background()) }
	set(d, "30000")
	collect()
	require.Nil(t, r.failure.Load())
	first := r.latest.Load()
	require.NotNil(t, first)
	w := httptest.NewRecorder()
	r.serveHTTP(w, httptest.NewRequest("GET", localPeerPublicPath, nil))
	require.Equal(t, 200, w.Code)
	require.Equal(t, first.body, w.Body.String())
	require.Equal(t, int64(1), requests.Load(), "public request must remain cache-only")
	collect()
	require.Nil(t, r.failure.Load())
	require.Equal(t, first.freshUntil, r.latest.Load().freshUntil, "repeat cannot renew")
	set(d, "5000")
	collect()
	require.Nil(t, r.failure.Load())
	short := r.latest.Load()
	require.True(t, short.freshUntil.Before(first.freshUntil))
	response.Store(&reply{`{"schema_version":1,"family":"local_peers","state":"unavailable","reason":"source_unavailable"}`, "", 503})
	collect()
	require.Equal(t, "source_unavailable", r.failure.Load().reason)
	set(d, "30000")
	collect()
	require.Nil(t, r.failure.Load())
	require.Equal(t, short.freshUntil, r.latest.Load().freshUntil, "error must not forget original lease")

	// A higher source sequence gets its own lease, including across UTC rollback.
	// The old body must not become new again merely because its date is greater.
	priorPublication := d
	d.PublicationSequence++
	d.SampledAt = d.SampledAt.Add(-time.Hour)
	d.CapturedAt = d.SampledAt
	set(d, "30000")
	collect()
	require.Nil(t, r.failure.Load())
	accepted := r.latest.Load()
	require.Equal(t, d.PublicationSequence, r.accepted.sequence)
	set(priorPublication, "30000")
	collect()
	require.Equal(t, "source_invalid", r.failure.Load().reason, "A-to-B-to-A must not renew an older sequence")
	require.Same(t, accepted, r.latest.Load())
	for _, tc := range []struct {
		name   string
		change func(*LocalPeerDetail)
		want   string
	}{
		{"older_client", func(d *LocalPeerDetail) { d.ClientGeneration-- }, "binding_changed"},
		{"older_run", func(d *LocalPeerDetail) { d.RunGeneration-- }, "binding_changed"},
		{"client_date", func(d *LocalPeerDetail) { d.ClientStartedAt = d.ClientStartedAt.Add(time.Second) }, "source_invalid"},
		{"run_date", func(d *LocalPeerDetail) { d.RunStartedAt = d.RunStartedAt.Add(time.Second) }, "source_invalid"},
		{"older_sequence", func(d *LocalPeerDetail) { d.PublicationSequence--; d.SampledAt = d.SampledAt.Add(time.Hour) }, "source_invalid"},
		{"same_sequence_mutation", func(d *LocalPeerDetail) { d.CapacityRefusals-- }, "source_invalid"},
		{"same_sequence_date_change", func(d *LocalPeerDetail) { d.SampledAt = d.SampledAt.Add(-time.Minute) }, "source_invalid"},
		{"wrong_node", func(d *LocalPeerDetail) { d.Binding.RunID = "other-node" }, "source_invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := d
			tc.change(&bad)
			set(bad, "30000")
			collect()
			require.Equal(t, tc.want, r.failure.Load().reason)
			require.Same(t, accepted, r.latest.Load(), "rejected result replaced last accepted bytes")
		})
	}

	// Generation high-water survives unavailable/recovered status in this node.
	observe(status, "source_unavailable")
	collect()
	observe(status, "")
	set(priorPublication, "30000")
	collect()
	require.Equal(t, "source_invalid", r.failure.Load().reason, "failure must not reset sequence high-water")
	set(d, "30000")
	collect()
	require.Nil(t, r.failure.Load())
	require.Equal(t, accepted.freshUntil, r.latest.Load().freshUntil, "same sequence must preserve its lease across failure")
	d.PublicationSequence = math.MaxUint64
	set(d, "30000")
	collect()
	require.Nil(t, r.failure.Load(), "last nonwrapping publication is representable")
	wrapped := d
	wrapped.PublicationSequence = 1
	set(wrapped, "30000")
	collect()
	require.Equal(t, "source_invalid", r.failure.Load().reason, "same-Run sequence must not wrap")
	old := d
	old.RunGeneration--
	set(old, "30000")
	collect()
	require.Equal(t, "binding_changed", r.failure.Load().reason)
	d.RunGeneration++
	d.PublicationSequence = 1
	d.RunStartedAt = d.RunStartedAt.Add(time.Second)
	set(d, "30000")
	collect()
	require.Nil(t, r.failure.Load())
	d.ClientGeneration++
	d.ClientStartedAt = d.ClientStartedAt.Add(time.Second)
	d.RunGeneration = 1
	set(d, "30000")
	collect()
	require.Nil(t, r.failure.Load(), "new client owns a separate Run counter")
	d.Binding.RunID = "replacement-node"
	d.ClientGeneration, d.RunGeneration = 1, 1
	status = localPeerLifecycleStatus(d)
	observe(status, "")
	set(d, "30000")
	collect()
	require.Nil(t, r.failure.Load(), "new node owns separate source generations")
	accepted = r.latest.Load()
	changeDuring.Store(true)
	collect()
	require.Nil(t, r.failure.Load(), "an old-context failure must not overwrite the new gate")
	require.Same(t, accepted, r.latest.Load(), "in-flight ABA must not replace publication")
	w = httptest.NewRecorder()
	r.serveHTTP(w, httptest.NewRequest("GET", localPeerPublicPath, nil))
	require.Equal(t, 503, w.Code)
	require.Empty(t, w.Header().Get(replayDetailRemainingHeader))
}

// The actual Feed worker and Unix transport are used. Reader collection is
// explicit, as in other detail integration tests, not an accelerated timer.
func TestLocalPeerRealFeedPublicReaderBothRoles(t *testing.T) {
	for _, role := range []string{"validator", "verifying"} {
		t.Run(role, func(t *testing.T) {
			ctx := context.Background()
			path := socketPath(t)
			var samples atomic.Int64
			open := func(run string) (*Feed, *PreparedLocalPeers, time.Time) {
				t.Helper()
				now := time.Now()
				snapshot := testSnapshot(now.UTC())
				snapshot.Mode, snapshot.RunID = role, run
				d := localPeerTestDetail(1)
				d.Rows[0].Identity = (solana.PublicKey{255, 1}).String()
				d.Limited, d.CountersSaturated = false, false
				d.AcceptedAdverts, d.RetainedAdverts, d.CapacityRefusals = 1, 1, 0
				snapshot.GenesisHash = d.Binding.GenesisHash
				d.Binding = NodeNetworkBinding{RunID: run, NodeStartedAt: snapshot.StartedAt, GenesisHash: snapshot.GenesisHash}
				d.ClientGeneration, d.RunGeneration = 1, 1
				d.ClientStartedAt, d.RunStartedAt = snapshot.StartedAt, snapshot.StartedAt
				d.CapturedAt, d.SampledAt, d.Rows[0].ObservedAt = now.UTC(), now.UTC(), now.UTC()
				prepared, err := PrepareLocalPeers(d)
				require.NoError(t, err)
				until := now.Add(20 * time.Second)
				feed, err := ListenFeedWithDetails(ctx, path, "", func() Snapshot { return snapshot }, DetailSamplers{
					LocalPeers: func(time.Time) (LocalPeerCapture, error) {
						samples.Add(1)
						return LocalPeerCapture{Data: prepared, FreshUntil: until}, nil
					},
				})
				require.NoError(t, err)
				t.Cleanup(feed.Close)
				require.Eventually(t, func() bool {
					p := feed.localPeers.latest.Load()
					return p != nil && p.reason == ""
				}, 2*time.Second, 5*time.Millisecond, "initial peer publication")
				return feed, prepared, until
			}
			feed, prepared, until := open(role + "-first")
			c := newCollector(path)
			c.public, c.publicOptions = true, PublicOptions{LocalPeers: true}
			t.Cleanup(c.client.CloseIdleConnections)
			c.poll(ctx, time.Now().UTC())
			var status PublicSnapshot
			require.NoError(t, json.Unmarshal(c.latest.Load().publicJSON, &status))
			require.Equal(t, "fresh", status.SourceState)
			require.NotNil(t, status.Node)
			require.Equal(t, role, status.Node.Mode)
			r, err := newLocalPeerReader(c.client, &c.localPeerGate)
			require.NoError(t, err)
			r.admit = func(localPeerReply) (time.Duration, bool) { return time.Second, true }
			t.Cleanup(r.client.CloseIdleConnections)
			r.collect(ctx)
			require.Nil(t, r.failure.Load())
			require.NotNil(t, r.latest.Load())
			require.False(t, r.latest.Load().freshUntil.After(until), "transport must not extend the original source lease")
			request := func(suffix string, want int) *httptest.ResponseRecorder {
				t.Helper()
				var w *httptest.ResponseRecorder
				// The real limiter remains enabled; it may pace the last assertion.
				require.Eventually(t, func() bool {
					w = httptest.NewRecorder()
					r.serveHTTP(w, httptest.NewRequest(http.MethodGet, localPeerPublicPath+suffix, nil))
					return w.Code != http.StatusTooManyRequests
				}, 2*time.Second, 600*time.Millisecond)
				require.Equal(t, want, w.Code, "public peer body: %s", w.Body.String())
				return w
			}
			// Close joins the source worker. Until ordinary status is recollected,
			// the reader may serve only its already-dated, unextended cached copy.
			feed.Close()
			before := samples.Load()
			for range 2 {
				w := request("", 200)
				require.Equal(t, prepared.Body(), w.Body.String())
				remaining, err := parseStorageDetailRemaining(w.Header().Get(replayDetailRemainingHeader))
				require.NoError(t, err)
				require.Positive(t, remaining)
				require.LessOrEqual(t, remaining, 20*time.Second)
			}
			summary := request("?"+localPeerSummaryQuery, 200)
			var got localPeerSummary
			require.NoError(t, json.Unmarshal(summary.Body.Bytes(), &got))
			require.Equal(t, "local_signed_contact_retention", got.Scope)
			require.Equal(t, 1, got.UsedIdentities)
			require.Equal(t, LocalPeerCapacity, got.CapacityIdentities)
			require.Equal(t, role+"-first", got.Binding.RunID)
			require.NotContains(t, summary.Body.String(), `"rows"`)
			require.NotContains(t, summary.Body.String(), `"limited"`)
			full, err := DecodeLocalPeers([]byte(prepared.Body()))
			require.NoError(t, err)
			require.NotContains(t, summary.Body.String(), full.Rows[0].Identity)
			require.NotEmpty(t, summary.Header().Get(statusRemainingHeader))
			require.NotEmpty(t, summary.Header().Get(replayDetailRemainingHeader))
			invalid := request("?view=summary&view=summary", 400)
			require.NotContains(t, invalid.Body.String(), `"rows"`)
			require.Equal(t, before, samples.Load(), "viewers must not invoke the source sampler")
			c.poll(ctx, time.Now().UTC())
			r.collect(ctx)
			lost := request("?"+localPeerSummaryQuery, 503)
			require.Empty(t, lost.Header().Get(replayDetailRemainingHeader))
			require.Contains(t, lost.Body.String(), "source_unavailable")

			replacement, next, nextUntil := open(role + "-replacement")
			c.poll(ctx, time.Now().UTC())
			fenced := request("", 503)
			require.Contains(t, fenced.Body.String(), "binding_changed")
			require.Empty(t, fenced.Header().Get(replayDetailRemainingHeader))
			r.collect(ctx)
			require.Nil(t, r.failure.Load())
			require.False(t, r.latest.Load().freshUntil.After(nextUntil))
			replacement.Close()
			before = samples.Load()
			current := request("", 200)
			require.Equal(t, next.Body(), current.Body.String())
			require.NotEqual(t, prepared.Body(), current.Body.String())
			require.Equal(t, before, samples.Load())
		})
	}
}

func TestLocalPeerStatusGateRecoveryAndABA(t *testing.T) {
	detail := localPeerTestDetail(1)
	prepared, err := PrepareLocalPeers(detail)
	if err != nil {
		t.Fatal(err)
	}
	status := localPeerLifecycleStatus(detail)
	var gate atomic.Pointer[localPeerGate]
	setGate := func(snapshot Snapshot, epoch uint64) {
		g := advanceLocalPeerStatusGate(gate.Load(), &snapshot, "", time.Now(), epoch)
		gate.Store(&g)
	}
	setGate(status, 1)
	var requests atomic.Int64
	path := replayDetailReaderServer(t, func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set(replayDetailRemainingHeader, "30000")
		_, _ = w.Write([]byte(prepared.Body()))
	})
	r, err := newLocalPeerReader(newCollector(path).client, &gate)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.client.CloseIdleConnections)
	r.limit = rate.NewLimiter(100, 100)
	r.admit = func(localPeerReply) (time.Duration, bool) { return time.Second, true }
	r.collect(context.Background())
	first := r.latest.Load()
	if first == nil {
		t.Fatal("initial peer capture unavailable")
	}
	request := func() *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		r.serveHTTP(w, httptest.NewRequest(http.MethodGet, localPeerPublicPath, nil))
		return w
	}
	if request().Code != http.StatusOK {
		t.Fatal("initial peer capture not served")
	}
	setGate(status, 2)
	if request().Code != http.StatusServiceUnavailable || r.latest.Load() != first {
		t.Fatal("same-binding recovery exposed an old-epoch peer capture")
	}
	r.collect(context.Background())
	recovered := r.latest.Load()
	if recovered == first || recovered.nodeEpoch != 2 || recovered.freshUntil.After(first.freshUntil) ||
		request().Code != http.StatusOK {
		t.Fatal("validated same capture did not recover under its original deadline")
	}
	other := status
	other.RunID = "replacement-run"
	setGate(other, 3)
	setGate(status, 4)
	if request().Code != http.StatusServiceUnavailable || requests.Load() != 2 {
		t.Fatal("A to B to A exposed an old peer capture without a fetch")
	}
	r.collect(context.Background())
	if current := r.latest.Load(); current.nodeEpoch != 4 || current.freshUntil.After(first.freshUntil) ||
		requests.Load() != 3 || request().Code != http.StatusOK {
		t.Fatal("A to B to A did not recover under the original lease")
	}
}

func TestLocalPeerFinalAdmission(t *testing.T) {
	setup := func(t *testing.T) (*collector, *localPeerReader) {
		t.Helper()
		now := time.Now()
		detail := localPeerTestDetail(1)
		prepared, err := PrepareLocalPeers(detail)
		if err != nil {
			t.Fatal(err)
		}
		c := &collector{clockOrigin: now}
		snapshot := localPeerLifecycleStatus(detail)
		gate := advanceLocalPeerStatusGate(nil, &snapshot, "", now, 1)
		c.localPeerGate.Store(&gate)
		r := &localPeerReader{gate: &c.localPeerGate, limit: rate.NewLimiter(100, 100), active: make(chan struct{}, 2)}
		r.latest.Store(&localPeerPublication{body: prepared.Body(), binding: gate.binding,
			nodeEpoch: gate.nodeEpoch, revision: gate.revision, freshUntil: now.Add(30 * time.Second)})
		frame := &frameSet{freshUntil: now.Add(2 * time.Second), clockOrigin: now, clockUncertain: &c.clockUncertain}
		frame.fence.nodeEpoch, frame.fence.families[statusPeers] = gate.nodeEpoch, gate.revision
		c.latest.Store(frame)
		r.admit = func(reply localPeerReply) (time.Duration, bool) { return c.admitLocalPeers(r, reply) }
		return c, r
	}
	request := func(r *localPeerReader) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r.serveHTTP(w, httptest.NewRequest(http.MethodGet, localPeerPublicPath, nil))
		return w
	}
	t.Run("independent leases and nil admission", func(t *testing.T) {
		_, r := setup(t)
		w := request(r)
		detail, detailErr := parseStorageDetailRemaining(w.Header().Get(replayDetailRemainingHeader))
		statusMS, statusErr := strconv.ParseInt(w.Header().Get(statusRemainingHeader), 10, 64)
		if w.Code != http.StatusOK || detailErr != nil || statusErr != nil || statusMS <= 0 ||
			detail <= time.Duration(statusMS)*time.Millisecond {
			t.Fatal("peer and parent status leases were not independent")
		}
		r.admit = nil
		if request(r).Code != http.StatusServiceUnavailable {
			t.Fatal("missing admission exposed peer data")
		}
	})
	t.Run("failure after selection", func(t *testing.T) {
		c, r := setup(t)
		r.admit = func(reply localPeerReply) (time.Duration, bool) {
			g := r.gate.Load()
			r.failure.Store(&localPeerReaderFailure{binding: g.binding, nodeEpoch: g.nodeEpoch, revision: g.revision, reason: "source_unavailable"})
			return c.admitLocalPeers(r, reply)
		}
		if w := request(r); w.Code != http.StatusServiceUnavailable || w.Header().Get(replayDetailRemainingHeader) != "" {
			t.Fatal("late source failure exposed the selected peer data")
		}
	})
	t.Run("capture expires after selection", func(t *testing.T) {
		c, r := setup(t)
		r.admit = func(reply localPeerReply) (time.Duration, bool) {
			// Controlled test-only expiry after selection, without a sleep.
			reply.publication.freshUntil = time.Now().Add(-time.Second)
			return c.admitLocalPeers(r, reply)
		}
		if w := request(r); w.Code != http.StatusServiceUnavailable || w.Header().Get(replayDetailRemainingHeader) != "" {
			t.Fatal("expired peer capture retained a freshness header")
		}
	})
	t.Run("gate changes after selection", func(t *testing.T) {
		c, r := setup(t)
		r.admit = func(reply localPeerReply) (time.Duration, bool) {
			gate := *r.gate.Load()
			gate.nodeEpoch, gate.revision = 2, gate.revision+1
			r.gate.Store(&gate)
			return c.admitLocalPeers(r, reply)
		}
		if request(r).Code != http.StatusServiceUnavailable {
			t.Fatal("changed gate admitted old peer data")
		}
	})
	t.Run("parent status expired", func(t *testing.T) {
		c, r := setup(t)
		frame := *c.latest.Load()
		frame.freshUntil = time.Now().Add(-time.Second)
		c.latest.Store(&frame)
		if w := request(r); w.Code != http.StatusServiceUnavailable || w.Header().Get(statusRemainingHeader) != "" {
			t.Fatal("expired parent status admitted peer data")
		}
	})
}

func TestLocalPeerSummaryWithholdsIncompleteOrBadClock(t *testing.T) {
	detail := localPeerTestDetail(0)
	now := detail.SampledAt.Add(time.Second)
	if got := prepareLocalPeerSummary(detail, now); got != "" {
		t.Fatal("limited publication supplied capacity")
	}
	detail.Limited, detail.CountersSaturated = false, false
	body := prepareLocalPeerSummary(detail, now)
	var summary localPeerSummary
	if body == "" || json.Unmarshal([]byte(body), &summary) != nil || summary.UsedIdentities != 0 ||
		summary.CapacityIdentities != detail.Capacity {
		t.Fatalf("measured empty capacity was lost: %s", body)
	}
	for _, at := range []time.Time{detail.SampledAt.Add(-2 * time.Second), detail.SampledAt.Add(NetworkDetailFreshFor)} {
		if got := prepareLocalPeerSummary(detail, at); got != "" {
			t.Fatal("future or expired summary supplied capacity")
		}
	}
}

func TestLocalPeerLimitedSummaryRequiresOptInAndLiveLeases(t *testing.T) {
	d := localPeerTestDetail(2)
	d.Rows = d.Rows[1:]
	now := time.Now().UTC()
	start := now.Add(-2 * time.Second)
	d.Binding.NodeStartedAt, d.ClientStartedAt, d.RunStartedAt = start, start, start
	d.CapturedAt, d.SampledAt, d.Rows[0].ObservedAt = now, now, now
	d.CountersSaturated = false
	d.AcceptedAdverts, d.RetainedAdverts, d.CapacityRefusals = 3, 1, 1
	prepared, err := PrepareLocalPeers(d)
	require.NoError(t, err)
	path := replayDetailReaderServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(replayDetailRemainingHeader, "15000")
		_, _ = io.WriteString(w, prepared.Body())
	})
	var gate atomic.Pointer[localPeerGate]
	status := localPeerLifecycleStatus(d)
	g := advanceLocalPeerStatusGate(nil, &status, "", now, 1)
	gate.Store(&g)
	r, err := newLocalPeerReader(newCollector(path).client, &gate)
	require.NoError(t, err)
	t.Cleanup(r.client.CloseIdleConnections)
	r.admit = func(localPeerReply) (time.Duration, bool) { return time.Second, true }
	r.collect(context.Background())
	require.Nil(t, r.failure.Load())
	original := r.latest.Load().freshUntil
	request := func(values ...string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, localPeerPublicPath+"?"+localPeerSummaryQuery, nil)
		for _, value := range values {
			req.Header.Add(localPeerLowerBoundHeader, value)
		}
		w := httptest.NewRecorder()
		r.serveHTTP(w, req)
		return w
	}
	require.Equal(t, http.StatusServiceUnavailable, request().Code)
	require.Equal(t, http.StatusServiceUnavailable, request("1", "1").Code)
	lower := request("1")
	require.Equal(t, http.StatusOK, lower.Code)
	var summary localPeerSummary
	require.NoError(t, json.Unmarshal(lower.Body.Bytes(), &summary))
	require.True(t, summary.Limited)
	require.Equal(t, 1, summary.UsedIdentities)
	require.Equal(t, LocalPeerCapacity, summary.CapacityIdentities)
	bad := d
	bad.RetainedAdverts = 0
	require.Empty(t, prepareLocalPeerSummary(bad, now))
	bad = d
	bad.Rows = append([]LocalPeerRow(nil), d.Rows...)
	bad.Rows[0].ObservedAt = now.Add(time.Second)
	require.Empty(t, prepareLocalPeerSummary(bad, now))
	require.NotContains(t, lower.Body.String(), d.Rows[0].Identity)
	require.NotContains(t, lower.Body.String(), `"rows"`)
	remaining, err := parseDetailRemaining(lower.Header().Get(replayDetailRemainingHeader), NetworkDetailFreshFor)
	require.NoError(t, err)
	require.Positive(t, remaining)
	require.LessOrEqual(t, remaining, 15*time.Second)
	require.Equal(t, "1000", lower.Header().Get(statusRemainingHeader))
	r.collect(context.Background())
	require.Equal(t, original, r.latest.Load().freshUntil)
	r.admit = func(localPeerReply) (time.Duration, bool) { return 0, false }
	lost := request("1")
	require.Equal(t, http.StatusServiceUnavailable, lost.Code)
	require.Empty(t, lost.Header().Get(replayDetailRemainingHeader))
}
