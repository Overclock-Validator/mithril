package dashboard

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
)

func rootedHistoryDetailFixture() RootedHistoryDetail {
	at := time.Date(2026, 11, 1, 20, 0, 0, 999999999, time.UTC)
	bitmap := make([]byte, RootedHistoryCapacity/8)
	bitmap[0] = 5
	bitmap[20/8] |= 1 << (20 % 8)
	return RootedHistoryDetail{SchemaVersion: 1, Family: "rooted_history", Scope: "rooted_bank_slot_history", State: "fresh",
		Binding: ReplayDetailBinding{RunID: "rooted-test", NodeStartedAt: at, SourceGeneration: 1, Attempt: 2, Rewinds: 3,
			AttemptStartedAt: at, ResetAt: at}, CapturedAt: at, ObservedAt: at.Add(-time.Second),
		BankSlot: 20, Bankhash: (solana.Hash{1}).String(), OldestSlot: 0, NextSlot: 21,
		Capacity: RootedHistoryCapacity, Encoding: "base64_le_lsb0", Bitmap: base64.StdEncoding.EncodeToString(bitmap)}
}

func TestRootedHistoryDetailCanonicalAndMaximum(t *testing.T) {
	d := rootedHistoryDetailFixture()
	body, err := json.Marshal(d)
	require.NoError(t, err)
	decoded, err := decodeRootedHistoryDetail(body)
	require.NoError(t, err)
	require.Equal(t, d, decoded)
	require.Less(t, len(body), MaxRootedHistoryBytes)
	for _, slot := range []uint64{0, RootedHistoryCapacity - 1, RootedHistoryCapacity, math.MaxUint64 - 1} {
		d = rootedHistoryDetailFixture()
		d.BankSlot, d.NextSlot = slot, slot+1
		if d.NextSlot > RootedHistoryCapacity {
			d.OldestSlot = d.NextSlot - RootedHistoryCapacity
		}
		d.Bitmap = base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{255}, RootedHistoryCapacity/8))
		d.Binding.RunID = strings.Repeat("r", 128)
		d.Binding.SourceGeneration, d.Binding.Attempt, d.Binding.Rewinds = math.MaxUint64, math.MaxUint64, math.MaxUint64
		d.Epoch = &RootedHistoryEpoch{Number: slot, FirstSlot: slot, Slots: 1}
		genesis := (solana.Hash{255, 255}).String()
		d.Binding.GenesisHash = &genesis
		body, err = json.Marshal(d)
		require.NoError(t, err)
		require.LessOrEqual(t, len(body), MaxRootedHistoryBytes)
		_, err = decodeRootedHistoryDetail(body)
		require.NoError(t, err)
	}
}

func TestRootedHistoryEpochValidationAndBankIdentity(t *testing.T) {
	d := rootedHistoryDetailFixture()
	d.Epoch = &RootedHistoryEpoch{Number: 0, FirstSlot: 0, Slots: 32}
	body, err := json.Marshal(d)
	require.NoError(t, err)
	got, err := decodeRootedHistoryDetail(body)
	require.NoError(t, err)
	require.Equal(t, d, got)
	require.True(t, sameRootedHistoryBank(d, got))
	for _, e := range []RootedHistoryEpoch{{0, 0, 0}, {0, 21, 32}, {0, 0, 20}, {0, 1, math.MaxUint64}, {1, 0, 32}, {0, 1, 32}, {2, 1, 32}} {
		bad := d
		bad.Epoch = &e
		require.Error(t, validateRootedHistoryDetail(bad))
	}
	got.Epoch.Slots = 64
	require.False(t, sameRootedHistoryBank(d, got), "same-bank epoch geometry is immutable")
	got.Epoch = nil
	require.False(t, sameRootedHistoryBank(d, got), "geometry cannot disappear in place")
	d.Epoch = nil
	require.True(t, sameRootedHistoryBank(d, got), "legacy omission remains valid")
	for _, invalid := range []string{`null`, `{"number":"0","first_slot":"0","slots":"32","extra":1}`,
		`{"number":"0","first_slot":"0","slots":"32","slots":"32"}`} {
		raw, err := json.Marshal(d)
		require.NoError(t, err)
		raw = append(append(raw[:len(raw)-1], []byte(`,"epoch":`)...), []byte(invalid+`}`)...)
		_, err = decodeRootedHistoryDetail(raw)
		require.Error(t, err)
	}
}

func TestRootedHistoryDetailRejectsInvalidMetadataAndBitmap(t *testing.T) {
	for _, mutate := range []func(*RootedHistoryDetail){
		func(d *RootedHistoryDetail) { d.SchemaVersion++ },
		func(d *RootedHistoryDetail) { d.Family = "replay" },
		func(d *RootedHistoryDetail) { d.Scope = "tip" },
		func(d *RootedHistoryDetail) { d.State = "stale" },
		func(d *RootedHistoryDetail) { d.Reason = "waiting_source" },
		func(d *RootedHistoryDetail) { d.Binding.RunID = "" },
		func(d *RootedHistoryDetail) { d.Binding.RunID = strings.Repeat("r", 129) },
		func(d *RootedHistoryDetail) { d.Binding.RunID = string([]byte{255}) },
		func(d *RootedHistoryDetail) { d.Binding.SourceGeneration = 0 },
		func(d *RootedHistoryDetail) { d.Binding.Attempt = 0 },
		func(d *RootedHistoryDetail) { d.Binding.NodeStartedAt = time.Time{} },
		func(d *RootedHistoryDetail) { d.Binding.AttemptStartedAt = time.Time{} },
		func(d *RootedHistoryDetail) { d.Binding.ResetAt = time.Time{} },
		func(d *RootedHistoryDetail) { v := "bad"; d.Binding.GenesisHash = &v },
		func(d *RootedHistoryDetail) { d.CapturedAt = time.Time{} },
		func(d *RootedHistoryDetail) { d.ObservedAt = time.Time{} },
		func(d *RootedHistoryDetail) { d.ObservedAt = d.ObservedAt.In(time.FixedZone("offset", 3600)) },
		func(d *RootedHistoryDetail) { d.Bankhash = (solana.Hash{}).String() },
		func(d *RootedHistoryDetail) { d.BankSlot++ },
		func(d *RootedHistoryDetail) { d.NextSlot = 0 },
		func(d *RootedHistoryDetail) { d.OldestSlot++ },
		func(d *RootedHistoryDetail) { d.Capacity-- },
		func(d *RootedHistoryDetail) { d.Encoding = "base64" },
		func(d *RootedHistoryDetail) { d.Bitmap = "" },
		func(d *RootedHistoryDetail) { d.Bitmap += "=" },
		func(d *RootedHistoryDetail) { d.Bitmap = "!" + d.Bitmap[1:] },
		func(d *RootedHistoryDetail) { d.Bitmap = "\n" + d.Bitmap[1:] },
		func(d *RootedHistoryDetail) { d.Bitmap = d.Bitmap[:len(d.Bitmap)-2] + "B=" },
		func(d *RootedHistoryDetail) {
			d.Bitmap = base64.StdEncoding.EncodeToString(make([]byte, RootedHistoryCapacity/8))
		},
	} {
		d := rootedHistoryDetailFixture()
		mutate(&d)
		require.Error(t, validateRootedHistoryDetail(d))
	}
	body, err := json.Marshal(rootedHistoryDetailFixture())
	require.NoError(t, err)
	for _, raw := range [][]byte{
		append([]byte(" "), body...),
		append(append([]byte(nil), body...), ' '),
		bytes.Replace(body, []byte(`"schema_version":1`), []byte(`"schema_version":1,"schema_version":1`), 1),
		bytes.Replace(body, []byte(`"bank_slot":"20"`), []byte(`"bank_slot":"020"`), 1),
		bytes.Replace(body, []byte(`"bank_slot":"20"`), []byte(`"bank_slot":20`), 1),
		bytes.Repeat([]byte{' '}, MaxRootedHistoryBytes+1),
	} {
		_, err := decodeRootedHistoryDetail(raw)
		require.Error(t, err)
	}
}

func TestRootedHistoryReaderRealUnixAccuracyAndLease(t *testing.T) {
	d := rootedHistoryDetailFixture()
	d.Epoch = &RootedHistoryEpoch{Number: 0, FirstSlot: 0, Slots: 32}
	var requests atomic.Int64
	var omitHeader atomic.Bool
	var remaining atomic.Int64
	remaining.Store(30000)
	path := replayDetailReaderServer(t, func(w http.ResponseWriter, req *http.Request) {
		requests.Add(1)
		require.Equal(t, "/details/slots", req.URL.Path)
		if !omitHeader.Load() {
			w.Header().Set(replayDetailRemainingHeader, strconv.FormatInt(remaining.Load(), 10))
		}
		body, err := json.Marshal(d)
		require.NoError(t, err)
		_, _ = w.Write(body)
	})
	var gate atomic.Pointer[replayDetailGate]
	g := replayGate(rootedHistoryLiveStatus(d), time.Now())
	g.stamp = statusStamp{nodeEpoch: 1, familyEpoch: 1}
	gate.Store(&g)
	owner, err := newReplayDetailReader(newCollector(path).client, &gate)
	require.NoError(t, err)
	t.Cleanup(owner.client.CloseIdleConnections)
	r := &rootedHistoryReader{client: owner.client, gate: &gate, limit: rate.NewLimiter(4, 8)}
	r.collect(context.Background())
	require.Nil(t, r.failure.Load())
	first := r.latest.Load()
	require.NotNil(t, first)
	w := httptest.NewRecorder()
	r.serveHTTP(w, httptest.NewRequest("GET", "/api/v1/details/slots", nil), allowReplayStatusForTest)
	require.Equal(t, http.StatusOK, w.Code)
	var public PublicRootedHistoryDetail
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &public))
	require.Equal(t, d.Bitmap, public.Bitmap)
	require.Equal(t, d.ObservedAt, public.ObservedAt)
	require.Equal(t, d.CapturedAt, public.CapturedAt)
	require.Equal(t, d.Epoch, public.Epoch)
	require.True(t, sameReplayDetailBinding(d.Binding, public.Binding))
	require.LessOrEqual(t, w.Body.Len(), MaxRootedHistoryBytes)
	summary := httptest.NewRecorder()
	r.serveHTTP(summary, httptest.NewRequest("GET", "/api/v1/details/slots?view=recent-skips", nil), allowReplayStatusForTest)
	require.Equal(t, http.StatusOK, summary.Code)
	require.Positive(t, len(summary.Header().Get(replayDetailRemainingHeader)))
	require.NotContains(t, summary.Body.String(), "bitmap")
	var recent publicRootedRecentSkips
	require.NoError(t, json.Unmarshal(summary.Body.Bytes(), &recent))
	require.Equal(t, d.Bankhash, recent.Bankhash)
	require.Equal(t, d.BankSlot, recent.BankSlot)
	require.Equal(t, d.CapturedAt, recent.CapturedAt)
	require.Equal(t, "rooted_bank_recent_skips", recent.Scope)
	require.True(t, sameReplayDetailBinding(d.Binding, recent.Binding))
	require.Zero(t, recent.WindowStart)
	require.Equal(t, []string{"19", "18", "17"}, recent.Slots)
	// A new parent-status epoch cannot reuse this capture until it has been
	// revalidated, and that revalidation cannot extend its original lease.
	g.stamp = statusStamp{nodeEpoch: 2, familyEpoch: 2}
	gate.Store(&g)
	w = httptest.NewRecorder()
	r.serveHTTP(w, httptest.NewRequest("GET", "/api/v1/details/slots", nil), allowReplayStatusForTest)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	r.collect(context.Background())
	require.Nil(t, r.failure.Load())
	require.Equal(t, g.stamp, r.latest.Load().stamp)
	require.False(t, r.latest.Load().freshUntil.After(first.freshUntil))
	for range 5 {
		r.serveHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/api/v1/details/slots", nil), allowReplayStatusForTest)
	}
	require.Equal(t, int64(2), requests.Load(), "viewers must not call the node")
	r.collect(context.Background())
	require.Nil(t, r.failure.Load())
	require.Equal(t, first.freshUntil, r.latest.Load().freshUntil, "re-reading identical bytes must not renew their lease")
	require.Equal(t, first.body, r.latest.Load().body, "a repeated capture must retain its original collection date")
	remaining.Store(1000)
	r.collect(context.Background())
	require.Nil(t, r.failure.Load())
	require.Equal(t, first.body, r.latest.Load().body)
	require.True(t, r.latest.Load().freshUntil.Before(first.freshUntil), "a shorter same-capture lease must be honored")
	omitHeader.Store(true)
	r.collect(context.Background())
	require.Equal(t, "source_invalid", r.failure.Load().reason)
	r.limit = rate.NewLimiter(4, 8)
	w = httptest.NewRecorder()
	r.serveHTTP(w, httptest.NewRequest("GET", "/api/v1/details/slots", nil), allowReplayStatusForTest)
	require.Equal(t, http.StatusServiceUnavailable, w.Code, "failed capture must not appear fresh")
	require.Empty(t, w.Header().Get(replayDetailRemainingHeader))
	// A later status attempt cannot expose the former attempt's cached bitmap.
	r.failure.Store(nil)
	g.Attempt++
	gate.Store(&g)
	w = httptest.NewRecorder()
	r.serveHTTP(w, httptest.NewRequest("GET", "/api/v1/details/slots", nil), allowReplayStatusForTest)
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
	require.Contains(t, w.Body.String(), "binding_changed")
}

func TestRootedHistoryReaderRequestAndWireBounds(t *testing.T) {
	d := rootedHistoryDetailFixture()
	for _, tc := range []struct {
		name   string
		status int
		header string
		body   string
		want   string
	}{
		{"unsupported", 404, "", "", "unsupported_source"},
		{"redirect", 302, "", "", "source_invalid"},
		{"oversize", 200, "30000", string(make([]byte, MaxRootedHistoryBytes+1)), "response_limit"},
		{"error-body", 503, "", `{"schema_version":1,"family":"rooted_history","state":"unavailable","reason":"waiting_source"}`, "waiting_source"},
		{"error-unknown", 503, "", `{"schema_version":1,"family":"rooted_history","state":"unavailable","reason":"secret"}`, "source_invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := replayDetailReaderServer(t, func(w http.ResponseWriter, req *http.Request) {
				if tc.header != "" {
					w.Header().Set(replayDetailRemainingHeader, tc.header)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			})
			var gate atomic.Pointer[replayDetailGate]
			g := replayGate(rootedHistoryLiveStatus(d), time.Now())
			g.stamp = statusStamp{nodeEpoch: 1, familyEpoch: 1}
			gate.Store(&g)
			owner, err := newReplayDetailReader(newCollector(path).client, &gate)
			require.NoError(t, err)
			t.Cleanup(owner.client.CloseIdleConnections)
			r := &rootedHistoryReader{client: owner.client, gate: &gate, limit: rate.NewLimiter(4, 8)}
			r.collect(context.Background())
			require.Equal(t, tc.want, r.failure.Load().reason)
		})
	}
	r := &rootedHistoryReader{gate: &atomic.Pointer[replayDetailGate]{}, limit: rate.NewLimiter(0, 1)}
	for i, target := range []string{"/api/v1/details/slots?", "/api/v1/details/%73lots", "/api/v1/details/slots", "/api/v1/details/slots"} {
		w := httptest.NewRecorder()
		r.serveHTTP(w, httptest.NewRequest("GET", target, nil), allowReplayStatusForTest)
		want := http.StatusBadRequest
		if i == 2 {
			want = http.StatusServiceUnavailable
		}
		if i == 3 {
			want = http.StatusTooManyRequests
		}
		require.Equal(t, want, w.Code)
	}
}

func TestRootedHistoryReaderRejectsFutureCopyDate(t *testing.T) {
	d := rootedHistoryDetailFixture()
	d.CapturedAt = time.Now().Add(time.Hour).UTC()
	path := replayDetailReaderServer(t, func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set(replayDetailRemainingHeader, "30000")
		body, err := json.Marshal(d)
		require.NoError(t, err)
		_, _ = w.Write(body)
	})
	var gate atomic.Pointer[replayDetailGate]
	g := replayGate(rootedHistoryLiveStatus(d), time.Now())
	g.stamp = statusStamp{nodeEpoch: 1, familyEpoch: 1}
	gate.Store(&g)
	owner, err := newReplayDetailReader(newCollector(path).client, &gate)
	require.NoError(t, err)
	t.Cleanup(owner.client.CloseIdleConnections)
	r := &rootedHistoryReader{client: owner.client, gate: &gate, limit: rate.NewLimiter(4, 8)}
	r.collect(context.Background())
	require.Equal(t, "source_time_invalid", r.failure.Load().reason)
	require.Nil(t, r.latest.Load())
}

func TestRootedHistoryPublicActualFeedAndShutdown(t *testing.T) {
	d := rootedHistoryDetailFixture()
	d.Epoch = &RootedHistoryEpoch{Number: 0, FirstSlot: 0, Slots: 32}
	var captures atomic.Int64
	path := socketPath(t)
	feed, err := ListenFeedWithDetails(context.Background(), path, "", func() Snapshot { return rootedHistoryLiveStatus(d) }, DetailSamplers{
		RootedHistory: func(now time.Time) (RootedHistoryCapture, error) {
			captures.Add(1)
			copy := d
			copy.CapturedAt = now.UTC()
			return RootedHistoryCapture{Detail: copy, FreshUntil: now.Add(RootedHistoryFreshFor)}, nil
		},
	})
	require.NoError(t, err)
	t.Cleanup(feed.Close)
	address, cancel, done := replayDetailPublicServer(t, path, PublicOptions{Resources: true, ReplayDetails: true})
	t.Cleanup(func() { replayDetailStopPublic(t, cancel, done) })
	client := &http.Client{Timeout: time.Second}
	get := func(host, origin string) (int, []byte, http.Header) {
		request, err := http.NewRequest("GET", address+"/api/v1/details/slots", nil)
		require.NoError(t, err)
		request.Host = host
		if origin != "" {
			request.Header.Set("Origin", origin)
		}
		response, err := client.Do(request)
		require.NoError(t, err)
		body, err := io.ReadAll(io.LimitReader(response.Body, MaxRootedHistoryBytes+1))
		require.NoError(t, response.Body.Close())
		require.NoError(t, err)
		require.LessOrEqual(t, len(body), MaxRootedHistoryBytes)
		return response.StatusCode, body, response.Header
	}
	status, _, _ := get("wrong.example", "")
	require.Equal(t, http.StatusForbidden, status)
	status, _, _ = get("stats.example", "https://wrong.example")
	require.Equal(t, http.StatusForbidden, status)
	deadline := time.Now().Add(3 * time.Second)
	for {
		status, body, header := get("stats.example", "https://stats.example")
		if status == http.StatusOK {
			var public PublicRootedHistoryDetail
			require.NoError(t, json.Unmarshal(body, &public))
			require.Equal(t, d.Bitmap, public.Bitmap)
			require.Equal(t, d.Epoch, public.Epoch)
			require.Equal(t, d.ObservedAt, public.ObservedAt)
			require.True(t, sameReplayDetailBinding(d.Binding, public.Binding))
			require.NotEmpty(t, header.Get(replayDetailRemainingHeader))
			break
		}
		require.True(t, time.Now().Before(deadline), string(body))
		time.Sleep(50 * time.Millisecond)
	}
	for range 4 {
		status, _, _ := get("stats.example", "")
		require.Equal(t, http.StatusOK, status)
	}
	require.Equal(t, int64(1), captures.Load(), "public viewers must not resample the node")
}

func TestRootedHistoryPublicCancellationJoinsRequest(t *testing.T) {
	d := rootedHistoryDetailFixture()
	entered, released := make(chan struct{}), make(chan struct{})
	path := replayDetailReaderServer(t, func(w http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/snapshot":
			_ = json.NewEncoder(w).Encode(rootedHistoryLiveStatus(d))
		case "/details/slots":
			close(entered)
			<-request.Context().Done()
			close(released)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	_, cancel, done := replayDetailPublicServer(t, path, PublicOptions{Resources: true, ReplayDetails: true})
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("rooted history request did not start")
	}
	replayDetailStopPublic(t, cancel, done)
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("rooted history request outlived reader shutdown")
	}
}

func TestRootedHistoryReaderMaximumRetainedStringBound(t *testing.T) {
	d := rootedHistoryDetailFixture()
	d.Binding.RunID = strings.Repeat("\x00", 128)
	d.Binding.Attempt, d.Binding.Rewinds, d.Binding.SourceGeneration = math.MaxUint64, math.MaxUint64, math.MaxUint64
	d.BankSlot, d.NextSlot = math.MaxUint64-1, math.MaxUint64
	d.OldestSlot = d.NextSlot - RootedHistoryCapacity
	// All bits set also exercises the current-bank check at the uint64 limit.
	d.Bitmap = strings.Repeat("/", 174762) + "8="
	body, err := json.Marshal(d)
	require.NoError(t, err)
	require.NoError(t, validateRootedHistoryDetail(d))
	path := replayDetailReaderServer(t, func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set(replayDetailRemainingHeader, "30000")
		_, _ = w.Write(body)
	})
	var gate atomic.Pointer[replayDetailGate]
	g := replayGate(rootedHistoryLiveStatus(d), time.Now())
	g.stamp = statusStamp{nodeEpoch: 1, familyEpoch: 1}
	gate.Store(&g)
	owner, err := newReplayDetailReader(newCollector(path).client, &gate)
	require.NoError(t, err)
	t.Cleanup(owner.client.CloseIdleConnections)
	r := &rootedHistoryReader{client: owner.client, gate: &gate, limit: rate.NewLimiter(4, 8)}
	r.collect(context.Background())
	require.Nil(t, r.failure.Load())
	p := r.latest.Load()
	require.NotNil(t, p)
	require.LessOrEqual(t, len(p.body), MaxRootedHistoryBytes)
	require.LessOrEqual(t, len(p.body)+len(p.detail.Bitmap)+len(p.detail.Binding.RunID)+len(p.detail.Bankhash), 2*MaxRootedHistoryBytes)
	require.Same(t, p, r.lastGood, "both representations share one cache entry")
	require.LessOrEqual(t, len(p.recentSkips), 2048)
	require.Contains(t, p.recentSkips, `"slots":[]`)
}

func rootedHistoryLiveStatus(d RootedHistoryDetail) Snapshot {
	s := testSnapshot(time.Now().UTC())
	s.RunID, s.StartedAt, s.GenesisHash = d.Binding.RunID, d.Binding.NodeStartedAt, d.Binding.GenesisHash
	s.Replay = &Replay{Attempt: d.Binding.Attempt, Rewinds: d.Binding.Rewinds, StartedAt: d.Binding.AttemptStartedAt, Phase: "replaying"}
	return s
}

func rootedHistoryResponse(s *rootedHistorySource, method, target, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	s.serveHTTP(w, httptest.NewRequest(method, target, strings.NewReader(body)))
	return w
}

func TestRootedHistorySourceFencesAndOriginalDates(t *testing.T) {
	d := rootedHistoryDetailFixture()
	var sourceErr error
	deadline := time.Now().Add(RootedHistoryFreshFor)
	s := &rootedHistorySource{sample: func(now time.Time) (RootedHistoryCapture, error) {
		copy := d
		copy.CapturedAt = now.UTC()
		return RootedHistoryCapture{Detail: copy, FreshUntil: deadline}, sourceErr
	}}
	update := func() { s.update(rootedHistoryLiveStatus(d), time.Now()) }
	update()
	require.Empty(t, s.latest.Load().reason)
	first := s.latest.Load()
	require.Equal(t, d.ObservedAt, first.detail.ObservedAt)
	require.Equal(t, http.StatusOK, rootedHistoryResponse(s, "GET", "/details/slots", "").Code)
	for _, bad := range []struct{ method, path, body string }{
		{"POST", "/details/slots", ""}, {"GET", "/details/slots?", ""}, {"GET", "/details/slots?x=1", ""},
		{"GET", "/details/%73lots", ""}, {"GET", "/details/slots", "x"},
	} {
		require.Equal(t, http.StatusBadRequest, rootedHistoryResponse(s, bad.method, bad.path, bad.body).Code)
	}
	sourceErr = errors.New("private source error must not escape")
	update()
	require.Equal(t, "source_unavailable", s.latest.Load().reason)
	require.NotContains(t, rootedHistoryResponse(s, "GET", "/details/slots", "").Body.String(), "private source")
	sourceErr = nil
	d.ObservedAt = d.ObservedAt.Add(time.Second)
	update()
	require.Equal(t, "source_invalid", s.latest.Load().reason, "same bank cannot acquire a new observation date after an error")
	d = first.detail
	d.BankSlot, d.NextSlot = 21, 22
	bitmap, err := base64.StdEncoding.DecodeString(d.Bitmap)
	require.NoError(t, err)
	bitmap[21/8] |= 1 << (21 % 8)
	d.Bitmap = base64.StdEncoding.EncodeToString(bitmap)
	d.ObservedAt = d.ObservedAt.Add(-time.Hour)
	update()
	require.Empty(t, s.latest.Load().reason, "a new bank may have an earlier wall date")
	d = first.detail
	update()
	require.Equal(t, "binding_changed", s.latest.Load().reason, "same-generation rooted bank cannot regress")
	d.Binding.SourceGeneration++
	update()
	require.Equal(t, "binding_changed", s.latest.Load().reason, "generation cannot silently change within the same status attempt")
	d.Binding.Attempt++
	d.Binding.AttemptStartedAt = d.Binding.AttemptStartedAt.Add(time.Second)
	update()
	require.Empty(t, s.latest.Load().reason, "new attempt can start at an earlier root")
	// A fresh gate must not revive an expired source-copy lease.
	p := *s.latest.Load()
	p.freshUntil = time.Now().Add(-time.Millisecond)
	s.latest.Store(&p)
	require.Equal(t, http.StatusServiceUnavailable, rootedHistoryResponse(s, "GET", "/details/slots", "").Code)
}

func TestRootedHistorySourceRejectsBadCaptureClockAndClonesBinding(t *testing.T) {
	d := rootedHistoryDetailFixture()
	d.Epoch = &RootedHistoryEpoch{Number: 0, FirstSlot: 0, Slots: 32}
	genesis := d.Bankhash
	d.Binding.GenesisHash = &genesis
	s := &rootedHistorySource{}
	for _, mode := range []string{"wall-only", "expired", "extended", "wrong-copy-date", "valid"} {
		s.sample = func(now time.Time) (RootedHistoryCapture, error) {
			copy := d
			copy.CapturedAt = now.UTC()
			until := now.Add(RootedHistoryFreshFor)
			switch mode {
			case "wall-only":
				until = until.Round(0)
			case "expired":
				until = now.Add(-time.Second)
			case "extended":
				until = until.Add(time.Second)
			case "wrong-copy-date":
				copy.CapturedAt = copy.CapturedAt.Add(-time.Second)
			}
			return RootedHistoryCapture{Detail: copy, FreshUntil: until}, nil
		}
		s.update(rootedHistoryLiveStatus(d), time.Now())
		if mode == "valid" {
			require.Empty(t, s.latest.Load().reason)
		} else {
			require.Equal(t, "source_time_invalid", s.latest.Load().reason, mode)
		}
	}
	original := *s.lastGood.detail.Binding.GenesisHash
	genesis = "changed"
	require.Equal(t, original, *s.lastGood.detail.Binding.GenesisHash)
	genesis = original
	d.Epoch.Slots = 64
	require.Equal(t, uint64(32), s.lastGood.detail.Epoch.Slots, "publication must detach the optional child")
	require.NoError(t, validateRootedHistoryDetail(d), "mutation must reach the same-bank guard")
	s.update(rootedHistoryLiveStatus(d), time.Now())
	require.Equal(t, "source_invalid", s.latest.Load().reason, "same-bank geometry cannot change")
}

func TestRootedHistoryFeedRealUnixAndDefaultOff(t *testing.T) {
	d := rootedHistoryDetailFixture()
	var calls atomic.Int64
	path := socketPath(t)
	feed, err := ListenFeedWithDetails(context.Background(), path, "", func() Snapshot { return rootedHistoryLiveStatus(d) }, DetailSamplers{
		RootedHistory: func(now time.Time) (RootedHistoryCapture, error) {
			calls.Add(1)
			copy := d
			copy.CapturedAt = now.UTC()
			return RootedHistoryCapture{Detail: copy, FreshUntil: now.Add(RootedHistoryFreshFor)}, nil
		},
	})
	require.NoError(t, err)
	t.Cleanup(feed.Close)
	c := newCollector(path)
	t.Cleanup(c.client.CloseIdleConnections)
	for range 8 {
		resp, err := c.client.Get("http://node/details/slots")
		require.NoError(t, err)
		body, err := io.ReadAll(io.LimitReader(resp.Body, MaxRootedHistoryBytes+1))
		require.NoError(t, resp.Body.Close())
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, "no-store", resp.Header.Get("Cache-Control"))
		require.NotEmpty(t, resp.Header.Get(replayDetailRemainingHeader))
		parsed, err := decodeRootedHistoryDetail(body)
		require.NoError(t, err)
		require.Equal(t, d.Bitmap, parsed.Bitmap)
		require.Equal(t, d.ObservedAt, parsed.ObservedAt)
	}
	require.Equal(t, int64(1), calls.Load(), "viewers must not invoke the source")
	path = socketPath(t)
	off, err := ListenFeed(context.Background(), path, func() Snapshot { return rootedHistoryLiveStatus(d) })
	require.NoError(t, err)
	t.Cleanup(off.Close)
	c2 := newCollector(path)
	t.Cleanup(c2.client.CloseIdleConnections)
	resp, err := c2.client.Get("http://node/details/slots")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.Nil(t, off.rooted)
}
