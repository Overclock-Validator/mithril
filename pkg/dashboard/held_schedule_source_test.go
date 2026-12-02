package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func heldScheduleSourceFixture(t *testing.T) (*heldScheduleSource, *PreparedHeldScheduleData, *HeldScheduleData) {
	t.Helper()
	d := heldScheduleDataFixture(t)
	p, err := PrepareHeldScheduleData(d)
	require.NoError(t, err)
	var gate atomic.Pointer[replayDetailGate]
	g := replayGate(rootedHistoryLiveStatus(rootedHistoryDetailFixture()), time.Now())
	gate.Store(&g)
	s := &heldScheduleSource{gate: &gate, gateMu: &sync.Mutex{}, active: make(chan struct{}, 2)}
	s.sample = func(now time.Time) (HeldScheduleCapture, error) {
		return HeldScheduleCapture{Data: p, CapturedAt: now.UTC(), FreshUntil: now.Add(HeldScheduleFreshFor),
			ReferenceSlot: 3, ReferenceBankhash: d.GeometryBankhash, ReferenceCompletedAt: d.GeometryBankCompletedAt}, nil
	}
	return s, p, &d
}

func heldScheduleResponse(s *heldScheduleSource, method, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	s.serveHTTP(w, httptest.NewRequest(method, path, nil))
	return w
}

func TestHeldScheduleSourceCachedRoutesAndReplacement(t *testing.T) {
	s, p, d := heldScheduleSourceFixture(t)
	s.poll(context.Background())
	first := s.latest.Load()
	require.NotNil(t, first)
	require.Equal(t, uint64(1), first.manifest.CaptureSequence)
	manifest := heldScheduleResponse(s, "GET", "/details/schedule")
	require.Equal(t, http.StatusOK, manifest.Code)
	require.Equal(t, first.body, manifest.Body.String())
	data := heldScheduleResponse(s, "GET", "/details/schedule/data/"+p.digest)
	require.Equal(t, http.StatusOK, data.Code)
	require.Equal(t, p.body, data.Body.String())
	require.Equal(t, `"`+p.digest+`"`, data.Header().Get("ETag"))
	require.NotEmpty(t, data.Header().Get(replayDetailRemainingHeader))
	for _, path := range []string{"/details/schedule?", "/details/%73chedule", "/details/schedule/data/", "/details/schedule/data/" + strings.Repeat("A", 64), "/details/schedule/data/" + p.digest + "?x=1"} {
		require.Equal(t, http.StatusBadRequest, heldScheduleResponse(s, "GET", path).Code, path)
	}
	require.Equal(t, http.StatusBadRequest, heldScheduleResponse(s, "POST", "/details/schedule").Code)
	require.Same(t, first, s.latest.Load(), "HTTP must not resample or replace a capture")
	// Same-generation altered data must not bypass the high-water fence.
	d.Current.Leaders[0] = (solana.PublicKey{9}).String()
	changed, err := PrepareHeldScheduleData(*d)
	require.NoError(t, err)
	var sourceErr error
	s.sample = func(now time.Time) (HeldScheduleCapture, error) {
		return HeldScheduleCapture{Data: changed, CapturedAt: now.UTC(), FreshUntil: now.Add(HeldScheduleFreshFor),
			ReferenceSlot: 3, ReferenceBankhash: d.GeometryBankhash, ReferenceCompletedAt: d.GeometryBankCompletedAt}, sourceErr
	}
	s.poll(context.Background())
	require.Equal(t, "source_invalid", s.failure.Load().reason)
	require.Equal(t, http.StatusServiceUnavailable, heldScheduleResponse(s, "GET", "/details/schedule/data/"+p.digest).Code)
	d.Binding.SourceGeneration++
	changed, err = PrepareHeldScheduleData(*d)
	require.NoError(t, err)
	s.poll(context.Background())
	require.Nil(t, s.failure.Load())
	require.Equal(t, uint64(2), s.latest.Load().manifest.CaptureSequence)
	require.NotEqual(t, first.manifest.Digest, s.latest.Load().manifest.Digest)
	require.Equal(t, http.StatusServiceUnavailable, heldScheduleResponse(s, "GET", "/details/schedule/data/"+p.digest).Code, "retired digest must not stay available")
	require.Equal(t, changed.body, heldScheduleResponse(s, "GET", "/details/schedule/data/"+changed.digest).Body.String())
	second := changed
	sourceErr = errors.New("source_unavailable")
	s.poll(context.Background())
	require.Equal(t, "source_unavailable", s.failure.Load().reason)
	sourceErr = nil
	changed = p
	s.poll(context.Background())
	require.Equal(t, "binding_changed", s.failure.Load().reason, "an earlier generation cannot return after an error")
	changed = second
	s.poll(context.Background())
	require.Nil(t, s.failure.Load())
	require.Equal(t, uint64(3), s.latest.Load().manifest.CaptureSequence)
	s.active <- struct{}{}
	s.active <- struct{}{}
	busy := heldScheduleResponse(s, "GET", "/details/schedule/data/"+changed.digest)
	require.Equal(t, http.StatusTooManyRequests, busy.Code)
	require.Empty(t, busy.Header().Get(replayDetailRemainingHeader))
	<-s.active
	<-s.active
	expired := *s.latest.Load()
	expired.freshUntil = time.Now().Add(-time.Millisecond)
	s.latest.Store(&expired)
	stale := heldScheduleResponse(s, "GET", "/details/schedule/data/"+changed.digest)
	require.Equal(t, http.StatusServiceUnavailable, stale.Code)
	require.Empty(t, stale.Header().Get(replayDetailRemainingHeader))
	s.sequence = math.MaxUint64
	s.poll(context.Background())
	require.Equal(t, "source_unavailable", s.failure.Load().reason)
	require.Equal(t, uint64(math.MaxUint64), s.sequence)
}

func TestHeldScheduleFeedCloseJoinsInFlightScheduleCapture(t *testing.T) {
	d := heldScheduleDataFixture(t)
	p, err := PrepareHeldScheduleData(d)
	require.NoError(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	feed, err := ListenFeedWithDetails(context.Background(), socketPath(t), "", func() Snapshot {
		return rootedHistoryLiveStatus(rootedHistoryDetailFixture())
	}, DetailSamplers{
		Replay: func(now time.Time) (ReplayDetailCore, error) {
			c := replayDetailTestCore(0)
			c.Binding = d.Binding
			c.CapturedAt, c.UpdatedAt = now.UTC(), now.UTC()
			return c, nil
		},
		HeldSchedules: func(now time.Time) (HeldScheduleCapture, error) {
			once.Do(func() { close(entered) })
			<-release
			return HeldScheduleCapture{Data: p, CapturedAt: now.UTC(), FreshUntil: now.Add(HeldScheduleFreshFor),
				ReferenceSlot: 3, ReferenceBankhash: d.GeometryBankhash, ReferenceCompletedAt: d.GeometryBankCompletedAt}, nil
		},
	})
	require.NoError(t, err)
	select {
	case <-entered:
	case <-time.After(time.Second):
		close(release)
		feed.Close()
		t.Fatal("shared worker did not capture schedules")
	}
	closed := make(chan struct{})
	go func() { feed.Close(); close(closed) }()
	<-feed.served
	select {
	case <-closed:
		close(release)
		t.Fatal("Feed.Close returned before the schedule callback joined")
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("Feed.Close did not join the released callback")
	}
	require.Nil(t, feed.details.held.latest.Load(), "cancelled capture must not publish")
}

func TestHeldScheduleSourceCancellationAndContextFence(t *testing.T) {
	s, _, _ := heldScheduleSourceFixture(t)
	original := s.sample
	s.sample = func(now time.Time) (HeldScheduleCapture, error) {
		g := *s.gate.Load()
		g.Attempt++
		s.gate.Store(&g)
		return original(now)
	}
	s.poll(context.Background())
	require.Nil(t, s.latest.Load())
	require.Equal(t, "binding_changed", s.failure.Load().reason)
	s, _, _ = heldScheduleSourceFixture(t)
	original = s.sample
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	s.sample = func(now time.Time) (HeldScheduleCapture, error) { close(entered); <-release; return original(now) }
	ctx, cancel := context.WithCancel(context.Background())
	go func() { defer close(done); s.poll(ctx) }()
	<-entered
	cancel()
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancelled callback did not join")
	}
	require.Nil(t, s.latest.Load())
	require.Zero(t, s.sequence)
}

func TestHeldScheduleSourceRealUnixFeedAndOptIn(t *testing.T) {
	d := heldScheduleDataFixture(t)
	p, err := PrepareHeldScheduleData(d)
	require.NoError(t, err)
	var samples atomic.Int64
	samplers := DetailSamplers{HeldSchedules: func(now time.Time) (HeldScheduleCapture, error) {
		samples.Add(1)
		return HeldScheduleCapture{Data: p, CapturedAt: now.UTC(), FreshUntil: now.Add(HeldScheduleFreshFor),
			ReferenceSlot: 3, ReferenceBankhash: d.GeometryBankhash, ReferenceCompletedAt: d.GeometryBankCompletedAt}, nil
	}}
	path := socketPath(t)
	_, err = ListenFeedWithDetails(context.Background(), path, "", func() Snapshot { return rootedHistoryLiveStatus(rootedHistoryDetailFixture()) }, samplers)
	require.Error(t, err, "a schedule opt-in must not silently create another worker")
	samplers.Replay = func(now time.Time) (ReplayDetailCore, error) {
		c := replayDetailTestCore(0)
		c.Binding = d.Binding
		c.CapturedAt, c.UpdatedAt = now.UTC(), now.UTC()
		return c, nil
	}
	feed, err := ListenFeedWithDetails(context.Background(), path, "", func() Snapshot { return rootedHistoryLiveStatus(rootedHistoryDetailFixture()) }, samplers)
	require.NoError(t, err)
	t.Cleanup(feed.Close)
	collector := newCollector(path)
	t.Cleanup(collector.client.CloseIdleConnections)
	deadline := time.Now().Add(3 * time.Second)
	for {
		response, err := collector.client.Get("http://node/details/schedule")
		require.NoError(t, err)
		body, err := io.ReadAll(io.LimitReader(response.Body, MaxSnapshotBytes+1))
		require.NoError(t, response.Body.Close())
		require.NoError(t, err)
		if response.StatusCode == http.StatusOK {
			var manifest HeldScheduleManifest
			require.NoError(t, json.Unmarshal(body, &manifest))
			require.Equal(t, p.digest, manifest.Digest)
			break
		}
		require.True(t, time.Now().Before(deadline), string(body))
		time.Sleep(10 * time.Millisecond)
	}
	before := samples.Load()
	response, err := collector.client.Get("http://node/details/schedule/data/" + p.digest)
	require.NoError(t, err)
	body, err := io.ReadAll(io.LimitReader(response.Body, MaxHeldScheduleDataBytes+1))
	require.NoError(t, response.Body.Close())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode)
	require.Equal(t, p.body, string(body))
	require.Equal(t, before, samples.Load(), "dataset viewers must not call the sampler")
	feed.Close()
	select {
	case <-feed.details.done:
	default:
		t.Fatal("existing joined worker still running")
	}
}

func heldScheduleFixture(at time.Time) *HeldScheduleWindow {
	key := "CktRuQ2mttgRGkXJtyksdKHjUdc2C4TgDzyB98oEzy8"
	w := &HeldScheduleWindow{Scope: "held_schedule_at_capture", ReferenceSlot: 100, ReferenceBankhash: key,
		ReferenceCompletedAt: at, Epoch: 3, SlotIndex: 0, SlotsInEpoch: 32, Slots: make([]HeldScheduleSlot, 32)}
	for i := range w.Slots {
		w.Slots[i].Slot = 100 + uint64(i)
		if i%2 == 0 {
			value := key
			w.Slots[i].Leader = &value
		}
	}
	return w
}

func TestHeldScheduleWireAndBinding(t *testing.T) {
	c := replayDetailTestCore(1)
	c.ScheduleWindow = heldScheduleFixture(c.CapturedAt)
	p := replayDetailTestPrepared(t, c)
	m, err := decodeReplayDetailManifest([]byte(p.manifests[0]))
	if err != nil || !reflect.DeepEqual(m.ScheduleWindow, c.ScheduleWindow) {
		t.Fatalf("manifest schedule: %v", err)
	}
	page, err := decodeReplayDetailPage([]byte(p.pages[0]), m, 0)
	if err != nil {
		t.Fatal(err)
	}
	rebuilt, err := replayDetailCoreFromRecords(m, page.Records)
	if err != nil || !reflect.DeepEqual(rebuilt, c) {
		t.Fatalf("schedule generation binding: %v", err)
	}
	*m.ScheduleWindow.Slots[0].Leader = "mutated"
	if *rebuilt.ScheduleWindow.Slots[0].Leader == "mutated" {
		t.Fatal("reconstructed core retained manifest pointers")
	}
	m, _ = decodeReplayDetailManifest([]byte(p.manifests[0]))
	m.ScheduleWindow = nil
	if _, err := replayDetailCoreFromRecords(m, page.Records); err == nil {
		t.Fatal("removing the schedule bypassed its generation digest")
	}
	body, _ := json.Marshal(c)
	if _, err := ReplayDetailGeneration(c); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"schedule_window":`)) {
		t.Fatal("schedule omitted from canonical core")
	}
	for _, change := range []func(*HeldScheduleWindow){
		func(w *HeldScheduleWindow) { w.Scope = "produced_leaders" },
		func(w *HeldScheduleWindow) { w.Slots = w.Slots[:31] },
		func(w *HeldScheduleWindow) { w.SlotIndex = w.SlotsInEpoch },
		func(w *HeldScheduleWindow) { w.Slots[1].Slot++ },
		func(w *HeldScheduleWindow) { value := "11111111111111111111111111111111"; w.Slots[0].Leader = &value },
	} {
		w := heldScheduleFixture(c.CapturedAt)
		change(w)
		if validHeldSchedule(w) {
			t.Fatal("invalid held schedule accepted")
		}
	}
}

func TestHeldScheduleBounds(t *testing.T) {
	for _, test := range []struct {
		slot, index, length uint64
		want                int
	}{
		{0, 0, 32, 32}, {31, 31, 32, 1}, {100, 3, 8, 5}, {math.MaxUint64, 0, 32, 1},
		{math.MaxUint64 - 1, 0, math.MaxUint64, 2}, {0, 1, 32, 0}, {1, 0, 0, 0}, {100, 8, 8, 0},
	} {
		if got := HeldScheduleCount(test.slot, test.index, test.length); got != test.want {
			t.Fatalf("window %+v: %d", test, got)
		}
	}
	c := replayDetailTestCore(256)
	at := sizingTime(time.Now())
	c.ScheduleWindow = heldScheduleFixture(at)
	c.ScheduleWindow.ReferenceSlot, c.ScheduleWindow.SlotIndex, c.ScheduleWindow.SlotsInEpoch, c.ScheduleWindow.Epoch = math.MaxUint64-31, math.MaxUint64-31, math.MaxUint64, math.MaxUint64
	for i := range c.ScheduleWindow.Slots {
		c.ScheduleWindow.Slots[i].Slot = math.MaxUint64 - 31 + uint64(i)
	}
	// This geometry has 31 remaining epoch slots, not 32.
	c.ScheduleWindow.Slots = c.ScheduleWindow.Slots[:31]
	p := replayDetailTestPrepared(t, c)
	if len(p.manifests[0]) > MaxSnapshotBytes {
		t.Fatal("held schedule raised manifest cap")
	}
	m, err := decodeReplayDetailManifest([]byte(p.manifests[0]))
	if err != nil || m.ScheduleWindow == nil {
		t.Fatalf("maximum schedule manifest: %v", err)
	}
	t.Logf("held-schedule manifest: %d/%d bytes", len(p.manifests[0]), MaxSnapshotBytes)
}

func TestHeldOwnAssignmentsWireAndOwnership(t *testing.T) {
	c := replayDetailTestCore(0)
	c.ScheduleWindow = heldScheduleFixture(c.CapturedAt)
	w := c.ScheduleWindow
	w.OwnAssignments = &HeldOwnAssignments{Identity: w.ReferenceBankhash, Total: 16, Remaining: 15, Upcoming: make([]HeldOwnSlot, 15)}
	for i := range w.OwnAssignments.Upcoming {
		w.OwnAssignments.Upcoming[i].Slot = 102 + 2*uint64(i)
	}
	p := replayDetailTestPrepared(t, c)
	m, err := decodeReplayDetailManifest([]byte(p.manifests[0]))
	if err != nil {
		t.Fatal(err)
	}
	rebuilt, err := replayDetailCoreFromRecords(m, []ReplayDetailRecord{})
	if err != nil || !reflect.DeepEqual(rebuilt, c) {
		t.Fatalf("own assignment roundtrip: %v", err)
	}
	m.ScheduleWindow.OwnAssignments.Upcoming[0].Slot++
	if rebuilt.ScheduleWindow.OwnAssignments.Upcoming[0].Slot != 102 {
		t.Fatal("reconstructed own preview aliases manifest")
	}
	for _, change := range []func(*HeldOwnAssignments){
		func(o *HeldOwnAssignments) { o.Total = 33 },
		func(o *HeldOwnAssignments) { o.Total = 17 },
		func(o *HeldOwnAssignments) { o.Remaining = 17 },
		func(o *HeldOwnAssignments) { o.Upcoming = nil },
		func(o *HeldOwnAssignments) { o.Upcoming = o.Upcoming[:14] },
		func(o *HeldOwnAssignments) { o.Upcoming[0].Slot = 100 },
		func(o *HeldOwnAssignments) { o.Upcoming[1].Slot = o.Upcoming[0].Slot },
		func(o *HeldOwnAssignments) { o.Upcoming[14].Slot = 132 },
		func(o *HeldOwnAssignments) { o.Identity = "11111111111111111111111111111111" },
	} {
		bad := cloneHeldSchedule(w)
		change(bad.OwnAssignments)
		if validHeldSchedule(bad) {
			t.Fatal("invalid own assignment accepted")
		}
	}
	m, err = decodeReplayDetailManifest([]byte(p.manifests[0]))
	if err != nil {
		t.Fatal(err)
	}
	m.ScheduleWindow.OwnAssignments = nil
	if _, err := replayDetailCoreFromRecords(m, []ReplayDetailRecord{}); err == nil {
		t.Fatal("removing own assignments bypassed family digest")
	}
	zero := cloneHeldSchedule(w)
	zero.OwnAssignments.Identity = "JEKNVnkbo3jma5nREBBJCDoXFVeKkD56V3xKrvRmWxFG"
	zero.OwnAssignments.Total, zero.OwnAssignments.Remaining = 0, 0
	zero.OwnAssignments.Upcoming = []HeldOwnSlot{}
	if !validHeldSchedule(zero) || cloneHeldSchedule(zero).OwnAssignments.Upcoming == nil {
		t.Fatal("known-empty preview became unknown")
	}
	zero.OwnAssignments.Total = 1
	if validHeldSchedule(zero) {
		t.Fatal("an assignment at another identity's reference slot was accepted")
	}
	complete := heldScheduleFixture(c.CapturedAt)
	complete.OwnAssignments = &HeldOwnAssignments{Identity: complete.ReferenceBankhash, Total: 18, Remaining: 17, Upcoming: make([]HeldOwnSlot, 16)}
	other := "JEKNVnkbo3jma5nREBBJCDoXFVeKkD56V3xKrvRmWxFG"
	for i := range complete.Slots {
		key := complete.ReferenceBankhash
		if i > 16 {
			key = other
		}
		complete.Slots[i].Leader = &key
	}
	for i := range complete.OwnAssignments.Upcoming {
		complete.OwnAssignments.Upcoming[i].Slot = 101 + uint64(i)
	}
	if validHeldSchedule(complete) {
		t.Fatal("truncated preview hid an extra assignment in a fully covered epoch")
	}
	now := time.Now()
	r := replayDetailReaderFixture(t, c, now, "/unused")
	accepted := replayDetailReaderAccept(t, r, c, now, 30*time.Second)
	if r.cursor.core.ScheduleWindow.OwnAssignments.Upcoming[0].Slot != 102 {
		t.Fatal("reader fixture did not start at the expected own assignment")
	}
	c.ScheduleWindow.OwnAssignments.Upcoming[0].Slot++
	*c.ScheduleWindow.Slots[0].Leader = "changed"
	if r.cursor.core.ScheduleWindow.OwnAssignments.Upcoming[0].Slot != 102 || *r.cursor.core.ScheduleWindow.Slots[0].Leader != w.ReferenceBankhash {
		t.Fatal("source schedule aliases the prepared reader cursor")
	}
	accepted.cursor.core.ScheduleWindow.OwnAssignments.Upcoming[0].Slot++
	*accepted.cursor.core.ScheduleWindow.Slots[0].Leader = "changed"
	if r.cursor.core.ScheduleWindow.OwnAssignments.Upcoming[0].Slot != 102 || *r.cursor.core.ScheduleWindow.Slots[0].Leader != w.ReferenceBankhash {
		t.Fatal("candidate schedule aliases the installed reader cursor")
	}
}
