package dashboard

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/time/rate"
)

func selectedWindowFixture(count int) SelectedWindow {
	core := replayDetailTestCore(0)
	w := SelectedWindow{SchemaVersion: 1, Family: "selected_slots", Scope: "recent_selected_and_folded",
		Binding: core.Binding, CapturedAt: core.CapturedAt, ObservedAt: core.UpdatedAt,
		WindowEntries: uint64(count), Records: make([]ReplaySelectedRecord, count)}
	for i := range w.Records {
		v := maximumReplayLatestSelected(w.ObservedAt)
		v.Slot = math.MaxUint64 - uint64(count-1-i)
		units := uint64(math.MaxUint64)
		v.Facts.Transactions.ComputeUnits = &units
		w.Records[i] = ReplaySelectedRecord{Slot: v.Slot, Bankhash: v.Bankhash, BlockID: v.BlockID, Facts: v.Facts}
	}
	return w
}

func selectedWindowBodies(p *preparedSelectedWindow) [][]byte {
	pages := make([][]byte, len(p.pages))
	for i := range p.pages {
		pages[i] = []byte(p.pages[i])
	}
	return pages
}

func TestSelectedWindowCanonicalRoundTripAndBounds(t *testing.T) {
	for _, count := range []int{0, 1, 8, 9, 256} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			w := selectedWindowFixture(count)
			if count == 256 {
				w.WindowEntries = 512
			}
			p, err := prepareSelectedWindow(w)
			if err != nil {
				t.Fatal(err)
			}
			if p.bytes > selectedWindowMaxBytes || len(p.pages) != (count+7)/8 {
				t.Fatalf("unexpected encoded bounds: %d bytes, %d pages", p.bytes, len(p.pages))
			}
			got, err := decodeSelectedWindow([]byte(p.manifest), selectedWindowBodies(p))
			if err != nil || !reflect.DeepEqual(got, w) {
				t.Fatalf("round trip: %v", err)
			}
			if count > 0 {
				*w.Records[0].Facts.Transactions.ComputeUnits = 0
				if *got.Records[0].Facts.Transactions.ComputeUnits != math.MaxUint64 {
					t.Fatal("encoded generation aliases source")
				}
			}
			t.Logf("selected window: %d rows, %d pages, %d encoded bytes", count, len(p.pages), p.bytes)
		})
	}
}

func TestSelectedWindowFeeBurnMaximumBounds(t *testing.T) {
	w := selectedWindowFixture(256)
	w.WindowEntries = 512
	for i := range w.Records {
		w.Records[i].Facts.Fees.BurnedLamports = new(uint64(math.MaxUint64))
	}
	p, err := prepareSelectedWindow(w)
	if err != nil || p.bytes > selectedWindowMaxBytes {
		t.Fatalf("maximum selected fee window: %v", err)
	}
	got, err := decodeSelectedWindow([]byte(p.manifest), selectedWindowBodies(p))
	if err != nil || !reflect.DeepEqual(got, w) {
		t.Fatalf("maximum selected fee window round trip: %v", err)
	}
	*w.Records[0].Facts.Fees.BurnedLamports = 0
	if *got.Records[0].Facts.Fees.BurnedLamports != math.MaxUint64 {
		t.Fatal("decoded burn aliases producer")
	}
}

func TestSelectedWindowRejectsGapsMutationAndMixedPages(t *testing.T) {
	w := selectedWindowFixture(9)
	w.Records[3] = ReplaySelectedRecord{Slot: w.Records[3].Slot, Gap: true}
	if _, err := prepareSelectedWindow(w); err == nil {
		t.Fatal("gap without incomplete coverage accepted")
	}
	w.CoverageIncomplete = true
	p, err := prepareSelectedWindow(w)
	if err != nil {
		t.Fatal(err)
	}
	manifest, pages := []byte(p.manifest), selectedWindowBodies(p)
	if _, err := decodeSelectedWindow(manifest, pages); err != nil {
		t.Fatal(err)
	}
	checks := []struct {
		name string
		m    []byte
		p    [][]byte
	}{
		{"missing page", manifest, pages[:1]},
		{"reordered pages", manifest, [][]byte{pages[1], pages[0]}},
		{"page changed", manifest, [][]byte{bytes.Replace(pages[0], []byte(`"saturated":true`), []byte(`"saturated":false`), 1), pages[1]}},
		{"manifest unknown field", bytes.Replace(manifest, []byte(`"family":`), []byte(`"extra":0,"family":`), 1), pages},
		{"manifest duplicate", bytes.Replace(manifest, []byte(`"family":`), []byte(`"family":"selected_slots","family":`), 1), pages},
		{"optional null", manifest, [][]byte{bytes.Replace(pages[0], []byte(`"compute_units":"18446744073709551615"`), []byte(`"compute_units":null`), 1), pages[1]}},
	}
	for _, tc := range checks {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := decodeSelectedWindow(tc.m, tc.p); err == nil {
				t.Fatal("invalid generation accepted")
			}
		})
	}
	var m selectedWindowManifest
	if err := json.Unmarshal(manifest, &m); err != nil {
		t.Fatal(err)
	}
	m.Digest = strings.ToUpper(m.Digest)
	bad, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeSelectedWindow(bad, pages); err == nil {
		t.Fatal("noncanonical digest accepted")
	}
}

func TestSelectedWindowRejectsInvalidSource(t *testing.T) {
	for name, change := range map[string]func(*SelectedWindow){
		"count":    func(w *SelectedWindow) { w.WindowEntries++ },
		"limit":    func(w *SelectedWindow) { w.WindowEntries = 513 },
		"nil rows": func(w *SelectedWindow) { w.Records = nil },
		"duplicate": func(w *SelectedWindow) {
			w.Records[1].Slot = w.Records[0].Slot
		},
		"binding": func(w *SelectedWindow) { w.Binding.Attempt = 0 },
		"date":    func(w *SelectedWindow) { w.ObservedAt = w.ObservedAt.AddDate(-3000, 0, 0) },
	} {
		t.Run(name, func(t *testing.T) {
			w := selectedWindowFixture(2)
			change(&w)
			if _, err := prepareSelectedWindow(w); err == nil {
				t.Fatal("invalid source accepted")
			}
		})
	}
}

func TestSelectedWindowMaximumWireShape(t *testing.T) {
	w := selectedWindowFixture(256)
	w.WindowEntries = 512
	w.Binding.RunID = strings.Repeat("<", 128)
	w.Binding.SourceGeneration, w.Binding.Attempt, w.Binding.Rewinds = math.MaxUint64, math.MaxUint64, math.MaxUint64
	genesis := "JEKNVnkbo3jma5nREBBJCDoXFVeKkD56V3xKrvRmWxFG"
	w.Binding.GenesisHash = &genesis
	w.CapturedAt, w.ObservedAt = sizingTime(w.CapturedAt), sizingTime(w.ObservedAt)
	p, err := prepareSelectedWindow(w)
	if err != nil {
		t.Fatal(err)
	}
	maximum := 0
	for _, page := range p.pages {
		maximum = max(maximum, len(page))
	}
	if len(p.pages) != 32 || maximum > MaxSnapshotBytes || p.bytes > selectedWindowMaxBytes {
		t.Fatalf("maximum selected shape exceeds bounds: pages=%d page=%d total=%d", len(p.pages), maximum, p.bytes)
	}
	if _, err := decodeSelectedWindow([]byte(p.manifest), selectedWindowBodies(p)); err != nil {
		t.Fatal("maximum selected shape did not decode", err)
	}
	t.Logf("maximum selected shape: %d pages, %d byte page, %d total bytes", len(p.pages), maximum, p.bytes)
}

func TestSelectedWindowBundleAdmission(t *testing.T) {
	now := time.Now()
	core := replayDetailLiveCore(0)
	window := selectedWindowFixture(256)
	window.Binding, window.CapturedAt, window.ObservedAt = core.Binding, now.UTC(), now.UTC()
	prepared, err := prepareSelectedWindow(window)
	if err != nil {
		t.Fatal(err)
	}
	body, err := selectedWindowBundle(prepared)
	if err != nil {
		t.Fatal(err)
	}
	publication := &replayDetailPrepared{binding: window.Binding, generation: prepared.digest,
		capturedAt: now, pages: prepared.pages, bytes: prepared.bytes + len(body), selectedBundle: body}
	for i := range publication.manifests {
		publication.manifests[i] = prepared.manifest
	}
	var gate atomic.Pointer[replayDetailGate]
	g := replayGate(replayDetailLiveStatus(core), now)
	g.revision, g.stamp = 1, statusStamp{nodeEpoch: 1, familyEpoch: 1}
	gate.Store(&g)
	r := &selectedWindowReader{gate: &gate, revision: 1, limit: rate.NewLimiter(16, 32), active: make(chan struct{}, 4)}
	if err := r.cache.publish(publication, g, now); err != nil {
		t.Fatal(err)
	}
	read := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r.serveHTTP(w, httptest.NewRequest(http.MethodGet, path, nil), allowReplayStatusForTest)
		return w
	}
	response := read("/api/v1/details/selected-window")
	var got struct {
		Manifest selectedWindowManifest `json:"manifest"`
		Pages    []selectedWindowPage   `json:"pages"`
	}
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &got) != nil ||
		got.Manifest.Digest != prepared.digest || len(got.Pages) != 6 || got.Pages[0].Page != 26 || got.Pages[5].Page != 31 ||
		response.Header().Get(replayDetailRemainingHeader) == "" || response.Header().Get(statusRemainingHeader) == "" {
		t.Fatalf("bundle missing recent pages or leases: %d", response.Code)
	}
	if read("/api/v1/details/selected-window?extra=1").Code != http.StatusBadRequest {
		t.Fatal("bundle accepted an unexpected query")
	}
	if read("/api/v1/details/selected-window?generation="+prepared.digest+"&page=0").Code != http.StatusBadRequest {
		t.Fatal("bundle accepted a page request")
	}
	// A complete bundle needs no later page requests, but keeps the original expiry.
	window.CapturedAt, window.ObservedAt = now.Add(-20*time.Second).UTC(), now.Add(-20*time.Second).UTC()
	older, err := prepareSelectedWindow(window)
	if err != nil {
		t.Fatal(err)
	}
	olderBundle, err := selectedWindowBundle(older)
	if err != nil {
		t.Fatal(err)
	}
	p := &replayDetailPrepared{binding: window.Binding, generation: older.digest, capturedAt: window.CapturedAt,
		pages: older.pages, bytes: older.bytes + len(olderBundle), selectedBundle: olderBundle}
	for i := range p.manifests {
		p.manifests[i] = older.manifest
	}
	r.cache = replayDetailCache{}
	oldGate := g
	oldGate.ObservedAt = window.CapturedAt
	if err := r.cache.publish(p, oldGate, window.CapturedAt); err != nil {
		t.Fatal(err)
	}
	g.ObservedAt = time.Now()
	gate.Store(&g)
	response = read("/api/v1/details/selected-window")
	remaining, _ := strconv.ParseInt(response.Header().Get(replayDetailRemainingHeader), 10, 64)
	if response.Code != http.StatusOK || remaining <= 0 || remaining > 10000 {
		t.Fatalf("complete bundle lost its original usable lease: status=%d remaining=%d", response.Code, remaining)
	}
	if read("/api/v1/details/selected").Code != http.StatusServiceUnavailable {
		t.Fatal("paginated manifest lost its minimum retrieval budget")
	}
	futureGate := g
	futureGate.ObservedAt = now.Add(11 * time.Second)
	if r.cache.lookupWithBudget("", false, futureGate, futureGate.ObservedAt, time.Millisecond).status == http.StatusOK {
		t.Fatal("bundle outlived its original source or retention deadline")
	}
	other := g
	other.revision, other.stamp = 2, statusStamp{nodeEpoch: 2, familyEpoch: 2}
	gate.Store(&other)
	if read("/api/v1/details/selected-window").Code == http.StatusOK {
		t.Fatal("old node generation remained visible")
	}
}

func TestSelectedWindowBundleRanges(t *testing.T) {
	for _, count := range []int{0, 1, 48, 49, 256} {
		window := selectedWindowFixture(count)
		prepared, err := prepareSelectedWindow(window)
		if err != nil {
			t.Fatal(err)
		}
		body, err := selectedWindowBundle(prepared)
		if err != nil || len(body) > selectedWindowBundleMaxBytes {
			t.Fatalf("count %d: bundle size=%d err=%v", count, len(body), err)
		}
		var got struct {
			Manifest selectedWindowManifest `json:"manifest"`
			Pages    []selectedWindowPage   `json:"pages"`
		}
		if err := json.Unmarshal([]byte(body), &got); err != nil {
			t.Fatal(err)
		}
		wantPages := min(len(prepared.pages), 6)
		if got.Manifest.Count != count || got.Manifest.PageCount != len(prepared.pages) ||
			got.Manifest.Digest != prepared.digest || len(got.Pages) != wantPages {
			t.Fatalf("count %d: incorrect manifest or page count", count)
		}
		for i, page := range got.Pages {
			number := len(prepared.pages) - wantPages + i
			if page.Page != number || page.Offset != number*selectedWindowPageSize ||
				page.Digest != got.Manifest.Digest || !sameReplayDetailBinding(page.Binding, got.Manifest.Binding) {
				t.Fatalf("count %d: invalid page %d", count, number)
			}
		}
	}
}
