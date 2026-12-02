package dashboard

import (
	"context"
	"encoding/json"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

func receptionPublicFixture(t *testing.T, inputs []ReceptionHistoryChunkInput, metadata bool) (*receptionHistoryReader, *collector, ReceptionMetadata) {
	t.Helper()
	m := receptionCollectorMetadata()
	m.Sources = []ReceptionSource{{Generation: 1, StartedAt: m.PublishedAt, Kind: "live"}}
	root := receptionTestRoot(t, m)
	if len(inputs) != 0 {
		first, last := inputs[0].Descriptor.FirstSequence, inputs[len(inputs)-1].Descriptor.LastSequence
		root.SourceBounds = ReceptionSequenceBounds{First: &first, Last: &last}
		root.ConsumedThrough = last
	}
	r, c := receptionCollectorForTest(t, root)
	receptionAcceptTest(t, r, root, time.Second)
	for first := 0; first < len(inputs); first += 8 {
		if err := r.cache.ImportChunks(root.RecordingID, inputs[first:min(first+8, len(inputs))]); err != nil {
			t.Fatal(err)
		}
	}
	r.cursor = root.ConsumedThrough
	if metadata {
		receptionInstallTest(t, r, m)
	}
	return r, c, m
}

func receptionPublicGet(handler http.HandlerFunc, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	handler(w, httptest.NewRequest(http.MethodGet, path, nil))
	return w
}

func receptionPublicParsed(t *testing.T, path string) receptionHistoryRequest {
	t.Helper()
	q, status := parseReceptionPublicRequest(httptest.NewRequest(http.MethodGet, path, nil))
	if status != 0 {
		t.Fatal("invalid test URL", path, status)
	}
	return q
}

func TestReceptionPublicGrammar(t *testing.T) {
	id, digest := strings.Repeat("a", 64), strings.Repeat("b", 64)
	valid := []string{receptionHistoryPublicPath, receptionHistoryPublicPath + "/index/" + id + "?after=0",
		receptionHistoryPublicPath + "/chunk/" + id + "/" + digest,
		receptionHistoryPublicPath + "/metadata/" + id + "/" + digest + "/tvu_ranges/15",
		receptionHistoryPublicPath + "/index/" + id + "?after=18446744073709551615"}
	for _, path := range valid {
		request := httptest.NewRequest(http.MethodGet, path, nil)
		before := *request.URL
		if _, status := parseReceptionPublicRequest(request); status != 0 || *request.URL != before {
			t.Fatal("valid grammar refused or request mutated", path, status)
		}
	}
	for name, path := range map[string]string{
		"prefix": "/api/v1/details/reception-extra", "slash": receptionHistoryPublicPath + "/", "root_query": receptionHistoryPublicPath + "?after=0",
		"encoded_path": strings.Replace(valid[4], "/index/", "/%69ndex/", 1), "extra_path": valid[4] + "/extra",
		"upper_id": strings.Replace(valid[4], id, strings.ToUpper(id), 1), "leading_zero": strings.Replace(valid[4], "18446744073709551615", "01", 1),
		"overflow": strings.Replace(valid[4], "18446744073709551615", "18446744073709551616", 1), "encoded_after": strings.Replace(valid[4], "18446744073709551615", "%31", 1),
		"negative": strings.Replace(valid[4], "18446744073709551615", "-1", 1), "unknown": valid[1] + "&x=1", "duplicate": valid[1] + "&after=0",
		"too_long":      valid[1] + strings.Repeat("x", 513),
		"metadata_page": strings.Replace(valid[3], "/15", "/16", 1), "unknown_kind": strings.Replace(valid[3], "tvu_ranges", "all", 1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, status := parseReceptionPublicRequest(httptest.NewRequest(http.MethodGet, path, nil)); status != http.StatusBadRequest {
				t.Fatal("malformed grammar accepted", status)
			}
		})
	}
	for _, change := range []func(*http.Request){
		func(r *http.Request) { r.Method = http.MethodHead }, func(r *http.Request) { r.ContentLength = 1 },
		func(r *http.Request) { r.ContentLength = -1 }, func(r *http.Request) { r.TransferEncoding = []string{"chunked"} },
		func(r *http.Request) { r.URL.ForceQuery = true },
	} {
		r := httptest.NewRequest(http.MethodGet, valid[4], nil)
		change(r)
		if _, status := parseReceptionPublicRequest(r); status != http.StatusBadRequest {
			t.Fatal("unsupported request accepted")
		}
	}
	for _, path := range []string{
		"/block/" + id + "/1/11111111111111111111111111111112",
		"/cursor/" + id + "?after=0",
		"/query/" + id + "?after=0&end_time=2026-11-30T00%3A01%3A00Z&start_time=2026-11-30T00%3A00%3A00Z",
	} {
		w := receptionPublicGet((&receptionHistoryReader{}).publicHandler(), receptionHistoryPublicPath+path)
		if w.Code != http.StatusNotFound || w.Header().Get(replayDetailRemainingHeader) != "" || w.Header().Get(statusRemainingHeader) != "" {
			t.Fatalf("retired route %s returned status %d or a lease", path, w.Code)
		}
	}
}

func TestReceptionPublicHistoricalAvailability(t *testing.T) {
	input := receptionReaderInput(receptionChunkFixture(t, 1, 2, false))
	r, c, m := receptionPublicFixture(t, []ReceptionHistoryChunkInput{input}, false)
	id := r.last.RecordingID
	chunkPath := receptionHistoryPublicPath + "/chunk/" + id + "/" + input.Descriptor.Digest
	if w := receptionPublicGet(r.publicHandler(), receptionHistoryPublicPath); w.Code != 503 || !strings.Contains(w.Body.String(), `"reason":"waiting_source"`) {
		t.Fatal("unfinished metadata root advertised", w.Code, w.Body.String())
	}
	w := receptionPublicGet(r.publicHandler(), chunkPath)
	if w.Code != 200 || w.Body.String() != input.Body || w.Header().Get("ETag") != `"`+input.Descriptor.Digest+`"` || w.Header().Get(replayDetailRemainingHeader) != "" {
		t.Fatal("explicit historical chunk requires completed root")
	}
	page := r.last.Metadata.Pages[0]
	metaPath := receptionHistoryPublicPath + "/metadata/" + id + "/" + r.last.Metadata.Digest + "/sources/0"
	if w := receptionPublicGet(r.publicHandler(), metaPath); w.Code != 409 {
		t.Fatal("unfinished page exposed")
	}
	receptionInstallTest(t, r, m)
	w = receptionPublicGet(r.publicHandler(), metaPath)
	if w.Code != 200 || w.Header().Get("ETag") != `"`+page.Digest+`"` || w.Header().Get(replayDetailRemainingHeader) != "" {
		t.Fatal("completed historical metadata absent")
	}
	c.observeReceptionHistoryStatus("unavailable", time.Now())
	if w := receptionPublicGet(r.publicHandler(), chunkPath); w.Code != 200 || w.Body.String() != input.Body {
		t.Fatal("same-identity status loss erased explicit history")
	}
	if w := receptionPublicGet(r.publicHandler(), receptionHistoryPublicPath); w.Code != 409 {
		t.Fatal("old publication epoch became current after status loss")
	}
	c.observeReceptionHistoryStatus("fresh", time.Now())
	if w := receptionPublicGet(r.publicHandler(), receptionHistoryPublicPath); w.Code != 409 {
		t.Fatal("status-only recovery revived old root")
	}
	receptionAcceptTest(t, r, r.last, time.Second)
	if err := r.publish(context.Background(), r.status(), true); err != nil {
		t.Fatal(err)
	}
	if w := receptionPublicGet(r.publicHandler(), receptionHistoryPublicPath); w.Code != 200 {
		t.Fatal("current reaccepted root unavailable")
	}
	for name, inputs := range map[string][]ReceptionHistoryChunkInput{
		"prefix":   {receptionReaderInput(receptionChunkFixture(t, 10, 1, false))},
		"interior": {input, receptionReaderInput(receptionChunkFixture(t, 4, 1, false))},
		"tail":     {input},
	} {
		t.Run(name, func(t *testing.T) {
			r, _, _ := receptionPublicFixture(t, inputs, false)
			after := "0"
			if name == "tail" {
				r.cursor = 3
				after = "2"
			}
			if name == "interior" {
				after = "2"
			}
			w := receptionPublicGet(r.publicHandler(), receptionHistoryPublicPath+"/index/"+r.last.RecordingID+"?after="+after)
			if w.Code != 409 || !strings.Contains(w.Body.String(), `"reason":"cache_gap"`) || strings.Contains(w.Body.String(), `"chunks"`) {
				t.Fatal("missing interval became successful empty/partial history", w.Code, w.Body.String())
			}
			if name == "tail" && !strings.Contains(w.Body.String(), `"next_sequence":null`) {
				t.Fatal("missing tail invented a next row")
			}
		})
	}
	// Consumed-through alone does not establish an import loss.
	r, _, _ = receptionPublicFixture(t, nil, false)
	r.last.ConsumedThrough = 100
	w = receptionPublicGet(r.publicHandler(), receptionHistoryPublicPath+"/index/"+r.last.RecordingID+"?after=0")
	index, err := decodeReceptionHistoryIndex(w.Body.Bytes())
	if w.Code != 200 || err != nil || len(index.Chunks) != 0 || index.CacheBounds.First != nil {
		t.Fatal("pending source rows became invented gap/completion", w.Code, err)
	}
	t.Run("cached_requests_do_not_collect", func(t *testing.T) {
		m := receptionCollectorMetadata()
		m.Sources = []ReceptionSource{{Generation: 1, StartedAt: m.PublishedAt, Kind: "live"}}
		chunk := receptionChunkFixture(t, 1, 1, false)
		peer, reader, _ := newReceptionCollectorPeer(t, m, []PreparedReceptionChunk{chunk})
		reader.collect(context.Background())
		before, _ := peer.counters()
		id := reader.last.RecordingID
		h := reader.publicHandler()
		for _, path := range []string{receptionHistoryPublicPath, receptionHistoryPublicPath + "/index/" + id + "?after=0",
			receptionHistoryPublicPath + "/chunk/" + id + "/" + chunk.descriptor.Digest,
			receptionHistoryPublicPath + "/metadata/" + id + "/" + reader.last.Metadata.Digest + "/sources/0"} {
			if w := receptionPublicGet(h, path); w.Code != 200 {
				t.Fatal("cached route missing", path, w.Code, w.Body.String())
			}
		}
		if after, _ := peer.counters(); after != before {
			t.Fatal("public cached request caused private collection", before, after)
		}
	})
}

func TestReceptionPublicSelectedReplyFences(t *testing.T) {
	for _, state := range []string{"fresh", "stale", "closed", "interrupted", "exhausted"} {
		for _, transition := range []string{"other_node", "unknown", "recording"} {
			t.Run(state+"/"+transition, func(t *testing.T) {
				input := receptionReaderInput(receptionChunkFixture(t, 1, 1, false))
				r, c, m := receptionPublicFixture(t, []ReceptionHistoryChunkInput{input}, true)
				root := r.last
				root.State, root.Closed, root.Interrupted, root.Exhausted = state, state == "closed", state == "interrupted", state == "exhausted"
				root.Startup.Limited = root.Interrupted || root.Exhausted
				remaining := time.Duration(0)
				if state == "fresh" {
					remaining = time.Second
				}
				receptionAcceptTest(t, r, root, remaining)
				if err := r.publish(context.Background(), r.status(), true); err != nil {
					t.Fatal(err)
				}
				paths := []string{receptionHistoryPublicPath, receptionHistoryPublicPath + "/chunk/" + root.RecordingID + "/" + input.Descriptor.Digest,
					receptionHistoryPublicPath + "/index/" + root.RecordingID + "?after=0",
					receptionHistoryPublicPath + "/metadata/" + root.RecordingID + "/" + root.Metadata.Digest + "/sources/0",
					receptionHistoryPublicPath + "/chunk/" + root.RecordingID + "/" + strings.Repeat("a", 64)}
				selected := make([]receptionPublicSelection, len(paths))
				for i, path := range paths {
					selected[i] = r.selectPublic(receptionPublicParsed(t, path), time.Now())
				}
				for i, selection := range selected {
					want := 200
					if i == len(selected)-1 {
						want = 409
					}
					if selection.status != want {
						t.Fatal("selection fixture invalid", i, selection.status, selection.reason)
					}
				}
				saved := *c.last
				switch transition {
				case "other_node":
					c.last.RunID = "other-node"
					c.observeReceptionHistoryStatus("fresh", time.Now())
					*c.last = saved
					c.observeReceptionHistoryStatus("fresh", time.Now())
				case "unknown":
					c.observeReceptionHistoryStatus("unavailable", time.Now())
					c.observeReceptionHistoryStatus("fresh", time.Now())
				case "recording":
					m.Binding.RecordingGeneration++
					replacement := receptionTestRoot(t, m)
					receptionAcceptTest(t, r, replacement, time.Second)
				}
				for _, old := range selected {
					got := r.admitPublic(old, time.Now())
					if got.status != 409 || got.reason != "binding_changed" || got.body != "" || len(got.encoded) != 0 || got.recording != "" || got.bounds.First != nil {
						t.Fatal("selected old context survived admission", got.status, got.reason)
					}
				}
			})
		}
	}
	t.Run("lease_and_token", func(t *testing.T) {
		input := receptionReaderInput(receptionChunkFixture(t, 1, 1, false))
		r, _, _ := receptionPublicFixture(t, []ReceptionHistoryChunkInput{input}, true)
		selected := r.selectPublic(receptionPublicParsed(t, receptionHistoryPublicPath), time.Now())
		got := r.admitPublic(selected, selected.expires)
		root, err := decodeReceptionHistoryRoot([]byte(got.body))
		if err != nil || root.State != "stale" || got.remaining != 0 {
			t.Fatal("original lease was renewed at admission", err)
		}
		path := receptionHistoryPublicPath + "/metadata/" + r.last.RecordingID + "/" + r.last.Metadata.Digest + "/sources/0"
		page := r.selectPublic(receptionPublicParsed(t, path), time.Now())
		until := receptionPublicMetadataUntil(r.cache, r.last.RecordingID, r.last.Metadata.Digest, time.Now())
		got = r.admitPublic(page, until)
		if got.status != 409 || got.reason != "metadata_expired" || got.body != "" || got.remaining != 0 {
			t.Fatal("expired token survived admission")
		}
	})
}

func TestReceptionPublicIndependentLimits(t *testing.T) {
	input := receptionReaderInput(receptionChunkFixture(t, 1, 1, false))
	r, _, _ := receptionPublicFixture(t, []ReceptionHistoryChunkInput{input}, true)
	id := r.last.RecordingID
	for _, group := range []string{"body", "metadata"} {
		t.Run(group, func(t *testing.T) {
			h := r.publicHandler()
			path := receptionHistoryPublicPath
			if group == "body" {
				path = receptionHistoryPublicPath + "/chunk/" + id + "/" + input.Descriptor.Digest
			}
			refused := false
			for range 64 {
				if w := receptionPublicGet(h, path); w.Code == 429 {
					refused = true
					break
				}
			}
			if !refused {
				t.Fatal("fixed burst was not bounded")
			}
			other := receptionHistoryPublicPath
			if group == "metadata" {
				other = receptionHistoryPublicPath + "/chunk/" + id + "/" + input.Descriptor.Digest
			}
			if w := receptionPublicGet(h, other); w.Code != 200 {
				t.Fatal("independent rate groups conflated", w.Code)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := httptest.NewRecorder()
	r.publicHandler()(w, httptest.NewRequest(http.MethodGet, receptionHistoryPublicPath, nil).WithContext(ctx))
	if w.Body.Len() != 0 {
		t.Fatal("canceled request wrote a response")
	}
}

type receptionPublicHeldWriter struct {
	http.ResponseWriter
	ready   chan<- struct{}
	release <-chan struct{}
}

func (w receptionPublicHeldWriter) Write(body []byte) (int, error) {
	w.ready <- struct{}{}
	<-w.release
	return w.ResponseWriter.Write(body)
}
func (w receptionPublicHeldWriter) WriteString(body string) (int, error) {
	w.ready <- struct{}{}
	<-w.release
	return io.WriteString(w.ResponseWriter, body)
}

func TestReceptionPublicThirtyTwoReplyHolders(t *testing.T) {
	var inputs []ReceptionHistoryChunkInput
	for i := range 32 {
		inputs = append(inputs, receptionReaderInput(receptionChunkFixture(t, uint64(1+i*128), 128, true)))
	}
	r, _, _ := receptionPublicFixture(t, inputs, true)
	id := r.last.RecordingID
	ready, release := make(chan struct{}, 32), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	h := r.publicHandler()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		h(receptionPublicHeldWriter{w, ready, release}, request)
	}))
	defer func() { unblock(); s.Close() }()
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{MaxConnsPerHost: 32}}
	defer client.CloseIdleConnections()
	results := make(chan error, 32)
	for _, input := range inputs {
		go func(input ReceptionHistoryChunkInput) {
			response, err := client.Get(s.URL + receptionHistoryPublicPath + "/chunk/" + id + "/" + input.Descriptor.Digest)
			if err == nil {
				var body []byte
				body, err = io.ReadAll(io.LimitReader(response.Body, MaxReceptionChunkBytes+1))
				response.Body.Close()
				if err == nil && (response.StatusCode != 200 || string(body) != input.Body || response.Header.Get(replayDetailRemainingHeader) != "") {
					err = io.ErrUnexpectedEOF
				}
			}
			results <- err
		}(input)
		time.Sleep(20 * time.Millisecond) // Below the shared64/s rate; do not bypass it.
	}
	for range 32 {
		select {
		case <-ready:
		case <-time.After(3 * time.Second):
			unblock()
			t.Fatal("32 real cached replies did not reach write barrier")
		}
	}
	binding := r.last.Binding
	binding.RecordingGeneration++
	if err := r.cache.Reset(binding); err != nil {
		unblock()
		t.Fatal(err)
	}
	unblock()
	for range 32 {
		if err := <-results; err != nil {
			t.Fatal("immutable held body changed", err)
		}
	}
	if unsafe.Sizeof(receptionPublicSelection{}) > 1024 {
		t.Fatal("HTTP scalar/header allowance exceeded")
	}
}

func TestReceptionPublicActualFeedReaderHTTP(t *testing.T) {
	capture, bodies, snapshot := receptionSourceFixture(t, 2)
	var captures, bodyReads atomic.Uint64
	sample := ReceptionHistorySampler{Metadata: func() (ReceptionHistoryCapture, error) { captures.Add(1); return capture, nil }, ChunkBody: func(b ReceptionRecordingBinding, d ReceptionChunkDescriptor) (string, bool) {
		bodyReads.Add(1)
		if b != capture.Metadata.Binding {
			return "", false
		}
		body, ok := bodies[d.Digest]
		return body, ok
	}}
	path := socketPath(t)
	feed, err := ListenFeedWithDetails(context.Background(), path, "", func() Snapshot { s := snapshot; s.SampledAt = time.Now().UTC(); return s }, DetailSamplers{Reception: &sample})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(feed.Close)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveProfile(ctx, path, l, "https://dashboard.test", PublicOptions{Resources: true, ReplayDetails: true, NetworkDetails: true, ReceptionHistory: true})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("public server did not join")
		}
	})
	client := &http.Client{Timeout: time.Second}
	t.Cleanup(client.CloseIdleConnections)
	get := func(path, host, origin string) (int, []byte, http.Header) {
		t.Helper()
		request, err := http.NewRequest(http.MethodGet, "http://"+l.Addr().String()+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Host = host
		if origin != "" {
			request.Header.Set("Origin", origin)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		body, err := io.ReadAll(io.LimitReader(response.Body, MaxReceptionChunkBytes+1))
		if err != nil {
			t.Fatal(err)
		}
		return response.StatusCode, body, response.Header
	}
	var root ReceptionHistoryRoot
	var lastRootPoll time.Time
	waitReceptionTest(t, func() bool {
		// Root and metadata share a bounded limiter; polling at 1 ms can
		// exhaust it before the metadata assertion on a slow startup.
		if time.Since(lastRootPoll) < 25*time.Millisecond {
			return false
		}
		lastRootPoll = time.Now()
		status, body, _ := get(receptionHistoryPublicPath, "dashboard.test", "")
		if status != 200 {
			return false
		}
		var e error
		root, e = decodeReceptionHistoryRoot(body)
		return e == nil && root.CacheBounds.Last != nil && *root.CacheBounds.Last == 2
	})
	for _, headers := range [][2]string{{"attacker.test", ""}, {"dashboard.test", "https://attacker.test"}} {
		status, _, _ := get(receptionHistoryPublicPath, headers[0], headers[1])
		if status != 403 {
			t.Fatal("Host/Origin boundary bypass", status)
		}
	}
	status, body, headers := get(receptionHistoryPublicPath+"/index/"+root.RecordingID+"?after=0", "dashboard.test", "https://dashboard.test")
	if root.CacheBounds.First == nil || *root.CacheBounds.First < 1 || *root.CacheBounds.First > 2 {
		t.Fatal("unexpected retained prefix", root.CacheBounds)
	}
	first := *root.CacheBounds.First
	// The reader imports the newest chunk per cycle. A skipped prefix remains
	// an explicit cache gap; HTTP must never invent its missing occurrence.
	if first > 1 {
		var gap receptionReaderError
		if status != 409 || json.Unmarshal(body, &gap) != nil || !receptionCanonical(body, gap) ||
			gap.Reason != "cache_gap" || gap.Recording != root.RecordingID || gap.Bounds.First == nil || gap.Bounds.Last == nil ||
			*gap.Bounds.First != first || *gap.Bounds.Last != 2 || gap.Next == nil || *gap.Next != first || headers.Get(replayDetailRemainingHeader) != "" {
			t.Fatal("actual retained prefix gap", status, string(body))
		}
		status, body, headers = get(receptionHistoryPublicPath+"/index/"+root.RecordingID+"?after="+strconv.FormatUint(first-1, 10), "dashboard.test", "https://dashboard.test")
	}
	index, err := decodeReceptionHistoryIndex(body)
	if status != 200 || err != nil || !receptionCanonical(body, index) || len(index.Chunks) == 0 ||
		index.Chunks[0].FirstSequence != first || index.Chunks[len(index.Chunks)-1].LastSequence != 2 ||
		index.CacheBounds.First == nil || index.CacheBounds.Last == nil || *index.CacheBounds.First != first ||
		*index.CacheBounds.Last != 2 || headers.Get(replayDetailRemainingHeader) != "" {
		t.Fatal("actual Feed/reader/HTTP retained descriptors", status, string(body), err)
	}
	d := capture.Chunks[len(capture.Chunks)-1]
	status, body, headers = get(receptionHistoryPublicPath+"/chunk/"+root.RecordingID+"/"+d.Digest, "dashboard.test", "")
	if status != 200 || string(body) != bodies[d.Digest] || headers.Get("ETag") != `"`+d.Digest+`"` {
		t.Fatal("actual canonical body changed")
	}
	page := root.Metadata.Pages[0]
	status, body, headers = get(receptionHistoryPublicPath+"/metadata/"+root.RecordingID+"/"+root.Metadata.Digest+"/sources/0", "dashboard.test", "")
	if status != 200 || receptionDigest(body) != page.Digest || headers.Get("ETag") != `"`+page.Digest+`"` {
		t.Fatalf("actual metadata unavailable: status=%d body=%s etag=%q expected=%q", status, body, headers.Get("ETag"), page.Digest)
	}
	// Stop the actual upstream worker/Unix service, not the reader. Historical
	// requests must then succeed from the already installed immutable cache.
	feed.Close()
	beforeCaptures, beforeBodies := captures.Load(), bodyReads.Load()
	for range 3 {
		status, body, headers = get(receptionHistoryPublicPath+"/chunk/"+root.RecordingID+"/"+d.Digest, "dashboard.test", "")
		if status != 200 || string(body) != bodies[d.Digest] || headers.Get(replayDetailRemainingHeader) != "" {
			t.Fatal("upstream loss erased historical cache", status)
		}
	}
	if captures.Load() != beforeCaptures || bodyReads.Load() != beforeBodies {
		t.Fatal("public handler called stopped source")
	}
}

func receptionCollectorMetadata() ReceptionMetadata {
	m := receptionTestMetadata()
	m.Binding.RunID, m.Binding.RecordingGeneration, m.Revision = "reader-reception", 1, 1
	m.Binding.NodeStartedAt = time.Now().Add(-time.Hour).UTC()
	return m
}

func receptionCollectorForTest(t *testing.T, root ReceptionHistoryRoot) (*receptionHistoryReader, *collector) {
	t.Helper()
	c := newCollector("/unused-reception-test.sock")
	s := testSnapshot(time.Now().UTC())
	s.RunID, s.StartedAt, s.GenesisHash, s.Replay = root.Binding.RunID, root.Binding.NodeStartedAt, &root.Binding.GenesisHash, nil
	c.last = &s
	c.observeReceptionHistoryStatus("fresh", time.Now())
	r, err := newReceptionHistoryReader(c.client, &c.receptionGate)
	if err != nil {
		t.Fatal(err)
	}
	r.admitStatus = func(receptionPublicSelection) (time.Duration, bool) { return time.Second, true }
	t.Cleanup(c.client.CloseIdleConnections)
	t.Cleanup(r.client.CloseIdleConnections)
	return r, c
}

func receptionAcceptTest(t *testing.T, r *receptionHistoryReader, root ReceptionHistoryRoot, remaining time.Duration) {
	t.Helper()
	if err := r.accept(context.Background(), r.status(), root, receptionReaderResponse{started: time.Now(), remaining: remaining}); err != nil {
		t.Fatal(err)
	}
}

func receptionInstallTest(t *testing.T, r *receptionHistoryReader, m ReceptionMetadata) {
	t.Helper()
	p, err := PrepareReceptionMetadata(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.cache.InstallMetadata(r.last.RecordingID, p, time.Now()); err != nil {
		t.Fatal(err)
	}
	r.pending = nil
	if err := r.publish(context.Background(), r.status(), true); err != nil {
		t.Fatal(err)
	}
}

func TestReceptionContextFailuresReportUnavailable(t *testing.T) {
	logs := captureFeedLogs(t)
	for _, tc := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
	}{
		{"deadline", func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		}},
		{"canceled", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return ctx, cancel
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := receptionTestRoot(t, receptionCollectorMetadata())
			r, _ := receptionCollectorForTest(t, root)
			g := r.status()
			ctx, cancel := tc.ctx()
			defer cancel()
			err := r.commit(ctx, g, func() error { t.Fatal("canceled commit ran"); return nil })
			if err == nil {
				t.Fatal("canceled context was accepted")
			}
			before := len(logs.records(t))
			r.fail(g, err.Error())
			r.fail(g, "source_unavailable")
			source := &receptionHistorySource{gate: g}
			source.fail(g, err.Error())
			records := logs.records(t)
			if r.failure != "source_unavailable" || source.failure != "source_unavailable" || len(records) != before+2 {
				t.Fatalf("incorrect context failure state: reader=%q source=%q logs=%v", r.failure, source.failure, records)
			}
			for _, record := range records[before:] {
				if record["reason"] != "source_unavailable" {
					t.Fatalf("context failure logged as %v", record["reason"])
				}
			}
		})
	}
	if receptionHistoryReason("unrecognized detail") != "source_invalid" {
		t.Fatal("unknown errors stopped failing closed")
	}
}

func TestReceptionCollectorStatusGateAndTransportOwnership(t *testing.T) {
	root := receptionTestRoot(t, receptionCollectorMetadata())
	r, c := receptionCollectorForTest(t, root)
	original := c.client.Transport.(*http.Transport)
	owned := r.client.Transport.(*http.Transport)
	if owned == original || owned.Proxy != nil || !owned.DisableCompression || owned.MaxConnsPerHost != 2 || owned.MaxResponseHeaderBytes != 4096 || r.client.Jar != nil || r.client.Timeout != receptionReaderRequestLimit {
		t.Fatal("reader did not own bounded fixed transport")
	}
	if err := r.client.CheckRedirect(nil, nil); err != http.ErrUseLastResponse {
		t.Fatal("redirects allowed")
	}
	if _, err := newReceptionHistoryReader(nil, &c.receptionGate); err == nil {
		t.Fatal("nil client accepted")
	}
	if _, err := newReceptionHistoryReader(&http.Client{}, &c.receptionGate); err == nil {
		t.Fatal("non-Unix transport accepted")
	}
	for _, mode := range []string{"verifying", "validator"} {
		t.Run(mode, func(t *testing.T) {
			c.last.Mode, c.last.Replay = mode, nil
			before := r.status()
			c.observeReceptionHistoryStatus("fresh", time.Now())
			if !r.status().fresh(time.Now()) || r.status().epoch != before.epoch {
				t.Fatal("pre-replay/role gated or refresh invalidated")
			}
		})
	}
	before := r.status()
	c.observeReceptionHistoryStatus("stale", time.Now())
	if r.status().known || r.status().epoch == before.epoch {
		t.Fatal("status failure did not fence")
	}
	c.observeReceptionHistoryStatus("fresh", time.Now())
	if r.status().epoch <= before.epoch || !r.status().fresh(time.Now()) {
		t.Fatal("recovery did not fence")
	}
	c.receptionGate.mu.Lock()
	c.receptionGate.value.epoch = math.MaxUint64 - 1
	c.receptionGate.mu.Unlock()
	c.observeReceptionHistoryStatus("unavailable", time.Now())
	c.observeReceptionHistoryStatus("fresh", time.Now())
	if r.status().valid() || r.status().epoch != math.MaxUint64 {
		t.Fatal("gate exhaustion wrapped")
	}
}

func TestReceptionCollectorOriginalLeaseAndHistoricalMetadata(t *testing.T) {
	m := receptionCollectorMetadata()
	root := receptionTestRoot(t, m)
	r, c := receptionCollectorForTest(t, root)
	receptionAcceptTest(t, r, root, receptionHistoryFreshFor)
	receptionInstallTest(t, r, m)
	original := r.until
	// Adapter changes do not become a new source capture. Neither the future
	// original UTC date nor a renewed status sample grants a fresh lease.
	m.Revision++
	root.Metadata = receptionTestRoot(t, m).Metadata
	c.observeReceptionHistoryStatus("fresh", time.Now())
	receptionAcceptTest(t, r, root, receptionHistoryFreshFor)
	if r.until != original {
		t.Fatal("metadata-only change renewed source")
	}
	receptionInstallTest(t, r, m)
	body, until, reason := r.rootBody(original)
	if reason != "" || !until.IsZero() || !strings.Contains(body, `"state":"stale"`) {
		t.Fatal("exact expiry remained fresh", reason)
	}
	r.fail(r.status(), "source_unavailable")
	receptionAcceptTest(t, r, root, receptionHistoryFreshFor)
	if r.until != original {
		t.Fatal("failure erased original source deadline")
	}
	short := receptionReaderResponse{started: time.Now(), remaining: 100 * time.Millisecond}
	if err := r.accept(context.Background(), r.status(), root, short); err != nil {
		t.Fatal(err)
	}
	if !r.until.Equal(short.started.Add(100 * time.Millisecond)) {
		t.Fatal("shorter original deadline ignored")
	}
	// Source wall time can reverse: a distinct observation is dated by its own
	// private remainder, not an ordering comparison of the UTC dates.
	root.PublishedAt = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	receptionAcceptTest(t, r, root, time.Second)
	if !r.until.After(short.started.Add(100 * time.Millisecond)) {
		t.Fatal("reversed wall source was rejected")
	}
	if err := r.publish(context.Background(), r.status(), true); err != nil {
		t.Fatal(err)
	}
	_, _, reason = r.rootBody(time.Now().Add(31 * time.Second))
	if reason != "metadata_expired" {
		t.Fatal("expired token remained advertised", reason)
	}
	// First publication remains absent until complete metadata, not an empty
	// stand-in table or a token naming pages that have not been validated.
	fresh, _ := receptionCollectorForTest(t, root)
	receptionAcceptTest(t, fresh, root, time.Second)
	if err := fresh.publish(context.Background(), fresh.status(), true); err == nil {
		t.Fatal("incomplete metadata published")
	}
	if body, _, _ := fresh.rootBody(time.Now()); body != "" {
		t.Fatal("pending root advertised")
	}
}

func TestReceptionCollectorHighwaterAndContextABA(t *testing.T) {
	m := receptionCollectorMetadata()
	m.Binding.RecordingGeneration = 2
	root := receptionTestRoot(t, m)
	r, c := receptionCollectorForTest(t, root)
	receptionAcceptTest(t, r, root, time.Second)
	receptionInstallTest(t, r, m)
	oldGate := r.status()
	for _, change := range []string{"unknown", "other-node"} {
		t.Run(change, func(t *testing.T) {
			saved := *c.last
			if change == "unknown" {
				c.last.GenesisHash = nil
			} else {
				c.last.RunID = "other"
			}
			c.observeReceptionHistoryStatus("fresh", time.Now())
			bad := root
			if err := r.accept(context.Background(), r.status(), bad, receptionReaderResponse{started: time.Now(), remaining: time.Second}); err == nil {
				t.Fatal("failed new binding accepted")
			}
			*c.last = saved
			c.observeReceptionHistoryStatus("fresh", time.Now())
			if err := r.accept(context.Background(), oldGate, root, receptionReaderResponse{started: time.Now(), remaining: time.Second}); err == nil {
				t.Fatal("ABA request committed")
			}
			lower := m
			lower.Binding.RecordingGeneration = 1
			if err := r.accept(context.Background(), r.status(), receptionTestRoot(t, lower), receptionReaderResponse{started: time.Now(), remaining: time.Second}); err == nil {
				t.Fatal("failure erased generation high-water")
			}
		})
	}
	root.ConsumedThrough = 8
	receptionAcceptTest(t, r, root, time.Second)
	regression := root
	regression.ConsumedThrough = 7
	if err := r.accept(context.Background(), r.status(), regression, receptionReaderResponse{started: time.Now(), remaining: time.Second}); err == nil {
		t.Fatal("consumed regression accepted")
	}
	root.Startup = ReceptionStartup{State: "unknown", Limited: true}
	receptionAcceptTest(t, r, root, time.Second)
	regression = root
	regression.Startup = ReceptionStartup{State: "open"}
	if err := r.accept(context.Background(), r.status(), regression, receptionReaderResponse{started: time.Now(), remaining: time.Second}); err == nil {
		t.Fatal("terminal startup regression accepted")
	}
	m.Revision = 2
	m.StartupAtCapture = root.Startup
	root.Metadata = receptionTestRoot(t, m).Metadata
	receptionAcceptTest(t, r, root, time.Second)
	m.Revision = 3
	m.StartupAtCapture = ReceptionStartup{State: "open"}
	regression = root
	regression.Metadata = receptionTestRoot(t, m).Metadata
	if err := r.accept(context.Background(), r.status(), regression, receptionReaderResponse{started: time.Now(), remaining: time.Second}); err == nil {
		t.Fatal("new metadata revision retracted terminal capture")
	}
	// A fully valid different node can begin at generation1, but cannot retain
	// the previous node's root, partial transfer, rows or cursor.
	m.Binding.RunID, m.Binding.RecordingGeneration = "new-node", 1
	root = receptionTestRoot(t, m)
	c.last.RunID = "new-node"
	c.observeReceptionHistoryStatus("fresh", time.Now())
	receptionAcceptTest(t, r, root, time.Second)
	if r.cursor != 0 || r.publication.body != "" || r.last.Binding.RecordingGeneration != 1 {
		t.Fatal("new context inherited state")
	}
}

func TestReceptionCollectorCommitCancellation(t *testing.T) {
	root := receptionTestRoot(t, receptionCollectorMetadata())
	r, c := receptionCollectorForTest(t, root)
	g := r.status()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	called := false
	if err := r.commit(ctx, g, func() error { called = true; return nil }); err == nil || called {
		t.Fatal("canceled commit ran")
	}
	c.observeReceptionHistoryStatus("unavailable", time.Now())
	c.observeReceptionHistoryStatus("fresh", time.Now())
	if err := r.commit(context.Background(), g, func() error { called = true; return nil }); err == nil || called {
		t.Fatal("ABA commit ran")
	}
}

func TestReceptionCollectorHistoricalRootRequiresCurrentGatePublication(t *testing.T) {
	for _, state := range []string{"closed", "stale"} {
		for _, transition := range []string{"other-node", "unavailable"} {
			t.Run(state+"/"+transition, func(t *testing.T) {
				m := receptionCollectorMetadata()
				m.Sources = []ReceptionSource{{Generation: 1, StartedAt: m.PublishedAt, Kind: "live"}}
				root := receptionTestRoot(t, m)
				root.State, root.Closed, root.ConsumedThrough = state, state == "closed", 1
				first, last := uint64(1), uint64(1)
				root.SourceBounds = ReceptionSequenceBounds{First: &first, Last: &last}
				if _, err := PrepareReceptionHistoryRoot(root); err != nil {
					t.Fatal("invalid regression fixture", err)
				}
				r, c := receptionCollectorForTest(t, root)
				receptionAcceptTest(t, r, root, 0)
				chunk := receptionChunkFixture(t, 1, 1, false)
				if err := r.cache.ImportChunks(root.RecordingID, []ReceptionHistoryChunkInput{receptionReaderInput(chunk)}); err != nil {
					t.Fatal(err)
				}
				receptionInstallTest(t, r, m)
				if body, _, reason := r.rootBody(time.Now()); body == "" || reason != "" {
					t.Fatal("initial historical root unavailable", reason)
				}
				oldEpoch, saved := r.publication.epoch, *c.last
				if transition == "other-node" {
					c.last.RunID = "different-node"
					c.observeReceptionHistoryStatus("fresh", time.Now())
				} else {
					c.observeReceptionHistoryStatus("unavailable", time.Now())
				}
				assertUnavailable := func(phase string) {
					t.Helper()
					body, deadline, reason := r.rootBody(time.Now())
					if body != "" || !deadline.IsZero() || reason != "binding_changed" {
						t.Errorf("%s advertised old %s root: body=%t deadline=%s reason=%q", phase, state, body != "", deadline, reason)
					}
				}
				assertUnavailable("context invalidated")
				*c.last = saved
				c.observeReceptionHistoryStatus("fresh", time.Now())
				if r.status().epoch == oldEpoch {
					t.Fatal("fixture did not make a real ABA transition")
				}
				assertUnavailable("status recovered before source reaccept")
				// The old token/body remain retained history, but their survival is
				// not permission to advertise an old root as this epoch's current root.
				if body, ok := r.cache.ChunkBody(root.RecordingID, chunk.descriptor.Digest); !ok || body != chunk.body {
					t.Fatal("ABA erased historical chunk")
				}
				if _, _, ok := r.cache.MetadataPage(root.RecordingID, root.Metadata.Digest, "sources", 0, time.Now()); !ok {
					t.Fatal("ABA erased historical metadata")
				}
				receptionAcceptTest(t, r, root, 0)
				assertUnavailable("source reaccepted but not republished")
				if err := r.publish(context.Background(), r.status(), true); err != nil {
					t.Fatal(err)
				}
				body, deadline, reason := r.rootBody(time.Now())
				if body == "" || !deadline.IsZero() || reason != "" || r.publication.epoch != r.status().epoch {
					t.Fatal("current-gate historical publication unavailable", reason)
				}
			})
		}
	}
}

func TestReceptionCollectorPendingTransferHolderBudget(t *testing.T) {
	m := maximumReceptionMetadata()
	p, err := PrepareReceptionMetadata(m)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.manifest.Pages) != 52 {
		t.Fatal("maximum pages shortened")
	}
	transfer := receptionMetadataTransfer{manifest: p.Manifest(), body: p.Body()}
	for i, d := range p.manifest.Pages {
		page, ok := p.Page(d.Kind, d.Page)
		if !ok {
			t.Fatal("missing page")
		}
		transfer.pages[i], err = decodeReceptionMetadataPageForCache(transfer.manifest, i, []byte(page))
		if err != nil {
			t.Fatal(err)
		}
	}
	decoded, err := finishReceptionMetadata(transfer.body, transfer.pages[:52])
	if err != nil || decoded.Body() != p.Body() {
		t.Fatal("maximum completed transfer", err)
	}
	// A2.4a already reserves one512KiB metadata candidate plus four512KiB
	// input/decode/canonical buffers. Charge the persistent transfer, completed
	// bundle, decoded scalar arrays and conversion overlap to those allowances.
	// Sizeof(transfer) includes all 52 immutable-body/ordering proof slots. Their
	// bodies share the completed bundle's strings, but charge both conservatively;
	// this is not an added allowance on top of its54,492,068B graph.
	parts := []uintptr{
		unsafe.Sizeof(transfer) + MaxReceptionMetadataBytes,
		unsafe.Sizeof(*decoded) + MaxReceptionMetadataBytes,
		maxReceptionSources*unsafe.Sizeof(ReceptionSource{}) + 3*maxReceptionRanges*unsafe.Sizeof(ReceptionRange{}),
		2 * MaxReceptionMetadataBytes,
		unsafe.Sizeof(receptionHistoryReader{}) + 8*MaxReceptionRootBytes,
	}
	var total uintptr
	for _, n := range parts {
		total += n
	}
	if total > 5*MaxReceptionMetadataBytes {
		t.Fatalf("collector metadata holders %d exceed existing allowance", total)
	}
	if len(transfer.pages) != maxReceptionPages || unsafe.Sizeof(transfer.pages) != maxReceptionPages*unsafe.Sizeof(receptionValidatedMetadataPage{}) {
		t.Fatal("fixed validated-page holders not included")
	}
	t.Logf("collector metadata transfer/decode/root holders=%d <= existing %dB allowance; validated_page_slots=%dB; runtime heap remains unmeasured", total, 5*MaxReceptionMetadataBytes, unsafe.Sizeof(transfer.pages))
	// The immutable manifest body and its descriptor count remain exact after
	// decoding; no source or full chunk-generation pointer is retained.
	var manifest ReceptionMetadataManifest
	if json.Unmarshal([]byte(decoded.Body()), &manifest) != nil || len(manifest.Pages) != 52 {
		t.Fatal("complete manifest missing")
	}
}
