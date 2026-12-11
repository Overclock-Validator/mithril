package snapshotdl

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	snaprpc "github.com/Overclock-Validator/solana-snapshot-finder-go/pkg/rpc"
)

func TestEvaluateNodesFastConcurrentZstAndCleanRTT(t *testing.T) {
	// Node A has NO incremental (returns 404 after 40ms each) and a valid full
	// .tar.zst (returns 302). Sequential 8-HEAD probing would accumulate 4x40ms+
	// or starve full within a short shared budget; parallel probing completes in
	// ~1 RTT without polluting Latency across 404s.
	var incRequests, fullRequests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/incremental-snapshot"):
			incRequests.Add(1)
			time.Sleep(35 * time.Millisecond)
			http.NotFound(w, r)
		case r.URL.Path == "/snapshot.tar.zst":
			fullRequests.Add(1)
			time.Sleep(20 * time.Millisecond)
			http.Redirect(w, r, "/snapshot-50000-HashFull.tar.zst", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := DefaultSnapshotConfig().toInternalConfig("")
	cfg.MaxRTTMs = 150
	cfg.MinNodeVersion = "3.0.0"

	results, _, _, _ := evaluateNodesFast(context.Background(), []snaprpc.RPCNode{{
		Address: srv.URL,
		Version: "3.0.1",
	}}, cfg, 50500)
	if len(results) != 1 {
		t.Fatalf("got %d results, want 1", len(results))
	}
	r := results[0]
	if r.FullSlot != 50000 {
		t.Fatalf("FullSlot = %d, want 50000", r.FullSlot)
	}
	if r.Latency > 120 {
		t.Fatalf("Latency = %.1f ms, expected single-HEAD RTT <= 120ms", r.Latency)
	}
	if incRequests.Load() != 1 || fullRequests.Load() != 1 {
		t.Fatalf("expected legacy extensions skipped when .tar.zst succeeded (inc=%d, full=%d)",
			incRequests.Load(), fullRequests.Load())
	}
}

func TestResolveSnapshotHTTPURLSupportsDirect200ContentDisposition(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/snapshot.tar.zst":
			w.Header().Set("Content-Disposition", `attachment; filename="snapshot-88000-AbCd123.tar.zst"`)
			w.Header().Set("Content-Length", "1048576")
			w.WriteHeader(http.StatusOK)
		case "/incremental-snapshot.tar.zst":
			http.Redirect(w, r, "/incremental-snapshot-88000-88500-IncrHash.tar.zst?token=xyz", http.StatusSeeOther)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	fullURL, _, fullSlot, fullSz, err := resolveSnapshotKind(ctx, srv.URL, "full")
	if err != nil {
		t.Fatalf("resolve full 200 OK failed: %v", err)
	}
	if fullSlot != 88000 || fullSz != 1048576 || !strings.HasSuffix(fullURL, "/snapshot.tar.zst") {
		t.Fatalf("unexpected full result: url=%q slot=%d size=%d", fullURL, fullSlot, fullSz)
	}

	incURL, base, end, _, err := resolveSnapshotKind(ctx, srv.URL, "incremental")
	if err != nil {
		t.Fatalf("resolve incremental 303 redirect failed: %v", err)
	}
	if base != 88000 || end != 88500 || !strings.Contains(incURL, "token=xyz") {
		t.Fatalf("unexpected inc result: url=%q base=%d end=%d", incURL, base, end)
	}
}

func TestIncrementalFinderPrefersIncOnlyFreshMirrorTestsIncURLAndUsesPeerCache(t *testing.T) {
	clearPeerCacheForTest()
	payloadSlow := bytes.Repeat([]byte("S"), 256*1024)
	payloadFast := bytes.Repeat([]byte("F"), 256*1024)

	// Peer 1: hosts BOTH full and incremental, slightly staler incremental end (1000..1100), slow IncURL, fast FullURL.
	var peer1FullGets, peer1IncGets atomic.Int32
	peer1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/snapshot.tar.zst":
			http.Redirect(w, r, "/snapshot-1000-FullHash1.tar.zst", http.StatusFound)
		case "/incremental-snapshot.tar.zst":
			http.Redirect(w, r, "/incremental-snapshot-1000-1100-Inc1.tar.zst", http.StatusFound)
		case "/snapshot-1000-FullHash1.tar.zst":
			if r.Method == http.MethodGet {
				peer1FullGets.Add(1)
			}
			serveRangePayload(w, r, payloadFast, 0)
		case "/incremental-snapshot-1000-1100-Inc1.tar.zst":
			if r.Method == http.MethodGet {
				peer1IncGets.Add(1)
			}
			serveRangePayload(w, r, payloadSlow, 40*time.Millisecond)
		default:
			http.NotFound(w, r)
		}
	}))
	defer peer1.Close()

	// Peer 2: incremental-only mirror (FullSlot == 0 / 404 on full), freshest IncSlot=1500, fast IncURL (< 256 KiB small payload!).
	var peer2IncGets atomic.Int32
	peer2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/incremental-snapshot.tar.zst":
			http.Redirect(w, r, "/incremental-snapshot-1000-1500-Inc2.tar.zst", http.StatusFound)
		case "/incremental-snapshot-1000-1500-Inc2.tar.zst":
			if r.Method == http.MethodGet {
				peer2IncGets.Add(1)
			}
			serveRangePayload(w, r, payloadFast, 0)
		default:
			http.NotFound(w, r)
		}
	}))
	defer peer2.Close()

	var clusterNodesCalls atomic.Int32
	clusterSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     any    `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		var res any
		switch req.Method {
		case "getSlot":
			res = 1550
		case "getClusterNodes":
			clusterNodesCalls.Add(1)
			res = []map[string]any{
				{"rpc": strings.TrimPrefix(peer1.URL, "http://"), "version": "3.1.0"},
				{"rpc": strings.TrimPrefix(peer2.URL, "http://"), "version": "3.1.0"},
			}
		default:
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": res})
	}))
	defer clusterSrv.Close()

	snapCfg := DefaultSnapshotConfig()
	snapCfg.RPCAddresses = []string{clusterSrv.URL}
	snapCfg.Stage1WarmKiB = 32
	snapCfg.Stage1WindowKiB = 64
	snapCfg.Stage1Windows = 2
	snapCfg.Stage2WarmSec = 0
	snapCfg.Stage2MeasureSec = 1
	snapCfg.MinNodeVersion = "3.0.0"

	// 1) Full discovery populates peer cache (clusterNodesCalls == 1).
	info, err := GetSnapshotURLWithInfo(context.Background(), snapCfg)
	if err != nil {
		t.Fatalf("GetSnapshotURLWithInfo failed: %v", err)
	}
	if info.Slot != 1000 {
		t.Fatalf("full slot = %d, want 1000", info.Slot)
	}
	if clusterNodesCalls.Load() != 1 {
		t.Fatalf("clusterNodesCalls = %d, want 1", clusterNodesCalls.Load())
	}

	// 2) Trigger incremental fallback (point fullSnapshotURL at unrelated closed host so same-source skips):
	//    Must hit peer cache WITHOUT calling getClusterNodes a second time,
	//    must NOT filter out inc-only peer2 (FullSlot==0),
	//    and must select fresher+faster peer2 while testing IncURL (never FullURL for inc!).
	beforeFullGets := peer1FullGets.Load()
	incURL, base, end, err := GetIncrementalSnapshotURL("http://127.0.0.1:1/snapshot-1000-X.tar.zst", 1550, 1000, snapCfg)
	if err != nil {
		t.Fatalf("GetIncrementalSnapshotURL failed: %v", err)
	}
	if base != 1000 || end != 1500 {
		t.Fatalf("selected incremental base=%d end=%d, want 1000..1500", base, end)
	}
	if !strings.HasPrefix(incURL, peer2.URL) {
		t.Fatalf("expected inc-only peer2 %s, got %s", peer2.URL, incURL)
	}
	if clusterNodesCalls.Load() != 1 {
		t.Fatalf("expected peer cache hit with 0 extra getClusterNodes calls, got total=%d", clusterNodesCalls.Load())
	}
	if peer2IncGets.Load() == 0 {
		t.Fatalf("expected Range sample on peer2 IncURL")
	}
	if peer1FullGets.Load() != beforeFullGets {
		t.Fatalf("incremental triage must not download peer1 FullURL")
	}
}

func serveRangePayload(w http.ResponseWriter, r *http.Request, data []byte, delay time.Duration) {
	if delay > 0 && r.Method == http.MethodGet {
		time.Sleep(delay)
	}
	w.Header().Set("Accept-Ranges", "bytes")
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		w.WriteHeader(http.StatusOK)
		return
	}
	if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
		parts := strings.Split(strings.TrimPrefix(rng, "bytes="), "-")
		start, _ := strconv.Atoi(parts[0])
		end := len(data) - 1
		if len(parts) > 1 && parts[1] != "" {
			if e, err := strconv.Atoi(parts[1]); err == nil && e < end {
				end = e
			}
		}
		if start >= len(data) {
			http.Error(w, fmt.Sprintf("range %d >= %d", start, len(data)), http.StatusRequestedRangeNotSatisfiable)
			return
		}
		slice := data[start : end+1]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func clearPeerCacheForTest() {
	peerCacheMu.Lock()
	peerCache = make(map[string]cachedPeerEntry)
	peerCacheMu.Unlock()
}

func TestSampleSustainedSpeedHandlesFastLinksOver64MiB(t *testing.T) {
	// Stream 160 MiB on GET Range > 64 MiB so fast links finish the 64 MiB warmup
	// cap quickly and still enter Stage 2 measurement cleanly instead of EOF'ing in warmup.
	payload := bytes.Repeat([]byte("A"), 160<<20)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serveRangePayload(w, r, payload, 0)
	}))
	defer srv.Close()

	s2 := sampleSustainedSpeed(context.Background(), srv.URL+"/snapshot.tar.zst", int64(len(payload)), 3*time.Second, 1*time.Second)
	if s2.Err != "" || s2.ConnFail || s2.AvgMBs <= 0 {
		t.Fatalf("expected valid Stage 2 speed on >64MiB stream, got %+v", s2)
	}
}

func BenchmarkSnapshotFinderConcurrentVsSequential(b *testing.B) {
	const numNodes = 16
	servers := make([]*httptest.Server, 0, numNodes)
	nodes := make([]snaprpc.RPCNode, 0, numNodes)
	for i := 0; i < numNodes; i++ {
		idx := i
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(15 * time.Millisecond)
			switch r.URL.Path {
			case "/snapshot.tar.zst":
				http.Redirect(w, r, fmt.Sprintf("/snapshot-%d-FullHash%d.tar.zst", 50000+idx, idx), http.StatusFound)
			case "/incremental-snapshot.tar.zst":
				http.Redirect(w, r, fmt.Sprintf("/incremental-snapshot-%d-%d-IncHash%d.tar.zst", 50000+idx, 50500+idx, idx), http.StatusFound)
			default:
				http.NotFound(w, r)
			}
		}))
		servers = append(servers, srv)
		nodes = append(nodes, snaprpc.RPCNode{Address: srv.URL, Version: "3.1.8"})
	}
	b.Cleanup(func() {
		for _, srv := range servers {
			srv.Close()
		}
	})

	cfg := DefaultSnapshotConfig().toInternalConfig("")
	cfg.MaxRTTMs = 500
	cfg.MinNodeVersion = "3.0.0"

	b.Run("concurrent_zst_first", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			res, _, _, _ := evaluateNodesFast(context.Background(), nodes, cfg, 50600)
			if len(res) != numNodes {
				b.Fatalf("got %d results, want %d", len(res), numNodes)
			}
		}
	})

	b.Run("legacy_sequential_head", func(b *testing.B) {
		client := &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
		for i := 0; i < b.N; i++ {
			found := 0
			for _, n := range nodes {
				for _, p := range append(probeFullPaths, probeIncPaths...) {
					resp, err := client.Head(n.Address + p)
					if err == nil {
						_ = resp.Body.Close()
						if isRedirectStatus(resp.StatusCode) && p == "/snapshot.tar.zst" {
							found++
						}
					}
				}
			}
			if found != numNodes {
				b.Fatalf("found %d nodes, want %d", found, numNodes)
			}
		}
	})
}
