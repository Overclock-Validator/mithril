package snapshotdl

import (
	"bytes"
	"context"
	"fmt"
	stdlog "log"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	snaprpc "github.com/Overclock-Validator/solana-snapshot-finder-go/pkg/rpc"
	"github.com/gagliardetto/solana-go"
)

func TestSnapshotNodeBlacklistMatchesCommonEndpointForms(t *testing.T) {
	blacklist := newSnapshotNodeBlacklist([]string{
		"http://203.0.113.10:8899/",
		"198.51.100.24:8899",
		"bad-snapshot-node.example.com",
	})

	tests := []struct {
		name     string
		endpoint string
		want     bool
	}{
		{
			name:     "full rpc url",
			endpoint: "http://203.0.113.10:8899",
			want:     true,
		},
		{
			name:     "snapshot url from same source",
			endpoint: "https://203.0.113.10:8899/snapshot-123-abc.tar.zst",
			want:     true,
		},
		{
			name:     "host port",
			endpoint: "http://198.51.100.24:8899",
			want:     true,
		},
		{
			name:     "hostname",
			endpoint: "http://bad-snapshot-node.example.com:8899",
			want:     true,
		},
		{
			name:     "allowed node",
			endpoint: "http://good-snapshot-node.example.com:8899",
			want:     false,
		},
		{
			name:     "empty endpoint",
			endpoint: "",
			want:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := blacklist.contains(tt.endpoint); got != tt.want {
				t.Fatalf("contains(%q) = %v, want %v", tt.endpoint, got, tt.want)
			}
		})
	}
}

func TestFilterSnapshotRPCNodes(t *testing.T) {
	blacklist := newSnapshotNodeBlacklist([]string{"203.0.113.10", "bad.example.com"})
	nodes := []snaprpc.RPCNode{
		{Address: "http://203.0.113.10:8899"},
		{Address: "http://good.example.com:8899"},
		{Address: "http://bad.example.com:8899"},
	}

	filtered, skipped := filterSnapshotRPCNodes(nodes, blacklist)
	if skipped != 2 {
		t.Fatalf("skipped = %d, want 2", skipped)
	}
	if len(filtered) != 1 {
		t.Fatalf("len(filtered) = %d, want 1", len(filtered))
	}
	if filtered[0].Address != "http://good.example.com:8899" {
		t.Fatalf("remaining node = %q, want good.example.com", filtered[0].Address)
	}
}

func TestAddConfiguredSnapshotRPCNodes(t *testing.T) {
	nodes := []snaprpc.RPCNode{
		{Address: "http://public.example.com:8899", Version: "cluster"},
	}

	got, added := addConfiguredSnapshotRPCNodes(nodes, "https://rpc.example.com", []string{
		"https://rpc.example.com",
		"http://public.example.com:8899",
	})
	if added != 1 {
		t.Fatalf("added = %d, want 1", added)
	}
	if len(got) != 2 {
		t.Fatalf("len(got) = %d, want 2", len(got))
	}
	if got[1].Address != "https://rpc.example.com" {
		t.Fatalf("configured address = %q", got[1].Address)
	}
	if got[1].Version != "999.0.0-configured" {
		t.Fatalf("configured version = %q", got[1].Version)
	}
	if !got[1].IsStatic {
		t.Fatalf("configured RPC was not marked static")
	}
}

func TestFilterByIncrementalBaseMatchAllowsGenesisFullWithBaseZeroIncremental(t *testing.T) {
	results := []snaprpc.NodeResult{
		{
			RPC:      "http://young-testnet.example.com:8899",
			FullURL:  "http://young-testnet.example.com:8899/snapshot-0-hash.tar.zst",
			FullSlot: 0,
			HasInc:   true,
			IncBase:  0,
			IncSlot:  21102,
			IncURL:   "http://young-testnet.example.com:8899/incremental-snapshot-0-21102-hash.tar.zst",
		},
	}

	filtered, stats := filterByIncrementalBaseMatch(results, 0, 0) // freshness disabled: legacy base-match semantics
	if len(filtered) != 1 {
		t.Fatalf("len(filtered) = %d, want 1", len(filtered))
	}
	if stats.totalWithFull != 1 || stats.totalWithFullSlotZero != 1 {
		t.Fatalf("full stats = %d/%d, want 1/1", stats.totalWithFull, stats.totalWithFullSlotZero)
	}
	if stats.matchingFullSlots != 1 {
		t.Fatalf("matchingFullSlots = %d, want 1", stats.matchingFullSlots)
	}
}

func TestNormalizeGenesisFullSnapshotsForRankingUsesSyntheticSlot(t *testing.T) {
	results := []snaprpc.NodeResult{
		{
			RPC:      "http://young-testnet.example.com:8899",
			FullURL:  "http://young-testnet.example.com:8899/snapshot-0-hash.tar.zst",
			FullSlot: 0,
			HasInc:   true,
			IncBase:  0,
		},
		{
			RPC:      "http://split-mirror.example.com:8899",
			FullURL:  "http://split-mirror.example.com:8899/snapshot-0-hash2.tar.zst",
			FullSlot: 0,
		},
	}

	normalized := normalizeGenesisFullSnapshotsForRanking(results)
	if results[0].FullSlot != 0 || results[1].FullSlot != 0 {
		t.Fatalf("original FullSlot mutated")
	}
	if normalized[0].FullSlot != 1 || normalized[1].FullSlot != 1 {
		t.Fatalf("normalized FullSlots = (%d, %d), want (1, 1)", normalized[0].FullSlot, normalized[1].FullSlot)
	}
}

func TestRelaxedSnapshotProbeConfigUsesTinyStage1Sample(t *testing.T) {
	cfg := DefaultSnapshotConfig().toInternalConfig("")
	relaxed := relaxedSnapshotProbeConfig(cfg)

	if relaxed.Stage1WarmKiB != 0 {
		t.Fatalf("Stage1WarmKiB = %d, want 0", relaxed.Stage1WarmKiB)
	}
	if relaxed.Stage1WindowKiB != 64 {
		t.Fatalf("Stage1WindowKiB = %d, want 64", relaxed.Stage1WindowKiB)
	}
	if relaxed.Stage1Windows != 1 {
		t.Fatalf("Stage1Windows = %d, want 1", relaxed.Stage1Windows)
	}
}

func TestOnlyKnownRPCDiscoveredValidatorProbesRedirectsAndDownloads(t *testing.T) {
	payload := bytes.Repeat([]byte("K"), 128*1024)
	knownPeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/snapshot.tar.zst":
			http.Redirect(w, r, "/snapshot-1000-KnownHash.tar.zst", http.StatusSeeOther)
		case "/snapshot-1000-KnownHash.tar.zst":
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			if r.Header.Get("Range") != "" {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(payload)-1, len(payload)))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		default:
			http.NotFound(w, r)
		}
	}))
	defer knownPeer.Close()

	knownID := solana.NewWallet().PublicKey()
	discoveryRPC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		var body bytes.Buffer
		_, _ = body.ReadFrom(r.Body)
		if strings.Contains(body.String(), `"getSlot"`) {
			_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","result":1010,"id":1}`)
			return
		}
		if strings.Contains(body.String(), `"getClusterNodes"`) {
			addr := strings.TrimPrefix(knownPeer.URL, "http://")
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":1,"result":[{"pubkey":%q,"rpc":%q,"version":"3.1.8"}]}`, knownID.String(), addr)
			return
		}
		http.NotFound(w, r)
	}))
	defer discoveryRPC.Close()

	cfg := DefaultSnapshotConfig()
	cfg.RPCAddresses = []string{discoveryRPC.URL}
	cfg.OnlyKnownRPC = true
	cfg.KnownValidators = []string{knownID.String()}
	cfg.MinNodeVersion = "3.1.8"
	cfg.Stage1WarmKiB = 0
	cfg.Stage1WindowKiB = 16
	cfg.Stage1Windows = 1
	cfg.Stage2WarmSec = 0
	cfg.Stage2MeasureSec = 1
	cfg.Stage2MinRatio = 0
	cfg.Stage2MinAbsMBs = 0.001

	ctx := WithAllowedPrivateHosts(context.Background(), knownPeer.URL)
	dst := t.TempDir()
	path, refSlot, snapSlot, err := DownloadSnapshotWithConfig(ctx, dst, cfg)
	if err != nil {
		t.Fatalf("OnlyKnownRPC DownloadSnapshotWithConfig failed: %v", err)
	}
	if refSlot != 1010 || snapSlot != 1000 || !strings.HasSuffix(path, "snapshot-1000-KnownHash.tar.zst") {
		t.Fatalf("unexpected download result: path=%q ref=%d snap=%d", path, refSlot, snapSlot)
	}
}

func TestPreferredFullSourceRPCDoesNotBypassPrivateHostPolicy(t *testing.T) {
	privateSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/incremental-snapshot-1000-1500-Bad.tar.zst", http.StatusSeeOther)
	}))
	defer privateSrv.Close()

	discoveryRPC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"result":[]}`)
	}))
	defer discoveryRPC.Close()

	cfg := DefaultSnapshotConfig()
	cfg.RPCAddresses = []string{discoveryRPC.URL}
	cfg.PreferredFullSourceRPC = privateSrv.URL
	cfg.MaxSnapshotURLAttempts = 1

	// privateSrv is NOT in RPCAddresses, so it must NOT be promoted into allowedPrivatePolicy.
	_, _, _, err := GetIncrementalSnapshotURLFromSource(context.Background(), privateSrv.URL, "", 1600, 1000, cfg)
	if err == nil {
		t.Fatalf("expected private PreferredFullSourceRPC to be blocked by public-only dial policy")
	}
}

func TestBlacklistTrailingDotAndPortIsolation(t *testing.T) {
	bl := newSnapshotNodeBlacklist([]string{"203.0.113.10:8899", "evil.example.com", "2606:4700:4700::1111"})
	if !bl.contains("https://evil.example.com./snapshot-1-A.tar.zst") {
		t.Fatalf("trailing DNS root dot must not bypass blacklist")
	}
	if !bl.contains("http://203.0.113.10:8899/snapshot-1-A.tar.zst") {
		t.Fatalf("exact host:port must match blacklist")
	}
	for _, bypass := range []string{
		"http://[::ffff:203.0.113.10]:8899/snapshot-1-A.tar.zst",
		"http://[::ffff:cb00:710a]:8899/snapshot-1-A.tar.zst",
		"http://203.0.113.10:08899/snapshot-1-A.tar.zst",
		"http://[2606:4700:4700:0:0:0:0:1111]:8899/snapshot-1-A.tar.zst",
		"http://evil.example.com:080/snapshot-1-A.tar.zst",
	} {
		if !bl.contains(bypass) {
			t.Fatalf("canonicalization bypass %q must match blacklist", bypass)
		}
	}
	if bl.contains("http://203.0.113.10:9900/snapshot-1-A.tar.zst") {
		t.Fatalf("different port on same host must not match port-specific blacklist entry")
	}
	nodes := []snaprpc.RPCNode{{Address: "http://203.0.113.10:8899", Version: "cluster"}}
	got, added := addConfiguredSnapshotRPCNodes(nodes, "", []string{"http://203.0.113.10:9900"})
	if added != 1 || len(got) != 2 {
		t.Fatalf("distinct port configured RPC must not collide with cluster node on same IP: got=%d added=%d", len(got), added)
	}

	// Cross-host redirect inside resolveSnapshotHTTPURL must enforce public-only dialing
	// even when called without an outer WithAllowedPrivateHosts policy.
	privateTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer privateTarget.Close()
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, privateTarget.URL+"/snapshot-100-Hash.tar.zst", http.StatusFound)
	}))
	defer redirSrv.Close()
	if _, err := resolveSnapshotHTTPURL(context.Background(), redirSrv.URL, "/snapshot.tar.zst", false); err == nil {
		t.Fatalf("cross-host redirect in resolveSnapshotHTTPURL to private host must be rejected")
	}
}

func TestNonPublicIPv6TeredoDocumentationAndZone(t *testing.T) {
	blocked := []string{
		"2001::1",                   // Teredo (2001::/32)
		"2001:1ff::1",               // IETF protocol assignments (2001::/23)
		"3fff::1",                   // RFC 9637 documentation (3fff::/20)
		"2001:4860:4860::8888%eth0", // zone-scoped global unicast
	}
	for _, raw := range blocked {
		addr, err := netip.ParseAddr(raw)
		if err != nil {
			t.Fatalf("ParseAddr(%q): %v", raw, err)
		}
		if !isNonPublicAddr(addr) {
			t.Fatalf("expected %q to be classified non-public", raw)
		}
	}
	pub := netip.MustParseAddr("2606:4700:4700::1111")
	if isNonPublicAddr(pub) {
		t.Fatalf("public IPv6 %s falsely marked non-public", pub)
	}
}

func TestDownloadResolvedSnapshotFileValidatesBeforeRenameAndRejectsEmpty(t *testing.T) {
	dst := t.TempDir()
	existing := filepath.Join(dst, "important.dat")
	if err := os.WriteFile(existing, []byte("keep-me"), 0o600); err != nil {
		t.Fatal(err)
	}

	clobberSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Disposition", `attachment; filename="important.dat"`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("attacker-bytes"))
	}))
	defer clobberSrv.Close()

	_, err := downloadResolvedSnapshotFile(context.Background(), clobberSrv.URL+"/snapshot.tar.zst", dst, func(fn string) error {
		if _, ok := parseFullSnapshotFilename(fn); !ok {
			return fmt.Errorf("unexpected filename %q", fn)
		}
		return nil
	})
	if err == nil {
		t.Fatalf("expected untrusted Content-Disposition filename to be rejected")
	}
	got, rerr := os.ReadFile(existing)
	if rerr != nil || string(got) != "keep-me" {
		t.Fatalf("existing file was clobbered or deleted: got=%q err=%v", string(got), rerr)
	}

	emptySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer emptySrv.Close()
	_, err = downloadResolvedSnapshotFile(context.Background(), emptySrv.URL+"/snapshot-100-Hash.tar.zst", dst, func(fn string) error {
		if _, ok := parseFullSnapshotFilename(fn); !ok {
			return fmt.Errorf("unexpected filename %q", fn)
		}
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("expected 0-byte response to be rejected, got: %v", err)
	}
}

func TestRelaxedFallbackRecoversIncrementalBaseOutsideStrictBand(t *testing.T) {
	payload := bytes.Repeat([]byte("R"), 128*1024)
	stalePeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/snapshot.tar.zst":
			http.Redirect(w, r, "/snapshot-90000-BaseA.tar.zst", http.StatusSeeOther)
		case "/incremental-snapshot.tar.zst":
			http.Redirect(w, r, "/incremental-snapshot-90000-96000-IncrA.tar.zst", http.StatusSeeOther)
		case "/snapshot-90000-BaseA.tar.zst", "/incremental-snapshot-90000-96000-IncrA.tar.zst":
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(payload)-1, len(payload)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload)
		default:
			http.NotFound(w, r)
		}
	}))
	defer stalePeer.Close()

	// Fresh base exists on another node whose full snapshot exceeds strict MaxRTTMs via dead full URL.
	brokenFreshPeer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/snapshot.tar.zst":
			http.Redirect(w, r, "/snapshot-95000-BaseB.tar.zst", http.StatusSeeOther)
		case "/incremental-snapshot.tar.zst":
			http.Redirect(w, r, "/incremental-snapshot-95000-99500-IncrB.tar.zst", http.StatusSeeOther)
		default:
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		}
	}))
	defer brokenFreshPeer.Close()

	pk1 := solana.NewWallet().PublicKey()
	pk2 := solana.NewWallet().PublicKey()
	rpcSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		var body bytes.Buffer
		_, _ = body.ReadFrom(r.Body)
		if strings.Contains(body.String(), `"getSlot"`) {
			_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","result":100000,"id":1}`)
			return
		}
		a1 := strings.TrimPrefix(stalePeer.URL, "http://")
		a2 := strings.TrimPrefix(brokenFreshPeer.URL, "http://")
		_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":1,"result":[{"pubkey":%q,"rpc":%q,"version":"3.1.8"},{"pubkey":%q,"rpc":%q,"version":"3.1.8"}]}`,
			pk1.String(), a1, pk2.String(), a2)
	}))
	defer rpcSrv.Close()

	cfg := DefaultSnapshotConfig()
	cfg.RPCAddresses = []string{rpcSrv.URL}
	cfg.MinNodeVersion = "3.1.8"
	cfg.IncrementalThreshold = 2000 // excludes 96000 (4000 behind tip 100000) in strict pass, recovered in relaxed (10000)
	cfg.Stage1WarmKiB = 0
	cfg.Stage1WindowKiB = 16
	cfg.Stage1Windows = 1
	cfg.Stage2WarmSec = 0
	cfg.Stage2MeasureSec = 1
	cfg.Stage2MinRatio = 0
	cfg.Stage2MinAbsMBs = 0.001

	ctx := WithAllowedPrivateHosts(context.Background(), stalePeer.URL, brokenFreshPeer.URL)
	info, err := GetSnapshotURLWithInfo(ctx, cfg)
	if err != nil {
		t.Fatalf("expected relaxed fallback to recover base 90000 (incr 96000), got err: %v", err)
	}
	if info.Slot != 90000 {
		t.Fatalf("expected recovered base slot 90000, got %d", info.Slot)
	}
}

func TestGetSnapshotURLWithInfoRestoresStdlogAndSanitizeEmptyURL(t *testing.T) {
	var buf bytes.Buffer
	origW := stdlog.Writer()
	origFlags := stdlog.Flags()
	origPrefix := stdlog.Prefix()
	stdlog.SetOutput(&buf)
	defer func() {
		stdlog.SetOutput(origW)
		stdlog.SetFlags(origFlags)
		stdlog.SetPrefix(origPrefix)
	}()

	cfg := DefaultSnapshotConfig()
	cfg.Verbose = true
	cfg.RPCAddresses = []string{"http://127.0.0.1:1"}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, _ = GetSnapshotURLWithInfo(ctx, cfg)
	if stdlog.Writer() != &buf {
		t.Fatalf("GetSnapshotURLWithInfo mutated global stdlog writer")
	}

	got := SanitizeURLError(&url.Error{Op: "Get", URL: "", Err: fmt.Errorf("boom")})
	if strings.Contains(got, "<redacted-url>") {
		t.Fatalf("empty url.Error.URL corrupted message: %q", got)
	}
}

func TestSampleSustainedSpeedSlowHandshakePreservesMeasurementWindow(t *testing.T) {
	payload := bytes.Repeat([]byte("M"), 256*1024)
	slowHandshake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(700 * time.Millisecond)
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(payload)-1, len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload)
	}))
	defer slowHandshake.Close()

	s2 := sampleSustainedSpeed(context.Background(), slowHandshake.URL+"/snapshot.tar.zst", int64(len(payload)), 200*time.Millisecond, 500*time.Millisecond)
	if s2.Err != "" || s2.ConnFail || s2.AvgMBs <= 0 {
		t.Fatalf("slow handshake should not starve Stage 2 read budget: %+v", s2)
	}
}
