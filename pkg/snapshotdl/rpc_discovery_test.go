package snapshotdl

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	snaprpc "github.com/Overclock-Validator/solana-snapshot-finder-go/pkg/rpc"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func handleRPCTestRequest(t *testing.T, r *http.Request) string {
	t.Helper()
	require.Equal(t, snapshotHTTPUserAgent, r.Header.Get("User-Agent"))
	var req struct {
		Method string `json:"method"`
	}
	require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
	return req.Method
}

func TestFetchClusterReferenceSlotAndUserAgent(t *testing.T) {
	// Verifies RPC WAF rejection of default Go-http-client while allowing
	// mithril/snapshot-dl User-Agent, plus multi-RPC highest-slot selection.
	wafRPC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.Header.Get("User-Agent"), "Go-http-client") || r.Header.Get("User-Agent") != snapshotHTTPUserAgent {
			http.Error(w, "error code: 1010", http.StatusForbidden)
			return
		}
		method := handleRPCTestRequest(t, r)
		require.Equal(t, "getSlot", method)
		_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","result":500123,"id":1}`)
	}))
	defer wafRPC.Close()

	laggingRPC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = handleRPCTestRequest(t, r)
		_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","result":500100,"id":1}`)
	}))
	defer laggingRPC.Close()

	downRPC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "rate limited", http.StatusTooManyRequests)
	}))
	defer downRPC.Close()

	slot, best, err := fetchClusterReferenceSlot(context.Background(), []string{downRPC.URL, laggingRPC.URL, wafRPC.URL})
	require.NoError(t, err)
	require.Equal(t, 500123, slot)
	require.Equal(t, wafRPC.URL, best)
}

func TestFetchClusterSnapshotNodesUnionAndOnlyKnown(t *testing.T) {
	pk1 := solana.NewWallet().PublicKey()
	pk2 := solana.NewWallet().PublicKey()
	pk3 := solana.NewWallet().PublicKey()

	rpc1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = handleRPCTestRequest(t, r)
		resp := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"result":[
			{"pubkey":%q,"rpc":"10.0.0.1:8899","version":"3.1.8"},
			{"pubkey":%q,"rpc":"10.0.0.2:8899","version":null}
		]}`, pk1.String(), pk2.String())
		_, _ = fmt.Fprint(w, resp)
	}))
	defer rpc1.Close()

	rpc2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = handleRPCTestRequest(t, r)
		resp := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"result":[
			{"pubkey":%q,"rpc":"10.0.0.2:8899","version":"3.1.9"},
			{"pubkey":%q,"rpc":"10.0.0.3:8899","version":"3.1.10"}
		]}`, pk2.String(), pk3.String())
		_, _ = fmt.Fprint(w, resp)
	}))
	defer rpc2.Close()

	failingRPC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "forbidden", http.StatusForbidden)
	}))
	defer failingRPC.Close()

	// Unrestricted mode: union across rpc1 + rpc2 ignoring failingRPC, fills missing version for pk2.
	allNodes, err := fetchClusterSnapshotNodes(context.Background(), []string{failingRPC.URL, rpc1.URL, rpc2.URL}, nil, false)
	require.NoError(t, err)
	require.Len(t, allNodes, 3)

	versionByAddr := make(map[string]string, len(allNodes))
	for _, n := range allNodes {
		versionByAddr[n.Address] = n.Version
	}
	require.Equal(t, "3.1.8", versionByAddr["10.0.0.1:8899"])
	require.Equal(t, "3.1.9", versionByAddr["10.0.0.2:8899"])
	require.Equal(t, "3.1.10", versionByAddr["10.0.0.3:8899"])

	// OnlyKnownRPC mode via discoverSnapshotRPCNodes unites known peers across multiple RPCs.
	known := map[solana.PublicKey]struct{}{pk1: {}, pk3: {}}
	knownNodes, err := fetchClusterSnapshotNodes(context.Background(), []string{rpc1.URL, rpc2.URL}, known, true)
	require.NoError(t, err)
	require.Len(t, knownNodes, 2)
}

func TestGetSnapshotCandidatesWithInfoMultiFallback(t *testing.T) {
	payload := make([]byte, 256*1024)
	newSnapServer := func(slot int, hash string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			require.Equal(t, snapshotHTTPUserAgent, r.Header.Get("User-Agent"))
			switch r.URL.Path {
			case "/snapshot.tar.zst":
				target := fmt.Sprintf("/snapshot-%d-%s.tar.zst", slot, hash)
				if r.Method == http.MethodHead {
					http.Redirect(w, r, target, http.StatusSeeOther)
					return
				}
			case fmt.Sprintf("/snapshot-%d-%s.tar.zst", slot, hash):
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
				w.Header().Set("Accept-Ranges", "bytes")
				if r.Method == http.MethodHead {
					w.WriteHeader(http.StatusOK)
					return
				}
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload)
				return
			case "/incremental-snapshot.tar.zst":
				target := fmt.Sprintf("/incremental-snapshot-%d-%d-%s.tar.zst", slot, slot+5, hash)
				if r.Method == http.MethodHead {
					http.Redirect(w, r, target, http.StatusSeeOther)
					return
				}
			case fmt.Sprintf("/incremental-snapshot-%d-%d-%s.tar.zst", slot, slot+5, hash):
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
				w.Header().Set("Accept-Ranges", "bytes")
				if r.Method == http.MethodHead {
					w.WriteHeader(http.StatusOK)
					return
				}
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(payload)
				return
			}
			http.NotFound(w, r)
		}))
	}

	s1 := newSnapServer(1000, "HASH1")
	defer s1.Close()
	s2 := newSnapServer(1000, "HASH2")
	defer s2.Close()

	pk := solana.NewWallet().PublicKey()
	rpcSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		switch handleRPCTestRequest(t, r) {
		case "getSlot":
			_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","result":1010,"id":1}`)
		case "getClusterNodes":
			addr1 := strings.TrimPrefix(s1.URL, "http://")
			addr2 := strings.TrimPrefix(s2.URL, "http://")
			resp := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"result":[
				{"pubkey":%q,"rpc":%q,"version":"3.1.8"},
				{"pubkey":%q,"rpc":%q,"version":"3.1.8"}
			]}`, pk.String(), addr1, pk.String(), addr2)
			_, _ = fmt.Fprint(w, resp)
		}
	}))
	defer rpcSrv.Close()

	cfg := DefaultSnapshotConfig()
	cfg.RPCAddresses = []string{rpcSrv.URL}
	cfg.MinNodeVersion = "3.1.8"
	cfg.Stage1WarmKiB = 8
	cfg.Stage1WindowKiB = 8
	cfg.Stage1Windows = 1
	cfg.Stage2WarmSec = 0
	cfg.Stage2MeasureSec = 0
	cfg.Stage2MinRatio = 0
	cfg.Stage2MinAbsMBs = 0.001
	cfg.MaxSnapshotURLAttempts = 2

	testCtx := WithAllowedPrivateHosts(context.Background(), s1.URL, s2.URL)
	candidates, err := GetSnapshotCandidatesWithInfo(testCtx, cfg)
	require.NoError(t, err)
	require.Len(t, candidates, 2)
}

func TestProbe405FallbackAnd3xxRedirectChase(t *testing.T) {
	// Case 1: HEAD 405 -> GET Range: bytes=0-0 -> 302 to versioned snapshot.
	// Must return versioned URL in 1 RTT without leaking the 302 HTML body size (55B) into sizeHint.
	var redirectSrv *httptest.Server
	redirectSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/snapshot.tar.zst" {
			if r.Method == http.MethodHead {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			http.Redirect(w, r, "/snapshot-12345-ABCD1234.tar.zst", http.StatusFound)
			return
		}
		http.NotFound(w, r)
	}))
	defer redirectSrv.Close()

	resolvedURL, baseSlot, slot, sizeHint, err := resolveSnapshotKind(context.Background(), redirectSrv.URL, "full")
	require.NoError(t, err)
	require.Equal(t, redirectSrv.URL+"/snapshot-12345-ABCD1234.tar.zst", resolvedURL)
	require.Equal(t, 0, baseSlot)
	require.Equal(t, 12345, slot)
	require.LessOrEqual(t, sizeHint, int64(0), "302 HTML body size must never leak into sizeHint")

	// Case 2: Unversioned 302 -> 206 partial content parses total size from Content-Range.
	chaseSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/snapshot.tar.zst":
			http.Redirect(w, r, "/latest-full-alias", http.StatusFound)
		case "/latest-full-alias":
			if r.Method == http.MethodHead {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			w.Header().Set("Content-Disposition", `attachment; filename="snapshot-12345-ABCD1234.tar.zst"`)
			w.Header().Set("Content-Range", "bytes 0-0/4096")
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte{0})
		default:
			http.NotFound(w, r)
		}
	}))
	defer chaseSrv.Close()

	resolvedURL, baseSlot, slot, sizeHint, err = resolveSnapshotKind(context.Background(), chaseSrv.URL, "full")
	require.NoError(t, err)
	require.Equal(t, chaseSrv.URL+"/latest-full-alias", resolvedURL)
	require.Equal(t, 12345, slot)
	require.Equal(t, int64(4096), sizeHint)
}

func TestStage2MeasurementDeadlineOnStalledPeer(t *testing.T) {
	stalledSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(make([]byte, 32*1024))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
	}))
	defer stalledSrv.Close()

	start := time.Now()
	s2 := sampleSustainedSpeed(context.Background(), stalledSrv.URL+"/snapshot-100-stall.tar.zst", 64<<20, 100*time.Millisecond, 300*time.Millisecond)
	elapsed := time.Since(start)
	require.Less(t, elapsed, 2*time.Second, "stalled peer should terminate near measurement deadline, not wait for HTTP client timeout")
	require.NotEmpty(t, s2.Err, "stalled Stage 2 peer must report timeout/read error")
}

func TestEvaluateNodesFastFallsBackFrom405ZstToBz2(t *testing.T) {
	// Models Solana validator JSON-RPC routers where /snapshot.tar.zst returns 405
	// ("POST or OPTIONS is required") while /snapshot.tar.bz2 303-redirects to .tar.zst.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/snapshot.tar.zst", "/incremental-snapshot.tar.zst":
			http.Error(w, "Used HTTP Method is not allowed. POST or OPTIONS is required", http.StatusMethodNotAllowed)
		case "/snapshot.tar.bz2":
			http.Redirect(w, r, "/snapshot-50000-HashFull.tar.zst", http.StatusSeeOther)
		case "/incremental-snapshot.tar.bz2":
			http.Redirect(w, r, "/incremental-snapshot-50000-50500-HashInc.tar.zst", http.StatusSeeOther)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := DefaultSnapshotConfig().toInternalConfig("")
	cfg.MaxRTTMs = 500
	cfg.MinNodeVersion = "3.0.0"

	results, _, _, _ := evaluateNodesFast(context.Background(), []snaprpc.RPCNode{{
		Address: srv.URL,
		Version: "4.5.0",
	}}, cfg, 50600)
	require.Len(t, results, 1)
	require.Equal(t, int64(50000), results[0].FullSlot)
	require.Equal(t, int64(50000), results[0].IncBase)
	require.Equal(t, int64(50500), results[0].IncSlot)
	require.True(t, results[0].IncUsable)
}

func TestRedirectSSRFAndBlacklistEnforcement(t *testing.T) {
	ctx := context.Background()
	pubOrigin, _ := url.Parse("https://snapshot-peer.example.com/snapshot.tar.zst")
	for _, target := range []string{
		"http://169.254.169.254/latest/meta-data/",
		"http://127.0.0.1:8899/snapshot-1-abc.tar.zst",
		"http://10.0.0.5:8899/snapshot-1-abc.tar.zst",
		"file:///etc/passwd",
	} {
		u, err := url.Parse(target)
		require.NoError(t, err)
		require.Error(t, ValidateSnapshotURLTransition(ctx, pubOrigin, u), "target %s should be blocked", target)
	}
	sameLoop, _ := url.Parse("http://127.0.0.1:8899/snapshot.tar.zst")
	sameTarget, _ := url.Parse("http://127.0.0.1:8899/snapshot-100-ABC.tar.zst")
	require.NoError(t, ValidateSnapshotURLTransition(ctx, sameLoop, sameTarget))

	bl := newSnapshotNodeBlacklist([]string{"evil-cdn.example.com"})
	in := []snaprpc.NodeResult{
		{RPC: "https://trusted.example.com:8899", FullURL: "https://evil-cdn.example.com/snapshot-1-X.tar.zst"},
		{RPC: "https://known.example.com:8899", FullURL: "https://other-host.example.com/snapshot-1-X.tar.zst"},
		{RPC: "https://known.example.com:8899", FullURL: "https://known.example.com:8899/snapshot-1-X.tar.zst"},
	}
	out, skipped := filterSnapshotNodeResults(in, bl, true)
	require.Equal(t, 2, skipped)
	require.Len(t, out, 1)
	require.Equal(t, "https://known.example.com:8899/snapshot-1-X.tar.zst", out[0].FullURL)
}

func TestGetSlotMedianOutlierResistance(t *testing.T) {
	makeSlotRPC := func(slot uint64) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = handleRPCTestRequest(t, r)
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","result":%d,"id":1}`, slot)
		}))
	}
	r1 := makeSlotRPC(1000)
	defer r1.Close()
	r2 := makeSlotRPC(1005)
	defer r2.Close()
	rRogue := makeSlotRPC(999999999)
	defer rRogue.Close()

	gotSlot, _, err := fetchClusterReferenceSlot(context.Background(), []string{r1.URL, r2.URL, rRogue.URL})
	require.NoError(t, err)
	require.Equal(t, 1005, gotSlot)
}

func TestSafeRedirectPolicyChainAndDialSSRF(t *testing.T) {
	// 1. Private -> public -> private multi-hop chain must be blocked even though via[0] is private.
	hop0, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:8899/snapshot.tar.zst", nil)
	hop1, _ := http.NewRequest(http.MethodGet, "https://8.8.8.8/snapshot.tar.zst", nil)
	hop2, _ := http.NewRequest(http.MethodGet, "http://169.254.169.254/latest/meta-data/", nil)
	err := SafeRedirectPolicy(hop2, []*http.Request{hop0, hop1})
	require.Error(t, err)
	require.Contains(t, err.Error(), "blocked")

	// 2. Public origin -> unresolvable NXDOMAIN host must fail closed.
	pubOrigin, _ := url.Parse("https://8.8.8.8/snapshot.tar.zst")
	nxTarget, _ := url.Parse("https://nonexistent.invalid./snapshot-1-abc.tar.zst")
	err = ValidateSnapshotURLTransition(context.Background(), pubOrigin, nxTarget)
	require.Error(t, err)
	require.Contains(t, err.Error(), "blocked")

	// 3. Dial-time enforcement blocks loopback / metadata / RFC1918 when public-only dial is active.
	dialFn := SafeSnapshotDialContext(&net.Dialer{Timeout: 500 * time.Millisecond})
	pubCtx := WithPublicDialOnly(context.Background())
	for _, blocked := range []string{"127.0.0.1:8899", "localhost:8899", "169.254.169.254:80", "[::1]:8899"} {
		conn, derr := dialFn(pubCtx, "tcp", blocked)
		if conn != nil {
			_ = conn.Close()
		}
		require.Error(t, derr, "expected dial to %s to be blocked", blocked)
		require.Contains(t, derr.Error(), "blocked dial")
	}

	// 4. ContextForSnapshotURL marks public targets as public-only, while explicit direct loopback stays allowed,
	//    and an allowed-private policy permits configured private endpoints while forcing unapproved ones public-only.
	require.True(t, IsPublicDialOnly(ContextForSnapshotURL(context.Background(), "https://8.8.8.8/snapshot.tar.zst")))
	require.False(t, IsPublicDialOnly(ContextForSnapshotURL(context.Background(), "http://127.0.0.1:8899/snapshot.tar.zst")))
	policyCtx := WithAllowedPrivateHosts(context.Background(), "http://10.0.0.5:8899")
	require.False(t, IsPublicDialOnly(ContextForSnapshotURL(policyCtx, "http://10.0.0.5:8899/snapshot.tar.zst")))
	require.True(t, IsPublicDialOnly(ContextForSnapshotURL(policyCtx, "http://127.0.0.1:8899/snapshot.tar.zst")))

	// 5. Non-public origin redirecting cross-host to a public host upgrades *req to public-only
	// so follow-up dial attempts to private/loopback IPs are blocked.
	rebindTarget, _ := http.NewRequest(http.MethodGet, "http://8.8.8.8/snapshot-100-ABC.tar.zst", nil)
	require.NoError(t, SafeRedirectPolicy(rebindTarget, []*http.Request{hop0}))
	require.True(t, IsPublicDialOnly(rebindTarget.Context()))
	_, derr := dialFn(rebindTarget.Context(), "tcp", "127.0.0.1:8899")
	require.Error(t, derr)
	require.Contains(t, derr.Error(), "blocked dial")
}

func TestStaticUnversionedFullExemptFromSlotThreshold(t *testing.T) {
	body := make([]byte, 512*1024)
	serveStatic := func(withDisp bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/snapshot.tar.zst" {
				http.NotFound(w, r)
				return
			}
			if withDisp {
				w.Header().Set("Content-Disposition", `attachment; filename="snapshot-1-OldHash.tar.zst"`)
			}
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(body)))
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write(body)
			}
		}))
	}
	unversionedSrv := serveStatic(false)
	defer unversionedSrv.Close()
	oldSlot1Srv := serveStatic(true)
	defer oldSlot1Srv.Close()

	cfg := DefaultSnapshotConfig().toInternalConfig("")
	cfg.MaxRTTMs = 500
	cfg.FullThreshold = 100000
	cfg.Stage1WarmKiB = 0
	cfg.Stage1WindowKiB = 64
	cfg.Stage1Windows = 1
	cfg.Stage2WarmSec = 0
	cfg.Stage2MeasureSec = 1
	cfg.Stage2MinRatio = 0

	results, stats, sizeHints, unversionedStatic := evaluateNodesFast(context.Background(), []snaprpc.RPCNode{
		{Address: unversionedSrv.URL, Version: "999.0.0-configured", IsStatic: true},
		{Address: oldSlot1Srv.URL, Version: "999.0.0-configured", IsStatic: true},
	}, cfg, 500000000)
	require.Len(t, results, 2)
	require.True(t, unversionedStatic[normalizeHTTPBase(unversionedSrv.URL)])
	require.False(t, unversionedStatic[normalizeHTTPBase(oldSlot1Srv.URL)])

	best, _ := rankFullNodesFast(context.Background(), results, cfg, stats, 500000000, sizeHints, unversionedStatic, nil)
	require.Equal(t, []string{normalizeHTTPBase(unversionedSrv.URL)}, best)
}

func TestSnapshotDLURLSafetyAndSlotValidation(t *testing.T) {
	// probeTCPConnect blocks unapproved private/RFC6598 targets when policy is attached,
	// while allowing explicitly approved private hosts.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()
	go func() {
		for {
			c, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			_ = c.Close()
		}
	}()

	policyCtx := WithAllowedPrivateHosts(context.Background(), "http://10.0.0.5:8899")
	_, ok := probeTCPConnect(policyCtx, "http://"+ln.Addr().String(), 500)
	require.False(t, ok, "unapproved loopback address must be blocked under WithAllowedPrivateHosts")
	_, ok = probeTCPConnect(policyCtx, "http://100.64.0.1:8899", 500)
	require.False(t, ok, "RFC 6598 100.64.0.0/10 address must be blocked")

	allowedCtx := WithAllowedPrivateHosts(context.Background(), "http://"+ln.Addr().String())
	_, ok = probeTCPConnect(allowedCtx, "http://"+ln.Addr().String(), 500)
	require.True(t, ok, "explicitly allowlisted private host must succeed TCP probe")

	// OnlyKnownRPC bypasses peerCache and redirect policy blocks unauthorized cross-host redirects.
	clearPeerCacheForTest()
	scRestricted := DefaultSnapshotConfig()
	scRestricted.OnlyKnownRPC = true
	rememberSnapshotPeers(scRestricted, []snaprpc.NodeResult{{RPC: "http://1.2.3.4:8899", FullSlot: 10}}, 0)
	require.Nil(t, lookupCachedSnapshotPeers(scRestricted))

	scRedirect := DefaultSnapshotConfig()
	scRedirect.NodeBlacklist = []string{"evil-cdn.example.com"}
	scRedirect.OnlyKnownRPC = true
	scRedirect.RPCAddresses = []string{"https://trusted.example.com:8899"}
	redCtx := WithSnapshotDownloadRedirectPolicy(context.Background(), scRedirect)
	origin, _ := url.Parse("https://trusted.example.com:8899/snapshot.tar.zst")
	sameOriginTarget, _ := url.Parse("https://trusted.example.com:8899/snapshot-10-X.tar.zst")
	require.NoError(t, ValidateSnapshotURLTransition(redCtx, origin, sameOriginTarget))
	blackTarget, _ := url.Parse("https://evil-cdn.example.com/snapshot-10-X.tar.zst")
	require.ErrorContains(t, ValidateSnapshotURLTransition(redCtx, origin, blackTarget), "blacklisted")
	blackDotTarget, _ := url.Parse("https://evil-cdn.example.com./snapshot-10-X.tar.zst")
	require.ErrorContains(t, ValidateSnapshotURLTransition(redCtx, origin, blackDotTarget), "blacklisted")
	unknownTarget, _ := url.Parse("https://random-cdn.example.com/snapshot-10-X.tar.zst")
	require.ErrorContains(t, ValidateSnapshotURLTransition(redCtx, origin, unknownTarget), "only_known_rpc")

	// Secret credentials and query tokens never leak into RPC or failover errors.
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "upstream SECRET_BODY_LEAK", http.StatusBadGateway)
	}))
	defer errSrv.Close()
	uErr, perr := url.Parse(errSrv.URL)
	require.NoError(t, perr)
	secretEndpoint := fmt.Sprintf("http://user:pass@%s/v1/SECRET_PATH?api-key=TOPSECRET123", uErr.Host)
	_, _, slotErr := fetchClusterReferenceSlot(context.Background(), []string{secretEndpoint})
	require.Error(t, slotErr)
	require.NotContains(t, slotErr.Error(), "TOPSECRET123")
	require.NotContains(t, slotErr.Error(), "SECRET_PATH")
	require.NotContains(t, slotErr.Error(), "SECRET_BODY_LEAK")
	require.NotContains(t, slotErr.Error(), "pass")

	// JSON null getSlot is rejected, numeric 0 is accepted, and same-slot tie prefers lowest RTT.
	nullRPC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","result":null,"id":1}`)
	}))
	defer nullRPC.Close()
	_, _, err = fetchClusterReferenceSlot(context.Background(), []string{nullRPC.URL})
	require.ErrorContains(t, err, "null")

	zeroRPC := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","result":0,"id":1}`)
	}))
	defer zeroRPC.Close()
	gotZero, _, err := fetchClusterReferenceSlot(context.Background(), []string{zeroRPC.URL})
	require.NoError(t, err)
	require.Zero(t, gotZero)

	slowTie := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(60 * time.Millisecond)
		_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","result":777,"id":1}`)
	}))
	defer slowTie.Close()
	fastTie := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","result":777,"id":1}`)
	}))
	defer fastTie.Close()
	gotSlot, chosenEp, err := fetchClusterReferenceSlot(context.Background(), []string{slowTie.URL, fastTie.URL})
	require.NoError(t, err)
	require.Equal(t, 777, gotSlot)
	require.Equal(t, fastTie.URL, chosenEp, "2-RPC same-slot tie must choose lowest-RTT endpoint")
}
