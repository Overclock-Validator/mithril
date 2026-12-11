package snapshotdl

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/solana-snapshot-finder-go/pkg/config"
	"github.com/Overclock-Validator/solana-snapshot-finder-go/pkg/rpc"
)

var (
	fullSnapshotNameRe = regexp.MustCompile(`^snapshot-(\d+)-([a-zA-Z0-9]+)\.tar\.(zst|bz2|gz|xz)$`)
	incSnapshotNameRe  = regexp.MustCompile(`^incremental-snapshot-(\d+)-(\d+)-([a-zA-Z0-9]+)\.tar\.(zst|bz2|gz|xz)$`)

	probeFullPaths = []string{
		"/snapshot.tar.zst",
		"/snapshot.tar.bz2",
		"/snapshot.tar.gz",
		"/snapshot.tar.xz",
	}
	probeIncPaths = []string{
		"/incremental-snapshot.tar.zst",
		"/incremental-snapshot.tar.bz2",
		"/incremental-snapshot.tar.gz",
		"/incremental-snapshot.tar.xz",
	}

	probeHeadTransport = &http.Transport{
		DialContext: SafeSnapshotDialContext(&net.Dialer{
			Timeout:   800 * time.Millisecond,
			KeepAlive: 15 * time.Second,
		}),
		ResponseHeaderTimeout: 1200 * time.Millisecond,
		TLSHandshakeTimeout:   800 * time.Millisecond,
		DisableKeepAlives:     false,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       30 * time.Second,
	}

	probeHeadClient = &http.Client{
		Transport: probeHeadTransport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	probeSampleTransport = &http.Transport{
		DialContext: SafeSnapshotDialContext(&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}),
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 10 * time.Second,
		DisableKeepAlives:     false,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   10,
		IdleConnTimeout:       30 * time.Second,
	}

	probeSampleClient = &http.Client{
		CheckRedirect: SafeRedirectPolicy,
		Transport:     probeSampleTransport,
	}
)

type resolvedEndpoint struct {
	URL           string
	Filename      string
	ContentLength int64
	HeadRTTMs     float64
}

func probeTCPConnect(ctx context.Context, addr string, timeoutMs int) (float64, bool) {
	if timeoutMs <= 0 {
		timeoutMs = rpc.DefaultTCPTimeoutMs
	}
	hostPort := extractAddrHostPort(addr)
	d := net.Dialer{Timeout: time.Duration(timeoutMs) * time.Millisecond}
	start := time.Now()
	conn, err := d.DialContext(ctx, "tcp", hostPort)
	if err != nil {
		return 0, false
	}
	rttMs := float64(time.Since(start).Microseconds()) / 1000.0
	_ = conn.Close()
	return rttMs, true
}

func extractAddrHostPort(raw string) string {
	if u, err := url.Parse(raw); err == nil && u.Host != "" {
		if _, _, serr := net.SplitHostPort(u.Host); serr == nil {
			return u.Host
		}
		if strings.EqualFold(u.Scheme, "https") {
			return net.JoinHostPort(u.Hostname(), "443")
		}
		return net.JoinHostPort(u.Hostname(), "80")
	}
	s := strings.TrimPrefix(strings.TrimPrefix(raw, "http://"), "https://")
	if idx := strings.IndexByte(s, '/'); idx >= 0 {
		s = s[:idx]
	}
	if _, _, err := net.SplitHostPort(s); err == nil {
		return s
	}
	return net.JoinHostPort(s, "80")
}

func filenameFromResponse(resolvedURL string, resp *http.Response) string {
	if resp != nil {
		if cd := resp.Header.Get("Content-Disposition"); cd != "" {
			if _, params, err := mime.ParseMediaType(cd); err == nil {
				if fn := strings.TrimSpace(params["filename"]); fn != "" {
					return path.Base(fn)
				}
			}
		}
	}
	u, err := url.Parse(resolvedURL)
	if err != nil {
		return path.Base(strings.SplitN(resolvedURL, "?", 2)[0])
	}
	return path.Base(u.Path)
}

func parseFullSnapshotFilename(filename string) (int64, bool) {
	m := fullSnapshotNameRe.FindStringSubmatch(filename)
	if len(m) < 2 {
		return 0, false
	}
	slot, err := strconv.ParseInt(m[1], 10, 64)
	return slot, err == nil
}

func parseIncrementalSnapshotFilename(filename string) (int64, int64, bool) {
	m := incSnapshotNameRe.FindStringSubmatch(filename)
	if len(m) < 3 {
		return 0, 0, false
	}
	base, err1 := strconv.ParseInt(m[1], 10, 64)
	end, err2 := strconv.ParseInt(m[2], 10, 64)
	return base, end, err1 == nil && err2 == nil
}

type probeStatusError struct {
	statusCode int
	msg        string
}

func (e *probeStatusError) Error() string { return e.msg }

func isProbeNotFoundErr(err error) bool {
	if err == nil {
		return false
	}
	var se *probeStatusError
	if errors.As(err, &se) {
		return se.statusCode == http.StatusNotFound ||
			se.statusCode == http.StatusGone ||
			se.statusCode == http.StatusMethodNotAllowed ||
			se.statusCode == http.StatusNotImplemented
	}
	return false
}

func isProbeAbortErr(err error) bool {
	if err == nil {
		return false
	}
	var se *probeStatusError
	if errors.As(err, &se) {
		return se.statusCode == http.StatusForbidden ||
			se.statusCode == http.StatusTooManyRequests ||
			se.statusCode >= 500
	}
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}

func isRedirectStatus(code int) bool {
	return code == http.StatusMovedPermanently ||
		code == http.StatusFound ||
		code == http.StatusSeeOther ||
		code == http.StatusTemporaryRedirect ||
		code == http.StatusPermanentRedirect
}

// resolveSnapshotHTTPURL resolves snapshot metadata following valid 3xx redirects
// (up to 3 hops if unversioned) and falling back to 1-byte Range GET on 405/501.
func resolveSnapshotHTTPURL(ctx context.Context, baseURLStr, relPath string, allowGenericStatic bool) (resolvedEndpoint, error) {
	base, err := url.Parse(baseURLStr)
	if err != nil {
		return resolvedEndpoint{}, err
	}
	target, err := url.Parse(relPath)
	if err != nil {
		return resolvedEndpoint{}, err
	}
	currURL := base.ResolveReference(target).String()
	ctx = ContextForSnapshotURL(ctx, currURL)
	var hop1RTT float64

	for hop := 0; hop < 4; hop++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodHead, currURL, nil)
		if err != nil {
			return resolvedEndpoint{}, err
		}
		req.Header.Set("User-Agent", snapshotHTTPUserAgent)
		start := time.Now()
		resp, err := probeHeadClient.Do(req)
		rttMs := float64(time.Since(start).Microseconds()) / 1000.0
		if hop == 0 {
			hop1RTT = rttMs
		}
		if err != nil {
			return resolvedEndpoint{}, err
		}

		// Fall back once to a 1-byte Range GET if the server rejects HEAD (405/501).
		if resp.StatusCode == http.StatusMethodNotAllowed || resp.StatusCode == http.StatusNotImplemented {
			_ = resp.Body.Close()
			gReq, gErr := http.NewRequestWithContext(ctx, http.MethodGet, currURL, nil)
			if gErr != nil {
				return resolvedEndpoint{}, gErr
			}
			gReq.Header.Set("User-Agent", snapshotHTTPUserAgent)
			gReq.Header.Set("Range", "bytes=0-0")
			gStart := time.Now()
			resp, err = probeHeadClient.Do(gReq)
			rttMs = float64(time.Since(gStart).Microseconds()) / 1000.0
			if hop == 0 {
				hop1RTT = rttMs
			}
			if err != nil {
				return resolvedEndpoint{}, err
			}
		}

		status := resp.StatusCode
		statusStr := resp.Status
		loc := strings.TrimSpace(resp.Header.Get("Location"))
		cl := parseTotalSizeFromContentRange(resp.Header.Get("Content-Range"))
		if cl <= 0 && status != http.StatusPartialContent && !isRedirectStatus(status) {
			cl = resp.ContentLength
		}
		fn := filenameFromResponse(currURL, resp)
		_ = resp.Body.Close()

		if isRedirectStatus(status) {
			if loc == "" {
				return resolvedEndpoint{}, fmt.Errorf("empty redirect location")
			}
			currParsed, perr := url.Parse(currURL)
			locParsed, lerr := url.Parse(loc)
			if perr != nil || lerr != nil {
				return resolvedEndpoint{}, fmt.Errorf("invalid redirect URL %q", loc)
			}
			nextParsed := currParsed.ResolveReference(locParsed)
			if verr := ValidateSnapshotURLTransition(ctx, currParsed, nextParsed); verr != nil {
				return resolvedEndpoint{}, verr
			}
			ctx = ContextForSnapshotURL(ctx, nextParsed.String())
			nextURL := nextParsed.String()
			nextFn := filenameFromResponse(nextURL, nil)
			_, isFull := parseFullSnapshotFilename(nextFn)
			_, _, isInc := parseIncrementalSnapshotFilename(nextFn)
			if isFull || isInc || allowGenericStatic {
				// Return immediately in 1 RTT for versioned redirect targets, and never
				// leak the 3xx HTML body length (e.g. 55B) into ContentLength/sizeHints.
				return resolvedEndpoint{
					URL:           nextURL,
					Filename:      nextFn,
					ContentLength: cl,
					HeadRTTMs:     hop1RTT,
				}, nil
			}
			currURL = nextURL
			continue
		}

		if status == http.StatusOK || status == http.StatusPartialContent {
			_, isFull := parseFullSnapshotFilename(fn)
			_, _, isInc := parseIncrementalSnapshotFilename(fn)
			if isFull || isInc || allowGenericStatic {
				return resolvedEndpoint{
					URL:           currURL,
					Filename:      fn,
					ContentLength: cl,
					HeadRTTMs:     hop1RTT,
				}, nil
			}
			return resolvedEndpoint{}, fmt.Errorf("200 OK without versioned snapshot filename")
		}

		return resolvedEndpoint{}, &probeStatusError{statusCode: status, msg: fmt.Sprintf("status=%s", statusStr)}
	}
	return resolvedEndpoint{}, fmt.Errorf("too many snapshot redirects from %s", currURL)
}

func parseTotalSizeFromContentRange(cr string) int64 {
	idx := strings.LastIndexByte(cr, '/')
	if idx < 0 || idx+1 >= len(cr) {
		return -1
	}
	totalStr := strings.TrimSpace(cr[idx+1:])
	if totalStr == "" || totalStr == "*" {
		return -1
	}
	n, err := strconv.ParseInt(totalStr, 10, 64)
	if err != nil || n <= 0 {
		return -1
	}
	return n
}

func probeSnapshotPathsFast(ctx context.Context, baseURL string, paths []string, perReqTimeout time.Duration, allowGenericStatic bool) (resolvedEndpoint, error) {
	var lastErr error
	for _, p := range paths {
		if ctx.Err() != nil {
			return resolvedEndpoint{}, ctx.Err()
		}
		reqCtx, cancel := context.WithTimeout(ctx, perReqTimeout)
		ep, err := resolveSnapshotHTTPURL(reqCtx, baseURL, p, allowGenericStatic)
		cancel()
		if err == nil && ep.URL != "" {
			return ep, nil
		}
		lastErr = err
		if isProbeAbortErr(err) {
			break
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no matching snapshot path")
	}
	return resolvedEndpoint{}, lastErr
}

// resolveSnapshotKind resolves either "full" or "incremental" directly against one node.
func resolveSnapshotKind(ctx context.Context, nodeRPC string, kind string) (urlStr string, baseSlot int, endSlot int, sizeBytes int64, err error) {
	paths := probeFullPaths
	if kind == "incremental" {
		paths = probeIncPaths
	}
	ep, err := probeSnapshotPathsFast(ctx, normalizeHTTPBase(nodeRPC), paths, 1500*time.Millisecond, false)
	if err != nil {
		return "", 0, 0, 0, err
	}
	if kind == "incremental" {
		b, e, ok := parseIncrementalSnapshotFilename(ep.Filename)
		if !ok {
			return "", 0, 0, 0, fmt.Errorf("invalid incremental filename %q", ep.Filename)
		}
		return ep.URL, int(b), int(e), ep.ContentLength, nil
	}
	s, ok := parseFullSnapshotFilename(ep.Filename)
	if !ok {
		return "", 0, 0, 0, fmt.Errorf("invalid full snapshot filename %q", ep.Filename)
	}
	return ep.URL, 0, int(s), ep.ContentLength, nil
}

func normalizeHTTPBase(addr string) string {
	if strings.HasPrefix(addr, "http://") || strings.HasPrefix(addr, "https://") {
		return addr
	}
	return "http://" + addr
}

// evaluateNodesFast evaluates snapshot availability across nodes with concurrent
// incremental+full .tar.zst-first HEAD probes and true single-request RTT measurement.
func evaluateNodesFast(ctx context.Context, nodes []rpc.RPCNode, cfg config.Config, defaultSlot int) ([]rpc.NodeResult, *rpc.ProbeStats, map[string]int64, map[string]bool) {
	stats := rpc.NewProbeStats()
	stats.TotalNodes = int64(len(nodes))

	if len(nodes) == 0 {
		return nil, stats, nil, nil
	}
	workers := cfg.WorkerCount
	if workers <= 0 {
		workers = 100
	}
	sem := make(chan struct{}, workers)
	var wg sync.WaitGroup
	var mu sync.Mutex
	results := make([]rpc.NodeResult, 0, len(nodes))
	sizeHints := make(map[string]int64)
	unversionedStaticFull := make(map[string]bool)

	recordResult := func(node rpc.RPCNode, r rpc.NodeResult, hasSnap, hasInc, incUsable, unversionedStatic bool, sizes ...[2]any) {
		r.Version = node.Version
		mu.Lock()
		results = append(results, r)
		if unversionedStatic && r.RPC != "" {
			unversionedStaticFull[r.RPC] = true
		}
		for _, pair := range sizes {
			u, _ := pair[0].(string)
			sz, _ := pair[1].(int64)
			if u != "" && sz > 0 {
				sizeHints[u] = sz
			}
		}
		mu.Unlock()
		stats.RecordVersion(node.Version)
		stats.RecordProbeResult(hasSnap, false, false)
		stats.RecordIncremental(hasInc, incUsable)
	}

	for _, node := range nodes {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		go func(node rpc.RPCNode) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}

			baseURL := normalizeHTTPBase(node.Address)

			if node.IsStatic {
				pCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
				defer cancel()
				res := rpc.NodeResult{RPC: baseURL}
				var incEp, fullEp resolvedEndpoint
				var incErr, fullErr error
				var pwg sync.WaitGroup
				pwg.Add(2)
				go func() {
					defer pwg.Done()
					incEp, incErr = probeSnapshotPathsFast(pCtx, baseURL, probeIncPaths, 1200*time.Millisecond, true)
				}()
				go func() {
					defer pwg.Done()
					fullEp, fullErr = probeSnapshotPathsFast(pCtx, baseURL, probeFullPaths, 1200*time.Millisecond, true)
				}()
				pwg.Wait()

				if incErr == nil && incEp.URL != "" {
					res.IncURL = incEp.URL
					res.HasInc = true
					res.IncUsable = true
					if b, s, ok := parseIncrementalSnapshotFilename(incEp.Filename); ok {
						res.IncBase = b
						res.IncSlot = s
					}
					res.Latency = incEp.HeadRTTMs
				}
				unversionedStatic := false
				if fullErr == nil && fullEp.URL != "" {
					res.FullURL = fullEp.URL
					if s, ok := parseFullSnapshotFilename(fullEp.Filename); ok {
						res.FullSlot = s
					} else {
						res.FullSlot = 1
						unversionedStatic = true
					}
					if res.Latency == 0 || fullEp.HeadRTTMs < res.Latency {
						res.Latency = fullEp.HeadRTTMs
					}
				}
				stats.RecordRTT(res.Latency)
				hasSnap := res.FullSlot > 0 || res.FullURL != "" || res.HasInc
				recordResult(node, res, hasSnap, res.HasInc, res.IncUsable, unversionedStatic,
					[2]any{incEp.URL, incEp.ContentLength},
					[2]any{fullEp.URL, fullEp.ContentLength},
				)
				return
			}

			tcpTimeout := cfg.TCPTimeoutMs
			if tcpTimeout <= 0 {
				tcpTimeout = rpc.DefaultTCPTimeoutMs
			}
			tcpRTTMs, alive := probeTCPConnect(ctx, baseURL, tcpTimeout)
			if !alive {
				stats.RecordTCPFailed()
				stats.RecordProbeResult(false, false, true)
				return
			}

			perReq := time.Duration(max(700.0, tcpRTTMs*3.5)) * time.Millisecond
			if perReq > 1500*time.Millisecond {
				perReq = 1500 * time.Millisecond
			}
			nodeCtx, cancel := context.WithTimeout(ctx, perReq*2)
			defer cancel()

			res := rpc.NodeResult{
				RPC:     baseURL,
				Latency: tcpRTTMs, // Clean TCP connect RTT baseline; updated with best valid HEAD RTT if lower/present.
			}

			var incEp, fullEp resolvedEndpoint
			var incErr, fullErr error
			var pwg sync.WaitGroup
			pwg.Add(2)
			go func() {
				defer pwg.Done()
				reqCtx, rc := context.WithTimeout(nodeCtx, perReq)
				defer rc()
				incEp, incErr = resolveSnapshotHTTPURL(reqCtx, baseURL, probeIncPaths[0], false)
			}()
			go func() {
				defer pwg.Done()
				reqCtx, rc := context.WithTimeout(nodeCtx, perReq)
				defer rc()
				fullEp, fullErr = resolveSnapshotHTTPURL(reqCtx, baseURL, probeFullPaths[0], false)
			}()
			pwg.Wait()

			// Only probe legacy .bz2/.gz/.xz paths when BOTH .tar.zst endpoints returned 404/410
			// (avoiding 3 wasted round trips on timeouts, 403, 429, or 5xx).
			if isProbeNotFoundErr(incErr) && isProbeNotFoundErr(fullErr) && nodeCtx.Err() == nil {
				var lwg sync.WaitGroup
				lwg.Add(2)
				go func() {
					defer lwg.Done()
					incEp, incErr = probeSnapshotPathsFast(nodeCtx, baseURL, probeIncPaths[1:], perReq, false)
				}()
				go func() {
					defer lwg.Done()
					fullEp, fullErr = probeSnapshotPathsFast(nodeCtx, baseURL, probeFullPaths[1:], perReq, false)
				}()
				lwg.Wait()
			}

			// Keep clean TCP RTT unless a valid HEAD completed even faster.
			if incErr == nil && incEp.HeadRTTMs > 0 && incEp.HeadRTTMs < res.Latency {
				res.Latency = incEp.HeadRTTMs
			}
			if fullErr == nil && fullEp.HeadRTTMs > 0 && fullEp.HeadRTTMs < res.Latency {
				res.Latency = fullEp.HeadRTTMs
			}
			stats.RecordRTT(res.Latency)

			if incErr == nil && incEp.URL != "" {
				if incBase, incSlot, ok := parseIncrementalSnapshotFilename(incEp.Filename); ok && incSlot > 0 {
					res.IncURL = incEp.URL
					res.IncBase = incBase
					res.IncSlot = incSlot
					res.HasInc = true
					stats.RecordIncrementalDistance(int64(defaultSlot) - incSlot)
				}
			}
			if fullErr == nil && fullEp.URL != "" {
				if fullSlot, ok := parseFullSnapshotFilename(fullEp.Filename); ok {
					res.FullURL = fullEp.URL
					res.FullSlot = fullSlot
				}
			}

			if res.HasInc && res.IncBase == res.FullSlot && (res.FullSlot > 0 || res.FullURL != "") {
				incDist := int64(defaultSlot) - res.IncSlot
				if incDist < 0 {
					incDist = -incDist
				}
				if cfg.IncrementalThreshold <= 0 || incDist < int64(cfg.IncrementalThreshold) {
					res.IncUsable = true
				}
			}

			targetSlot := res.FullSlot
			if res.HasInc && res.IncSlot > 0 {
				targetSlot = res.IncSlot
			}
			if targetSlot > 0 || (res.FullURL != "" && res.FullSlot == 0) {
				res.SlotDiff = int64(defaultSlot) - targetSlot
			}

			hasSnap := res.FullSlot > 0 || res.FullURL != "" || res.HasInc
			recordResult(node, res, hasSnap, res.HasInc, res.IncUsable, false,
				[2]any{incEp.URL, incEp.ContentLength},
				[2]any{fullEp.URL, fullEp.ContentLength},
			)
		}(node)
	}
	wg.Wait()

	sort.Slice(results, func(i, j int) bool {
		if results[i].FullSlot == 0 && results[j].FullSlot == 0 {
			return results[i].Latency < results[j].Latency
		}
		if results[i].FullSlot == 0 {
			return false
		}
		if results[j].FullSlot == 0 {
			return true
		}
		if results[i].SlotDiff != results[j].SlotDiff {
			return results[i].SlotDiff < results[j].SlotDiff
		}
		return results[i].Latency < results[j].Latency
	})

	return results, stats, sizeHints, unversionedStaticFull
}

func fastRangeSample(ctx context.Context, urlStr string, sizeHint int64, cfg config.Config) rpc.FastSample {
	ctx = ContextForSnapshotURL(ctx, urlStr)
	timeoutMS := cfg.Stage1TimeoutMS
	if timeoutMS <= 0 {
		timeoutMS = 3000
	}
	tCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMS)*time.Millisecond)
	defer cancel()

	warm := cfg.Stage1WarmKiB * 1024
	win := cfg.Stage1WindowKiB * 1024
	windows := cfg.Stage1Windows
	if windows <= 0 {
		windows = 2
	}
	total := warm + int64(windows)*win
	if sizeHint > 0 && sizeHint < total {
		total = sizeHint
		if total <= warm {
			warm = 0
		}
		if windows > 0 {
			win = maxInt64(1, (total-warm)/int64(windows))
		}
	}
	if total <= 0 {
		return rpc.FastSample{Err: "bad sample sizing"}
	}

	req, err := http.NewRequestWithContext(tCtx, http.MethodGet, urlStr, nil)
	if err != nil {
		return rpc.FastSample{Err: err.Error()}
	}
	req.Header.Set("User-Agent", snapshotHTTPUserAgent)
	req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", total-1))

	resp, err := probeSampleClient.Do(req)
	if err != nil {
		return rpc.FastSample{Timeout: errors.Is(err, context.DeadlineExceeded), Err: err.Error()}
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
		return rpc.FastSample{Err: fmt.Sprintf("status=%s", resp.Status)}
	}

	br := bufio.NewReaderSize(resp.Body, 64*1024)
	if warm > 0 {
		n, rerr := io.CopyN(io.Discard, br, warm)
		if rerr != nil && !errors.Is(rerr, io.EOF) {
			return rpc.FastSample{Timeout: errors.Is(rerr, context.DeadlineExceeded), Err: rerr.Error()}
		}
		if n == 0 && errors.Is(rerr, io.EOF) {
			return rpc.FastSample{Err: "empty response"}
		}
	}

	bps := make([]float64, 0, windows)
	for i := 0; i < windows; i++ {
		start := time.Now()
		n, rerr := io.CopyN(io.Discard, br, win)
		secs := time.Since(start).Seconds()
		if n > 0 && secs > 0 {
			bps = append(bps, float64(n)/secs)
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return rpc.FastSample{Timeout: errors.Is(rerr, context.DeadlineExceeded), Err: rerr.Error()}
		}
	}
	if len(bps) == 0 {
		return rpc.FastSample{Err: "no samples"}
	}
	sort.Float64s(bps)
	minMB := bps[0] / 1_000_000.0
	var med float64
	if len(bps)%2 == 1 {
		med = bps[len(bps)/2]
	} else {
		med = (bps[len(bps)/2-1] + bps[len(bps)/2]) / 2.0
	}
	return rpc.FastSample{
		MedianMBs: med / 1_000_000.0,
		MinMBs:    minMB,
	}
}

func stage1TriageURLs(ctx context.Context, candidates []rpc.NodeResult, pickURL func(rpc.NodeResult) string, sizeHints map[string]int64, cfg config.Config) []rpc.RankedNode {
	conc := cfg.Stage1Concurrency
	if conc <= 0 {
		conc = 24
	}
	sem := make(chan struct{}, conc)
	var wg sync.WaitGroup
	var mu sync.Mutex
	ranked := make([]rpc.RankedNode, 0, len(candidates))

	for _, c := range candidates {
		if ctx.Err() != nil {
			break
		}
		testURL := pickURL(c)
		if testURL == "" {
			continue
		}
		wg.Add(1)
		go func(cand rpc.NodeResult, target string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			sample := fastRangeSample(ctx, target, sizeHints[target], cfg)
			if sample.Timeout || sample.Err != "" || sample.MedianMBs <= 0 {
				return
			}
			mu.Lock()
			ranked = append(ranked, rpc.RankedNode{Result: cand, S1: sample})
			mu.Unlock()
		}(c, testURL)
	}
	wg.Wait()

	// Rank Stage 1 by RTT-weighted median speed so single 512 KiB jitter spikes do
	// not bury low-RTT gigabit mirrors behind high-latency burst peers before Stage 2.
	s1Score := func(rn rpc.RankedNode) float64 {
		s := rn.S1.MedianMBs
		if rn.Result.Latency > 0 {
			s /= 1.0 + (rn.Result.Latency / 150.0)
		}
		return s
	}
	sort.Slice(ranked, func(i, j int) bool {
		si, sj := s1Score(ranked[i]), s1Score(ranked[j])
		if si != sj {
			return si > sj
		}
		return ranked[i].S1.MedianMBs > ranked[j].S1.MedianMBs
	})
	return ranked
}

func stage2ConfirmURLs(ctx context.Context, ranked []rpc.RankedNode, pickURL func(rpc.NodeResult) string, sizeHints map[string]int64, cfg config.Config) []rpc.RankedNode {
	topK := cfg.Stage2TopK
	if topK <= 0 {
		topK = len(ranked)
	}
	if topK > len(ranked) {
		topK = len(ranked)
	}
	warm := time.Duration(max(0, cfg.Stage2WarmSec)) * time.Second
	measure := time.Duration(cfg.Stage2MeasureSec) * time.Second
	if measure <= 0 {
		measure = 3 * time.Second
	}

	// Collect Stage 2 sustained measurements with conc=4 so discovery finishes quickly
	// without starving peers across 8+ concurrent streams.
	passed := make([]rpc.RankedNode, 0, topK)
	measured := make([]rpc.RankedNode, 0, topK)
	sem := make(chan struct{}, 4)
	var wg sync.WaitGroup
	var mu sync.Mutex
	for i := 0; i < topK; i++ {
		if ctx.Err() != nil {
			break
		}
		rn := ranked[i]
		target := pickURL(rn.Result)
		if target == "" {
			continue
		}
		wg.Add(1)
		go func(cand rpc.RankedNode, u string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			s2 := sampleSustainedSpeed(ctx, u, sizeHints[u], warm, measure)
			if s2.ConnFail || s2.Err != "" || s2.AvgMBs <= 0 {
				return
			}
			if cfg.Stage2MinAbsMBs > 0 && s2.AvgMBs < cfg.Stage2MinAbsMBs {
				return
			}
			cand.S2 = s2
			mu.Lock()
			measured = append(measured, cand)
			if cfg.Stage2MinRatio <= 0 || cand.S1.MedianMBs <= 0 || s2.AvgMBs >= 25.0 || (s2.AvgMBs/cand.S1.MedianMBs) >= cfg.Stage2MinRatio {
				passed = append(passed, cand)
			}
			mu.Unlock()
		}(rn, target)
	}
	wg.Wait()

	out := passed
	if len(out) == 0 {
		out = measured
	}

	// Score by sustained stability (70% Min + 30% Avg) weighted against RTT so
	// stalling peers cannot outrank steady low-RTT regional mirrors.
	score := func(rn rpc.RankedNode) float64 {
		sustained := (0.7 * rn.S2.MinMBs) + (0.3 * rn.S2.AvgMBs)
		if rn.Result.Latency > 0 {
			sustained /= 1.0 + (rn.Result.Latency / 200.0)
		}
		return sustained
	}
	sort.Slice(out, func(i, j int) bool {
		si, sj := score(out[i]), score(out[j])
		if si != sj {
			return si > sj
		}
		return out[i].S2.AvgMBs > out[j].S2.AvgMBs
	})
	return out
}

func sampleSustainedSpeed(ctx context.Context, urlStr string, sizeHint int64, warm, measure time.Duration) rpc.Stage2Sample {
	ctx = ContextForSnapshotURL(ctx, urlStr)
	tCtx, cancel := context.WithTimeout(ctx, warm+measure+5*time.Second)
	defer cancel()

	// Allow up to 2 GiB range window (clamped by Content-Length when smaller)
	// so fast gigabit+ mirrors never exhaust capBytes before measurement ends.
	capBytes := int64(2 << 30)
	if sizeHint > 0 && sizeHint < capBytes {
		capBytes = sizeHint
	}
	req, err := http.NewRequestWithContext(tCtx, http.MethodGet, urlStr, nil)
	if err != nil {
		return rpc.Stage2Sample{ConnFail: true, Err: err.Error()}
	}
	req.Header.Set("User-Agent", snapshotHTTPUserAgent)
	req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", capBytes-1))

	connStart := time.Now()
	resp, err := probeSampleClient.Do(req)
	connSec := time.Since(connStart).Seconds()
	if err != nil {
		return rpc.Stage2Sample{ConnSec: connSec, ConnFail: true, Timeout: errors.Is(err, context.DeadlineExceeded), Err: err.Error()}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
		return rpc.Stage2Sample{ConnSec: connSec, ConnFail: true, Err: fmt.Sprintf("status=%s", resp.Status)}
	}
	if sizeHint <= 0 {
		if total := parseTotalSizeFromContentRange(resp.Header.Get("Content-Range")); total > 0 {
			sizeHint = total
		} else if resp.ContentLength > 0 && resp.ContentLength < capBytes {
			sizeHint = resp.ContentLength
		}
	}

	br := bufio.NewReaderSize(resp.Body, 128*1024)
	buf := make([]byte, 64*1024)

	// Strictly bound total warmup+measurement read stalls to warm + measure + 150ms
	// rather than waiting up to the 5s fallback HTTP context timeout.
	var deadlineFired atomic.Bool
	deadlineTimer := time.AfterFunc(warm+measure+150*time.Millisecond, func() {
		deadlineFired.Store(true)
		_ = resp.Body.Close()
	})
	defer deadlineTimer.Stop()

	// Drain warmup using both duration and byte cap. On large real snapshots
	// (> 256 MiB), require at least 1.5s warmup (clamped to warm) and 96 MiB so
	// short CDN/socket bursts settle before measuring; on smaller/test streams,
	// cap warmup at half the stream size (max 64 MiB) so measurement always receives bytes.
	maxWarmBytes := int64(64 << 20)
	var minWarm time.Duration
	if sizeHint == 0 || sizeHint > (256<<20) {
		maxWarmBytes = 96 << 20
		minWarm = min(warm, 1500*time.Millisecond)
	} else if sizeHint > 0 && maxWarmBytes > sizeHint/2 {
		maxWarmBytes = sizeHint / 2
	}
	if warm > 0 {
		var warmRead int64
		wStart := time.Now()
		wEnd := wStart.Add(warm)
		for time.Now().Before(wEnd) && (warmRead < maxWarmBytes || time.Since(wStart) < minWarm) && tCtx.Err() == nil {
			n, rerr := br.Read(buf)
			warmRead += int64(n)
			if rerr != nil {
				if errors.Is(rerr, io.EOF) {
					break
				}
				return rpc.Stage2Sample{ConnSec: connSec, Timeout: errors.Is(rerr, context.DeadlineExceeded), Err: rerr.Error()}
			}
		}
	}

	mStart := time.Now()
	mEnd := mStart.Add(measure)

	const bucketDur = 500 * time.Millisecond
	bStart := mStart
	var totalBytes, bBytes int64
	var buckets []float64

	for time.Now().Before(mEnd) && tCtx.Err() == nil {
		n, rerr := br.Read(buf)
		if n > 0 {
			totalBytes += int64(n)
			bBytes += int64(n)
		}
		if time.Since(bStart) >= bucketDur {
			if bs := time.Since(bStart).Seconds(); bs > 0 && bBytes > 0 {
				buckets = append(buckets, (float64(bBytes)/bs)/1_000_000.0)
			}
			bStart = time.Now()
			bBytes = 0
		}
		if rerr != nil {
			// If our measurement deadline closed resp.Body cleanly (or time elapsed), stop loop with collected bytes.
			if errors.Is(rerr, io.EOF) || !time.Now().Before(mEnd) || (deadlineFired.Load() && totalBytes > 0) {
				break
			}
			return rpc.Stage2Sample{ConnSec: connSec, Timeout: errors.Is(rerr, context.DeadlineExceeded) || deadlineFired.Load(), Err: rerr.Error()}
		}
	}
	if bs := time.Since(bStart).Seconds(); bs > 0.05 && bBytes > 0 {
		buckets = append(buckets, (float64(bBytes)/bs)/1_000_000.0)
	}
	elapsed := time.Since(mStart).Seconds()
	if elapsed <= 0 || totalBytes == 0 {
		return rpc.Stage2Sample{ConnSec: connSec, Timeout: tCtx.Err() != nil, Err: "no measured data"}
	}
	avg := (float64(totalBytes) / elapsed) / 1_000_000.0
	minB, maxB := avg, avg
	if len(buckets) > 0 {
		minB, maxB = buckets[0], buckets[0]
		for _, v := range buckets[1:] {
			if v < minB {
				minB = v
			}
			if v > maxB {
				maxB = v
			}
		}
	}
	return rpc.Stage2Sample{
		AvgMBs:  avg,
		MinMBs:  minB,
		MaxMBs:  maxB,
		ConnSec: connSec,
	}
}

func versionAllowed(version, minVersion string, allowed []string) bool {
	if len(allowed) > 0 {
		for _, a := range allowed {
			if version == a || strings.HasPrefix(version, a+".") {
				return true
			}
		}
		return false
	}
	if minVersion == "" {
		return true
	}
	return compareSemver(version, minVersion) >= 0
}

func compareSemver(v1, v2 string) int {
	p := func(v string) [3]int {
		v = strings.TrimPrefix(v, "v")
		if idx := strings.IndexAny(v, "-+"); idx >= 0 {
			v = v[:idx]
		}
		parts := strings.Split(v, ".")
		var out [3]int
		for i := 0; i < 3 && i < len(parts); i++ {
			out[i], _ = strconv.Atoi(parts[i])
		}
		return out
	}
	a, b := p(v1), p(v2)
	for i := 0; i < 3; i++ {
		if a[i] < b[i] {
			return -1
		}
		if a[i] > b[i] {
			return 1
		}
	}
	return 0
}

func rankFullNodesFast(ctx context.Context, results []rpc.NodeResult, cfg config.Config, stats *rpc.ProbeStats, referenceSlot int, sizeHints map[string]int64, unversionedStaticFull map[string]bool) ([]string, []rpc.RankedNode) {
	if len(results) == 0 {
		return nil, nil
	}
	var withSnap []rpc.NodeResult
	for _, r := range results {
		if _, hasFull := fullSnapshotSlotForMatch(r); hasFull || r.HasInc {
			withSnap = append(withSnap, r)
		}
	}
	if stats != nil {
		stats.InitialWithSnapshots = int64(len(withSnap))
	}

	var afterVer []rpc.NodeResult
	for _, r := range withSnap {
		if versionAllowed(r.Version, cfg.MinNodeVersion, cfg.AllowedNodeVersions) {
			afterVer = append(afterVer, r)
		}
	}
	if stats != nil {
		stats.AfterVersionFilter = int64(len(afterVer))
	}

	var afterRTT []rpc.NodeResult
	if cfg.MaxRTTMs > 0 {
		for _, r := range afterVer {
			if r.Latency <= float64(cfg.MaxRTTMs) {
				afterRTT = append(afterRTT, r)
			}
		}
	} else {
		afterRTT = afterVer
	}
	if stats != nil {
		stats.AfterRTTFilter = int64(len(afterRTT))
	}

	var afterFull []rpc.NodeResult
	for _, r := range afterRTT {
		fullSlot, hasFull := fullSnapshotSlotForMatch(r)
		if !hasFull {
			continue
		}
		if unversionedStaticFull[r.RPC] {
			afterFull = append(afterFull, r)
			continue
		}
		dist := math.Abs(float64(int64(referenceSlot) - fullSlot))
		if cfg.FullThreshold <= 0 || int64(dist) <= int64(cfg.FullThreshold) {
			afterFull = append(afterFull, r)
		}
	}
	if stats != nil {
		stats.AfterFullAgeFilter = int64(len(afterFull))
	}

	var afterInc []rpc.NodeResult
	for _, r := range afterFull {
		fullSlot, _ := fullSnapshotSlotForMatch(r)
		// Re-evaluate incremental freshness against active cfg.IncrementalThreshold
		// so relaxed filter retries accept wider-threshold matches properly.
		if r.HasInc && r.IncBase == fullSlot && cfg.IncrementalThreshold > 0 {
			diff := int64(referenceSlot) - r.IncSlot
			if diff < 0 {
				diff = -diff
			}
			if diff > int64(cfg.IncrementalThreshold) {
				continue
			}
		}
		afterInc = append(afterInc, r)
	}
	if stats != nil {
		stats.AfterIncAgeFilter = int64(len(afterInc))
		stats.Eligible = int64(len(afterInc))
	}
	if len(afterInc) == 0 {
		return nil, nil
	}

	sort.Slice(afterInc, func(i, j int) bool {
		if afterInc[i].Latency != afterInc[j].Latency {
			return afterInc[i].Latency < afterInc[j].Latency
		}
		return afterInc[i].SlotDiff < afterInc[j].SlotDiff
	})
	maxStage1 := max(64, cfg.Stage2TopK*8)
	if len(afterInc) > maxStage1 {
		afterInc = afterInc[:maxStage1]
	}

	ranked := stage1TriageURLs(ctx, afterInc, func(r rpc.NodeResult) string {
		if r.FullURL != "" {
			return r.FullURL
		}
		return r.IncURL
	}, sizeHints, cfg)
	if len(ranked) == 0 {
		return nil, nil
	}

	final := stage2ConfirmURLs(ctx, ranked, func(r rpc.NodeResult) string {
		if r.FullURL != "" {
			return r.FullURL
		}
		return r.IncURL
	}, sizeHints, cfg)
	if len(final) == 0 {
		final = ranked
	}

	outRPCs := make([]string, len(final))
	for i, rn := range final {
		outRPCs[i] = rn.Result.RPC
	}
	return outRPCs, final
}

// rankIncrementalNodesFast filters and benchmarks incremental mirrors directly
// against IncURL (never discarding incremental-only mirrors with FullSlot == 0,
// and applying freshness band before Stage 1 speed triage).
func rankIncrementalNodesFast(
	ctx context.Context,
	baseMatching []rpc.NodeResult,
	cfg config.Config,
	referenceSlot int,
	minSpeedMBs float64,
	sizeHints map[string]int64,
) []rpc.RankedNode {
	filterThreshold := func(threshold int) []rpc.NodeResult {
		var eligible []rpc.NodeResult
		for _, r := range baseMatching {
			if !versionAllowed(r.Version, cfg.MinNodeVersion, cfg.AllowedNodeVersions) {
				continue
			}
			if cfg.MaxRTTMs > 0 && r.Latency > float64(cfg.MaxRTTMs) {
				continue
			}
			if threshold > 0 && referenceSlot > 0 && r.IncSlot > 0 {
				diff := int64(referenceSlot) - r.IncSlot
				if diff < 0 {
					diff = -diff
				}
				if diff > int64(threshold) {
					continue
				}
			}
			eligible = append(eligible, r)
		}
		return eligible
	}

	candidates := filterThreshold(cfg.IncrementalThreshold)
	if len(candidates) == 0 && cfg.IncrementalThreshold > 0 {
		candidates = filterThreshold(cfg.IncrementalThreshold * 2)
	}
	if len(candidates) == 0 {
		return nil
	}

	// Keep only the freshest incremental band BEFORE running speed sampling so
	// fast staler mirrors cannot crowd out fresher incremental peers.
	candidates = restrictToFreshestIncrementals(candidates, incrementalFreshnessBandSlots)
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].IncSlot != candidates[j].IncSlot {
			return candidates[i].IncSlot > candidates[j].IncSlot
		}
		return candidates[i].Latency < candidates[j].Latency
	})
	maxProbe := max(24, cfg.Stage2TopK*3)
	if len(candidates) > maxProbe {
		candidates = candidates[:maxProbe]
	}

	// Range-sample IncURL directly (Stage 1 2 MiB triage avoids multi-second Stage 2
	// full-stream burn on ~600 MiB incremental tarballs).
	ranked := stage1TriageURLs(ctx, candidates, func(r rpc.NodeResult) string {
		return r.IncURL
	}, sizeHints, cfg)
	if len(ranked) == 0 {
		// If Stage 1 failed (e.g. hosts disallowing Range), retain candidates with synthetic speed 0.
		for _, c := range candidates {
			ranked = append(ranked, rpc.RankedNode{Result: c})
		}
	}

	if minSpeedMBs > 0 {
		var fast []rpc.RankedNode
		for _, rn := range ranked {
			if rn.S1.MedianMBs >= minSpeedMBs {
				fast = append(fast, rn)
			}
		}
		if len(fast) > 0 {
			ranked = fast
		}
	}

	sort.SliceStable(ranked, func(i, j int) bool {
		if ranked[i].Result.IncSlot != ranked[j].Result.IncSlot {
			return ranked[i].Result.IncSlot > ranked[j].Result.IncSlot
		}
		return ranked[i].S1.MedianMBs > ranked[j].S1.MedianMBs
	})
	return ranked
}

type cachedPeerEntry struct {
	expiresAt time.Time
	nodes     []rpc.RPCNode
}

var (
	peerCacheMu sync.Mutex
	peerCache   = make(map[string]cachedPeerEntry)
)

const (
	peerCacheTTL      = 90 * time.Minute
	peerCacheMaxNodes = 128
)

func peerCacheKey(sc SnapshotConfig) string {
	rpcs := append([]string(nil), sc.RPCAddresses...)
	sort.Strings(rpcs)
	known := append([]string(nil), sc.KnownValidators...)
	sort.Strings(known)
	return fmt.Sprintf("only=%t|known=%s|rpcs=%s", sc.OnlyKnownRPC, strings.Join(known, ","), strings.Join(rpcs, ","))
}

func rememberSnapshotPeers(sc SnapshotConfig, results []rpc.NodeResult, matchBaseSlot int64) {
	if len(results) == 0 {
		return
	}
	var matching, healthy []rpc.NodeResult
	for _, r := range results {
		if r.RPC == "" || (r.FullSlot == 0 && !r.HasInc) {
			continue
		}
		if matchBaseSlot > 0 && r.HasInc && r.IncBase == matchBaseSlot {
			matching = append(matching, r)
		} else {
			healthy = append(healthy, r)
		}
	}
	sort.Slice(matching, func(i, j int) bool { return matching[i].Latency < matching[j].Latency })
	sort.Slice(healthy, func(i, j int) bool { return healthy[i].Latency < healthy[j].Latency })

	seen := make(map[string]bool)
	nodes := make([]rpc.RPCNode, 0, min(peerCacheMaxNodes, len(matching)+len(healthy)))
	add := func(r rpc.NodeResult) {
		if len(nodes) >= peerCacheMaxNodes || seen[r.RPC] {
			return
		}
		seen[r.RPC] = true
		nodes = append(nodes, rpc.RPCNode{
			Address: r.RPC,
			Version: r.Version,
		})
	}
	for _, r := range matching {
		add(r)
	}
	for _, r := range healthy {
		add(r)
	}
	if len(nodes) == 0 {
		return
	}

	peerCacheMu.Lock()
	peerCache[peerCacheKey(sc)] = cachedPeerEntry{
		expiresAt: time.Now().Add(peerCacheTTL),
		nodes:     nodes,
	}
	peerCacheMu.Unlock()
}

func lookupCachedSnapshotPeers(sc SnapshotConfig) []rpc.RPCNode {
	key := peerCacheKey(sc)
	peerCacheMu.Lock()
	ent, ok := peerCache[key]
	if ok && time.Now().After(ent.expiresAt) {
		delete(peerCache, key)
		ok = false
	}
	peerCacheMu.Unlock()
	if !ok {
		return nil
	}
	out := make([]rpc.RPCNode, len(ent.nodes))
	copy(out, ent.nodes)
	return out
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
