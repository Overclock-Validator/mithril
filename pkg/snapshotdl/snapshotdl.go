package snapshotdl

import (
	"bytes"
	"context"
	"fmt"
	"io"
	stdlog "log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/solana-snapshot-finder-go/pkg/config"
	"github.com/Overclock-Validator/solana-snapshot-finder-go/pkg/rpc"
)

// stdlogMu protects global log config changes from racing if multiple
// snapshot flows run concurrently.
var stdlogMu sync.Mutex

// suppressStdlogOutput temporarily redirects stdlib log output to io.Discard
// so snapshot-finder internal logging doesn't appear in Mithril's output.
// Caller must defer the returned restore function.
func suppressStdlogOutput() func() {
	stdlogMu.Lock()
	oldWriter := stdlog.Writer()
	oldFlags := stdlog.Flags()
	oldPrefix := stdlog.Prefix()
	stdlog.SetOutput(io.Discard)
	return func() {
		stdlog.SetOutput(oldWriter)
		stdlog.SetFlags(oldFlags)
		stdlog.SetPrefix(oldPrefix)
		stdlogMu.Unlock()
	}
}

// logProbeReport writes the snapshot finder's node discovery report to
// Mithril's log. The report prints through the stdlib logger, which the
// caller's suppressStdlogOutput (still holding stdlogMu) has discarded.
func logProbeReport(stats *rpc.ProbeStats, cfg rpc.FilterConfig) {
	w := &mlogLineWriter{}
	stdlog.SetOutput(w)
	stdlog.SetFlags(0)
	stdlog.SetPrefix("")
	stats.PrintReport(cfg)
	stdlog.SetOutput(io.Discard)
	w.flush()
}

// mlogLineWriter forwards each complete non-empty line to mlog.
type mlogLineWriter struct{ buf []byte }

func (w *mlogLineWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			return len(p), nil
		}
		w.logLine(w.buf[:i])
		w.buf = w.buf[i+1:]
	}
}

func (w *mlogLineWriter) flush() {
	w.logLine(w.buf)
	w.buf = nil
}

func (w *mlogLineWriter) logLine(line []byte) {
	if len(bytes.TrimSpace(line)) > 0 {
		mlog.Log.Infof("%s", line)
	}
}

// SnapshotInfo contains details about a selected snapshot source.
// This is returned by GetSnapshotURLWithInfo for display purposes.
type SnapshotInfo struct {
	URL           string  // HTTP URL for streaming
	SourceRPC     string  // Full source RPC URL preserving http:// or https:// scheme
	Slot          int     // Full snapshot slot
	ReferenceSlot int     // Current network slot (for calculating age)
	NodeIP        string  // IP:port of the selected node
	NodeVersion   string  // Solana version of the node
	SpeedMBs      float64 // Download speed in MB/s from Stage 2 testing
	RTTMs         int     // Round-trip time in milliseconds
}

// Age returns how many slots behind the snapshot is from the current tip
func (s *SnapshotInfo) Age() int {
	return s.ReferenceSlot - s.Slot
}

// SnapshotConfig holds configuration for snapshot downloading.
// This can be populated from CLI flags or TOML config.
type SnapshotConfig struct {
	// RPC endpoints for reference slot and cluster discovery
	RPCAddresses []string

	// Stage 1: Fast parallel triage
	Stage1WarmKiB     int64
	Stage1WindowKiB   int64
	Stage1Windows     int
	Stage1TimeoutMS   int64
	Stage1Concurrency int

	// Stage 2: Sustained speed test for top candidates
	Stage2TopK       int
	Stage2WarmSec    int
	Stage2MeasureSec int
	Stage2MinRatio   float64
	Stage2MinAbsMBs  float64

	// Node filtering
	MaxRTTMs            int
	TCPTimeoutMs        int
	MinNodeVersion      string
	AllowedNodeVersions []string
	NodeBlacklist       []string // RPC URLs, host:port pairs, or hosts/IPs to avoid as snapshot sources
	KnownValidators     []string // Validator identities eligible to supply snapshots when OnlyKnownRPC is set
	OnlyKnownRPC        bool     // Restrict full and incremental snapshot sources to KnownValidators

	// Snapshot age thresholds (slots)
	FullThreshold        int
	IncrementalThreshold int

	// Snapshot storage (controls both saving and retention)
	// 0 = Stream-only mode (don't save snapshots to disk)
	// 1+ = Save snapshots and keep up to N on disk
	MaxFullSnapshots int

	// Safety
	SafetyMarginSlots int

	// Worker settings
	WorkerCount int

	// Output verbosity
	Verbose bool

	// Download path (only used when MaxFullSnapshots > 0)
	DownloadPath string

	// PreferredFullSourceRPC overrides the RPC URL inferred from fullSnapshotURL
	// when probing the full snapshot source first for a matching incremental.
	PreferredFullSourceRPC string

	// Fallback resilience
	MaxSnapshotURLAttempts int // Number of ranked nodes to try when getting snapshot URLs (0 = try all)

	// Incremental snapshot selection
	MinIncrementalSpeedMBs float64 // Minimum speed for incremental sources (MB/s, 0 = no minimum)

	// Slot constraints
	MaxSlot int64 // Maximum slot for snapshots (0 = no limit). Filters out full snapshots and incrementals above this slot.

	// Incremental snapshot targeting
	TargetIncrementalBase int64 // Only consider incrementals with this base slot (0 = any base)
	MaxIncrementalSlot    int64 // Maximum slot for incremental snapshots (0 = no limit)

	// Logging
	LogDir string // Directory for snapshot finder logs (default: /mnt/mithril-logs/snapshot-finder)
}

// DefaultSnapshotConfig returns production-ready defaults matching solana-snapshot-finder-go
func DefaultSnapshotConfig() SnapshotConfig {
	return SnapshotConfig{
		// Stage 1: Fast parallel downloads for quick triage
		Stage1WarmKiB:     512,  // 512 KiB warmup
		Stage1WindowKiB:   512,  // 512 KiB measurement windows
		Stage1Windows:     2,    // 2 windows = 1.5 MiB total per node
		Stage1TimeoutMS:   2000, // 2 second timeout per node
		Stage1Concurrency: 0,    // Auto (defaults to 32 concurrent workers)

		// Stage 2: Sustained speed test for top candidates
		Stage2TopK:       8,   // Test up to top 8 in waves of 6 (early-stops after wave 1 when >=2 fast peers pass)
		Stage2WarmSec:    1,   // 1 second warmup (drains 50-150 MiB past TCP slow-start on fast peers)
		Stage2MeasureSec: 2,   // 2 second measurement (4x 500ms stability buckets)
		Stage2MinRatio:   0.6, // Collapse if speed drops below 60%
		Stage2MinAbsMBs:  0.0, // Disabled (0 = no minimum)

		// Node filtering
		MaxRTTMs:            200,     // 200ms max RTT
		TCPTimeoutMs:        400,     // 400ms TCP precheck (fast dead-peer pruning)
		MinNodeVersion:      "3.0.0", // Minimum Solana node version
		AllowedNodeVersions: nil,     // Accept all versions >= minimum

		// Snapshot age thresholds
		FullThreshold:        100000, // Full snapshots up to 100k slots old
		IncrementalThreshold: 2000,   // Freshness band: incrementals (and full-source bases) within this many slots of tip

		// Snapshot storage (0 = stream-only, 1+ = save and retain N)
		// Saved snapshots are valuable for debugging and reproducing issues
		MaxFullSnapshots: 1, // Save one snapshot by default

		// Safety
		SafetyMarginSlots: 5000, // Warn if <5000 slots until expiration

		// Workers
		WorkerCount: 512, // Concurrent node evaluation workers

		// Output
		Verbose: false, // Quiet by default

		// Download path (set via config when MaxFullSnapshots > 0)
		DownloadPath: "",

		// Fallback resilience
		MaxSnapshotURLAttempts: 3, // Try top 3 ranked nodes before giving up

		// Incremental selection
		MinIncrementalSpeedMBs: 2.0, // Minimum 2 MB/s for incrementals (~8min for 1GB)

		// Logging
		LogDir: "/mnt/mithril-logs/snapshot-finder",
	}
}

// toInternalConfig converts SnapshotConfig to snapshot-finder's config.Config
func (sc SnapshotConfig) toInternalConfig(path string) config.Config {
	return config.Config{
		RPCAddresses:         sc.RPCAddresses,
		SnapshotPath:         path,
		NumOfRetries:         5,
		SleepBeforeRetry:     2,
		EnableBlacklist:      false,
		WhitelistMode:        "disabled",
		WorkerCount:          sc.WorkerCount,
		FullThreshold:        sc.FullThreshold,
		IncrementalThreshold: sc.IncrementalThreshold,
		Stage1WarmKiB:        sc.Stage1WarmKiB,
		Stage1WindowKiB:      sc.Stage1WindowKiB,
		Stage1Windows:        sc.Stage1Windows,
		Stage1TimeoutMS:      sc.Stage1TimeoutMS,
		Stage1Concurrency:    sc.Stage1Concurrency,
		Stage2TopK:           sc.Stage2TopK,
		Stage2WarmSec:        sc.Stage2WarmSec,
		Stage2MeasureSec:     sc.Stage2MeasureSec,
		Stage2MinRatio:       sc.Stage2MinRatio,
		Stage2MinAbsMBs:      sc.Stage2MinAbsMBs,
		MaxRTTMs:             sc.MaxRTTMs,
		TCPTimeoutMs:         sc.TCPTimeoutMs,
		MinNodeVersion:       sc.MinNodeVersion,
		AllowedNodeVersions:  sc.AllowedNodeVersions,
		MaxFullSnapshots:     sc.MaxFullSnapshots,
		SafetyMarginSlots:    sc.SafetyMarginSlots,
	}
}

// filterByMaxSlot filters results to only include nodes whose FullSlot is at or below maxSlot.
// If maxSlot is 0, no filtering is applied (returns all results).
// Returns (filtered results, count of filtered out nodes).
func filterByMaxSlot(results []rpc.NodeResult, maxSlot int64) ([]rpc.NodeResult, int) {
	if maxSlot == 0 {
		return results, 0
	}

	var filtered []rpc.NodeResult
	filteredOut := 0

	for _, r := range results {
		if r.FullSlot > 0 && r.FullSlot <= maxSlot {
			filtered = append(filtered, r)
		} else if r.FullSlot > maxSlot {
			filteredOut++
		}
	}

	return filtered, filteredOut
}

type snapshotNodeBlacklist struct {
	hostPorts map[string]struct{}
	hosts     map[string]struct{}
}

func parseSnapshotEndpointHostPort(raw string) (host, port string, ok bool) {
	cleaned := strings.TrimSpace(raw)
	if cleaned == "" {
		return "", "", false
	}
	if strings.Contains(cleaned, "://") {
		u, err := url.Parse(cleaned)
		if err != nil || u.Hostname() == "" {
			return "", "", false
		}
		return normalizeSnapshotHost(u.Hostname()), effectiveURLPort(u), true
	}
	hostPort := strings.TrimRight(cleaned, "/")
	if slash := strings.IndexByte(hostPort, '/'); slash >= 0 {
		hostPort = hostPort[:slash]
	}
	if h, p, err := net.SplitHostPort(hostPort); err == nil {
		h = normalizeSnapshotHost(h)
		if h == "" {
			return "", "", false
		}
		return h, normalizeSnapshotPort(p), true
	}
	h := normalizeSnapshotHost(hostPort)
	if h == "" {
		return "", "", false
	}
	return h, "", true
}

func newSnapshotNodeBlacklist(entries []string) snapshotNodeBlacklist {
	bl := snapshotNodeBlacklist{
		hostPorts: make(map[string]struct{}),
		hosts:     make(map[string]struct{}),
	}
	for _, entry := range entries {
		host, port, ok := parseSnapshotEndpointHostPort(entry)
		if !ok {
			continue
		}
		if port != "" {
			bl.hostPorts[net.JoinHostPort(host, port)] = struct{}{}
		} else {
			bl.hosts[host] = struct{}{}
		}
	}
	return bl
}

func (b snapshotNodeBlacklist) empty() bool {
	return len(b.hostPorts) == 0 && len(b.hosts) == 0
}

func (b snapshotNodeBlacklist) contains(endpoint string) bool {
	if b.empty() {
		return false
	}
	host, port, ok := parseSnapshotEndpointHostPort(endpoint)
	if !ok {
		return false
	}
	if _, matched := b.hosts[host]; matched {
		return true
	}
	if port != "" {
		if _, matched := b.hostPorts[net.JoinHostPort(host, port)]; matched {
			return true
		}
	}
	return false
}

func snapshotEndpointKeys(raw string) []string {
	host, port, ok := parseSnapshotEndpointHostPort(raw)
	if !ok {
		return nil
	}
	if port != "" {
		return []string{net.JoinHostPort(host, port)}
	}
	return []string{host}
}

func filterSnapshotRPCNodes(nodes []rpc.RPCNode, blacklist snapshotNodeBlacklist) ([]rpc.RPCNode, int) {
	if blacklist.empty() {
		return nodes, 0
	}

	filtered := make([]rpc.RPCNode, 0, len(nodes))
	skipped := 0
	for _, node := range nodes {
		if blacklist.contains(node.Address) {
			skipped++
			continue
		}
		filtered = append(filtered, node)
	}
	return filtered, skipped
}

func addConfiguredSnapshotRPCNodes(nodes []rpc.RPCNode, preferredRPC string, rpcAddresses []string) ([]rpc.RPCNode, int) {
	seen := make(map[string]struct{})
	for _, node := range nodes {
		for _, key := range snapshotEndpointKeys(node.Address) {
			seen[key] = struct{}{}
		}
	}

	candidates := make([]string, 0, len(rpcAddresses)+1)
	if preferredRPC != "" {
		candidates = append(candidates, preferredRPC)
	}
	for _, addr := range rpcAddresses {
		if addr != preferredRPC {
			candidates = append(candidates, addr)
		}
	}

	added := 0
	for _, addr := range candidates {
		addr = strings.TrimSpace(addr)
		if addr == "" {
			continue
		}
		duplicate := false
		keys := snapshotEndpointKeys(addr)
		for _, key := range keys {
			if _, ok := seen[key]; ok {
				duplicate = true
				break
			}
		}
		if duplicate {
			continue
		}
		nodes = append(nodes, rpc.RPCNode{
			Address:  addr,
			Version:  "999.0.0-configured",
			IsStatic: true,
		})
		for _, key := range keys {
			seen[key] = struct{}{}
		}
		added++
	}
	return nodes, added
}

func sameSnapshotHost(rpcAddr, rawURL string) bool {
	if rawURL == "" {
		return true
	}
	u1, err1 := url.Parse(normalizeHTTPBase(rpcAddr))
	u2, err2 := url.Parse(rawURL)
	if err1 != nil || err2 != nil || u1.Hostname() == "" || u2.Hostname() == "" {
		return false
	}
	return normalizeSnapshotHost(u1.Hostname()) == normalizeSnapshotHost(u2.Hostname())
}

func rpcNodeAddresses(nodes []rpc.RPCNode) []string {
	if len(nodes) == 0 {
		return nil
	}
	out := make([]string, 0, len(nodes))
	for _, n := range nodes {
		if strings.TrimSpace(n.Address) != "" {
			out = append(out, n.Address)
		}
	}
	return out
}

func filterSnapshotNodeResults(results []rpc.NodeResult, blacklist snapshotNodeBlacklist, onlyKnownRPC bool) ([]rpc.NodeResult, int) {
	if blacklist.empty() && !onlyKnownRPC {
		return results, 0
	}

	filtered := make([]rpc.NodeResult, 0, len(results))
	skipped := 0
	for _, result := range results {
		if !blacklist.empty() && (blacklist.contains(result.RPC) || blacklist.contains(result.FullURL) || blacklist.contains(result.IncURL)) {
			skipped++
			continue
		}
		if onlyKnownRPC {
			if !sameSnapshotHost(result.RPC, result.FullURL) || !sameSnapshotHost(result.RPC, result.IncURL) {
				skipped++
				continue
			}
		}
		filtered = append(filtered, result)
	}
	return filtered, skipped
}

func logSnapshotBlacklist(stage string, skipped int, remaining int) {
	if skipped == 0 {
		return
	}
	mlog.Log.Infof("Snapshot node blacklist excluded %d %s candidate(s); %d remain", skipped, stage, remaining)
}

func logSnapshotProbeFilterSummary(label string, stats *rpc.ProbeStats, cfg config.Config, incStats incBaseMatchStats) {
	if stats == nil {
		return
	}
	mlog.Log.Warnf("Snapshot probe summary (%s): with_snapshots=%d after_version=%d after_rtt=%d after_full_age=%d after_inc_age=%d eligible=%d | incremental_base_match=%d/%d full_sources (%d slot-0 full archive(s), %d matching full slot(s), %d unique full slot(s), %d unique inc base(s)) | filters: min_version=%q allowed_versions=%s max_rtt_ms=%d full_threshold=%d incremental_threshold=%d",
		label,
		stats.InitialWithSnapshots,
		stats.AfterVersionFilter,
		stats.AfterRTTFilter,
		stats.AfterFullAgeFilter,
		stats.AfterIncAgeFilter,
		stats.Eligible,
		incStats.afterIncBaseMatch,
		incStats.totalWithFull,
		incStats.totalWithFullSlotZero,
		incStats.matchingFullSlots,
		incStats.uniqueFullSlots,
		incStats.uniqueIncBases,
		cfg.MinNodeVersion,
		formatAllowedVersions(cfg.AllowedNodeVersions),
		cfg.MaxRTTMs,
		cfg.FullThreshold,
		cfg.IncrementalThreshold,
	)
	if stats.InitialWithSnapshots > 0 && incStats.totalWithFull == 0 {
		mlog.Log.Warnf("Snapshot probe summary (%s): discovered snapshot-serving nodes, but none exposed a full snapshot archive; incremental snapshots alone cannot bootstrap AccountsDB", label)
	}
	if incStats.totalWithFullSlotZero > 0 && incStats.matchingFullSlots == 0 {
		mlog.Log.Warnf("Snapshot probe summary (%s): %d source(s) exposed slot-0 full snapshots, but none had a matching base-0 incremental", label, incStats.totalWithFullSlotZero)
	}
}

func formatAllowedVersions(versions []string) string {
	if len(versions) == 0 {
		return "any"
	}
	return strings.Join(versions, ",")
}

func relaxedSnapshotProbeConfig(cfg config.Config) config.Config {
	relaxed := cfg
	if relaxed.MaxRTTMs > 0 && relaxed.MaxRTTMs < 1000 {
		relaxed.MaxRTTMs = 1000
	}
	if relaxed.FullThreshold > 0 && relaxed.FullThreshold < 1000000 {
		relaxed.FullThreshold = 1000000
	}
	if relaxed.IncrementalThreshold > 0 && relaxed.IncrementalThreshold < 10000 {
		relaxed.IncrementalThreshold = 10000
	}
	if relaxed.Stage1TimeoutMS > 0 && relaxed.Stage1TimeoutMS < 8000 {
		relaxed.Stage1TimeoutMS = 8000
	}
	if relaxed.Stage1WarmKiB > 0 {
		relaxed.Stage1WarmKiB = 0
	}
	if relaxed.Stage1WindowKiB <= 0 || relaxed.Stage1WindowKiB > 64 {
		relaxed.Stage1WindowKiB = 64
	}
	if relaxed.Stage1Windows <= 0 || relaxed.Stage1Windows > 1 {
		relaxed.Stage1Windows = 1
	}
	if relaxed.Stage2TopK > 0 && relaxed.Stage2TopK < 16 {
		relaxed.Stage2TopK = 16
	}
	if relaxed.Stage2MinRatio > 0 {
		relaxed.Stage2MinRatio = 0
	}
	return relaxed
}

func snapshotProbeConfigChanged(a config.Config, b config.Config) bool {
	return a.MaxRTTMs != b.MaxRTTMs ||
		a.FullThreshold != b.FullThreshold ||
		a.IncrementalThreshold != b.IncrementalThreshold ||
		a.Stage1TimeoutMS != b.Stage1TimeoutMS ||
		a.Stage1WarmKiB != b.Stage1WarmKiB ||
		a.Stage1WindowKiB != b.Stage1WindowKiB ||
		a.Stage1Windows != b.Stage1Windows ||
		a.Stage2TopK != b.Stage2TopK ||
		a.Stage2MinRatio != b.Stage2MinRatio
}

// incBaseMatchStats tracks statistics for incremental base matching filter
type incBaseMatchStats struct {
	totalWithFull         int   // nodes with a full snapshot endpoint, including slot 0
	totalWithFullSlotZero int   // nodes whose full snapshot filename parsed as slot 0
	totalWithInc          int   // nodes with any incremental
	afterIncBaseMatch     int   // nodes remaining after incremental base match filter
	uniqueFullSlots       int   // number of unique full snapshot slots
	uniqueIncBases        int   // number of unique incremental base slots
	matchingFullSlots     int   // full slots that have at least one matching inc base
	freshBases            int   // bases whose best incremental end is within threshold of tip
	freshestEndBehind     int64 // when nothing is fresh: how far behind tip the best achievable end is
}

// filterByIncrementalBaseMatch restricts full-snapshot candidates to bases
// whose ACHIEVABLE end state is freshest, then lets download-speed ranking
// pick among them. Selection order:
//
//  1. Bases with at least one incremental (anywhere in the network) ending
//     within incThreshold slots of the live tip — the node bootstraps fresh
//     no matter which of these sources wins the speed test.
//  2. If none qualify, the base(s) with the freshest achievable incremental
//     end, under a loud warning (the whole cluster is stale; pick the least
//     stale reachable state rather than a fast-but-ancient source).
//  3. If no base has any matching incremental at all, no filtering (the
//     caller's downstream policies own that edge).
//
// Speed is deliberately the TIEBREAK inside a freshness class, never the
// primary key: a fast node whose snapshotting has wedged must not outrank a
// slower node that lets us start hours fresher.
func filterByIncrementalBaseMatch(results []rpc.NodeResult, referenceSlot int, incThreshold int) ([]rpc.NodeResult, incBaseMatchStats) {
	filtered, stats, _ := filterByIncrementalBaseMatchWithStatic(results, referenceSlot, incThreshold, nil)
	return filtered, stats
}

func filterByIncrementalBaseMatchWithStatic(results []rpc.NodeResult, referenceSlot int, incThreshold int, unversionedStaticFull map[string]bool) ([]rpc.NodeResult, incBaseMatchStats, map[int64]int64) {
	var stats incBaseMatchStats

	// Step 1: Full slots present, and the best (highest) incremental end
	// available anywhere per base slot.
	fullSlots := make(map[int64]bool)
	bestEndByBase := make(map[int64]int64)

	for _, r := range results {
		if fullSlot, ok := fullSnapshotSlotForMatch(r); ok {
			stats.totalWithFull++
			fullSlots[fullSlot] = true
			if fullSlot == 0 {
				stats.totalWithFullSlotZero++
			}
		}
		if r.HasInc {
			stats.totalWithInc++
			if r.IncSlot > bestEndByBase[r.IncBase] {
				bestEndByBase[r.IncBase] = r.IncSlot
			}
		}
	}

	stats.uniqueFullSlots = len(fullSlots)
	stats.uniqueIncBases = len(bestEndByBase)

	// Step 2: Bases that are both present as a full AND have an incremental.
	matchingSlots := make(map[int64]bool)
	for fullSlot := range fullSlots {
		if _, ok := bestEndByBase[fullSlot]; ok {
			matchingSlots[fullSlot] = true
		}
	}
	stats.matchingFullSlots = len(matchingSlots)

	// If no matching slots found, return all results (don't filter)
	// This handles edge cases like all incrementals being stale
	if len(matchingSlots) == 0 {
		stats.afterIncBaseMatch = stats.totalWithFull
		return results, stats, bestEndByBase
	}

	// Step 2.5: Freshness restriction. Prefer bases whose best incremental
	// end is within incThreshold of the live tip; otherwise fall back to the
	// freshest achievable base(s).
	selected := matchingSlots
	if referenceSlot > 0 && incThreshold > 0 {
		fresh := make(map[int64]bool)
		var bestEnd int64
		for base := range matchingSlots {
			end := bestEndByBase[base]
			if end > bestEnd {
				bestEnd = end
			}
			if absInt64Diff(int64(referenceSlot), end) <= int64(incThreshold) {
				fresh[base] = true
			}
		}
		if len(fresh) > 0 {
			if len(fresh) < len(matchingSlots) {
				mlog.Log.Infof("Snapshot source selection: restricting to %d/%d base slot(s) with incrementals within %d slots of tip %d",
					len(fresh), len(matchingSlots), incThreshold, referenceSlot)
			}
			selected = fresh
			stats.freshBases = len(fresh)
		} else {
			// Whole cluster is stale: pick the least-stale achievable state.
			freshest := make(map[int64]bool)
			for base := range matchingSlots {
				if bestEndByBase[base] == bestEnd {
					freshest[base] = true
				}
			}
			selected = freshest
			stats.freshestEndBehind = int64(referenceSlot) - bestEnd
			mlog.Log.Warnf("Snapshot source selection: NO incremental within %d slots of tip anywhere in the network; freshest achievable is %d slots behind (end %d) — selecting sources for that base rather than a faster-but-staler one",
				incThreshold, stats.freshestEndBehind, bestEnd)
		}
	}

	// Step 3: Filter to only nodes whose FullSlot is in the selected set (or static unversioned overrides).
	var filtered []rpc.NodeResult
	for _, r := range results {
		if unversionedStaticFull != nil && unversionedStaticFull[r.RPC] {
			filtered = append(filtered, r)
			continue
		}
		if fullSlot, ok := fullSnapshotSlotForMatch(r); ok && selected[fullSlot] {
			filtered = append(filtered, r)
		}
	}

	stats.afterIncBaseMatch = len(filtered)
	return filtered, stats, bestEndByBase
}

func fullSnapshotSlotForMatch(r rpc.NodeResult) (int64, bool) {
	if r.FullSlot > 0 {
		return r.FullSlot, true
	}
	if r.FullURL != "" && r.FullSlot == 0 {
		return 0, true
	}
	return 0, false
}

func normalizeGenesisFullSnapshotsForRanking(results []rpc.NodeResult) []rpc.NodeResult {
	normalized := make([]rpc.NodeResult, len(results))
	copy(normalized, results)
	for i := range normalized {
		r := &normalized[i]
		if r.FullURL != "" && r.FullSlot == 0 {
			// Normalize slot-0 full snapshots for legacy rankers that treat slot <= 0 as missing.
			r.FullSlot = 1
		}
	}
	return normalized
}

// DownloadSnapshot downloads a full snapshot from the best available RPC node.
// It returns: (downloadPath, referenceSlot, snapshotSlot, error)
//
// This function:
// 1. Gets the reference slot from the network
// 2. Discovers available RPC nodes from the cluster
// 3. Evaluates nodes for snapshot availability and download speed
// 4. Downloads from the fastest node with a recent snapshot
func DownloadSnapshot(ctx context.Context, rpcEndpoints []string, path string) (string, int, int, error) {
	cfg := DefaultSnapshotConfig()
	cfg.RPCAddresses = rpcEndpoints
	return DownloadSnapshotWithConfig(ctx, path, cfg)
}

// selectFullSnapshotCandidates runs shared full-snapshot cluster discovery,
// fast parallel probing, incremental-base freshness gating, and Stage 1+2 speed
// ranking with automatic relaxed fallback.
func selectFullSnapshotCandidates(
	ctx context.Context,
	snapCfg SnapshotConfig,
	cfg config.Config,
	blacklist snapshotNodeBlacklist,
) (referenceSlot int, bestNodes []string, rankedNodes []rpc.RankedNode, stats *rpc.ProbeStats, sizeHints map[string]int64, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = WithAllowedPrivateHosts(ctx, cfg.RPCAddresses...)
	ctx = WithSnapshotDownloadRedirectPolicy(ctx, snapCfg)

	mlog.Log.Infof("Getting reference slot and cluster nodes from RPC(s)...")
	var (
		preferredRPC string
		refErr       error
		nodes        []rpc.RPCNode
		nodesErr     error
		discWG       sync.WaitGroup
	)
	discWG.Add(2)
	go func() {
		defer discWG.Done()
		referenceSlot, preferredRPC, refErr = fetchClusterReferenceSlot(ctx, cfg.RPCAddresses)
	}()
	go func() {
		defer discWG.Done()
		nodes, nodesErr = discoverSnapshotRPCNodes(ctx, snapCfg, cfg, "")
	}()
	discWG.Wait()
	if refErr != nil {
		return 0, nil, nil, nil, nil, fmt.Errorf("error getting reference slot: %w", refErr)
	}
	if snapCfg.Verbose {
		mlog.Log.Infof("Reference slot: %d (from %s)", referenceSlot, RedactURL(preferredRPC))
	}
	if nodesErr != nil {
		return 0, nil, nil, nil, nil, nodesErr
	}
	var skipped int
	nodes, skipped = filterSnapshotRPCNodes(nodes, blacklist)
	logSnapshotBlacklist("discovered", skipped, len(nodes))
	if len(nodes) == 0 {
		return 0, nil, nil, nil, nil, fmt.Errorf("all discovered rpc nodes were excluded by snapshot.node_blacklist")
	}
	ctx = WithSnapshotDownloadRedirectPolicy(ctx, snapCfg, rpcNodeAddresses(nodes)...)

	mlog.Log.Infof("Probing %d nodes for snapshot availability...", len(nodes))
	results, stats, sizeHints, unversionedStaticFull := evaluateNodesFast(ctx, nodes, cfg, referenceSlot)
	results, skipped = filterSnapshotNodeResults(results, blacklist, snapCfg.OnlyKnownRPC)
	logSnapshotBlacklist("evaluated", skipped, len(results))
	rememberSnapshotPeers(snapCfg, results, 0)

	evaluatedResults := results
	results, incBaseStats, bestIncEndByBase := filterByIncrementalBaseMatchWithStatic(evaluatedResults, referenceSlot, cfg.IncrementalThreshold, unversionedStaticFull)

	if incBaseStats.totalWithFull > 0 {
		mlog.Log.Infof("Incremental base matching: %d/%d full snapshots have compatible incrementals (%d unique base slots)",
			incBaseStats.afterIncBaseMatch, incBaseStats.totalWithFull, incBaseStats.matchingFullSlots)
		if incBaseStats.afterIncBaseMatch < incBaseStats.totalWithFull {
			mlog.Log.Infof("  (filtered %d sources with no matching incremental base)",
				incBaseStats.totalWithFull-incBaseStats.afterIncBaseMatch)
		}
	}

	mlog.Log.Infof("Testing download speeds (Stage 1 + Stage 2)...")
	bestNodes, rankedNodes = rankFullNodesFast(ctx, results, cfg, stats, referenceSlot, sizeHints, unversionedStaticFull, bestIncEndByBase)
	if len(bestNodes) == 0 {
		logSnapshotProbeFilterSummary("strict", stats, cfg, incBaseStats)
		relaxedCfg := relaxedSnapshotProbeConfig(cfg)
		if snapshotProbeConfigChanged(cfg, relaxedCfg) {
			mlog.Log.Warnf("Strict snapshot source filters found no usable nodes; retrying with relaxed probe filters (rtt=%dms->%dms, full_threshold=%d->%d, inc_threshold=%d->%d, stage1_timeout=%dms->%dms, stage1_sample=%d+%dx%dKiB->%d+%dx%dKiB, stage2_min_ratio=%.2f->%.2f)",
				cfg.MaxRTTMs, relaxedCfg.MaxRTTMs,
				cfg.FullThreshold, relaxedCfg.FullThreshold,
				cfg.IncrementalThreshold, relaxedCfg.IncrementalThreshold,
				cfg.Stage1TimeoutMS, relaxedCfg.Stage1TimeoutMS,
				cfg.Stage1WarmKiB, cfg.Stage1Windows, cfg.Stage1WindowKiB,
				relaxedCfg.Stage1WarmKiB, relaxedCfg.Stage1Windows, relaxedCfg.Stage1WindowKiB,
				cfg.Stage2MinRatio, relaxedCfg.Stage2MinRatio)
			relaxedResults, relaxedIncBaseStats, relaxedBestIncEndByBase := filterByIncrementalBaseMatchWithStatic(evaluatedResults, referenceSlot, relaxedCfg.IncrementalThreshold, unversionedStaticFull)
			bestNodes, rankedNodes = rankFullNodesFast(ctx, relaxedResults, relaxedCfg, stats, referenceSlot, sizeHints, unversionedStaticFull, relaxedBestIncEndByBase)
			if len(bestNodes) == 0 {
				logSnapshotProbeFilterSummary("relaxed", stats, relaxedCfg, relaxedIncBaseStats)
			} else {
				mlog.Log.Infof("Relaxed snapshot probe selected %d candidate(s)", len(bestNodes))
			}
		}
	}
	if len(bestNodes) == 0 {
		return 0, nil, nil, nil, nil, fmt.Errorf("no suitable nodes found with snapshots (filters eliminated all candidates; see snapshot probe summary above)")
	}

	if snapCfg.Verbose && stats != nil {
		filterCfg := rpc.FilterConfig{
			MaxRTTMs:        cfg.MaxRTTMs,
			FullThreshold:   cfg.FullThreshold,
			IncThreshold:    cfg.IncrementalThreshold,
			MinVersion:      cfg.MinNodeVersion,
			AllowedVersions: cfg.AllowedNodeVersions,
		}
		logProbeReport(stats, filterCfg)
	}
	return referenceSlot, bestNodes, rankedNodes, stats, sizeHints, nil
}

// GetSnapshotURL discovers the best RPC node and returns the HTTP URL for streaming.
// Returns: (httpURL, referenceSlot, snapshotSlot, error)
func GetSnapshotURL(ctx context.Context, snapCfg SnapshotConfig) (string, int, int, error) {
	info, err := GetSnapshotURLWithInfo(ctx, snapCfg)
	if err != nil {
		return "", 0, 0, err
	}
	return info.URL, info.ReferenceSlot, info.Slot, nil
}

// GetSnapshotURLWithInfo discovers the best RPC node and returns detailed info about the source.
func GetSnapshotURLWithInfo(ctx context.Context, snapCfg SnapshotConfig) (*SnapshotInfo, error) {
	candidates, err := GetSnapshotCandidatesWithInfo(ctx, snapCfg)
	if err != nil {
		return nil, err
	}
	return candidates[0], nil
}

// GetSnapshotCandidatesWithInfo discovers ranked full-snapshot sources in
// priority order so callers can fall back to the next mirror if streaming
// fails mid-archive.
func GetSnapshotCandidatesWithInfo(ctx context.Context, snapCfg SnapshotConfig) ([]*SnapshotInfo, error) {
	defer suppressStdlogOutput()()
	return getSnapshotCandidatesWithInfoLocked(ctx, snapCfg)
}

func getSnapshotCandidatesWithInfoLocked(ctx context.Context, snapCfg SnapshotConfig) ([]*SnapshotInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg := snapCfg.toInternalConfig("")
	blacklist := newSnapshotNodeBlacklist(snapCfg.NodeBlacklist)
	ctx = WithAllowedPrivateHosts(ctx, cfg.RPCAddresses...)
	ctx = WithSnapshotDownloadRedirectPolicy(ctx, snapCfg)

	referenceSlot, bestNodes, rankedNodes, _, _, err := selectFullSnapshotCandidates(ctx, snapCfg, cfg, blacklist)
	if err != nil {
		return nil, err
	}

	maxAttempts := snapCfg.MaxSnapshotURLAttempts
	if maxAttempts <= 0 {
		maxAttempts = len(bestNodes)
	}

	var candidates []*SnapshotInfo
	var urlErr error

	for i, nodeRPC := range bestNodes {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if i >= maxAttempts {
			break
		}
		if snapCfg.Verbose {
			mlog.Log.Infof("Getting snapshot URL from: %s (rank #%d)", nodeRPC, i+1)
		}

		var (
			resolvedURL     string
			slot            int
			selectedSpeed   float64
			selectedVersion string
			selectedRTT     int
		)
		for _, rn := range rankedNodes {
			if rn.Result.RPC == nodeRPC {
				if matchedSlot, hasFull := fullSnapshotSlotForMatch(rn.Result); hasFull && rn.Result.FullURL != "" {
					resolvedURL = rn.Result.FullURL
					slot = int(matchedSlot)
				}
				if rn.S2.MinMBs > 0 {
					selectedSpeed = rn.S2.MinMBs
				} else {
					selectedSpeed = rn.S1.MedianMBs
				}
				selectedVersion = rn.Result.Version
				selectedRTT = int(rn.Result.Latency)
				break
			}
		}
		if resolvedURL == "" {
			var rerr error
			candCtx := WithSnapshotDownloadRedirectPolicy(ctx, snapCfg, nodeRPC)
			resolvedURL, _, slot, _, rerr = resolveSnapshotKind(candCtx, nodeRPC, "full")
			if rerr != nil {
				if snapCfg.Verbose {
					mlog.Log.Infof("Failed to get snapshot URL from %s: %v. Trying next...", nodeRPC, rerr)
				}
				urlErr = rerr
				continue
			}
		}

		nodeIP := nodeRPC
		if idx := strings.Index(nodeIP, "://"); idx != -1 {
			nodeIP = nodeIP[idx+3:]
		}

		candidates = append(candidates, &SnapshotInfo{
			URL:           resolvedURL,
			SourceRPC:     nodeRPC,
			Slot:          slot,
			ReferenceSlot: referenceSlot,
			NodeIP:        nodeIP,
			NodeVersion:   selectedVersion,
			SpeedMBs:      selectedSpeed,
			RTTMs:         selectedRTT,
		})
	}

	if len(candidates) == 0 {
		return nil, fmt.Errorf("failed to get snapshot URL from any RPC node (tried %d nodes, last error: %v)", maxAttempts, urlErr)
	}
	return candidates, nil
}

// GetReferenceSlot queries the configured RPCs for the current slot.
func GetReferenceSlot(snapCfg SnapshotConfig) (int, error) {
	return GetReferenceSlotWithContext(context.Background(), snapCfg)
}

// GetReferenceSlotWithContext queries configured RPCs using caller cancellation context.
func GetReferenceSlotWithContext(ctx context.Context, snapCfg SnapshotConfig) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg := snapCfg.toInternalConfig("")
	ctx = WithAllowedPrivateHosts(ctx, cfg.RPCAddresses...)
	referenceSlot, _, err := fetchClusterReferenceSlot(ctx, cfg.RPCAddresses)
	if err != nil {
		return 0, fmt.Errorf("error getting reference slot: %w", err)
	}
	return referenceSlot, nil
}

// WithSnapshotDownloadRedirectPolicy attaches blacklist and OnlyKnownRPC checks
// to ctx so HTTP redirects during snapshot streaming cannot bypass peer filters.
// Under OnlyKnownRPC, same-origin redirects on an already-authorized peer are
// allowed while cross-host redirects must target one of extraAllowed (discovered
// known-validator RPC endpoints).
func WithSnapshotDownloadRedirectPolicy(ctx context.Context, snapCfg SnapshotConfig, extraAllowed ...string) context.Context {
	bl := newSnapshotNodeBlacklist(snapCfg.NodeBlacklist)
	var allowedHostPorts map[string]struct{}
	var allowedHosts map[string]struct{}
	if snapCfg.OnlyKnownRPC && len(extraAllowed) > 0 {
		allowedHostPorts = make(map[string]struct{}, len(extraAllowed))
		allowedHosts = make(map[string]struct{})
		for _, ep := range extraAllowed {
			host, port, ok := parseSnapshotEndpointHostPort(ep)
			if !ok {
				continue
			}
			if port != "" {
				allowedHostPorts[net.JoinHostPort(host, port)] = struct{}{}
			} else {
				allowedHosts[host] = struct{}{}
			}
		}
	}
	return WithRedirectValidator(ctx, func(origin, target *url.URL) error {
		if target == nil {
			return fmt.Errorf("nil redirect URL")
		}
		if bl.contains(target.String()) {
			return fmt.Errorf("blocked redirect to blacklisted host %s", target.Hostname())
		}
		if snapCfg.OnlyKnownRPC {
			if origin != nil && sameOriginHostPort(origin, target) {
				return nil
			}
			host := normalizeSnapshotHost(target.Hostname())
			if _, ok := allowedHosts[host]; ok {
				return nil
			}
			if port := effectiveURLPort(target); port != "" {
				if _, ok := allowedHostPorts[net.JoinHostPort(host, port)]; ok {
					return nil
				}
			}
			return fmt.Errorf("blocked redirect to unknown host %s under snapshot.only_known_rpc", target.Hostname())
		}
		return nil
	})
}

const (
	maxSnapshotFilenameLen      = 200
	snapshotDownloadIdleTimeout = 30 * time.Second
)

func downloadResolvedSnapshotFile(ctx context.Context, targetURL, destDir string, validateFilename func(string) error) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(destDir) == "" {
		return "", fmt.Errorf("empty destination directory")
	}
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return "", err
	}
	targetParsed, perr := url.Parse(targetURL)
	if perr != nil || targetParsed.Hostname() == "" {
		return "", fmt.Errorf("invalid snapshot URL %s", RedactURL(targetURL))
	}
	reqCtx, reqCancel := context.WithCancel(ContextForSnapshotURL(ctx, targetURL))
	defer reqCancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
	if err != nil {
		return "", fmt.Errorf("build snapshot download request %s: %s", RedactURL(targetURL), SanitizeURLError(err))
	}
	req.Header.Set("User-Agent", snapshotHTTPUserAgent)

	resp, err := probeSampleClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("download %s: %s", RedactURL(targetURL), SanitizeURLError(err))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("download %s failed with HTTP %d", RedactURL(targetURL), resp.StatusCode)
	}
	resolvedURL := targetURL
	if resp.Request != nil && resp.Request.URL != nil {
		resolvedURL = resp.Request.URL.String()
	}
	filename := path.Base(filenameFromResponse(resolvedURL, resp))
	if filename == "" || filename == "." || filename == ".." || len(filename) > maxSnapshotFilenameLen || strings.ContainsAny(filename, `/\`) {
		return "", fmt.Errorf("invalid snapshot filename %q from %s", filename, RedactURL(resolvedURL))
	}
	if validateFilename != nil {
		if verr := validateFilename(filename); verr != nil {
			return "", verr
		}
	}

	tmp, err := os.CreateTemp(destDir, "."+filename+".partial-*")
	if err != nil {
		return "", err
	}
	tmpPath := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	buf := make([]byte, 256*1024)
	var n int64
	idleTimer := time.AfterFunc(snapshotDownloadIdleTimeout, reqCancel)
	defer idleTimer.Stop()
	for {
		idleTimer.Reset(snapshotDownloadIdleTimeout)
		nr, rerr := resp.Body.Read(buf)
		if nr > 0 {
			nw, werr := tmp.Write(buf[:nr])
			n += int64(nw)
			if werr != nil {
				_ = tmp.Close()
				return "", fmt.Errorf("write %s: %w", RedactURL(resolvedURL), werr)
			}
			if nw != nr {
				_ = tmp.Close()
				return "", fmt.Errorf("short write for %s: %w", RedactURL(resolvedURL), io.ErrShortWrite)
			}
		}
		if rerr != nil {
			if rerr == io.EOF {
				break
			}
			_ = tmp.Close()
			return "", fmt.Errorf("stream %s: %s", RedactURL(resolvedURL), SanitizeURLError(rerr))
		}
	}
	idleTimer.Stop()
	if n == 0 {
		_ = tmp.Close()
		return "", fmt.Errorf("empty snapshot response from %s", RedactURL(resolvedURL))
	}
	if resp.ContentLength > 0 && n != resp.ContentLength {
		_ = tmp.Close()
		return "", fmt.Errorf("short download from %s: got %d of %d bytes", RedactURL(resolvedURL), n, resp.ContentLength)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	finalPath := filepath.Join(destDir, filename)
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return "", err
	}
	cleanupTmp = false
	return finalPath, nil
}

// DownloadSnapshotWithConfig is like DownloadSnapshot but accepts custom config
func DownloadSnapshotWithConfig(ctx context.Context, path string, snapCfg SnapshotConfig) (string, int, int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	defer suppressStdlogOutput()()
	cfg := snapCfg.toInternalConfig(path)
	blacklist := newSnapshotNodeBlacklist(snapCfg.NodeBlacklist)
	ctx = WithAllowedPrivateHosts(ctx, cfg.RPCAddresses...)
	ctx = WithSnapshotDownloadRedirectPolicy(ctx, snapCfg)

	candidates, err := getSnapshotCandidatesWithInfoLocked(ctx, snapCfg)
	if err != nil {
		return "", 0, 0, err
	}
	_ = blacklist

	var finalPath string
	var downloadErr error
	var referenceSlot int
	var snapshotSlot int

	maxAttempts := snapCfg.MaxSnapshotURLAttempts
	if maxAttempts <= 0 {
		maxAttempts = len(candidates)
	}

	for i, cand := range candidates {
		if ctx.Err() != nil {
			return "", 0, 0, ctx.Err()
		}
		if i >= maxAttempts {
			break
		}
		referenceSlot = cand.ReferenceSlot
		targetURL := cand.URL
		candCtx := WithSnapshotDownloadRedirectPolicy(ctx, snapCfg, cand.SourceRPC, targetURL)
		if targetURL == "" {
			var rerr error
			targetURL, _, _, _, rerr = resolveSnapshotKind(candCtx, cand.SourceRPC, "full")
			if rerr != nil {
				downloadErr = rerr
				continue
			}
			candCtx = WithSnapshotDownloadRedirectPolicy(ctx, snapCfg, cand.SourceRPC, targetURL)
		}
		if i > 0 {
			mlog.Log.Infof("Trying fallback source #%d: %s", i+1, RedactURL(cand.SourceRPC))
		}

		mlog.Log.Infof("Downloading from: %s (rank #%d)", RedactURL(targetURL), i+1)
		downloadStart := time.Now()
		var parsedSlot int64
		downloaded, derr := downloadResolvedSnapshotFile(candCtx, targetURL, path, func(fn string) error {
			slot, ok := parseFullSnapshotFilename(fn)
			if !ok {
				return fmt.Errorf("unexpected full snapshot filename %q", fn)
			}
			parsedSlot = slot
			return nil
		})
		if derr == nil && downloaded != "" {
			snapshotSlot = int(parsedSlot)
			finalPath = downloaded
			mlog.Log.Infof("Successfully downloaded snapshot from %s in %s", RedactURL(cand.SourceRPC), time.Since(downloadStart))
			break
		}
		downloadErr = derr
		if ctx.Err() != nil {
			return "", 0, 0, ctx.Err()
		}
		if downloadErr != nil {
			mlog.Log.Infof("Failed to download from %s: %v. Trying next...", RedactURL(cand.SourceRPC), downloadErr)
		}
	}

	if finalPath == "" {
		return "", 0, 0, fmt.Errorf("failed to download snapshot from any RPC node (tried %d nodes, last error: %v)", maxAttempts, downloadErr)
	}

	mlog.Log.Infof("Downloaded full snapshot: slot=%d, path=%s", snapshotSlot, finalPath)
	return finalPath, referenceSlot, snapshotSlot, nil
}

// DownloadIncrementalSnapshot downloads an incremental snapshot that matches
// the given fullSnapshotSlot.
//
// It returns: (downloadPath, baseSlot, endSlot, error)
//
// This function uses the new FindMatchingIncremental API to search across
// ranked nodes for an incremental snapshot that matches the full snapshot.
func DownloadIncrementalSnapshot(rpcEndpoints []string, path string, referenceSlot int, fullSnapshotSlot int) (string, int, int, error) {
	cfg := DefaultSnapshotConfig()
	cfg.RPCAddresses = rpcEndpoints
	return DownloadIncrementalSnapshotWithConfig(path, referenceSlot, fullSnapshotSlot, cfg)
}

// selectIncrementalSnapshotCandidates evaluates peers (trying the cached peer
// subset from the initial cluster scan first, then falling back to full cluster
// discovery) and ranks incremental mirrors by IncSlot freshness and IncURL
// Range throughput without requiring FullSlot > 0 or slow Stage 2 burns.
func selectIncrementalSnapshotCandidates(
	ctx context.Context,
	snapCfg SnapshotConfig,
	cfg config.Config,
	blacklist snapshotNodeBlacklist,
	referenceSlot int,
	fullSnapshotSlot int,
) ([]rpc.RankedNode, error) {
	return selectIncrementalSnapshotCandidatesWithOptions(ctx, snapCfg, cfg, blacklist, referenceSlot, fullSnapshotSlot, false)
}

func selectIncrementalSnapshotCandidatesWithOptions(
	ctx context.Context,
	snapCfg SnapshotConfig,
	cfg config.Config,
	blacklist snapshotNodeBlacklist,
	referenceSlot int,
	fullSnapshotSlot int,
	skipCache bool,
) ([]rpc.RankedNode, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = WithAllowedPrivateHosts(ctx, cfg.RPCAddresses...)
	ctx = WithSnapshotDownloadRedirectPolicy(ctx, snapCfg)

	probeCandidates := func(nodes []rpc.RPCNode) ([]rpc.RankedNode, int) {
		nodes, _ = filterSnapshotRPCNodes(nodes, blacklist)
		if len(nodes) == 0 {
			return nil, 0
		}
		probeCtx := WithSnapshotDownloadRedirectPolicy(ctx, snapCfg, rpcNodeAddresses(nodes)...)
		results, stats, sizeHints, _ := evaluateNodesFast(probeCtx, nodes, cfg, referenceSlot)
		results, _ = filterSnapshotNodeResults(results, blacklist, snapCfg.OnlyKnownRPC)
		if snapCfg.Verbose && stats != nil {
			filterCfg := rpc.FilterConfig{
				MaxRTTMs:        cfg.MaxRTTMs,
				FullThreshold:   cfg.FullThreshold,
				IncThreshold:    cfg.IncrementalThreshold,
				MinVersion:      cfg.MinNodeVersion,
				AllowedVersions: cfg.AllowedNodeVersions,
			}
			logProbeReport(stats, filterCfg)
		}
		var baseMatching []rpc.NodeResult
		for _, r := range results {
			if r.HasInc && r.IncBase == int64(fullSnapshotSlot) {
				baseMatching = append(baseMatching, r)
			}
		}
		if len(baseMatching) == 0 {
			return nil, 0
		}
		ranked := rankIncrementalNodesFast(probeCtx, baseMatching, cfg, referenceSlot, snapCfg.MinIncrementalSpeedMBs, sizeHints)
		return ranked, len(baseMatching)
	}

	if !skipCache {
		if cached := lookupCachedSnapshotPeers(snapCfg); len(cached) > 0 {
			mlog.Log.Infof("Probing %d remembered cluster peers for incremental base %d...", len(cached), fullSnapshotSlot)
			if ranked, matched := probeCandidates(cached); len(ranked) > 0 {
				mlog.Log.Infof("Incremental peer cache hit: %d/%d peers match base slot %d", len(ranked), matched, fullSnapshotSlot)
				return ranked, nil
			}
			mlog.Log.Infof("Cached peers had no qualifying incremental for base %d; falling back to full cluster scan...", fullSnapshotSlot)
		}
	}

	preferredRPC := ""
	if len(cfg.RPCAddresses) > 0 {
		preferredRPC = cfg.RPCAddresses[0]
	}
	nodes, err := discoverSnapshotRPCNodes(ctx, snapCfg, cfg, preferredRPC)
	if err != nil {
		return nil, err
	}
	var skipped int
	nodes, skipped = filterSnapshotRPCNodes(nodes, blacklist)
	logSnapshotBlacklist("discovered", skipped, len(nodes))
	if len(nodes) == 0 {
		return nil, fmt.Errorf("all discovered rpc nodes were excluded by snapshot.node_blacklist")
	}
	ctx = WithSnapshotDownloadRedirectPolicy(ctx, snapCfg, rpcNodeAddresses(nodes)...)

	results, stats, sizeHints, _ := evaluateNodesFast(ctx, nodes, cfg, referenceSlot)
	results, skipped = filterSnapshotNodeResults(results, blacklist, snapCfg.OnlyKnownRPC)
	logSnapshotBlacklist("evaluated", skipped, len(results))
	rememberSnapshotPeers(snapCfg, results, int64(fullSnapshotSlot))

	if snapCfg.Verbose && stats != nil {
		filterCfg := rpc.FilterConfig{
			MaxRTTMs:        cfg.MaxRTTMs,
			FullThreshold:   cfg.FullThreshold,
			IncThreshold:    cfg.IncrementalThreshold,
			MinVersion:      cfg.MinNodeVersion,
			AllowedVersions: cfg.AllowedNodeVersions,
		}
		logProbeReport(stats, filterCfg)
	}

	var baseMatching []rpc.NodeResult
	for _, r := range results {
		if r.HasInc && r.IncBase == int64(fullSnapshotSlot) {
			baseMatching = append(baseMatching, r)
		}
	}
	mlog.Log.Infof("Incremental base matching: %d nodes have base slot %d", len(baseMatching), fullSnapshotSlot)
	if len(baseMatching) == 0 {
		return nil, fmt.Errorf("no nodes found with incremental base slot %d", fullSnapshotSlot)
	}

	ranked := rankIncrementalNodesFast(ctx, baseMatching, cfg, referenceSlot, snapCfg.MinIncrementalSpeedMBs, sizeHints)
	if len(ranked) == 0 {
		return nil, fmt.Errorf("no nodes found with incremental base slot %d within threshold (strict: %d, relaxed: %d)",
			fullSnapshotSlot, cfg.IncrementalThreshold, cfg.IncrementalThreshold*2)
	}
	return ranked, nil
}

// DownloadIncrementalSnapshotWithConfig is like DownloadIncrementalSnapshot but accepts custom config
func DownloadIncrementalSnapshotWithConfig(path string, referenceSlot int, fullSnapshotSlot int, snapCfg SnapshotConfig) (string, int, int, error) {
	defer suppressStdlogOutput()()
	cfg := snapCfg.toInternalConfig(path)
	blacklist := newSnapshotNodeBlacklist(snapCfg.NodeBlacklist)
	ctx := WithAllowedPrivateHosts(context.Background(), cfg.RPCAddresses...)
	ctx = WithSnapshotDownloadRedirectPolicy(ctx, snapCfg)

	mlog.Log.Infof("Searching for incremental snapshot matching full slot %d...", fullSnapshotSlot)

	tryRanked := func(rankedNodes []rpc.RankedNode) (string, int, int, error) {
		maxAttempts := snapCfg.MaxSnapshotURLAttempts
		if maxAttempts <= 0 {
			maxAttempts = len(rankedNodes)
		}
		var lastErr error
		for i := 0; i < min(maxAttempts, len(rankedNodes)); i++ {
			cand := rankedNodes[i].Result
			resolvedURL := cand.IncURL
			candCtx := WithSnapshotDownloadRedirectPolicy(ctx, snapCfg, cand.RPC, resolvedURL)
			base := int(cand.IncBase)
			end := int(cand.IncSlot)
			if resolvedURL == "" || base != fullSnapshotSlot || end <= base {
				var rerr error
				resolvedURL, base, end, _, rerr = resolveSnapshotKind(candCtx, cand.RPC, "incremental")
				if rerr != nil {
					invalidateCachedSnapshotPeer(snapCfg, cand.RPC)
					lastErr = rerr
					continue
				}
				candCtx = WithSnapshotDownloadRedirectPolicy(ctx, snapCfg, cand.RPC, resolvedURL)
			}
			if base != fullSnapshotSlot || end <= base {
				invalidateCachedSnapshotPeer(snapCfg, cand.RPC)
				lastErr = fmt.Errorf("incremental range (%d..%d) on %s does not match full base %d", base, end, RedactURL(cand.RPC), fullSnapshotSlot)
				continue
			}
			mlog.Log.Infof("Downloading matching incremental on %s: base=%d, end=%d", RedactURL(cand.RPC), base, end)
			downloadStart := time.Now()
			var parsedBase, parsedEnd int64
			finalPath, derr := downloadResolvedSnapshotFile(candCtx, resolvedURL, path, func(fn string) error {
				b, e, ok := parseIncrementalSnapshotFilename(fn)
				if !ok || int(b) != fullSnapshotSlot || int(e) <= fullSnapshotSlot {
					return fmt.Errorf("incremental snapshot %q failed base/end validation (want base=%d)", fn, fullSnapshotSlot)
				}
				parsedBase, parsedEnd = b, e
				return nil
			})
			if derr != nil || finalPath == "" {
				invalidateCachedSnapshotPeer(snapCfg, cand.RPC)
				lastErr = derr
				continue
			}
			mlog.Log.Infof("Downloaded incremental snapshot from %s in %s", RedactURL(cand.RPC), time.Since(downloadStart))
			mlog.Log.Infof("Downloaded incremental snapshot: base=%d, end=%d, path=%s", parsedBase, parsedEnd, finalPath)
			return finalPath, int(parsedBase), int(parsedEnd), nil
		}
		return "", 0, 0, lastErr
	}

	rankedNodes, err := selectIncrementalSnapshotCandidatesWithOptions(ctx, snapCfg, cfg, blacklist, referenceSlot, fullSnapshotSlot, false)
	if err != nil {
		return "", 0, 0, err
	}
	if p, b, e, lerr := tryRanked(rankedNodes); p != "" {
		return p, b, e, nil
	} else {
		// One fresh discovery pass bypassing cached peers when cached candidates failed.
		if freshRanked, ferr := selectIncrementalSnapshotCandidatesWithOptions(ctx, snapCfg, cfg, blacklist, referenceSlot, fullSnapshotSlot, true); ferr == nil {
			if p2, b2, e2, lerr2 := tryRanked(freshRanked); p2 != "" {
				return p2, b2, e2, nil
			} else if lerr2 != nil {
				lerr = lerr2
			}
		}
		return "", 0, 0, fmt.Errorf("failed to download incremental from any matching candidate (last error: %v)", lerr)
	}
}

// ExtractIncrementalSnapshotSlots extracts the base and end slots from an
// incremental snapshot filename.
//
// Expected format: incremental-snapshot-{baseSlot}-{endSlot}-{hash}.tar.zst
// Returns: (baseSlot, endSlot)
func ExtractIncrementalSnapshotSlots(path string) (int, int) {
	parts := strings.Split(path, "/")
	filename := parts[len(parts)-1]

	parts = strings.Split(filename, "-")
	if len(parts) < 4 {
		panic(fmt.Sprintf("invalid incremental snapshot filename format: %s", path))
	}

	slotStr := parts[2]
	slot, err := strconv.Atoi(slotStr)
	if err != nil {
		panic(fmt.Sprintf("failed to parse base slot from %s: %v", path, err))
	}

	incrSlotStr := parts[3]
	incrSlot, err := strconv.Atoi(incrSlotStr)
	if err != nil {
		panic(fmt.Sprintf("failed to parse end slot from %s: %v", path, err))
	}

	return slot, incrSlot
}

// extractFullSnapshotSlot extracts the slot from a full snapshot filename.
//
// Expected format: snapshot-{slot}-{hash}.tar.zst
// Returns: slot number
//
// This is kept for backward compatibility but now also uses the new API
func extractFullSnapshotSlot(path string) int {
	parts := strings.Split(path, "/")
	filename := parts[len(parts)-1]

	parts = strings.Split(filename, "-")
	if len(parts) < 3 {
		panic(fmt.Sprintf("invalid full snapshot filename format: %s", path))
	}

	slotStr := parts[1]
	slot, err := strconv.Atoi(slotStr)
	if err != nil {
		panic(fmt.Sprintf("failed to parse slot from %s: %v", path, err))
	}

	return slot
}

const (
	// incrementalFreshnessBandSlots defines "near-tie" for incremental
	// recency: surveyed candidates within this many slots of the freshest
	// end found compete on download speed; anything staler is dropped.
	// Incrementals are small downloads, so freshness dominates speed —
	// ~256 slots is a couple of snapshot-production intervals.
	incrementalFreshnessBandSlots = int64(256)

	// incrementalSameSourceFreshSlots bounds the same-source shortcut: the
	// full-snapshot source's own incremental is taken WITHOUT a cluster
	// survey only when it ends within this many slots of the live tip.
	// Staler than this (even inside the acceptance threshold), a survey is
	// worth the extra seconds — another node likely has fresher.
	incrementalSameSourceFreshSlots = int64(512)
)

// restrictToFreshestIncrementals keeps only candidates whose incremental end
// is within band slots of the freshest end present, so the subsequent speed
// ranking chooses among near-equally-fresh options instead of trading
// recency for bandwidth.
func restrictToFreshestIncrementals(results []rpc.NodeResult, band int64) []rpc.NodeResult {
	var bestEnd int64
	for _, r := range results {
		if r.IncSlot > bestEnd {
			bestEnd = r.IncSlot
		}
	}
	if bestEnd == 0 {
		return results
	}
	var fresh []rpc.NodeResult
	for _, r := range results {
		if bestEnd-r.IncSlot <= band {
			fresh = append(fresh, r)
		}
	}
	if len(fresh) == 0 {
		return results
	}
	if len(fresh) < len(results) {
		mlog.Log.Infof("Incremental selection: %d/%d candidates within %d slots of the freshest end %d; speed ranks among those",
			len(fresh), len(results), band, bestEnd)
	}
	return fresh
}

// GetIncrementalSnapshotURL finds an incremental snapshot URL that matches the full snapshot.
// It first tries the same source as the full snapshot, then searches other nodes if needed.
// Returns: (httpURL, baseSlot, endSlot, error)
//
// Fallback strategy (different from full snapshot):
//  1. Try the same node that provided the full snapshot (fastest, most likely match)
//  2. If that fails, find ALL nodes with matching base slot (more flexible than full snapshot)
//  3. Among matching nodes, prioritize by:
//     a. Freshness (highest end slot = most recent incremental)
//     b. Speed (faster downloads preferred when end slots are equal)
//  4. Try multiple candidates for resilience (uses MaxSnapshotURLAttempts)
func GetIncrementalSnapshotURL(fullSnapshotURL string, referenceSlot int, fullSnapshotSlot int, snapCfg SnapshotConfig) (string, int, int, error) {
	return GetIncrementalSnapshotURLFromSource(context.Background(), "", fullSnapshotURL, referenceSlot, fullSnapshotSlot, snapCfg)
}

// GetIncrementalSnapshotURLFromSource is like GetIncrementalSnapshotURL but honors
// caller cancellation via ctx and allows specifying preferredSourceRPC when the
// full snapshot is read from a local cache or redirect target.
func GetIncrementalSnapshotURLFromSource(ctx context.Context, preferredSourceRPC string, fullSnapshotURL string, referenceSlot int, fullSnapshotSlot int, snapCfg SnapshotConfig) (string, int, int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	defer suppressStdlogOutput()()
	cfg := snapCfg.toInternalConfig("")
	blacklist := newSnapshotNodeBlacklist(snapCfg.NodeBlacklist)
	ctx = WithAllowedPrivateHosts(ctx, snapCfg.RPCAddresses...)
	ctx = WithSnapshotDownloadRedirectPolicy(ctx, snapCfg)

	sourceNodeRPC := strings.TrimSpace(preferredSourceRPC)
	if sourceNodeRPC == "" && (strings.HasPrefix(fullSnapshotURL, "http://") || strings.HasPrefix(fullSnapshotURL, "https://")) {
		parts := strings.Split(fullSnapshotURL, "/")
		if len(parts) >= 3 {
			sourceNodeRPC = strings.Join(parts[:3], "/") // protocol + // + host:port
		}
	}

	// Step 1: Try to get incremental from the same source as the full snapshot
	// A snapshot URL may be a redirect target, not a validator RPC address.
	// Restricted mode always resolves eligible peers through identity discovery.
	if snapCfg.OnlyKnownRPC {
		mlog.Log.FileOnlyf("Skipping same-source incremental shortcut: snapshot.only_known_rpc requires identity discovery")
	} else if sourceNodeRPC != "" && blacklist.contains(sourceNodeRPC) {
		mlog.Log.Infof("Skipping same-source incremental check because %s is in snapshot.node_blacklist", RedactURL(sourceNodeRPC))
	} else if sourceNodeRPC != "" {
		mlog.Log.FileOnlyf("Checking same source for incremental (base slot %d): %s", fullSnapshotSlot, RedactURL(sourceNodeRPC))
		resolvedURL, baseSlot, endSlot, _, err := resolveSnapshotKind(ctx, sourceNodeRPC, "incremental")

		if err == nil && resolvedURL != "" && baseSlot == fullSnapshotSlot && endSlot > baseSlot && !blacklist.contains(resolvedURL) {
			age := int64(referenceSlot) - int64(endSlot)
			limit := incrementalSameSourceFreshSlots
			if snapCfg.IncrementalThreshold > 0 {
				limit = min(limit, int64(snapCfg.IncrementalThreshold))
			}
			if referenceSlot > 0 && absInt64Diff(int64(referenceSlot), int64(endSlot)) > limit {
				mlog.Log.Infof("Same source incremental is %d slots behind tip (shortcut bar: %d). Surveying cluster for a fresher one...",
					age, limit)
			} else {
				mlog.Log.Infof("📸 Incremental snapshot source: %s (same as full, base=%d, end=%d, age=%d slots)",
					RedactURL(sourceNodeRPC), baseSlot, endSlot, age)
				return resolvedURL, baseSlot, endSlot, nil
			}
		} else {
			mlog.Log.Infof("Same source unavailable for incremental. Searching cluster...")
		}
	}

	// Step 2: Search remembered healthy peers first, falling back once to a fresh cluster scan if cached peers fail resolution.
	mlog.Log.Infof("Searching cluster for incremental snapshot matching full slot %d...", fullSnapshotSlot)

	pickCandidateURL := func(matchingNodes []rpc.RankedNode) (string, int, int, string, error) {
		mlog.Log.Infof("Found %d nodes with matching base slot %d", len(matchingNodes), fullSnapshotSlot)
		if snapCfg.Verbose && len(matchingNodes) > 0 {
			mlog.Log.Infof("Top candidates with matching base:")
			for i := 0; i < min(3, len(matchingNodes)); i++ {
				node := matchingNodes[i]
				mlog.Log.Infof("  #%d: %s (end slot: %d, %.1f MB/s)",
					i+1, RedactURL(node.Result.RPC), node.Result.IncSlot, node.S1.MedianMBs)
			}
		}

		maxAttempts := snapCfg.MaxSnapshotURLAttempts
		if maxAttempts <= 0 {
			maxAttempts = len(matchingNodes)
		}

		var urlErr error
		for i := 0; i < min(maxAttempts, len(matchingNodes)); i++ {
			if ctx.Err() != nil {
				return "", 0, 0, "", ctx.Err()
			}
			node := matchingNodes[i]
			if i > 0 {
				mlog.Log.Infof("Trying fallback incremental source #%d: %s (end slot: %d)",
					i+1, RedactURL(node.Result.RPC), node.Result.IncSlot)
			}
			if snapCfg.Verbose {
				mlog.Log.Infof("Getting incremental URL from %s (base=%d, end=%d)",
					RedactURL(node.Result.RPC), node.Result.IncBase, node.Result.IncSlot)
			}

			if node.Result.IncURL != "" && int(node.Result.IncBase) == fullSnapshotSlot && node.Result.IncSlot > node.Result.IncBase {
				return node.Result.IncURL, int(node.Result.IncBase), int(node.Result.IncSlot), node.Result.RPC, nil
			}

			candCtx := WithSnapshotDownloadRedirectPolicy(ctx, snapCfg, node.Result.RPC)
			resolvedURL, baseSlot, endSlot, _, err := resolveSnapshotKind(candCtx, node.Result.RPC, "incremental")
			if err == nil && resolvedURL != "" && baseSlot == fullSnapshotSlot && endSlot > baseSlot {
				return resolvedURL, baseSlot, endSlot, node.Result.RPC, nil
			}
			invalidateCachedSnapshotPeer(snapCfg, node.Result.RPC)
			if err != nil {
				urlErr = err
			} else {
				urlErr = fmt.Errorf("base slot mismatch: got %d, need %d", baseSlot, fullSnapshotSlot)
			}
		}
		return "", 0, 0, "", urlErr
	}

	matchingNodes, err := selectIncrementalSnapshotCandidatesWithOptions(ctx, snapCfg, cfg, blacklist, referenceSlot, fullSnapshotSlot, false)
	if err != nil {
		return "", 0, 0, err
	}
	incrURL, incrBaseSlot, incrEndSlot, selectedNode, urlErr := pickCandidateURL(matchingNodes)
	if incrURL == "" && ctx.Err() == nil {
		if freshNodes, ferr := selectIncrementalSnapshotCandidatesWithOptions(ctx, snapCfg, cfg, blacklist, referenceSlot, fullSnapshotSlot, true); ferr == nil {
			incrURL, incrBaseSlot, incrEndSlot, selectedNode, urlErr = pickCandidateURL(freshNodes)
		}
	}
	if incrURL == "" {
		return "", 0, 0, fmt.Errorf("failed to get incremental URL from any matching node (last error: %v)", urlErr)
	}

	mlog.Log.Infof("📸 Incremental snapshot source: %s (base=%d, end=%d)",
		RedactURL(selectedNode), incrBaseSlot, incrEndSlot)
	return incrURL, incrBaseSlot, incrEndSlot, nil
}
