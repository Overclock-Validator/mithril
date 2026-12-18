package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/config"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	"github.com/Overclock-Validator/mithril/pkg/shredcap"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/gagliardetto/solana-go"
	"github.com/spf13/cobra"
)

// replayPhaseTimers mirrors --replay-phase-timers.
var replayPhaseTimers = true

// backtestMode is set while `mithril backtest` drives the node in-process.
var backtestMode bool

// stateReadyAt is when runLive finished building or opening (and rewinding)
// the AccountsDB.
var stateReadyAt time.Time

// lastReplayResult is the replay result of the most recent runLive, read by
// backtest to decide its exit status.
var lastReplayResult *replay.ReplayResult

// lastSnapshotReport records emitted snapshot stats for the most recent runLive.
var lastSnapshotReport *replay.SnapshotServiceReport

type snapshotExportSettings struct {
	enabled           bool
	outputDir         string
	fullEveryFolds    int
	incrEveryFolds    int
	fullIntervalSlots uint64
	incrIntervalSlots uint64
	timingMode        string
	throttleMBps      int64
	zstdConc          int
	readWorkers       int
	keepFull          int
	maxIncrAgeSlots   uint64
	cancelOnExit      bool
}

var backtestSnapshotOverride *snapshotExportSettings

var bt struct {
	capture, snapshot, incremental, accounts, workdir string
	cluster, genesisHash                              string
	endSlot, measureFrom                              uint64
	warmup, txpar                                     int
	verifySignatures, phaseTimers                     bool
	cache                                             string
	foldBatchSlots                                    int
	snapshotEmitMode                                  string
	snapshotFullEveryFolds                            int
	snapshotIncrEveryFolds                            int
	snapshotFullIntervalSlots                         uint64
	snapshotIncrIntervalSlots                         uint64
	snapshotTiming                                    string
	snapshotThrottleMBps                              int64
	snapshotZstdConc                                  int
	snapshotReadWorkers                               int
	snapshotOutDir                                    string
	snapshotCancelOnExit                              bool
	snapshotThrottleSet                               bool
}

// Backtest replays a shredcap capture offline, the way firedancer-dev
// backtest does: state from snapshot files (or an existing AccountsDB at the
// capture's checkpoint), blocks only from the capture, every bank hash checked
// against the capture, then a timing summary.
var Backtest = cobra.Command{
	Use:   "backtest",
	Short: "Replay a shredcap capture offline and report replay timing",
	Long: `Replay a Firedancer shredcap capture (.pcapng or .pcapng.zst) with no network.

Settings come from flags or from a backtest configuration file (--config FILE,
laid out like firedancer-dev backtest's; see backtest.example.toml). Flags
override the file.

The node starts from local snapshot files (--snapshot, --incremental) or from
an existing AccountsDB that holds the capture's starting slot (--accounts),
replays every block in the capture, stops at the first block whose bank hash
differs from the capture's record (exit status 1), and prints a timing summary.
All files it writes go under --workdir. Repeat runs reuse the workdir: the
imported capture is kept and the AccountsDB is rewound instead of rebuilt.`,
	Args: cobra.NoArgs,
	RunE: runBacktest,
}

func init() {
	f := Backtest.Flags()
	f.StringVar(&bt.capture, "capture", "", "Shredcap capture to replay (.pcapng or .pcapng.zst)")
	f.StringVar(&bt.snapshot, "snapshot", "", "Full snapshot archive to start from (snapshot-<slot>-<hash>.tar.zst)")
	f.StringVar(&bt.incremental, "incremental", "", "Incremental snapshot archive on top of --snapshot")
	f.StringVar(&bt.accounts, "accounts", "", "Existing AccountsDB at (or rewindable to) the capture's starting slot, instead of --snapshot")
	f.StringVar(&bt.workdir, "workdir", "", "Directory for everything the backtest writes (created if missing; reused across runs)")
	f.StringVar(&bt.cluster, "cluster", "mainnet", "Cluster the capture comes from (mainnet, testnet, devnet, or a custom name with --genesis-hash)")
	f.StringVar(&bt.genesisHash, "genesis-hash", "", "Genesis hash of a custom cluster")
	f.Uint64Var(&bt.endSlot, "end-slot", 0, "Last slot to replay (0 = the capture's last block)")
	f.Uint64Var(&bt.measureFrom, "measure-from", 0, "Leave blocks before this slot out of the timing summary")
	f.IntVar(&bt.warmup, "warmup", 30, "Leading measured blocks left out of the timing summary (default 0 with --cache cold)")
	f.StringVar(&bt.cache, "cache", cacheNormal, "AccountsDB page cache at replay start: normal (evicted, warm-up excluded: a node that has been running), cold (evicted, measured from the first block: just restarted) or warm (left as earlier runs left it: least noisy, for A/B)")
	f.IntVar(&bt.txpar, "txpar", 8, "Transaction execution workers")
	f.BoolVar(&bt.phaseTimers, "phase-timers", false, "Time each transaction phase and instruction dispatch, as a live node does (about 1% of SlotReplay; SlotReplay and TxLoop are timed either way)")
	f.BoolVar(&bt.verifySignatures, "verify-shred-signatures", false, "Check every shred's leader signature as replay reads it (off by default, like firedancer-dev backtest; adds signature work to the timed run)")
	f.IntVar(&bt.foldBatchSlots, "fold-batch-slots", 0, "Override storage.fold_batch_slots in backtest.toml (0 = 128 default; 32..512)")
	f.StringVar(&bt.snapshotEmitMode, "snapshot-emit-mode", "", "Emit snapshots in tandem with folds during backtest: incr, full, or both")
	f.IntVar(&bt.snapshotFullEveryFolds, "snapshot-full-every-folds", 0, "Emit a full snapshot every N folds (defaults to 1 in full, 2 in both)")
	f.IntVar(&bt.snapshotIncrEveryFolds, "snapshot-incr-every-folds", 0, "Emit an incremental snapshot every N folds (defaults to 1 when mode is incr/both)")
	f.Uint64Var(&bt.snapshotFullIntervalSlots, "snapshot-full-interval-slots", 0, "Emit a full snapshot every S slots across folds (e.g. 25000)")
	f.Uint64Var(&bt.snapshotIncrIntervalSlots, "snapshot-incr-interval-slots", 0, "Emit an incremental snapshot every S slots across folds (e.g. 1000)")
	f.StringVar(&bt.snapshotTiming, "snapshot-timing", replay.SnapshotTimingTandem, "Snapshot timing strategy relative to folds: tandem, staggered, or unthrottled")
	f.Int64Var(&bt.snapshotThrottleMBps, "snapshot-throttle-mbps", 0, "Payload limit in MiB/s (tandem/staggered default to 200; explicit 0 removes the limit; ignored in unthrottled mode)")
	f.IntVar(&bt.snapshotZstdConc, "snapshot-zstd-conc", 0, "Override snapshot zstd encoder concurrency (0 = mode default)")
	f.IntVar(&bt.snapshotReadWorkers, "snapshot-read-workers", 0, "Override snapshot full-archive file reader workers (0 = mode default)")
	f.StringVar(&bt.snapshotOutDir, "snapshot-out-dir", "", "Directory where emitted snapshots are written (default <workdir>/snapshots)")
	f.BoolVar(&bt.snapshotCancelOnExit, "snapshot-cancel-on-exit", false, "Cancel unfinished background snapshot writes once backtest replay exits (for overlap benchmarking)")
}

func runBacktest(cmd *cobra.Command, _ []string) error {
	started := time.Now()
	cmd.SilenceUsage = true // a refusal is a message, not a usage error
	bt.snapshotThrottleSet = cmd.Flags().Changed("snapshot-throttle-mbps")
	// --config names a backtest configuration file (never a node config);
	// flags override what it sets.
	userConfig := config.ConfigFile
	warmupFromFile := false
	if userConfig != "" {
		f, err := loadBacktestFile(userConfig)
		if err != nil {
			return err
		}
		applyBacktestFile(f, userConfig, cmd.Flags())
		warmupFromFile = f.Backtest.Warmup != nil
	}
	if err := validateBacktestOptions(); err != nil {
		return err
	}
	if bt.cache == cacheCold && !cmd.Flags().Changed("warmup") && !warmupFromFile {
		bt.warmup = 0 // cold measures the restart itself
	}
	clusterInfo, err := config.ResolveCluster(bt.cluster, bt.genesisHash)
	if err != nil {
		return err
	}
	workdir, err := filepath.Abs(bt.workdir)
	if err != nil {
		return err
	}
	marker, err := openBacktestWorkdir(workdir)
	if err != nil {
		return err
	}
	if marker.Version == 0 {
		// Claim a new workdir before writing anything else into it, so a run
		// that fails part-way leaves a directory later runs recognise.
		if err := writeBacktestMarker(workdir, marker); err != nil {
			return err
		}
		marker.Version = 1
	}
	fp, err := fingerprintCapture(bt.capture)
	if err != nil {
		return err
	}

	var snapshotSlot uint64
	if bt.snapshot != "" {
		if snapshotSlot, err = backtestSnapshotSlot(bt.snapshot, bt.incremental); err != nil {
			return err
		}
		for _, p := range []string{bt.snapshot, bt.incremental} {
			if p == "" {
				continue
			}
			if _, err := os.Stat(p); err != nil {
				return err
			}
		}
	}
	// Firedancer skips capture shreds at or below the snapshot slot; the
	// import keeps only the slots after it.
	fromSlot := uint64(0)
	if snapshotSlot > 0 {
		fromSlot = snapshotSlot + 1
	}
	// Inspect the store before importing, so a refusal costs no import.
	store := bt.accounts
	builtAt := uint64(0)
	if store == "" {
		store = filepath.Join(workdir, "accounts")
	} else if store, err = filepath.Abs(store); err != nil {
		return err
	}
	view, err := backtestStoreView(store)
	if err != nil {
		return err
	}
	if bt.accounts == "" && view.HasState {
		if marker.SnapshotSlot != 0 && marker.SnapshotSlot != snapshotSlot {
			return fmt.Errorf("%s was built from a snapshot at slot %d, not %d; use a new --workdir", store, marker.SnapshotSlot, snapshotSlot)
		}
		builtAt = marker.SnapshotSlot
	}

	man, err := backtestCorpus(cmd, workdir, &marker, fp, fromSlot)
	if err != nil {
		return err
	}
	if snapshotSlot > 0 && man.Checkpoint != snapshotSlot {
		if man.Checkpoint > snapshotSlot {
			return fmt.Errorf("snapshot too old for capture: the capture's first block after slot %d builds on slot %d, and the blocks between are not in the capture", snapshotSlot, man.Checkpoint)
		}
		return fmt.Errorf("the capture's first block after the snapshot (slot %d) builds on slot %d, not on the snapshot slot %d", man.Slots[0], man.Checkpoint, snapshotSlot)
	}

	plan, err := planBacktestStart(man.Checkpoint, snapshotSlot > 0, builtAt, view)
	if err != nil {
		return err
	}
	export := buildBacktestSnapshotOverride(workdir)
	if export != nil && export.fullEveryFolds == 0 && export.fullIntervalSlots == 0 && plan.FirstSlot > man.Checkpoint+1 {
		return fmt.Errorf("incremental-only snapshot export cannot reuse a workdir past the full snapshot; use a fresh --workdir or enable full snapshots")
	}
	if plan.Note != "" {
		fmt.Fprintln(cmd.OutOrStdout(), plan.Note)
	}
	if plan.RewindTo != 0 && bt.accounts == "" {
		// Rewound data in the workdir's own store is never needed again.
		_ = os.RemoveAll(filepath.Join(store, "accounts", "rewound"))
	}

	expected, err := captureBankHashes(man)
	if err != nil {
		return err
	}
	head, err := backtestHead(man.Slots, plan.FirstSlot, bt.endSlot)
	if err != nil {
		return err
	}
	if bt.endSlot != 0 && head != bt.endSlot {
		fmt.Fprintf(cmd.OutOrStdout(), "slot %d is not a block in the capture's chain; stopping at slot %d\n", bt.endSlot, head)
	}
	blocks := 0
	for _, s := range man.Slots {
		if s >= plan.FirstSlot && s <= head {
			blocks++
		}
	}

	shredDir := filepath.Join(workdir, "shred")
	if _, err := prepareBacktestShredStore(filepath.Join(workdir, "corpus"), shredDir, clusterInfo); err != nil {
		return fmt.Errorf("restore the capture into the shred spool: %w", err)
	}
	cfgPath := filepath.Join(workdir, "backtest.toml")
	effectiveK := bt.foldBatchSlots
	if effectiveK <= 0 {
		effectiveK = 128
	}
	horizon := max(64, (len(man.Slots)+effectiveK-1)/effectiveK+16)
	if err := os.WriteFile(cfgPath, []byte(backtestConfig(clusterInfo, store, workdir, man.ShredVersion, bt.txpar, horizon)), 0o644); err != nil {
		return err
	}
	for _, dir := range []string{"logs", "scratch", "snapshots"} {
		if err := os.MkdirAll(filepath.Join(workdir, dir), 0o755); err != nil {
			return err
		}
	}

	flags := map[string]string{
		"bootstrap":             plan.Bootstrap,
		"end-slot":              strconv.FormatUint(head+1, 10), // the block source stops before end-slot
		"txpar":                 strconv.Itoa(bt.txpar),
		"streaming-execution":   "true",
		"offline":               "true",
		"turbine-shred-version": strconv.Itoa(int(man.ShredVersion)),
		"scratch-directory":     filepath.Join(workdir, "scratch"),
		"replay-phase-timers":   strconv.FormatBool(bt.phaseTimers),
	}
	if plan.Bootstrap == "snapshot" {
		flags["snapshot"] = bt.snapshot
		if bt.incremental != "" {
			flags["incremental-snapshot"] = bt.incremental
		}
	}
	if plan.RewindTo != 0 {
		flags["rewind-to-slot"] = strconv.FormatUint(plan.RewindTo, 10)
	}
	for name, value := range flags {
		if err := Run.Flags().Set(name, value); err != nil {
			return fmt.Errorf("set --%s: %w", name, err)
		}
	}
	config.ConfigFile = cfgPath
	if err := initConfigAndBindFlags(&Run); err != nil {
		return err
	}
	if plan.Bootstrap == "snapshot" {
		// Recorded before the build starts: if the node dies after building,
		// the next run still knows this store came from the snapshot.
		marker.SnapshotSlot = snapshotSlot
		if err := writeBacktestMarker(workdir, marker); err != nil {
			return err
		}
	}
	backtestMode = true
	lastReplayResult = nil
	lastSnapshotReport = nil
	backtestSnapshotOverride = export
	defer func() { backtestSnapshotOverride = nil }()
	replay.CaptureBankHashes = expected
	logsBefore := listLogDirs(filepath.Join(workdir, "logs"))
	fmt.Fprintf(cmd.OutOrStdout(), "backtest: %d blocks, slots %d..%d, from %s at slot %d\n", blocks, plan.FirstSlot, head, plan.Bootstrap, plan.FirstSlot-1)

	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var rejected struct {
		sync.Mutex
		err error
	}
	if bt.verifySignatures {
		turbine.VerifySpooledShreds = true
		turbine.OnSpooledShredRejected = func(slot uint64, err error) {
			rejected.Lock()
			defer rejected.Unlock()
			if rejected.err == nil {
				rejected.err = fmt.Errorf("shred signature check failed: %w", err)
				cancel() // the slot cannot complete; stop instead of waiting for it
			}
		}
	}
	var eviction *cacheEviction
	replay.BeforeReplayLoop = nil
	if bt.cache != cacheWarm {
		replay.BeforeReplayLoop = func() {
			e := evictPageCache(store)
			eviction = &e
		}
	}
	Run.SetContext(ctx) // runLive derives its run context from the command
	prepDone := time.Now()
	runErr := runLive(&Run, nil)
	nodeDone := time.Now()
	rejected.Lock()
	rejectErr := rejected.err
	rejected.Unlock()
	if rejectErr != nil {
		return rejectErr
	}

	result := lastReplayResult
	if result == nil {
		if runErr != nil {
			return runErr
		}
		return errors.New("replay did not run")
	}
	if result.Error != nil {
		if errors.Is(result.Error, replay.ErrCaptureBankHash) {
			return result.Error
		}
		return fmt.Errorf("replay stopped: %w", result.Error)
	}
	logDir := newestLogDir(filepath.Join(workdir, "logs"), logsBefore)
	if logDir == "" {
		return errors.New("replay wrote no timing log")
	}
	rows, err := readTimingRows(filepath.Join(logDir, "replay_timings.jsonl"))
	if err != nil {
		return err
	}
	if len(rows) == 0 || rows[len(rows)-1].Slot != head {
		last := uint64(0)
		if len(rows) > 0 {
			last = rows[len(rows)-1].Slot
		}
		return fmt.Errorf("replay ended at slot %d, expected final slot %d", last, head)
	}
	// The run ended on the last block; it must also have started where the plan
	// said and replayed every block between, or the summary would describe fewer
	// blocks than the run was asked for.
	if err := checkBacktestCoverage(man.Slots, plan.FirstSlot, head, rows); err != nil {
		return err
	}
	clock := backtestClock{Boot: started, ImportDone: prepDone, StateReady: stateReadyAt}
	if ns := replay.ReplayReadyAt.Load(); ns != 0 {
		clock.ReplayReady = time.Unix(0, ns)
	}
	summary := summarizeBacktest(rows, bt.warmup, bt.measureFrom, plan.FirstSlot-1, clock)
	settings := append(backtestSettings(man), [2]string{"cache", describeCacheMode(bt.cache, eviction)})
	if userConfig != "" {
		settings = append([][2]string{{"config", userConfig}}, settings...)
	}
	summary.write(cmd.OutOrStdout(), settings, nodeDone.Sub(started).Seconds())
	if export != nil && lastSnapshotReport == nil {
		return fmt.Errorf("snapshot export requested but the snapshot service did not run")
	}
	if lastSnapshotReport != nil {
		fmt.Fprintf(cmd.OutOrStdout(), "\nsnapshots: timing=%s folds=%d full=%d incr=%d busy_skips=(full:%d incr:%d) errors=%d\n",
			bt.snapshotTiming, lastSnapshotReport.FoldsObserved, lastSnapshotReport.FullBuilt, lastSnapshotReport.IncrBuilt,
			lastSnapshotReport.FullBusySkips, lastSnapshotReport.IncrBusySkips, len(lastSnapshotReport.Errors))
		for _, a := range lastSnapshotReport.Archives {
			acctsStr := "n/a"
			if a.IsIncremental {
				acctsStr = strconv.FormatInt(a.AccountsWritten, 10)
			}
			fmt.Fprintf(cmd.OutOrStdout(), "  archive: slot=%d base=%d incr=%t raw=%.2fMiB zstd=%.2fMiB accts=%s files=%d sparse=%d yields=%d dur=%s path=%s\n",
				a.Slot, a.BaseSlot, a.IsIncremental, float64(a.RawPayloadBytes)/(1<<20), float64(a.ArchiveBytes)/(1<<20),
				acctsStr, a.AccountFiles, a.SparseRepacked, a.FoldYields, a.Duration.Round(time.Millisecond), a.Path)
		}
		if len(lastSnapshotReport.Errors) > 0 {
			return fmt.Errorf("snapshot builder reported %d error(s): %s", len(lastSnapshotReport.Errors), lastSnapshotReport.Errors[0])
		}
		if len(lastSnapshotReport.Archives) == 0 {
			fmt.Fprintln(cmd.OutOrStdout(), "No snapshot completed. Check the fold count, export intervals and --snapshot-cancel-on-exit.")
		}
	}
	return nil
}

func buildBacktestSnapshotOverride(workdir string) *snapshotExportSettings {
	mode := strings.ToLower(strings.TrimSpace(bt.snapshotEmitMode))
	if mode == "" && bt.snapshotFullEveryFolds <= 0 && bt.snapshotIncrEveryFolds <= 0 &&
		bt.snapshotFullIntervalSlots == 0 && bt.snapshotIncrIntervalSlots == 0 {
		return nil
	}
	timingMode := strings.ToLower(strings.TrimSpace(bt.snapshotTiming))
	if timingMode == "" {
		timingMode = replay.SnapshotTimingTandem
	}
	fullEvery := bt.snapshotFullEveryFolds
	incrEvery := bt.snapshotIncrEveryFolds
	fullSlots := bt.snapshotFullIntervalSlots
	incrSlots := bt.snapshotIncrIntervalSlots
	switch mode {
	case "incr":
		if incrEvery <= 0 && incrSlots == 0 {
			incrEvery = 1
		}
	case "full":
		if fullEvery <= 0 && fullSlots == 0 {
			fullEvery = 1
		}
	case "both":
		if fullEvery <= 0 && fullSlots == 0 {
			fullEvery = 2
		}
		if incrEvery <= 0 && incrSlots == 0 {
			incrEvery = 1
		}
	}
	throttleMBps := bt.snapshotThrottleMBps
	if (timingMode == replay.SnapshotTimingTandem || timingMode == replay.SnapshotTimingStaggered) && throttleMBps == 0 && !bt.snapshotThrottleSet {
		throttleMBps = 200
	}
	outDir := bt.snapshotOutDir
	if outDir == "" {
		outDir = filepath.Join(workdir, "snapshots")
	}
	return &snapshotExportSettings{
		enabled:           true,
		outputDir:         outDir,
		fullEveryFolds:    fullEvery,
		incrEveryFolds:    incrEvery,
		fullIntervalSlots: fullSlots,
		incrIntervalSlots: incrSlots,
		timingMode:        timingMode,
		throttleMBps:      throttleMBps,
		zstdConc:          bt.snapshotZstdConc,
		readWorkers:       bt.snapshotReadWorkers,
		cancelOnExit:      bt.snapshotCancelOnExit,
	}
}

// backtestCorpus imports the capture into workdir/corpus, or reuses an
// earlier import of the same capture and slot range. An import is reusable
// only when the marker records that it passed the capture checks below; a
// capture that fails them leaves no import behind, so every later run checks
// it again.
func backtestCorpus(cmd *cobra.Command, workdir string, marker *backtestMarker, fp captureFingerprint, fromSlot uint64) (*shredcap.Manifest, error) {
	corpusDir := filepath.Join(workdir, "corpus")
	// The import is reused only for the same capture contents: name, size and
	// mtime can coincide between different captures.
	sameCapture := fp.SHA256 != "" && marker.Capture.SHA256 == fp.SHA256
	if sameCapture && marker.FromSlot == fromSlot && marker.Import.Validated {
		// Anything that does not hold up is imported and checked again.
		if man, err := shredcap.ReadManifest(corpusDir); err == nil && checkReusedManifest(man, marker.Import) == nil {
			return man, nil
		}
	}
	if !sameCapture && marker.SnapshotSlot != 0 {
		return nil, fmt.Errorf("%s holds runs of a different capture (%s, sha256 %.12s); use a new --workdir for %s (sha256 %.12s)",
			workdir, marker.Capture.Name, marker.Capture.SHA256, fp.Name, fp.SHA256)
	}
	if err := os.RemoveAll(corpusDir); err != nil {
		return nil, err
	}
	// Record the capture first, as not yet checked: an interrupted or rejected
	// import is imported again by the next run.
	marker.Capture, marker.FromSlot, marker.Import = fp, fromSlot, validatedImport{}
	if err := writeBacktestMarker(workdir, *marker); err != nil {
		return nil, err
	}
	in, err := os.Open(bt.capture)
	if err != nil {
		return nil, err
	}
	defer in.Close()
	// From here on, any failure removes what the import wrote. ImportCorpus
	// writes the manifest before the checks below can reject the capture.
	accepted := false
	defer func() {
		if !accepted {
			_ = os.RemoveAll(corpusDir)
		}
	}()
	fmt.Fprintf(cmd.OutOrStdout(), "importing %s\n", fp.Name)
	man, stats, err := shredcap.ImportCorpus(in, corpusDir, shredcap.ImportOptions{FromSlot: fromSlot, Source: fp.Name})
	if err != nil {
		return nil, err
	}
	if len(stats.NoBankHash) > 0 {
		return nil, fmt.Errorf("no bank hash available for slot %d (and %d more) in the capture", stats.NoBankHash[0], len(stats.NoBankHash)-1)
	}
	if len(stats.ParentBreaks) > 0 {
		return nil, fmt.Errorf("the capture's chain breaks at slot %d: its parent is not the previous replayable slot", stats.ParentBreaks[0])
	}
	fmt.Fprintf(cmd.OutOrStdout(), "imported %d blocks, slots %d..%d, checkpoint %d, shred version %d (%d slots recovered from coding shreds)\n",
		man.Blocks, man.Slots[0], man.Head, man.Checkpoint, man.ShredVersion, len(stats.RecoveredSlots))
	marker.Import = validatedImportOf(man)
	if err := writeBacktestMarker(workdir, *marker); err != nil {
		marker.Import = validatedImport{}
		return nil, err
	}
	accepted = true
	return man, nil
}

func captureBankHashes(man *shredcap.Manifest) (map[uint64][32]byte, error) {
	out := make(map[uint64][32]byte, len(man.BankHashes))
	for slot, encoded := range man.BankHashes {
		s, err := strconv.ParseUint(slot, 10, 64)
		if err != nil {
			return nil, err
		}
		h, err := solana.HashFromBase58(encoded)
		if err != nil {
			return nil, fmt.Errorf("slot %s bank hash: %w", slot, err)
		}
		out[s] = h
	}
	return out, nil
}

func backtestStoreView(store string) (storeView, error) {
	var v storeView
	st, err := state.LoadState(store)
	if err != nil || st == nil {
		return v, nil
	}
	headers, err := accountsdb.ListFoldManifests(filepath.Join(store, "accounts"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return v, err
	}
	v.HasState = true
	v.StateSlot, v.Boundaries = recoveredStorePosition(st.LastRootedSlot, headers)
	return v, nil
}

// recoveredStorePosition predicts where startup recovery leaves a store: the
// slot it is durable through and its fold boundaries, ascending. stateSlot is
// the state file's rooted slot; folds are the store's fold manifests ascending
// by batch sequence (accountsdb.ListFoldManifests).
//
// The state file is written only on graceful shutdown, so after a killed run
// it is older than the fold manifests, which are the commit record. Startup
// (AccountsDb.RecoverFoldState, then the reconcile in runLive) replays the
// contiguous run of batches above the index watermark, deletes whatever lies
// above the first gap as undecided, and advances the rooted slot to the last
// batch it kept. The watermark is never below the state file's slot (startup
// refuses a store that is), so every manifest at or below that slot is
// committed history, and above it the run ends at the first gap.
//
// Two things recovery checks are not predicted here: a batch whose segment
// data fails its length or CRC check, and an interrupted rewind. Either leaves
// the store below this position. The plan can then refuse a store startup
// would have accepted, or name a boundary startup refuses; neither is silent,
// and checkBacktestCoverage rejects any run that starts somewhere else.
func recoveredStorePosition(stateSlot uint64, folds []accountsdb.ManifestHeader) (uint64, []uint64) {
	slot := stateSlot
	var boundaries []uint64
	prevSeq, havePrev := uint64(0), false
	for _, h := range folds {
		if h.BatchSeq == 0 {
			continue // unreadable header: recovery removes the file
		}
		if h.ThroughSlot > stateSlot && havePrev && h.BatchSeq != prevSeq+1 {
			break
		}
		boundaries = append(boundaries, h.ThroughSlot)
		slot = max(slot, h.ThroughSlot)
		prevSeq, havePrev = h.BatchSeq, true
	}
	slices.Sort(boundaries)
	return slot, boundaries
}

func listLogDirs(dir string) map[string]bool {
	out := make(map[string]bool)
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		out[e.Name()] = true
	}
	return out
}

// newestLogDir returns the run directory this run created under dir.
func newestLogDir(dir string, before map[string]bool) string {
	entries, _ := os.ReadDir(dir)
	var names []string
	for _, e := range entries {
		if e.IsDir() && !before[e.Name()] {
			names = append(names, e.Name())
		}
	}
	if len(names) == 0 {
		return ""
	}
	sort.Strings(names)
	return filepath.Join(dir, names[len(names)-1])
}

func backtestSettings(man *shredcap.Manifest) [][2]string {
	limit := "none"
	if l := debug.SetMemoryLimit(-1); l != int64(^uint64(0)>>1) {
		limit = fmt.Sprintf("%d MiB", l>>20)
	}
	asm := os.Getenv("MITHRIL_SBPF_ASM_LOOP")
	if asm == "" {
		if sbpf.AsmLoopEnabled() {
			asm = "on (default)"
		} else {
			asm = "off (default)"
		}
	}
	return [][2]string{
		{"commit", getCommit()},
		{"go", runtime.Version()},
		{"GOMAXPROCS", strconv.Itoa(runtime.GOMAXPROCS(0))},
		{"usable CPUs", strconv.Itoa(runtime.NumCPU())},
		{"txpar", strconv.Itoa(bt.txpar)},
		{"phase timers", map[bool]string{true: "on (--phase-timers, as a live node)", false: "off (backtest default)"}[bt.phaseTimers]},
		{"shred signatures", map[bool]string{true: "checked (--verify-shred-signatures)", false: "not checked (as firedancer-dev backtest)"}[bt.verifySignatures]},
		{"MITHRIL_SBPF_ASM_LOOP", asm},
		{"memory limit", limit},
		{"shred version", strconv.Itoa(int(man.ShredVersion))},
	}
}

// backtestConfig is the node configuration a backtest runs with: the corpus
// benchmark settings (compaction, verifier and RPC server off; the same cache
// and arena sizes), offline with no RPC endpoint, every path under the workdir
// or --accounts.
func backtestConfig(cluster config.Cluster, store, workdir string, shredVersion uint16, txpar, horizon int) string {
	var b strings.Builder
	q := strconv.Quote
	foldBatchSlots := bt.foldBatchSlots
	if foldBatchSlots <= 0 {
		foldBatchSlots = 128
	}
	fmt.Fprintf(&b, "# Generated by mithril backtest. Rewritten on every run.\nname = \"mithril-backtest\"\n\n")
	fmt.Fprintf(&b, "[storage]\naccounts = %s\nsnapshots = %s\nlogs = %s\nshredstore = %s\nmin_free_mb = 2048\nfold_batch_slots = %d\nrewind_horizon_batches = %d\n\n",
		q(store), q(filepath.Join(workdir, "snapshots")), q(filepath.Join(workdir, "logs")), q(filepath.Join(workdir, "shred")), foldBatchSlots, horizon)
	fmt.Fprintf(&b, "[storage.compact]\nenabled = false\n\n")
	fmt.Fprintf(&b, "[network]\ncluster = %s\noffline = true\n", q(cluster.Name))
	if cluster.Custom {
		fmt.Fprintf(&b, "genesis_hash = %s\n", q(cluster.GenesisHash))
	}
	fmt.Fprintf(&b, "\n[consensus]\nprotocol = \"alpenglow\"\nmode = \"verifying\"\n\n")
	fmt.Fprintf(&b, "[block]\nsource = \"turbine\"\nrpc_fallback = false\nrepair_catchup_max_gap_slots = 100000\nrepair_max_requests_per_second = 0\n\n")
	fmt.Fprintf(&b, "[turbine]\nshred_version = %d\n\n", shredVersion)
	fmt.Fprintf(&b, "[lightbringer]\nenabled = false\n\n[rpc]\nport = 0\n\n[verifier]\nenabled = false\nrequired = false\n\n")
	fmt.Fprintf(&b, "[tuning]\nstreaming_execution = true\ntxpar = %d\nsnapshot_index_shards = 256\nmax_concurrent_flushers = 8\n", txpar)
	fmt.Fprintf(&b, "snapshot_append_vec_workers = 32\nsnapshot_index_builder_workers = 64\nsnapshot_index_committer_workers = 64\n")
	fmt.Fprintf(&b, "param_arena_size_mb = 512\nborrowed_account_arena_size = 1024\nuse_pool = true\nprogram_cache_max_mb = 1024\n")
	fmt.Fprintf(&b, "common_account_cache_max_mb = 768\nindex_cache_max_mb = 256\ncommon_account_cache_layout = \"fixed\"\n\n")
	fmt.Fprintf(&b, "[snapshot]\nmax_full_snapshots = 1\n\n[log]\nlevel = \"info\"\nto_stdout = false\n")
	return b.String()
}

// backtestHead returns the last block to replay: the capture's last block, or
// the last block of its chain at or below endSlot (a skipped slot has no block
// to stop at).
func backtestHead(slots []uint64, firstSlot, endSlot uint64) (uint64, error) {
	if len(slots) == 0 {
		return 0, errors.New("the capture has no replayable blocks")
	}
	head := slots[len(slots)-1]
	if endSlot == 0 {
		return head, nil
	}
	if endSlot > head {
		return 0, fmt.Errorf("--end-slot %d is past the capture's last block %d", endSlot, head)
	}
	i := sort.Search(len(slots), func(i int) bool { return slots[i] > endSlot }) - 1
	if i < 0 || slots[i] < firstSlot {
		return 0, fmt.Errorf("--end-slot %d is before the first block this run replays (%d)", endSlot, firstSlot)
	}
	return slots[i], nil
}
