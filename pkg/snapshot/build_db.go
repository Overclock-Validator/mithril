package snapshot

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/progress"
	"github.com/Overclock-Validator/mithril/pkg/statsd"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/Overclock-Validator/mithril/pkg/util"
	"github.com/cockroachdb/pebble/v2"
	"github.com/panjf2000/ants/v2"
)

const (
	DefaultSnapshotIndexEntryCommitterWorkers = 64
	DefaultSnapshotIndexEntryBuilderWorkers   = 64
	DefaultSnapshotAppendVecCopyingWorkers    = 32
	DefaultSnapshotIndexShards                = 256
	DefaultSnapshotMaxConcurrentFlushers      = 8
	// DefaultSnapshotFlushSortWorkers == 0 means "auto": use runtime.NumCPU().
	DefaultSnapshotFlushSortWorkers = 0
	// DefaultSnapshotAccountsDirMinFreeMB is the free space a multi-directory
	// unpack leaves on each accounts filesystem before placing files elsewhere.
	DefaultSnapshotAccountsDirMinFreeMB = 16 << 10
)

var (
	SnapshotIndexEntryCommitterWorkers = DefaultSnapshotIndexEntryCommitterWorkers
	SnapshotIndexEntryBuilderWorkers   = DefaultSnapshotIndexEntryBuilderWorkers
	SnapshotAppendVecCopyingWorkers    = DefaultSnapshotAppendVecCopyingWorkers
	SnapshotIndexShards                = DefaultSnapshotIndexShards
	SnapshotFlushSortWorkers           = DefaultSnapshotFlushSortWorkers
	SnapshotAccountsDirMinFreeBytes    = uint64(DefaultSnapshotAccountsDirMinFreeMB) << 20
	SnapshotIndexTempDir               string
)

// CleanAccountsDbDir removes all artifacts from a previous incomplete snapshot run.
// This prevents corruption from Ctrl+C or partial downloads.
// Exported so it can be called early in startup before any failures.
func CleanAccountsDbDir(accountsDbDir string) { CleanAccountsDbDirs([]string{accountsDbDir}) }

func CleanAccountsDbDirs(accountsPaths []string) {
	if err := accountsdb.ValidateAccountsPaths(accountsPaths); err != nil {
		mlog.Log.Errorf("refusing AccountsDB cleanup: %v", err)
		return
	}
	// List of all files/directories that may be left from a previous incomplete run
	artifacts := []string{
		"accounts",
		txstatus.SnapshotSeedFileName,
		// Rooted-durable replay writes immutable transaction-status sidecars
		// beside AccountsDB. A snapshot rebuild replaces their chain lineage,
		// so retaining them would waste space and make stale diagnostics look
		// actionable.
		"transaction-status-checkpoints",
		"rpc-epoch-rewards",
		"mithril_db",
		"mithril_db_log_shards",
		"bankhash_db",
		"largest_file_id",
		"num_shards", // retired big-file layout
		accountsdb.AccountsDirCountFile,
		"manifest",
		"mithril_state.json", // State file for tracking valid builds and replay progress
	}
	for _, artifact := range artifacts {
		path := filepath.Join(accountsPaths[0], artifact)
		if err := os.RemoveAll(path); err != nil {
			mlog.Log.Errorf("failed to remove %s: %v", path, err)
		}
	}
	// remove the accounts dir in the other accounts directories too
	for _, p := range accountsPaths[1:] {
		path := filepath.Join(p, "accounts")
		if err := os.RemoveAll(path); err != nil {
			mlog.Log.Errorf("failed to remove %s: %v", path, err)
		}
	}
	partials, _ := filepath.Glob(filepath.Join(accountsPaths[0], ".snapshot-status-cache-*.partial"))
	for _, partial := range partials {
		if err := os.Remove(partial); err != nil && !os.IsNotExist(err) {
			mlog.Log.Errorf("failed to remove stale status-cache partial %s: %v", partial, err)
		}
	}

}

// CleanSnapshotDownloadDir removes old snapshot files based on retention settings.
// maxSnapshots controls how many snapshots to keep:
//   - 0 = delete all snapshots (stream-only mode, used by new-snapshot bootstrap)
//   - N > 0 = keep N newest snapshots, delete the rest
func CleanSnapshotDownloadDir(downloadPath string, maxSnapshots int) {
	if downloadPath == "" || maxSnapshots < 0 {
		return
	}
	entries, err := os.ReadDir(downloadPath)
	if err != nil {
		return // Directory may not exist yet
	}

	// Always clean up .partial files first (incomplete downloads from crashes)
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), PartialSuffix) {
			path := filepath.Join(downloadPath, entry.Name())
			mlog.Log.Infof("Cleaning up incomplete download from previous run: %s", entry.Name())
			if err := os.Remove(path); err != nil {
				mlog.Log.Errorf("Failed to remove partial download %s: %v", entry.Name(), err)
			}
		}
	}

	// Collect snapshot files with their info
	type snapshotFile struct {
		name    string
		path    string
		modTime time.Time
	}
	var fullSnapshots []snapshotFile
	var incrSnapshots []snapshotFile

	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "snapshot-") && strings.HasSuffix(name, ".tar.zst") {
			path := filepath.Join(downloadPath, name)
			info, err := entry.Info()
			if err != nil {
				continue
			}
			fullSnapshots = append(fullSnapshots, snapshotFile{name, path, info.ModTime()})
		}
		if strings.HasPrefix(name, "incremental-snapshot-") && strings.HasSuffix(name, ".tar.zst") {
			path := filepath.Join(downloadPath, name)
			info, err := entry.Info()
			if err != nil {
				continue
			}
			incrSnapshots = append(incrSnapshots, snapshotFile{name, path, info.ModTime()})
		}
	}

	// Sort by modification time (newest first)
	sortByTime := func(files []snapshotFile) {
		for i := 0; i < len(files)-1; i++ {
			for j := i + 1; j < len(files); j++ {
				if files[j].modTime.After(files[i].modTime) {
					files[i], files[j] = files[j], files[i]
				}
			}
		}
	}

	// maxSnapshots = 0 means delete ALL (stream-only mode, used by new-snapshot bootstrap)
	if maxSnapshots == 0 {
		for _, snap := range fullSnapshots {
			if err := os.Remove(snap.path); err != nil {
				mlog.Log.Errorf("failed to remove snapshot %s: %v", snap.name, err)
			} else {
				mlog.Log.Infof("Cleaned up snapshot file: %s", snap.name)
			}
		}
		for _, snap := range incrSnapshots {
			if err := os.Remove(snap.path); err != nil {
				mlog.Log.Errorf("failed to remove incremental snapshot %s: %v", snap.name, err)
			} else {
				mlog.Log.Infof("Cleaned up incremental snapshot file: %s", snap.name)
			}
		}
		return
	}

	// maxSnapshots > 0: keep N newest, delete the rest
	if len(fullSnapshots) > maxSnapshots {
		sortByTime(fullSnapshots)
		for i := maxSnapshots; i < len(fullSnapshots); i++ {
			if err := os.Remove(fullSnapshots[i].path); err != nil {
				mlog.Log.Errorf("failed to remove old snapshot %s: %v", fullSnapshots[i].name, err)
			} else {
				mlog.Log.Infof("Cleaned up old snapshot file (retention limit %d): %s", maxSnapshots, fullSnapshots[i].name)
			}
		}
	}

	// Clean incremental snapshots beyond the retention limit (same limit as full)
	if len(incrSnapshots) > maxSnapshots {
		sortByTime(incrSnapshots)
		for i := maxSnapshots; i < len(incrSnapshots); i++ {
			if err := os.Remove(incrSnapshots[i].path); err != nil {
				mlog.Log.Errorf("failed to remove old incremental snapshot %s: %v", incrSnapshots[i].name, err)
			} else {
				mlog.Log.Infof("Cleaned up old incremental snapshot file (retention limit %d): %s", maxSnapshots, incrSnapshots[i].name)
			}
		}
	}
}

var (
	indexEntryCommitterInProgress = &atomic.Int64{}
	indexEntryBuilderInProgress   = &atomic.Int64{}
	appendVecCopyingInProgress    = &atomic.Int64{}
)

func positiveOrDefault(value int, fallback int) int {
	if value > 0 {
		return value
	}
	return fallback
}

func snapshotIndexEntryCommitterWorkers() int {
	return positiveOrDefault(SnapshotIndexEntryCommitterWorkers, DefaultSnapshotIndexEntryCommitterWorkers)
}

func snapshotIndexEntryBuilderWorkers() int {
	return positiveOrDefault(SnapshotIndexEntryBuilderWorkers, DefaultSnapshotIndexEntryBuilderWorkers)
}

func snapshotAppendVecCopyingWorkers() int {
	return positiveOrDefault(SnapshotAppendVecCopyingWorkers, DefaultSnapshotAppendVecCopyingWorkers)
}

func snapshotIndexShards() int {
	return positiveOrDefault(SnapshotIndexShards, DefaultSnapshotIndexShards)
}

func snapshotMaxConcurrentFlushers() int {
	return positiveOrDefault(MaxConcurrentFlushers, DefaultSnapshotMaxConcurrentFlushers)
}

// snapshotFlushSortWorkers is how many shard buffers may be sorted concurrently
// during the index flush. 0 (the default) means auto: one per logical CPU.
func snapshotFlushSortWorkers() int {
	if SnapshotFlushSortWorkers > 0 {
		return SnapshotFlushSortWorkers
	}
	return runtime.NumCPU()
}

func logSnapshotBootstrapTuning() {
	indexTempDir := SnapshotIndexTempDir
	if indexTempDir == "" {
		indexTempDir = "(accountsdb)"
	}
	mlog.Log.Infof("Snapshot bootstrap tuning: append_vec_workers=%d index_builder_workers=%d index_committer_workers=%d index_shards=%d max_concurrent_flushers=%d flush_sort_workers=%d zstd_decoder_concurrency=%d index_temp_dir=%s",
		snapshotAppendVecCopyingWorkers(),
		snapshotIndexEntryBuilderWorkers(),
		snapshotIndexEntryCommitterWorkers(),
		snapshotIndexShards(),
		snapshotMaxConcurrentFlushers(),
		snapshotFlushSortWorkers(),
		ZstdDecoderConcurrency,
		indexTempDir)
}

// makeAppendVecDirs creates each path's accounts directory and the placer
// that spreads unpacked appendvecs across them.
func makeAppendVecDirs(accountsPaths []string) (*appendVecDirs, error) {
	dirs := make([]string, len(accountsPaths))
	for i, p := range accountsPaths {
		dirs[i] = filepath.Join(p, "accounts")
		if err := os.MkdirAll(dirs[i], 0775); err != nil {
			return nil, err
		}
	}
	return openAppendVecDirs(dirs)
}

func prepareSnapshotIndexWorkDir(accountsDbDir string) (string, func(), error) {
	if SnapshotIndexTempDir == "" {
		logsDir := filepath.Join(accountsDbDir, "mithril_db_log_shards")
		if err := os.MkdirAll(logsDir, 0775); err != nil {
			return "", nil, err
		}
		return logsDir, func() {}, nil
	}

	if err := os.MkdirAll(SnapshotIndexTempDir, 0775); err != nil {
		return "", nil, fmt.Errorf("creating snapshot index temp dir %s: %w", SnapshotIndexTempDir, err)
	}
	logsDir, err := os.MkdirTemp(SnapshotIndexTempDir, "mithril-db-log-shards-*")
	if err != nil {
		return "", nil, fmt.Errorf("creating snapshot index work dir in %s: %w", SnapshotIndexTempDir, err)
	}
	mlog.Log.Infof("Snapshot index shard logs/SST staging: %s", logsDir)

	cleanup := func() {
		if err := os.RemoveAll(logsDir); err != nil {
			mlog.Log.Warnf("failed to remove snapshot index temp dir %s: %v", logsDir, err)
		}
	}
	return logsDir, cleanup, nil
}

// Validate the supplied manifests in a staging directory before clearing any
// leftover import. The incremental manifest, if supplied, is the resume seed.
func prepareSnapshotImport(ctx context.Context, paths []string, fullFile, incrFile string, expectedSlot int) (*SnapshotManifest, *SnapshotManifest, error) {
	if err := os.MkdirAll(paths[0], 0775); err != nil {
		return nil, nil, err
	}
	stage, err := os.MkdirTemp(paths[0], ".snapshot-manifest-*")
	if err != nil {
		return nil, nil, err
	}
	defer os.RemoveAll(stage)
	mlog.Log.Infof("Parsing full snapshot manifest...")
	full, err := UnmarshalManifestFromSnapshot(ctx, fullFile, stage)
	if err != nil {
		return nil, nil, fmt.Errorf("reading snapshot manifest: %w", err)
	}
	if full.Bank == nil {
		return nil, nil, fmt.Errorf("full snapshot manifest missing Bank section")
	}
	if p := full.BankIncrementalSnapshotPersistence; p != nil {
		return nil, nil, fmt.Errorf("full snapshot unexpectedly contains BankIncrementalSnapshotPersistence (base slot %d)", p.FullSlot)
	}
	name := snapshotArchiveBaseName(fullFile)
	if strings.HasPrefix(name, "incremental-snapshot-") || strings.HasPrefix(name, "incremental-snapshot.tar.") {
		return nil, nil, fmt.Errorf("full snapshot expected, got incremental snapshot filename")
	}
	if rest, ok := strings.CutPrefix(name, "snapshot-"); ok {
		if raw, _, ok := strings.Cut(rest, "-"); ok {
			if slot, err := strconv.ParseUint(raw, 10, 64); err == nil && slot != full.Bank.Slot {
				return nil, nil, fmt.Errorf("full snapshot filename slot %d does not match manifest slot %d", slot, full.Bank.Slot)
			}
		}
	}
	if expectedSlot > 1 && full.Bank.Slot != uint64(expectedSlot) {
		return nil, nil, fmt.Errorf("full snapshot manifest slot %d does not match expected slot %d", full.Bank.Slot, expectedSlot)
	}
	var incr *SnapshotManifest
	if incrFile != "" {
		incr, err = UnmarshalManifestFromSnapshot(ctx, incrFile, stage)
		if err != nil {
			return nil, nil, fmt.Errorf("reading incremental snapshot manifest: %w", err)
		}
		if err := validateIncrementalAgainstFull(full, incr, 0, 0, incrFile); err != nil {
			return nil, nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	CleanAccountsDbDirs(paths)
	if err := os.Rename(filepath.Join(stage, "manifest"), filepath.Join(paths[0], "manifest")); err != nil {
		return nil, nil, err
	}
	if OnFullSnapshotManifestParsed != nil {
		OnFullSnapshotManifestParsed(full)
	}
	if incr != nil && OnIncrementalManifestParsed != nil {
		OnIncrementalManifestParsed(incr)
	}
	return full, incr, nil
}

func BuildAccountsDbPaths(
	ctx context.Context,
	snapshotFile string,
	incrementalSnapshotFile string,
	accountsPaths []string,
	dp *progress.DualProgress,
) (*accountsdb.AccountsDb, *SnapshotManifest, error) {
	if err := accountsdb.ValidateAccountsPaths(accountsPaths); err != nil {
		return nil, nil, err
	}
	// The first path holds all metadata; every path holds an accounts dir with its share of the appendvecs.
	accountsDbDir := accountsPaths[0]
	if ctx == nil {
		ctx = context.Background()
	}
	manifest, incrementalManifest, err := prepareSnapshotImport(ctx, accountsPaths, snapshotFile, incrementalSnapshotFile, 0)
	if err != nil {
		return nil, nil, err
	}

	start := time.Now()

	appendVecDirs, err := makeAppendVecDirs(accountsPaths)
	if err != nil {
		return nil, nil, err
	}
	defer appendVecDirs.close()
	logSnapshotBootstrapTuning()

	wg := &sync.WaitGroup{}

	logsDir, cleanupIndexWorkDir, err := prepareSnapshotIndexWorkDir(accountsDbDir)
	if err != nil {
		return nil, nil, err
	}
	defer cleanupIndexWorkDir()
	numShards := snapshotIndexShards()
	sl, err := NewShardLogger(numShards, logsDir)
	if err != nil {
		return nil, nil, fmt.Errorf("initializing shard logger: %w", err)
	}
	defer sl.Abort()

	// Create stake pubkey collector for building stake index during appendvec processing
	stakeCollector := &stakeIndexCollector{
		entries: make([]accountsdb.StakeIndexEntry, 0, 1000000), // Pre-allocate for ~1M stake accounts
	}

	pools, err := initWorkerPools(wg, sl, manifest, incrementalManifest, appendVecDirs, stakeCollector)
	if err != nil {
		return nil, nil, fmt.Errorf("initializing worker pools: %w", err)
	}
	defer func() {
		wg.Wait()
		pools.Release()
	}()

	// Start progress display if provided
	if dp != nil {
		// Flush mlog's buffered writer AND OS buffers before starting progress bars
		// This prevents late-flushing logs from breaking cursor positioning
		mlog.Flush()
		os.Stdout.Sync()
		os.Stderr.Sync()
		dp.Start()
	}

	// Process snapshots sequentially for better performance (less lock contention)
	// Full snapshot first
	fullFinalize := &readTarDeferredCommit{}
	err = readTar(ctx, wg, snapshotFile, pools, readTarOptions{
		progress:        dp,
		statusCachePath: retainedStatusCachePath(accountsDbDir),
		manifest:        manifest,
		deferFinalize:   fullFinalize,
	})

	// Wait for ALL worker tasks from full snapshot to complete before committing status/cache
	workerErr := waitForSnapshotWorkers(wg, pools)
	if err == nil {
		err = workerErr
	}
	if err == nil {
		err = fullFinalize.Commit()
	} else {
		fullFinalize.Abort()
	}

	// Stop progress display after full snapshot
	if dp != nil {
		if err != nil {
			dp.Interrupt(err)
		} else {
			dp.Stop()
		}
	}

	if err != nil {
		return nil, nil, err
	}

	// Process incremental snapshot (if provided)
	if incrementalSnapshotFile != "" {
		incrFinalize := &readTarDeferredCommit{}
		err = readTar(ctx, wg, incrementalSnapshotFile, pools, readTarOptions{
			isIncremental:    true,
			statusCachePath:  retainedStatusCachePath(accountsDbDir),
			manifest:         incrementalManifest,
			fallbackManifest: manifest,
			deferFinalize:    incrFinalize,
		})
		// Wait for all incremental worker tasks to complete before committing status/cache
		workerErr = waitForSnapshotWorkers(wg, pools)
		if err == nil {
			err = workerErr
		}
		if err == nil {
			err = incrFinalize.Commit()
		} else {
			incrFinalize.Abort()
		}
		if err != nil {
			return nil, nil, err
		}
	}

	// Workers have drained; release their pools before the memory-intensive sort.
	pools.Release()

	// Make the unpacked appendvecs durable while the index flush runs.
	waitAppendVecsSynced := appendVecDirs.startSync()
	defer waitAppendVecsSynced()

	mlog.Log.Debugf("done processing snapshots in %s.", fmtDuration(time.Since(start)))

	// Show indexing progress for shard flush (no gap between DualProgress and this)
	indexProgress := progress.NewIndexingProgress("Flush (shard logs)")
	indexProgress.Start(numShards)
	err = sl.CloseWithProgress(ctx, func(completed, total int) {
		indexProgress.Update(completed, total)
	})
	if err != nil {
		return nil, nil, fmt.Errorf("closing shard logger: %w", err)
	}
	indexDir := filepath.Join(accountsDbDir, "mithril_db")
	index, err := ingestSSTFiles(indexDir, logsDir)
	if err != nil {
		return nil, nil, fmt.Errorf("initializing pebble from SST files: %w", err)
	}
	if err := index.Close(); err != nil {
		return nil, nil, fmt.Errorf("closing pebble index: %w", err)
	}

	mlog.Log.Infof("Snapshot processed in %s.", fmtDuration(time.Since(start)))

	if err := waitAppendVecsSynced(); err != nil {
		return nil, nil, err
	}
	if err := accountsdb.WriteAccountsDirCount(accountsDbDir, len(accountsPaths)); err != nil {
		return nil, nil, err
	}

	var largestFileIdBytes [8]byte
	binary.LittleEndian.PutUint64(largestFileIdBytes[:], appendVecDirs.largest.Load())
	if err := os.WriteFile(filepath.Join(accountsDbDir, "largest_file_id"), largestFileIdBytes[:], 0644); err != nil {
		return nil, nil, err
	}

	// bootstrap_high_file_id: write-once record of the highest fileId produced
	// by snapshot bootstrap. The batch-fold engine uses it to classify data
	// files: anything newer without a manifest is an undecided orphan.
	bootstrapHighPath := filepath.Join(accountsDbDir, "bootstrap_high_file_id")
	if err := os.WriteFile(bootstrapHighPath, largestFileIdBytes[:], 0644); err != nil {
		mlog.Log.Errorf("error while writing bootstrap high file ID to %s: %s", bootstrapHighPath, err)
		return nil, nil, err
	}

	activeManifest := manifest
	if incrementalManifest != nil {
		activeManifest = incrementalManifest
	}
	bankHashOutputFileName := filepath.Join(accountsDbDir, "bank_hash")
	if err := os.WriteFile(bankHashOutputFileName, activeManifest.Bank.Hash[:], 0644); err != nil {
		mlog.Log.Errorf("error writing bank hash=%x to file=%s: %s", activeManifest.Bank.Hash, bankHashOutputFileName, err)
		return nil, nil, err
	}

	// Write stake pubkey index file (with appendvec location hints)
	stakeIndexPath := filepath.Join(accountsDbDir, "stake_pubkeys.idx")
	if err := accountsdb.WriteStakePubkeyIndex(stakeIndexPath, stakeCollector.entries); err != nil {
		return nil, nil, fmt.Errorf("writing stake pubkey index: %w", err)
	}
	if err := syncBuildMetadata(accountsDbDir); err != nil {
		return nil, nil, fmt.Errorf("syncing AccountsDB metadata: %w", err)
	}

	bankhashDir := filepath.Join(accountsDbDir, "bankhash_db")
	bankhashDb, err := pebble.Open(bankhashDir, &pebble.Options{})
	if err != nil {
		return nil, nil, fmt.Errorf("opening bankhashDir=%s: %w", bankhashDir, err)
	}
	bankhashDb.Close()

	accountsDb, err := accountsdb.OpenDbPaths(accountsPaths)
	if err != nil {
		return nil, nil, err
	}

	if incrementalManifest != nil {
		incrementalManifest.BootstrapFullSlot = manifest.Bank.Slot
		incrementalManifest.BootstrapIncrementalPath = incrementalSnapshotFile
		return accountsDb, incrementalManifest, nil
	} else {
		return accountsDb, manifest, nil
	}
}

// identify appendvec files, whose canonical path is "accounts/SLOT.ID"
func isAppendVec(filename string) bool {
	clean := strings.TrimPrefix(path.Clean(filename), "./")
	return strings.HasPrefix(clean, "accounts/") && strings.Count(clean, "/") == 1 && strings.Contains(path.Base(clean), ".")
}

type readTarOptions struct {
	// Saves snapshot to a file if non-empty.
	savePath string
	// Update a progress bar if Progress is non-nil.
	progress *progress.DualProgress
	// True if the tar file is incremental or false if it's a full snapshot.
	isIncremental bool
	// Atomically retain the raw snapshots/status_cache member here. A
	// successfully consumed incremental archive replaces the full seed.
	statusCachePath string
	// Manifests used to reject unmanifested / undersized huge entries before buffer allocation.
	manifest         *SnapshotManifest
	fallbackManifest *SnapshotManifest
	deferFinalize    *readTarDeferredCommit
}

type readTarDeferredCommit struct {
	commit func() error
	abort  func()
}

func (d *readTarDeferredCommit) Commit() error {
	if d != nil && d.commit != nil {
		return d.commit()
	}
	return nil
}

func (d *readTarDeferredCommit) Abort() {
	if d != nil && d.abort != nil {
		d.abort()
	}
}

func parseIncrementalArchiveSlots(source string) (baseSlot, endSlot uint64, ok bool) {
	if source == "" {
		return 0, 0, false
	}
	base := snapshotArchiveBaseName(source)
	trimmed, hasPrefix := strings.CutPrefix(base, "incremental-snapshot-")
	if !hasPrefix {
		return 0, 0, false
	}
	parts := strings.SplitN(trimmed, "-", 3)
	if len(parts) < 3 {
		return 0, 0, false
	}
	b, err1 := strconv.ParseUint(parts[0], 10, 64)
	e, err2 := strconv.ParseUint(parts[1], 10, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return b, e, true
}

func validateIncrementalAgainstFull(fullMan, incrMan *SnapshotManifest, expectedBaseSlot, expectedIncrSlot uint64, incrSource string) error {
	if fullMan == nil || fullMan.Bank == nil {
		return fmt.Errorf("full snapshot manifest missing Bank section")
	}
	if incrMan == nil || incrMan.Bank == nil {
		return fmt.Errorf("incremental snapshot manifest missing Bank section")
	}
	if incrMan.Bank.Slot <= fullMan.Bank.Slot {
		return fmt.Errorf("incremental snapshot slot %d must exceed full snapshot slot %d", incrMan.Bank.Slot, fullMan.Bank.Slot)
	}
	// Discovery may obtain both slots from Content-Disposition on a generic URL.
	if expectedIncrSlot > 0 {
		if expectedBaseSlot != fullMan.Bank.Slot {
			return fmt.Errorf("discovered base slot %d does not match full snapshot slot %d", expectedBaseSlot, fullMan.Bank.Slot)
		}
		if incrMan.Bank.Slot != expectedIncrSlot {
			return fmt.Errorf("incremental snapshot manifest slot %d does not match expected slot %d", incrMan.Bank.Slot, expectedIncrSlot)
		}
	}
	pers := incrMan.BankIncrementalSnapshotPersistence
	if baseSlot, endSlot, ok := parseIncrementalArchiveSlots(incrSource); ok {
		if baseSlot != fullMan.Bank.Slot {
			return fmt.Errorf("incremental snapshot filename base slot %d does not match full snapshot slot %d", baseSlot, fullMan.Bank.Slot)
		}
		if endSlot != incrMan.Bank.Slot {
			return fmt.Errorf("incremental snapshot filename slot %d does not match manifest slot %d", endSlot, incrMan.Bank.Slot)
		}
	} else if pers == nil && expectedIncrSlot == 0 {
		return fmt.Errorf("cannot confirm incremental snapshot base slot from manifest or archive name")
	}
	if pers != nil {
		if pers.FullSlot != fullMan.Bank.Slot {
			return fmt.Errorf("incremental snapshot base slot %d does not match full snapshot slot %d", pers.FullSlot, fullMan.Bank.Slot)
		}
		if pers.FullCapitalization != fullMan.Bank.Capitalization {
			return fmt.Errorf("incremental snapshot base capitalization %d does not match full snapshot capitalization %d", pers.FullCapitalization, fullMan.Bank.Capitalization)
		}
		if expectedHash := ManifestSnapshotHash(fullMan); expectedHash != ([32]byte{}) && [32]byte(pers.FullHash) != expectedHash {
			return fmt.Errorf("incremental snapshot base hash %x does not match full snapshot hash %x", [32]byte(pers.FullHash), expectedHash)
		}
	}
	return nil
}

const (
	maxPooledTarBufBytes = 16 << 20
	maxLiveTarBufBytes   = int64(4 << 30)
	maxAppendVecTarBytes = int64(4 << 30)
)

type tarBufRef struct {
	buf    *[]byte
	leased int64
}

// tarBufPool recycles the byte buffers that appendvec data is read into, saving
// ~420k allocations totalling ~470 GB, while bounding total live in-flight bytes
// so malicious huge tar entries cannot trigger unbounded concurrent allocations.
type tarBufPool struct {
	pool     sync.Pool
	mu       sync.Mutex
	cond     *sync.Cond
	inFlight int64
	maxBytes int64
}

func newTarBufPool(maxBytes int64) *tarBufPool {
	if maxBytes <= 0 {
		maxBytes = maxLiveTarBufBytes
	}
	p := &tarBufPool{
		pool:     sync.Pool{New: func() any { b := []byte(nil); return &b }},
		maxBytes: maxBytes,
	}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *tarBufPool) acquire(ctx context.Context, size int) (*tarBufRef, error) {
	if size < 0 {
		return nil, fmt.Errorf("invalid negative tar buffer size %d", size)
	}
	lease := int64(size)
	if lease > p.maxBytes {
		return nil, fmt.Errorf("tar buffer request %d exceeds in-flight cap %d", lease, p.maxBytes)
	}
	p.mu.Lock()
	var stopCancel func() bool
	if p.inFlight+lease > p.maxBytes {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				p.mu.Unlock()
				return nil, err
			}
			p.mu.Unlock()
			stopCancel = context.AfterFunc(ctx, func() {
				p.mu.Lock()
				p.cond.Broadcast()
				p.mu.Unlock()
			})
			p.mu.Lock()
		}
		for p.inFlight+lease > p.maxBytes {
			if ctx != nil && ctx.Err() != nil {
				err := ctx.Err()
				p.mu.Unlock()
				if stopCancel != nil {
					stopCancel()
				}
				return nil, err
			}
			p.cond.Wait()
		}
	}
	p.inFlight += lease
	p.mu.Unlock()
	if stopCancel != nil {
		stopCancel()
	}

	bp := p.pool.Get().(*[]byte)
	if cap(*bp) < size {
		*bp = make([]byte, size)
	} else {
		*bp = (*bp)[:size]
	}
	return &tarBufRef{buf: bp, leased: lease}, nil
}

func (p *tarBufPool) put(ref *tarBufRef) {
	if ref == nil {
		return
	}
	if ref.buf != nil && cap(*ref.buf) <= maxPooledTarBufBytes {
		p.pool.Put(ref.buf)
	}
	lease := ref.leased
	ref.buf = nil
	ref.leased = 0
	if lease > 0 {
		p.mu.Lock()
		p.inFlight -= lease
		if p.inFlight < 0 {
			p.inFlight = 0
		}
		p.cond.Broadcast()
		p.mu.Unlock()
	}
}

func parseAppendVecTarName(headerName string) (uint64, uint64, error) {
	cleanName := filepath.Clean(headerName)
	if filepath.IsAbs(headerName) || !strings.HasPrefix(cleanName, "accounts/") || strings.Count(cleanName, "/") != 1 {
		return 0, 0, fmt.Errorf("invalid path in tar archive: %s", headerName)
	}
	parts := strings.SplitN(filepath.Base(cleanName), ".", 3)
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("failed to parse appendvec filename=%s", headerName)
	}
	slot, sErr := strconv.ParseUint(parts[0], 10, 64)
	origFileId, fErr := strconv.ParseUint(parts[1], 10, 64)
	if sErr != nil || fErr != nil {
		return 0, 0, fmt.Errorf("failed to parse appendvec filename=%s", headerName)
	}
	return slot, origFileId, nil
}

func (opts readTarOptions) inheritedStorage(slot uint64) bool {
	return opts.isIncremental && opts.fallbackManifest != nil && opts.fallbackManifest.Bank != nil && slot <= opts.fallbackManifest.Bank.Slot
}

func validateAppendVecSizeAgainstManifest(header *tar.Header, opts readTarOptions, slot, origFileId uint64) error {
	if opts.manifest != nil && opts.manifest.Bank != nil && slot > opts.manifest.Bank.Slot {
		return fmt.Errorf("appendvec %s slot %d exceeds manifest slot %d", header.Name, slot, opts.manifest.Bank.Slot)
	}
	if opts.inheritedStorage(slot) {
		return fmt.Errorf("incremental appendvec %s is not newer than full snapshot slot %d", header.Name, opts.fallbackManifest.Bank.Slot)
	}
	if opts.manifest == nil || opts.manifest.AccountsDb == nil || len(opts.manifest.AccountsDb.Storages) == 0 {
		return nil
	}
	for _, m := range []*SnapshotManifest{opts.manifest, opts.fallbackManifest} {
		if m == nil || m.AccountsDb == nil {
			continue
		}
		for _, av := range m.AccountsDb.Storages[slot].AcctVecs {
			if av.Id == origFileId {
				if uint64(header.Size) < av.FileSize {
					return fmt.Errorf("appendvec slot=%d file_id=%d is %d bytes, shorter than manifest size %d",
						slot, origFileId, header.Size, av.FileSize)
				}
				return nil
			}
		}
	}
	return fmt.Errorf("manifest has no storage entry for appendvec slot=%d file_id=%d", slot, origFileId)
}

func isArchiveManifestMember(name string, bankSlot uint64) bool {
	cleanName := strings.TrimPrefix(path.Clean(name), "./")
	if !strings.HasPrefix(cleanName, "snapshots/") || strings.Count(cleanName, "/") != 2 {
		return false
	}
	dir := path.Base(path.Dir(cleanName))
	base := path.Base(cleanName)
	if dir != base {
		return false
	}
	if bankSlot > 0 {
		ps, err := strconv.ParseUint(base, 10, 64)
		return err == nil && ps == bankSlot
	}
	_, err := strconv.ParseUint(base, 10, 64)
	return err == nil
}

func readTar(
	ctx context.Context,
	wg *sync.WaitGroup,
	filename string,
	pools *snapshotWorkerPools,
	options readTarOptions,
) error {
	dp := options.progress
	savePath := options.savePath
	statusCache := newStatusCacheCandidate(options.statusCachePath)
	committedStatusExternally := false
	defer func() {
		if !committedStatusExternally {
			statusCache.cleanup()
		}
	}()
	tarReader, bmr, tracker, closer, err := newSnapshotReaderTracked(ctx, filename, options.savePath)
	if err != nil {
		return err
	}
	if options.manifest != nil && options.manifest.SourceValidator != "" && bmr != nil &&
		bmr.strongValidator != options.manifest.SourceValidator {
		_ = closer.Close()
		if savePath != "" {
			CleanupPartialDownload(savePath)
		}
		return fmt.Errorf("snapshot archive changed between manifest read and payload extract (validator %q != %q)",
			bmr.strongValidator, options.manifest.SourceValidator)
	}
	var closeOnce sync.Once
	var closeErr error
	closeStream := func() error {
		closeOnce.Do(func() {
			if closer != nil {
				closeErr = closer.Close()
			}
		})
		return closeErr
	}
	defer func() { _ = closeStream() }()

	// Set up download progress callback
	if dp != nil {
		dp.SetDownloadTotal(bmr.TotalSize())
		bmr.SetProgressCallback(func(bytesRead, totalBytes int64) {
			dp.Download.Add(bytesRead - dp.Download.Current())
		})
	}

	cleanupPartial := func(reason string) {
		_ = closeStream()
		if savePath != "" {
			mlog.Log.Infof("Cleaning up partial download (%s)", reason)
			CleanupPartialDownload(savePath)
		}
	}

	var manifestSlot uint64
	if options.manifest != nil && options.manifest.Bank != nil {
		manifestSlot = options.manifest.Bank.Slot
	}
	type slotFileKey struct {
		slot uint64
		id   uint64
	}
	seenStorages := make(map[slotFileKey]struct{})
	var sawManifest bool
	var appendVecCount int
	var prevSize int64
	var prevConsumed int64
	hasPrevMember := false

	for {
		if pools != nil {
			if workerErr := pools.Err(); workerErr != nil {
				cleanupPartial("worker error")
				return workerErr
			}
		}
		if ctx.Err() != nil {
			mlog.Log.Infof("Context cancelled, stopping snapshot unpack: %v", ctx.Err())
			cleanupPartial("cancelled")
			return ctx.Err()
		}
		nBeforeNext := int64(0)
		if tracker != nil {
			nBeforeNext = tracker.n
		}
		header, err := tarReader.Next()
		if err == io.EOF {
			if tracker != nil {
				prevUnread := int64(0)
				if hasPrevMember {
					alignedPrev := int64(util.AlignUp(uint64(prevSize), 512))
					prevUnread = alignedPrev - prevConsumed
					if prevUnread < 0 {
						prevUnread = 0
					}
				}
				trailerBytes := (tracker.n - nBeforeNext) - prevUnread
				if trailerBytes < 1024 || !tracker.trailingAllZero1K() {
					cleanupPartial("truncated tar trailer")
					return fmt.Errorf("truncated tar archive: missing end-of-archive zero blocks")
				}
				if _, derr := io.Copy(io.Discard, tracker); derr != nil {
					cleanupPartial("corrupt trailing stream")
					return fmt.Errorf("trailing stream corruption after tar EOF: %w", derr)
				}
			}
			break
		} else if err != nil {
			mlog.Log.Errorf("reading next tar: %s\n", err)
			cleanupPartial("read error")
			return err
		}
		prevSize = header.Size
		prevConsumed = 0
		hasPrevMember = true

		if handled, tarBytesRead, captureErr := statusCache.capture(header, tarReader); handled {
			if captureErr != nil {
				cleanupPartial("status cache error")
				return captureErr
			}
			prevConsumed = tarBytesRead
			statsd.Count(statsd.SnapshotTarBytesRead, tarBytesRead, nil)
			if dp != nil {
				dp.Extract.Add(tarBytesRead)
			}
			continue
		}

		if (header.Typeflag == tar.TypeReg || header.Typeflag == tar.TypeRegA || header.Typeflag == 0) &&
			isArchiveManifestMember(header.Name, manifestSlot) {
			sawManifest = true
			if options.manifest != nil && options.manifest.HasRawManifestSHA256 {
				if header.Size < 0 || header.Size > int64(1<<30) {
					cleanupPartial("oversized manifest member")
					return fmt.Errorf("snapshot manifest member %s has invalid size %d", header.Name, header.Size)
				}
				h := sha256.New()
				n, cerr := io.Copy(h, tarReader)
				if cerr != nil {
					cleanupPartial("manifest hash read error")
					return fmt.Errorf("read manifest member %s: %w", header.Name, cerr)
				}
				prevConsumed = n
				if n != header.Size {
					cleanupPartial("short manifest member")
					return fmt.Errorf("short manifest member %s: read %d, header %d", header.Name, n, header.Size)
				}
				var gotHash [32]byte
				copy(gotHash[:], h.Sum(nil))
				if gotHash != options.manifest.RawManifestSHA256 {
					cleanupPartial("manifest mismatch")
					return fmt.Errorf("snapshot archive changed between manifest decode and payload read (%s digest mismatch)", header.Name)
				}
			}
			continue
		}

		if !isAppendVec(header.Name) {
			continue
		}
		if header.Typeflag != tar.TypeReg && header.Typeflag != tar.TypeRegA && header.Typeflag != 0 {
			cleanupPartial("unexpected tar entry type")
			return fmt.Errorf("unexpected tar entry type %d for appendvec %s", header.Typeflag, header.Name)
		}

		if pools == nil {
			cleanupPartial("worker pool unavailable")
			return fmt.Errorf("snapshot archive contains appendvec %q but no worker pool is available", header.Name)
		}
		if header.Size < 0 || header.Size > maxAppendVecTarBytes {
			cleanupPartial("invalid tar entry size")
			return fmt.Errorf("invalid tar entry size %d for %s (max %d)", header.Size, header.Name, maxAppendVecTarBytes)
		}
		avSlot, avID, verr := parseAppendVecTarName(header.Name)
		if verr == nil {
			verr = validateAppendVecSizeAgainstManifest(header, options, avSlot, avID)
		}
		if verr != nil {
			cleanupPartial("invalid appendvec tar header")
			return verr
		}
		seenStorages[slotFileKey{slot: avSlot, id: avID}] = struct{}{}
		appendVecCount++

		bufs := pools.tarBufs
		bufRef, err := bufs.acquire(ctx, int(header.Size))
		if err != nil {
			cleanupPartial("tar buffer acquire aborted")
			return err
		}
		_, err = io.ReadFull(tarReader, *bufRef.buf)
		if err != nil {
			mlog.Log.Errorf("err reading tar entry data: %s\n", err)
			cleanupPartial("read error")
			bufs.put(bufRef)
			return err
		}
		prevConsumed = header.Size
		statsd.Count(statsd.SnapshotTarBytesRead, header.Size, nil)

		// Update extract progress
		if dp != nil {
			dp.Extract.Add(header.Size)
		}

		task := appendVecCopyingTask{Buf: *bufRef.buf, BufRef: bufRef, Filename: header.Name, FromIncrementalSnapshot: options.isIncremental}
		err = invokeSnapshotTask(wg, pools.appendVecCopying, task)
		if err != nil {
			mlog.Log.Errorf("error calling appendVecCopyingPool.Invoke: %v", err)
			bufs.put(bufRef)
			cleanupPartial("pool error")
			return err
		}
	}
	if pools != nil {
		if workerErr := pools.Err(); workerErr != nil {
			cleanupPartial("worker error")
			return workerErr
		}
	}
	if options.manifest != nil {
		if !sawManifest {
			cleanupPartial("missing manifest member")
			return fmt.Errorf("snapshot archive missing manifest member snapshots/%d/%d", manifestSlot, manifestSlot)
		}
		if !options.isIncremental && options.manifest.Bank != nil && options.manifest.Bank.Capitalization > 0 && appendVecCount == 0 {
			cleanupPartial("empty full snapshot archive")
			return fmt.Errorf("full snapshot archive has zero account files for capitalized slot %d", manifestSlot)
		}
		if options.manifest.AccountsDb != nil && len(options.manifest.AccountsDb.Storages) > 0 {
			for slot, sav := range options.manifest.AccountsDb.Storages {
				// Legacy incremental manifests also list storage inherited from the full snapshot.
				if options.inheritedStorage(slot) {
					continue
				}
				for _, av := range sav.AcctVecs {
					if av.FileSize == 0 {
						continue
					}
					if _, ok := seenStorages[slotFileKey{slot: slot, id: av.Id}]; !ok {
						cleanupPartial("missing declared storage member")
						return fmt.Errorf("snapshot archive missing declared storage accounts/%d.%d", slot, av.Id)
					}
				}
			}
		}
	}

	// Flush and close stream (including buffered .partial file) and verify no I/O error occurred.
	if cerr := closeStream(); cerr != nil {
		cleanupPartial("stream close error")
		return fmt.Errorf("snapshot stream close: %w", cerr)
	}

	if options.deferFinalize != nil {
		committedStatusExternally = true
		options.deferFinalize.commit = func() error {
			defer statusCache.cleanup()
			if err := statusCache.commit(); err != nil {
				CleanupPartialDownload(savePath)
				return err
			}
			if err := FinalizePartialDownload(savePath); err != nil {
				mlog.Log.Errorf("Failed to finalize snapshot download: %v", err)
				CleanupPartialDownload(savePath)
			}
			return nil
		}
		options.deferFinalize.abort = func() {
			statusCache.cleanup()
			CleanupPartialDownload(savePath)
		}
		return nil
	}

	if err := statusCache.commit(); err != nil {
		cleanupPartial("status cache commit error")
		return err
	}

	if err := FinalizePartialDownload(savePath); err != nil {
		mlog.Log.Errorf("Failed to finalize snapshot download: %v", err)
		CleanupPartialDownload(savePath)
	}

	return nil
}

type snapshotWorkerPools struct {
	appendVecCopying    *ants.PoolWithFunc
	indexEntryBuilder   *ants.PoolWithFunc
	indexEntryCommitter *ants.PoolWithFunc
	errors              *snapshotWorkerErrors
	tarBufs             *tarBufPool
	pageFlusher         *appendVecPageFlusher
}

type snapshotWorkerErrors struct {
	mu  sync.Mutex
	err error
}

func (e *snapshotWorkerErrors) Record(err error) {
	if err == nil {
		return
	}
	e.mu.Lock()
	if e.err == nil {
		e.err = err
		mlog.Log.Errorf("snapshot worker failed: %v", err)
	}
	e.mu.Unlock()
}

func (e *snapshotWorkerErrors) Recover(stage string) {
	if recovered := recover(); recovered != nil {
		e.Record(fmt.Errorf("%s worker panicked: %v", stage, recovered))
	}
}

func (e *snapshotWorkerErrors) Err() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.err
}

func (p *snapshotWorkerPools) Err() error {
	if p == nil || p.errors == nil {
		return nil
	}
	return p.errors.Err()
}

func waitForSnapshotWorkers(wg *sync.WaitGroup, pools *snapshotWorkerPools) error {
	wg.Wait()
	if pools != nil && pools.pageFlusher != nil {
		if err := pools.pageFlusher.Wait(); err != nil {
			return err
		}
	}
	return pools.Err()
}

// invokeSnapshotTask keeps the wait-group balanced when a pool rejects a
// submission (or panics while accepting it).  Without the compensating Done,
// bootstrap can either hang forever or incorrectly outlive a failed stage.
func invokeSnapshotTask(wg *sync.WaitGroup, pool *ants.PoolWithFunc, task any) (err error) {
	if pool == nil {
		return fmt.Errorf("snapshot worker pool is nil")
	}
	wg.Add(1)
	submitted := false
	defer func() {
		if recovered := recover(); recovered != nil {
			err = fmt.Errorf("submitting snapshot worker task: %v", recovered)
		}
		if !submitted {
			wg.Done()
		}
	}()
	err = pool.Invoke(task)
	submitted = err == nil
	return err
}

// stakeIndexCollector aggregates stake account pubkeys from multiple worker goroutines
// during appendvec processing. Used to build the stake pubkey index file.
//
// WHY: The manifest's delegation list can be stale/incomplete (Firedancer notes:
// "the cache in the manifest is partially incomplete"). Instead of trusting manifest
// data, we:
//  1. Collect stake pubkeys during appendvec parsing (by checking owner == StakeProgramAddr)
//  2. Write them to stake_pubkeys.idx after snapshot processing
//  3. At startup, load pubkeys from index and read ALL delegation fields from AccountsDB
//
// This ensures stake cache contains fresh data from AccountsDB, not potentially stale
// manifest data.
type stakeIndexCollector struct {
	mu      sync.Mutex
	entries []accountsdb.StakeIndexEntry
}

func (c *stakeIndexCollector) Add(entries []accountsdb.StakeIndexEntry) {
	if len(entries) == 0 {
		return
	}
	c.mu.Lock()
	c.entries = append(c.entries, entries...)
	c.mu.Unlock()
}

func initWorkerPools(
	wg *sync.WaitGroup,
	sl *ShardLogger,
	manifest *SnapshotManifest,
	incrementalManifest *SnapshotManifest,
	appendVecDirs *appendVecDirs,
	stakeCollector *stakeIndexCollector,
) (*snapshotWorkerPools, error) {
	indexEntryCommitterWorkers := snapshotIndexEntryCommitterWorkers()
	indexEntryBuilderWorkers := snapshotIndexEntryBuilderWorkers()
	appendVecCopyingWorkers := snapshotAppendVecCopyingWorkers()
	workerErrors := &snapshotWorkerErrors{}
	tarBufs := newTarBufPool(maxLiveTarBufBytes)

	indexEntryCommitterPool, err := ants.NewPoolWithFunc(indexEntryCommitterWorkers, func(i any) {
		tasks := indexEntryCommitterInProgress.Add(1)
		statsd.Gauge(statsd.SnapshotWorkerPoolUtilization, float64(tasks)/float64(indexEntryCommitterWorkers), []string{"index_entry_committer"})
		start := time.Now()
		defer wg.Done()
		defer indexEntryCommitterInProgress.Add(-1)
		defer workerErrors.Recover("index entry committer")
		if workerErrors.Err() != nil {
			return
		}
		task := i.(indexEntryCommitterTask)
		if len(task.IndexEntries) != len(task.Pubkeys) {
			workerErrors.Record(fmt.Errorf("index entry committer received %d entries for %d pubkeys", len(task.IndexEntries), len(task.Pubkeys)))
			return
		}

		for idx, entry := range task.IndexEntries {
			sl.EnqueueRequest(task.Pubkeys[idx], entry)
		}
		statsd.Timing(statsd.TaskIndexEntryCommitterLatency, uint64(time.Since(start)), nil)
	})
	if err != nil {
		return nil, err
	}

	indexEntryBuilderPool, err := ants.NewPoolWithFunc(indexEntryBuilderWorkers, func(i any) {
		tasks := indexEntryBuilderInProgress.Add(1)
		statsd.Gauge(statsd.SnapshotWorkerPoolUtilization, float64(tasks)/float64(indexEntryBuilderWorkers), []string{"index_entry_builder"})
		start := time.Now()
		defer wg.Done()
		defer indexEntryBuilderInProgress.Add(-1)
		defer workerErrors.Recover("index entry builder")
		task := i.(indexEntryBuilderTask)
		defer tarBufs.put(task.BufRef)
		if workerErrors.Err() != nil {
			return
		}
		pubkeys, entries, stakeEntries, err := accountsdb.BuildIndexEntriesFromAppendVecs(task.Data, task.FileSize, task.Slot, task.FileId)
		if err != nil {
			workerErrors.Record(fmt.Errorf("building index entries: %w", err))
			return
		}

		// Collect stake entries with appendvec location hints for building stake index
		stakeCollector.Add(stakeEntries)

		commitTask := indexEntryCommitterTask{IndexEntries: entries, Pubkeys: pubkeys}
		statsd.Timing(statsd.TasksIndexEntryBuilderLatency, uint64(time.Since(start)), nil)
		err = invokeSnapshotTask(wg, indexEntryCommitterPool, commitTask)
		if err != nil {
			workerErrors.Record(fmt.Errorf("submitting index entry committer task: %w", err))
		}
	})
	if err != nil {
		indexEntryCommitterPool.Release()
		return nil, err
	}

	pageFlusher := newAppendVecPageFlusher(func(err error) {
		workerErrors.Record(fmt.Errorf("appendvec page flush: %w", err))
	})
	type slotFileKey struct {
		slot   uint64
		fileId uint64
	}
	var seenMu sync.Mutex
	seenFullMembers := make(map[slotFileKey]struct{})
	seenIncrMembers := make(map[slotFileKey]struct{})
	seenFullFileIDs := make(map[uint64]uint64)
	seenIncrFileIDs := make(map[uint64]uint64)
	assignedFileIDs := make(map[uint64]uint64)

	appendVecCopyingPool, err := ants.NewPoolWithFunc(appendVecCopyingWorkers, func(i any) {
		tasks := appendVecCopyingInProgress.Add(1)
		statsd.Gauge(statsd.SnapshotWorkerPoolUtilization, float64(tasks)/float64(appendVecCopyingWorkers), []string{"append_vec_copying"})
		start := time.Now()
		defer wg.Done()
		defer appendVecCopyingInProgress.Add(-1)
		defer workerErrors.Recover("appendvec copying")
		task := i.(appendVecCopyingTask)
		handedOff := false
		defer func() {
			if !handedOff {
				tarBufs.put(task.BufRef)
			}
		}()
		if workerErrors.Err() != nil {
			return
		}
		filename := task.Filename
		appendVecBytes := task.Buf

		cleanName := filepath.Clean(filename)
		if filepath.IsAbs(filename) || !strings.HasPrefix(cleanName, "accounts/") || strings.Count(cleanName, "/") != 1 {
			workerErrors.Record(fmt.Errorf("invalid path in tar archive: %s", filename))
			return
		}
		parts := strings.SplitN(filepath.Base(cleanName), ".", 3)
		if len(parts) != 2 {
			workerErrors.Record(fmt.Errorf("failed to parse appendvec filename=%s", filename))
			return
		}
		slot, sErr := strconv.ParseUint(parts[0], 10, 64)
		origFileId, fErr := strconv.ParseUint(parts[1], 10, 64)
		if sErr != nil || fErr != nil {
			workerErrors.Record(fmt.Errorf("failed to parse appendvec filename=%s", filename))
			return
		}

		// find the relevant appendvec storage info. use the info from the incremental
		// snapshot manifest if this account entry is from the incremental snapshot.
		var fileSize uint64
		var fileSizeFound bool
		var usedIncrementalSnapshotVal bool
		sourceManifest := manifest
		if task.FromIncrementalSnapshot {
			if incrementalManifest == nil || incrementalManifest.AccountsDb == nil {
				workerErrors.Record(fmt.Errorf("tried to process incremental snapshot without having parsed incremental snapshot manifest first"))
				return
			}
			sourceManifest = incrementalManifest
			for _, av := range incrementalManifest.AccountsDb.Storages[slot].AcctVecs {
				if av.Id == origFileId {
					fileSize = av.FileSize
					fileSizeFound = true
					usedIncrementalSnapshotVal = true
					break
				}
			}
		}

		if !usedIncrementalSnapshotVal && manifest != nil && manifest.AccountsDb != nil {
			for _, av := range manifest.AccountsDb.Storages[slot].AcctVecs {
				if av.Id == origFileId {
					fileSize = av.FileSize
					fileSizeFound = true
					break
				}
			}
		}

		// Agave 4.4 archives leave the legacy storage map empty and use the
		// actual file length when restoring AppendVecs. Only an entirely empty
		// source map enables this format: a missing entry in a populated map
		// remains an error. An incremental archive's format takes precedence
		// over any length found in the full manifest.
		// See agave/runtime/src/serde_snapshot.rs::reconstruct_single_storage.
		if sourceManifest != nil && sourceManifest.AccountsDb != nil && len(sourceManifest.AccountsDb.Storages) == 0 {
			fileSize = uint64(len(appendVecBytes))
		} else if !fileSizeFound {
			workerErrors.Record(fmt.Errorf("manifest has no file size for appendvec slot=%d file_id=%d", slot, origFileId))
			return
		}
		if uint64(len(appendVecBytes)) < fileSize {
			workerErrors.Record(fmt.Errorf("appendvec slot=%d file_id=%d is %d bytes, shorter than its manifest size %d", slot, origFileId, len(appendVecBytes), fileSize))
			return
		}
		if sourceManifest.Bank != nil && slot > sourceManifest.Bank.Slot {
			workerErrors.Record(fmt.Errorf("appendvec %s slot %d exceeds manifest slot %d", filename, slot, sourceManifest.Bank.Slot))
			return
		}

		dirCount := uint64(len(appendVecDirs.dirs))
		if dirCount > 1 && origFileId > (math.MaxUint64-(dirCount-1))/dirCount {
			workerErrors.Record(fmt.Errorf("appendvec origFileId %d overflows multi-dir slot assignment (dirs=%d)", origFileId, dirCount))
			return
		}
		dir, fileId := appendVecDirs.place(origFileId, int(fileSize))
		seenMu.Lock()
		phaseMembers := seenFullMembers
		phaseFileIDs := seenFullFileIDs
		if task.FromIncrementalSnapshot {
			phaseMembers = seenIncrMembers
			phaseFileIDs = seenIncrFileIDs
		}
		if _, dup := phaseMembers[slotFileKey{slot: slot, fileId: origFileId}]; dup {
			seenMu.Unlock()
			appendVecDirs.finish(dir, int(fileSize))
			workerErrors.Record(fmt.Errorf("duplicate appendvec member slot=%d file_id=%d in archive", slot, origFileId))
			return
		}
		if prevSlot, dupID := phaseFileIDs[origFileId]; dupID {
			seenMu.Unlock()
			appendVecDirs.finish(dir, int(fileSize))
			workerErrors.Record(fmt.Errorf("duplicate appendvec file_id=%d across slots %d and %d", origFileId, prevSlot, slot))
			return
		}
		if _, collision := assignedFileIDs[fileId]; collision {
			if !task.FromIncrementalSnapshot {
				prevSlot := assignedFileIDs[fileId]
				seenMu.Unlock()
				appendVecDirs.finish(dir, int(fileSize))
				workerErrors.Record(fmt.Errorf("duplicate appendvec file_id=%d across slots %d and %d", fileId, prevSlot, slot))
				return
			}
			// AppendVec file IDs are validator-local; remap colliding IDs from a
			// cross-validator incremental archive onto a fresh unique ID in dir.
			remapped, rerr := appendVecDirs.allocateRemappedFileID(dir, assignedFileIDs)
			if rerr != nil {
				seenMu.Unlock()
				appendVecDirs.finish(dir, int(fileSize))
				workerErrors.Record(rerr)
				return
			}
			fileId = remapped
		}
		phaseMembers[slotFileKey{slot: slot, fileId: origFileId}] = struct{}{}
		phaseFileIDs[origFileId] = slot
		assignedFileIDs[fileId] = slot
		seenMu.Unlock()
		outPath := filepath.Join(appendVecDirs.dirs[dir], accountsdb.SegmentDataName(slot, fileId))

		err := pageFlusher.WriteFile(outPath, appendVecBytes[:fileSize])
		appendVecDirs.finish(dir, int(fileSize))
		if err != nil {
			workerErrors.Record(fmt.Errorf("writing appendvec %s: %w", outPath, err))
			return
		}

		nextTask := indexEntryBuilderTask{Data: appendVecBytes, FileSize: fileSize, Slot: slot, FileId: fileId, BufRef: task.BufRef}
		statsd.Timing(statsd.TasksAppendVecCopyingLatency, uint64(time.Since(start)), nil)
		err = invokeSnapshotTask(wg, indexEntryBuilderPool, nextTask)
		handedOff = err == nil
		if err != nil {
			workerErrors.Record(fmt.Errorf("submitting index entry builder task: %w", err))
		}
	})
	if err != nil {
		pageFlusher.Close()
		indexEntryBuilderPool.Release()
		indexEntryCommitterPool.Release()
		return nil, err
	}

	return &snapshotWorkerPools{
		appendVecCopyingPool,
		indexEntryBuilderPool,
		indexEntryCommitterPool,
		workerErrors,
		tarBufs,
		pageFlusher,
	}, nil
}

func (p *snapshotWorkerPools) Release() {
	// Call only after waitForSnapshotWorkers. Idempotent for deferred cleanup.
	if p.appendVecCopying != nil {
		p.appendVecCopying.Release()
		p.appendVecCopying = nil
	}
	if p.pageFlusher != nil {
		p.pageFlusher.Close()
		p.pageFlusher = nil
	}
	if p.indexEntryBuilder != nil {
		p.indexEntryBuilder.Release()
		p.indexEntryBuilder = nil
	}
	if p.indexEntryCommitter != nil {
		p.indexEntryCommitter.Release()
		p.indexEntryCommitter = nil
	}
	p.tarBufs = nil
}

// Ingest SSTs into a fresh pebble DB and return it.
func ingestSSTFiles(indexDir, logsDir string) (*pebble.DB, error) {
	db, err := pebble.Open(indexDir, accountsdb.NewAccountsIndexPebbleOptions(nil))
	if err != nil {
		return nil, fmt.Errorf("pebble.Open(%s): %w", indexDir, err)
	}

	glob := filepath.Join(logsDir, "*.sst")
	sstFiles, err := filepath.Glob(glob)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("filepath.Glob(%s): %w", glob, err)
	}
	if len(sstFiles) == 0 {
		_ = db.Close()
		return nil, fmt.Errorf("filepath.Glob(%s): unexpectedly globbed 0 SST files!", glob)
	}

	err = db.Ingest(context.Background(), sstFiles)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ingesting SSTs: %w", err)
	}
	return db, nil
}
