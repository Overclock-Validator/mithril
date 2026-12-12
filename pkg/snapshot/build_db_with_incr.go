package snapshot

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/progress"
	"github.com/Overclock-Validator/mithril/pkg/snapshotdl"
	"github.com/cockroachdb/pebble/v2"
	"github.com/panjf2000/ants/v2"
)

func snapshotArchiveBaseName(source string) string {
	var base string
	if strings.HasPrefix(source, "http://") || strings.HasPrefix(source, "https://") {
		if u, err := url.Parse(source); err == nil && u.Path != "" {
			base = path.Base(u.Path)
		}
	}
	if base == "" {
		base = filepath.Base(source)
	}
	if base == "" || base == "." || base == ".." || base == "/" || strings.ContainsAny(base, `/\`) {
		return fmt.Sprintf("snapshot-%d.tar.zst", time.Now().UnixNano())
	}
	return base
}
func fmtDuration(d time.Duration) string {
	if d < time.Second {
		return fmt.Sprintf("%.3fms", float64(d.Microseconds())/1000)
	}
	if d < time.Minute {
		return fmt.Sprintf("%.1fs", d.Seconds())
	}
	minutes := int(d.Minutes())
	seconds := int(d.Seconds()) % 60
	return fmt.Sprintf("%dm%02ds", minutes, seconds)
}

// BuildAccountsDbAuto builds the accounts database from full + incremental snapshots.
func BuildAccountsDbAuto(
	ctx context.Context,
	fullSnapshotFile string,
	snapshotDownloadPath string,
	fullSnapshotSlot int,
	referenceSlot int,
	accountsPaths []string,
	rpcEndpoints []string,
	blockDir string,
	snapCfg snapshotdl.SnapshotConfig,
	dp *progress.DualProgress,
) (*accountsdb.AccountsDb, *SnapshotManifest, error) {
	if err := accountsdb.ValidateAccountsPaths(accountsPaths); err != nil {
		return nil, nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// Attach operator-configured RPC/source endpoints to ctx so HTTP downloads
	// enforce public-only dialing and redirect policies against unapproved peers.
	ctx = snapshotdl.WithAllowedPrivateHosts(ctx, append(append([]string(nil), snapCfg.RPCAddresses...), snapCfg.PreferredFullSourceRPC)...)
	ctx = snapshotdl.WithSnapshotDownloadRedirectPolicy(ctx, snapCfg)
	// The first path holds all metadata; every path holds an accounts dir with its share of the appendvecs.
	accountsDbDir := accountsPaths[0]
	// Clean any leftover artifacts from previous incomplete runs (e.g., Ctrl+C)
	CleanAccountsDbDirs(accountsPaths)

	mlog.Log.Infof("Parsing full snapshot manifest...")
	manifest, err := UnmarshalManifestFromSnapshot(ctx, fullSnapshotFile, accountsDbDir)
	if err != nil {
		return nil, nil, fmt.Errorf("reading snapshot manifest: %v", err)
	}
	if manifest.Bank == nil {
		return nil, nil, fmt.Errorf("full snapshot %s missing Bank section", fullSnapshotFile)
	}
	if manifest.BankIncrementalSnapshotPersistence != nil {
		return nil, nil, fmt.Errorf("full snapshot %s unexpectedly contains BankIncrementalSnapshotPersistence (base slot %d)",
			fullSnapshotFile, manifest.BankIncrementalSnapshotPersistence.FullSlot)
	}
	if fullSnapshotSlot > 1 && manifest.Bank.Slot != uint64(fullSnapshotSlot) {
		return nil, nil, fmt.Errorf("full snapshot manifest slot %d does not match expected slot %d", manifest.Bank.Slot, fullSnapshotSlot)
	}
	if fullSnapshotSlot <= 1 {
		if manifest.Bank.Slot > uint64(math.MaxInt) {
			return nil, nil, fmt.Errorf("full snapshot manifest slot %d out of range", manifest.Bank.Slot)
		}
		fullSnapshotSlot = int(manifest.Bank.Slot)
	}
	mlog.Log.Infof("Parsed full snapshot manifest")
	if OnFullSnapshotManifestParsed != nil {
		OnFullSnapshotManifestParsed(manifest)
	}

	start := time.Now()

	appendVecDirs, err := makeAppendVecDirs(accountsPaths)
	if err != nil {
		return nil, nil, err
	}
	defer appendVecDirs.close()
	logSnapshotBootstrapTuning()

	defer ants.Release()

	incrementalManifest := &SnapshotManifest{}
	wg := &sync.WaitGroup{}

	numShards := snapshotIndexShards()
	logsDir, cleanupIndexWorkDir, err := prepareSnapshotIndexWorkDir(accountsDbDir)
	if err != nil {
		return nil, nil, err
	}
	defer cleanupIndexWorkDir()
	sl := NewShardLogger(numShards, logsDir)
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

	// Determine save path for full snapshot if streaming from HTTP
	var fullSavePath string
	if snapCfg.MaxFullSnapshots > 0 && (strings.HasPrefix(fullSnapshotFile, "http://") || strings.HasPrefix(fullSnapshotFile, "https://")) {
		if snapshotDownloadPath != "" {
			// Ensure snapshot download directory exists
			if err := os.MkdirAll(snapshotDownloadPath, 0o755); err != nil {
				return nil, nil, fmt.Errorf("failed to create snapshot download directory %s: %w", snapshotDownloadPath, err)
			}
			filename := snapshotArchiveBaseName(fullSnapshotFile)
			fullSavePath = filepath.Join(snapshotDownloadPath, filename)
			mlog.Log.Infof("Will save full snapshot to %s while streaming", fullSavePath)
		}
	}

	// Start progress display if provided
	if dp != nil {
		// Flush mlog's buffered writer AND OS buffers before starting progress bars
		// This prevents late-flushing logs from breaking cursor positioning
		mlog.Flush()
		os.Stdout.Sync()
		os.Stderr.Sync()
		dp.Start()
	}

	fullFinalize := &readTarDeferredCommit{}
	err = readTar(ctx, wg, fullSnapshotFile, pools, readTarOptions{
		savePath:        fullSavePath,
		progress:        dp,
		statusCachePath: retainedStatusCachePath(accountsDbDir),
		manifest:        manifest,
		deferFinalize:   fullFinalize,
	})
	// A successful archive read is not a successful build until all three
	// worker stages have drained without error.
	workerErr := waitForSnapshotWorkers(wg, pools)
	if err == nil {
		err = workerErr
	}
	if err == nil {
		err = fullFinalize.Commit()
	} else {
		fullFinalize.Abort()
	}
	if err != nil {
		if dp != nil {
			dp.Interrupt(err)
		}
		return nil, nil, fmt.Errorf("processing full snapshot: %w", err)
	}

	// Stop progress display after full snapshot is processed
	if dp != nil {
		dp.Stop()
	}

	// Log full snapshot processing time to debug log only (noise reduction)
	mlog.Log.Debugf("done processing full snapshot in %s.", fmtDuration(time.Since(start)))

	// Note: ShardLogger is NOT closed here - we use one logger for both phases
	// and flush once at the end. This avoids the bug where pools still reference
	// the old ShardLogger after reinit.

	// Refresh the freshness reference to the CURRENT chain tip before picking
	// an incremental: the tip advanced during the full download/build, and the
	// callers' initial reference may even be the full slot itself — against
	// which any incremental looks fresh and the staleness gate never fires
	// (the bug that bootstrapped 81k slots behind on the Alpenglow cluster).
	if fresh, rerr := snapshotdl.GetReferenceSlotWithContext(ctx, snapCfg); rerr == nil && fresh > referenceSlot {
		if referenceSlot > 0 && fresh > referenceSlot+1000 {
			mlog.Log.Infof("refreshed incremental freshness reference: %d -> %d (tip advanced during full snapshot build)", referenceSlot, fresh)
		}
		referenceSlot = fresh
	} else if rerr != nil {
		mlog.Log.Warnf("could not refresh reference slot for incremental freshness gating: %v (using %d)", rerr, referenceSlot)
	}

	// Get incremental snapshot URL (tries same source first, then searches if needed)
	mlog.Log.Infof("finding incremental snapshot matching full slot %d...", fullSnapshotSlot)
	incrSnapshotDlStart := time.Now()
	incrementalSnapshotPath, incrBase, incrSlot, err := snapshotdl.GetIncrementalSnapshotURLFromSource(ctx, snapCfg.PreferredFullSourceRPC, fullSnapshotFile, referenceSlot, fullSnapshotSlot, snapCfg)
	if err != nil {
		// Return error instead of fatal exit so caller can handle gracefully
		errMsg := fmt.Sprintf("failed to find incremental snapshot: %v", err)
		if strings.Contains(err.Error(), "threshold") {
			errMsg += fmt.Sprintf("\n  Hint: every available incremental is staler than snapshot.incremental_threshold (current: %d slots)."+
				"\n  Either raise the threshold to accept a staler incremental — and pair it with a raised"+
				"\n  block.repair_catchup_max_gap_slots so turbine repair fills the remaining gap after bootstrap —"+
				"\n  or wait for the cluster to publish a fresher incremental.", snapCfg.IncrementalThreshold)
		} else if strings.Contains(err.Error(), "no rpc nodes") || strings.Contains(err.Error(), "no nodes found") {
			errMsg += "\n  Hint: Check RPC endpoints connectivity or try again later"
		}
		return nil, nil, fmt.Errorf("%s", errMsg)
	}
	mlog.Log.Debugf("found incremental snapshot URL in %s: %s", fmtDuration(time.Since(incrSnapshotDlStart)), snapshotdl.RedactURL(incrementalSnapshotPath))

	// Retry loop for incremental snapshot download
	// If download fails mid-way (not context cancellation), re-discover sources and retry
	maxIncrRetries := 3
	for incrAttempt := range maxIncrRetries {
		if ctx.Err() != nil {
			return nil, nil, fmt.Errorf("attempting to download incremental snapshot: %w", ctx.Err())
		}
		if incrAttempt > 0 {
			// Re-discover incremental snapshot URL (sources may have changed)
			mlog.Log.Infof("Incremental download failed, re-discovering sources (attempt %d/%d)...", incrAttempt+1, maxIncrRetries)
			incrementalSnapshotPath, incrBase, incrSlot, err = snapshotdl.GetIncrementalSnapshotURLFromSource(ctx, snapCfg.PreferredFullSourceRPC, fullSnapshotFile, referenceSlot, fullSnapshotSlot, snapCfg)
			if err != nil {
				mlog.Log.Errorf("Failed to re-discover incremental snapshot: %v", err)
				continue
			}
			mlog.Log.Infof("Found new incremental snapshot URL: %s (slot %d)", snapshotdl.RedactURL(incrementalSnapshotPath), incrSlot)
		}

		mlog.Log.FileOnlyf("Parsing incremental snapshot manifest...")
		var incrementalManifestCopy *SnapshotManifest
		incrementalManifestCopy, err = UnmarshalManifestFromSnapshot(ctx, incrementalSnapshotPath, accountsDbDir)
		if err != nil {
			mlog.Log.Errorf("reading incremental snapshot manifest: %v", err)
			continue
		}
		if verr := validateIncrementalAgainstFull(manifest, incrementalManifestCopy, uint64(incrBase), uint64(incrSlot), incrementalSnapshotPath); verr != nil {
			err = verr
			mlog.Log.Errorf("%v", err)
			continue
		}
		// Copy the manifest so the worker pool's pointer has the value.
		*incrementalManifest = *incrementalManifestCopy
		mlog.Log.FileOnlyf("Parsed incremental snapshot manifest")
		if OnIncrementalManifestParsed != nil {
			OnIncrementalManifestParsed(incrementalManifestCopy)
		}

		// Determine save path for incremental snapshot if streaming from HTTP
		var incrSavePath string
		if snapCfg.MaxFullSnapshots > 0 && (strings.HasPrefix(incrementalSnapshotPath, "http://") || strings.HasPrefix(incrementalSnapshotPath, "https://")) {
			if snapshotDownloadPath != "" {
				// Ensure snapshot download directory exists (may not exist if full was local)
				if err := os.MkdirAll(snapshotDownloadPath, 0o755); err != nil {
					return nil, nil, fmt.Errorf("failed to create snapshot download directory %s: %w", snapshotDownloadPath, err)
				}
				filename := snapshotArchiveBaseName(incrementalSnapshotPath)
				incrSavePath = filepath.Join(snapshotDownloadPath, filename)
				mlog.Log.FileOnlyf("Will save incremental snapshot to %s while streaming", incrSavePath)
			}
		}

		incrFinalize := &readTarDeferredCommit{}
		err = readTar(ctx, wg, incrementalSnapshotPath, pools, readTarOptions{
			savePath:         incrSavePath,
			isIncremental:    true,
			statusCachePath:  retainedStatusCachePath(accountsDbDir),
			manifest:         incrementalManifest,
			fallbackManifest: manifest,
			deferFinalize:    incrFinalize,
		})
		workerErr = waitForSnapshotWorkers(wg, pools)
		if workerErr != nil {
			incrFinalize.Abort()
			return nil, nil, fmt.Errorf("processing incremental snapshot workers: %w", workerErr)
		}
		if err != nil {
			incrFinalize.Abort()
			// Do not retry a second incremental into already-dirty ShardLogger / appendVecDirs;
			// fail out cleanly so caller resets AccountsDB dirs if falling back to another source.
			return nil, nil, fmt.Errorf("streaming incremental snapshot %s: %w", snapshotdl.RedactURL(incrementalSnapshotPath), err)
		}
		if err := incrFinalize.Commit(); err != nil {
			return nil, nil, fmt.Errorf("finalizing incremental snapshot %s: %w", snapshotdl.RedactURL(incrementalSnapshotPath), err)
		}
		break
	}
	if err != nil {
		return nil, nil, err
	}

	// Workers have drained; release their pools before the memory-intensive sort.
	pools.Release()

	// Make the unpacked appendvecs durable while the index flush runs.
	waitAppendVecsSynced := appendVecDirs.startSync()
	defer waitAppendVecsSynced()

	// Show indexing progress for shard flush
	indexProgress := progress.NewIndexingProgress("Flush (shard logs)")
	indexProgress.Start(numShards)
	if err := sl.CloseWithProgress(ctx, func(completed, total int) {
		indexProgress.Update(completed, total)
	}); err != nil {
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

	bankHashOutputFileName := filepath.Join(accountsDbDir, "bank_hash")
	if err := os.WriteFile(bankHashOutputFileName, incrementalManifest.Bank.Hash[:], 0644); err != nil {
		mlog.Log.Errorf("error writing bank hash=%x to file=%s: %s", incrementalManifest.Bank.Hash, bankHashOutputFileName, err)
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

	var latestSlot uint64
	if refSlot, rerr := snapshotdl.GetReferenceSlotWithContext(ctx, snapCfg); rerr == nil && refSlot > 0 {
		latestSlot = uint64(refSlot)
	} else {
		err = rerr
	}
	incrSlot = int(incrementalManifest.Bank.Slot)

	if err != nil || latestSlot == 0 {
		mlog.Log.Infof("Node currently at slot %d (unable to fetch chain tip)", incrSlot)
	} else if latestSlot > uint64(incrSlot) {
		mlog.Log.Infof("Node currently at slot %d, chain tip at slot %d (%d slots behind)", incrSlot, latestSlot, latestSlot-uint64(incrSlot))
	} else {
		mlog.Log.Infof("Node currently at slot %d, chain tip at slot %d", incrSlot, latestSlot)
	}

	if incrementalSnapshotPath != "" {
		incrementalManifest.BootstrapFullSlot = manifest.Bank.Slot
		incrementalManifest.BootstrapIncrementalPath = incrementalSnapshotPath
	}
	return accountsDb, incrementalManifest, nil
}
