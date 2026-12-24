package accountsdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/cockroachdb/pebble/v2"
	"github.com/gagliardetto/solana-go"
	"golang.org/x/sync/errgroup"
)

var systemProgramAddr [32]byte

// appendVecReadChunkSize amortizes open/close calls without serializing every
// read from a large fold segment behind one worker. Chunks are offset-sorted,
// which also gives the kernel a chance to coalesce nearby appendvec reads.
const (
	appendVecReadChunkSize = 64

	// The batch size from which sorted snapshot iterators replace point Gets:
	// always for compaction's liveness check, and for account batch reads only
	// when batchIndexIterators is set.
	batchIndexIteratorThreshold = 16
	batchIndexKeysPerIterator   = 1024
	batchIndexMinIterators      = 4
	batchIndexMaxIterators      = 8
)

type batchReadTestHooks struct {
	beforeCacheAdmission func(solana.PublicKey)
}

type batchAccountLocation struct {
	outputIdx int
	pubkey    solana.PublicKey
	entry     AccountIndexEntry
}

type appendVecID struct {
	slot   uint64
	fileID uint64
}

type appendVecReadChunk struct {
	id        appendVecID
	locations []batchAccountLocation
}

// BatchReadStats is one durable batch read's wall-time and work breakdown.
// Allocation counters describe logical objects created directly by this path;
// they deliberately exclude Pebble/OS/runtime internals.
type BatchReadStats struct {
	RequestedKeys uint64
	DurableKeys   uint64

	WorkingSetHits    uint64
	PendingFoldHits   uint64
	CacheHits         uint64
	NegativeCacheHits uint64
	IndexHits         uint64
	IndexMisses       uint64
	UniqueAppendVecs  uint64
	AppendVecChunks   uint64
	AppendVecAccounts uint64
	OpenFailures      uint64
	ReadFailures      uint64
	RetryAccounts     uint64

	CommonCacheAdmissions        uint64
	CommonCacheAdmissionsSkipped uint64
	VoteCacheAdmissions          uint64
	VoteCacheAdmissionsSkipped   uint64
	CachePublicationEpochRejects uint64

	DecodedAccountObjects uint64
	DecodedAccountBytes   uint64
	PlaceholderObjects    uint64
	// DataBytesCharged is the monotonic full-data charge of a bounded call,
	// including failed decodes and duplicate occurrences, even on error.
	// It is zero for unbounded callers and is not an allocation/RSS counter.
	DataBytesCharged uint64

	WorkingSetLookupNanoseconds     uint64
	AppendVecPinWaitNanoseconds     uint64
	ReadCacheEpochWaitNanoseconds   uint64
	CacheLookupNanoseconds          uint64
	AdmissionFilterNanoseconds      uint64
	IndexLookupNanoseconds          uint64
	ReadPlanningNanoseconds         uint64
	AppendVecReadNanoseconds        uint64
	CachePublicationWaitNanoseconds uint64
	CachePublicationNanoseconds     uint64
}

type batchChunkReadStats struct {
	appendVecAccounts     uint64
	openFailures          uint64
	readFailures          uint64
	decodedAccountObjects uint64
	decodedAccountBytes   uint64
	placeholderObjects    uint64
}

type passiveReadKey struct{}

// PassiveRead marks reads made with ctx as background reads: they use cached
// values when present but neither inform cache admission nor publish into the
// caches, so a bulk background reader (history recording, for one) does not
// evict what replay reads.
func PassiveRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, passiveReadKey{}, true)
}

func (db *AccountsDb) GetAccountsBatch(ctx context.Context, slot uint64, pks []solana.PublicKey) ([]*accounts.Account, error) {
	out, _, err := db.getAccountsBatchWithStats(ctx, slot, pks)
	return out, err
}

// GetAccountsBatchShared is the immutable-parent fast path consumed by replay.
// AccountsDb read-cache values have always been shared; the distinct method
// makes that ownership explicit and lets an unrooted overlay avoid cloning
// those values before transaction execution copy-on-writes them.
func (db *AccountsDb) GetAccountsBatchShared(ctx context.Context, slot uint64, pks []solana.PublicKey) ([]*accounts.Account, error) {
	out, _, err := db.getAccountsBatchWithStats(ctx, slot, pks)
	return out, err
}

// GetAccountsBatchSharedWithStats is replay's instrumented immutable-parent
// path. The non-instrumented APIs above share the same implementation.
func (db *AccountsDb) GetAccountsBatchSharedWithStats(ctx context.Context, slot uint64, pks []solana.PublicKey) ([]*accounts.Account, BatchReadStats, error) {
	return db.getAccountsBatchWithStats(ctx, slot, pks)
}

func (db *AccountsDb) getAccountsBatchWithStats(ctx context.Context, slot uint64, pks []solana.PublicKey) ([]*accounts.Account, BatchReadStats, error) {
	return db.getAccountsBatchWithBudget(ctx, slot, pks, nil)
}

// GetAccountsBatchSharedWithDataLimit keeps the coherent batch snapshot and
// appendvec pin, but refuses full account data beyond maxDataBytes before copies
// or decoding. Shared cache values and duplicate output positions also count.
// Returned values remain immutable; the charge is reported even on failure.
func (db *AccountsDb) GetAccountsBatchSharedWithDataLimit(ctx context.Context, slot uint64, pks []solana.PublicKey, maxDataBytes uint64) ([]*accounts.Account, BatchReadStats, error) {
	budget := &accountDataBudget{limit: maxDataBytes}
	out, stats, err := db.getAccountsBatchWithBudget(ctx, slot, pks, budget)
	stats.DataBytesCharged = budget.charged.Load()
	return out, stats, err
}

func (db *AccountsDb) getAccountsBatchWithBudget(ctx context.Context, slot uint64, pks []solana.PublicKey, budget *accountDataBudget) ([]*accounts.Account, BatchReadStats, error) {
	stats := BatchReadStats{RequestedKeys: uint64(len(pks)), DurableKeys: uint64(len(pks))}
	if len(pks) == 0 {
		return nil, stats, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, stats, err
	}
	phaseStart := time.Now()
	db.appendVecReadMu.RLock()
	stats.AppendVecPinWaitNanoseconds = uint64(time.Since(phaseStart).Nanoseconds())
	appendVecPinned := true
	defer func() {
		if appendVecPinned {
			db.appendVecReadMu.RUnlock()
		}
	}()

	out := make([]*accounts.Account, len(pks))
	var indexSnapshot *pebble.Snapshot
	var cacheEpoch uint64
	var admission *commonCacheAdmission
	var snapshotSetupNanoseconds uint64
	waitStart := time.Now()
	db.readCacheEpochMu.RLock()
	stats.ReadCacheEpochWaitNanoseconds = uint64(time.Since(waitStart).Nanoseconds())
	phaseStart = time.Now()
	cacheEpoch = db.readCacheEpoch
	admission = db.commonAdmission
	cold, err := db.probeBatchCachesLocked(ctx, pks, out, &stats, budget)
	if err != nil {
		db.readCacheEpochMu.RUnlock()
		return nil, stats, err
	}
	stats.CacheLookupNanoseconds = uint64(time.Since(phaseStart).Nanoseconds())
	if len(cold) > 0 && db.Index != nil {
		// The cache probes and snapshot share one publication epoch. A fold
		// cannot flip the index and refresh caches between these two views.
		snapshotStart := time.Now()
		indexSnapshot = db.Index.NewSnapshot()
		snapshotSetupNanoseconds = uint64(time.Since(snapshotStart).Nanoseconds())
	}
	db.readCacheEpochMu.RUnlock()
	if len(cold) == 0 {
		return out, stats, nil
	}
	if db.Index == nil {
		for _, idx := range cold {
			out[idx] = missingAccount(pks[idx])
		}
		stats.IndexMisses = uint64(len(cold))
		stats.PlaceholderObjects += uint64(len(cold))
		return out, stats, nil
	}

	phaseStart = time.Now()
	passive := ctx.Value(passiveReadKey{}) != nil
	var admitCommon []bool
	if passive {
		admitCommon = make([]bool, len(pks))
	} else {
		admitCommon = admission.classifyAndObserve(pks, cold)
	}
	stats.AdmissionFilterNanoseconds = uint64(time.Since(phaseStart).Nanoseconds())
	phaseStart = time.Now()
	foldAtStart := db.foldPhase.at(phaseStart)
	locations, found, err := resolveBatchAccountLocations(ctx, indexSnapshot, pks, cold, out)
	closeErr := indexSnapshot.Close()
	stats.IndexLookupNanoseconds = snapshotSetupNanoseconds + uint64(time.Since(phaseStart).Nanoseconds())
	if err != nil {
		return nil, stats, err
	}
	if closeErr != nil {
		return nil, stats, fmt.Errorf("close account index snapshot: %w", closeErr)
	}

	phaseStart = time.Now()
	groups := make(map[appendVecID][]batchAccountLocation)
	for i, location := range locations {
		if !found[i] {
			stats.IndexMisses++
			stats.PlaceholderObjects++
			continue
		}
		stats.IndexHits++
		id := appendVecID{slot: location.entry.Slot, fileID: location.entry.FileId}
		groups[id] = append(groups[id], location)
	}
	stats.UniqueAppendVecs = uint64(len(groups))

	chunks := make([]appendVecReadChunk, 0, len(groups))
	for id, group := range groups {
		sort.Slice(group, func(i, j int) bool {
			return group[i].entry.Offset < group[j].entry.Offset
		})
		for start := 0; start < len(group); start += appendVecReadChunkSize {
			end := min(start+appendVecReadChunkSize, len(group))
			chunks = append(chunks, appendVecReadChunk{id: id, locations: group[start:end]})
		}
	}
	stats.AppendVecChunks = uint64(len(chunks))
	chunkStats := make([]batchChunkReadStats, len(chunks))
	decodedForCache := make([]*accounts.Account, len(pks))
	stats.ReadPlanningNanoseconds = uint64(time.Since(phaseStart).Nanoseconds())

	// Each worker opens an appendvec once per small chunk, instead of once per
	// account. appendVecReadMu pins every resolved source path until all reads
	// finish, so an error is real I/O/corruption rather than a compaction race.
	phaseStart = time.Now()
	err = runBatchWorkers(ctx, len(chunks), func(job int) error {
		chunk := chunks[job]
		jobStats := &chunkStats[job]
		path := db.appendVecPath(chunk.id.slot, chunk.id.fileID)
		file, openErr := os.Open(path)
		if openErr != nil {
			jobStats.openFailures++
			return fmt.Errorf("open account appendvec %s: %w", path, openErr)
		}
		defer file.Close()

		for _, location := range chunk.locations {
			if err := ctx.Err(); err != nil {
				return err
			}
			acct, readErr := readBatchAccountAtWithBudget(file, path, location, budget)
			if readErr != nil {
				jobStats.readFailures++
				return readErr
			}
			jobStats.appendVecAccounts++
			jobStats.decodedAccountObjects++
			jobStats.decodedAccountBytes += uint64(len(acct.Data))
			decodedForCache[location.outputIdx] = acct
			if acct.Lamports == 0 {
				jobStats.placeholderObjects++
			}
			out[location.outputIdx] = batchAccountOrPlaceholder(location.pubkey, acct)
		}
		return nil
	})
	for _, chunkStat := range chunkStats {
		stats.AppendVecAccounts += chunkStat.appendVecAccounts
		stats.OpenFailures += chunkStat.openFailures
		stats.ReadFailures += chunkStat.readFailures
		stats.DecodedAccountObjects += chunkStat.decodedAccountObjects
		stats.DecodedAccountBytes += chunkStat.decodedAccountBytes
		stats.PlaceholderObjects += chunkStat.placeholderObjects
	}
	stats.AppendVecReadNanoseconds = uint64(time.Since(phaseStart).Nanoseconds())
	if err != nil {
		return nil, stats, err
	}
	// A slow durable read is logged with the fold phase it began and ended in.
	// Only the two phase words are read here; the line is formatted and written
	// after the file pin is released.
	slowRead := time.Duration(stats.IndexLookupNanoseconds+stats.AppendVecReadNanoseconds) >= slowBatchReadLog
	var foldAtEnd foldPhaseSnap
	if slowRead {
		foldAtEnd = db.foldPhase.at(time.Now())
	}

	// File paths are no longer needed. Let compaction/rewind proceed while the
	// decoded values pass through the epoch-checked selective cache policy.
	db.appendVecReadMu.RUnlock()
	appendVecPinned = false
	if slowRead {
		mlog.Log.Infof("slow account batch read: slot %d, %d keys to storage | index %s (%d found, %d absent, snapshot %s) | appendvec %s (%d accounts, %d files) | fold at start %s, at end %s",
			slot, len(cold), r(time.Duration(stats.IndexLookupNanoseconds)), stats.IndexHits, stats.IndexMisses, r(time.Duration(snapshotSetupNanoseconds)),
			r(time.Duration(stats.AppendVecReadNanoseconds)), stats.AppendVecAccounts, stats.UniqueAppendVecs, foldAtStart, foldAtEnd)
	}
	if passive {
		return out, stats, nil
	}
	phaseStart = time.Now()
	db.cacheBatchAbsences(ctx, pks, cold, found, admitCommon, cacheEpoch)
	publicationJobs := cold[:0]
	for _, idx := range cold {
		acct := decodedForCache[idx]
		if acct == nil {
			continue
		}
		isVote := solana.PublicKeyFromBytes(acct.Owner[:]) == addresses.VoteProgramAddr
		if !isVote && !admitCommon[idx] {
			stats.CommonCacheAdmissionsSkipped++
			continue
		}
		publicationJobs = append(publicationJobs, idx)
	}
	recordAdmission := func(result batchCacheAdmission) {
		switch result {
		case batchCacheVote:
			stats.VoteCacheAdmissions++
		case batchCacheCommon:
			stats.CommonCacheAdmissions++
		case batchCacheCommonSkipped:
			stats.CommonCacheAdmissionsSkipped++
		case batchCacheVoteSkipped:
			stats.VoteCacheAdmissionsSkipped++
		case batchCacheEpochRejected:
			stats.CachePublicationEpochRejects++
		}
	}
	if len(publicationJobs) > 0 && db.batchHooks.beforeCacheAdmission == nil {
		waitStart := time.Now()
		db.readCacheEpochMu.RLock()
		stats.CachePublicationWaitNanoseconds += uint64(time.Since(waitStart).Nanoseconds())
		if cacheEpoch != db.readCacheEpoch {
			stats.CachePublicationEpochRejects += uint64(len(publicationJobs))
		} else if len(publicationJobs) <= 64 {
			for _, idx := range publicationJobs {
				recordAdmission(db.cacheBatchReadAccountLocked(pks[idx], decodedForCache[idx], admitCommon[idx], cacheEpoch))
			}
		} else {
			publicationResults := make([]batchCacheAdmission, len(publicationJobs))
			err = runBatchWorkers(ctx, len(publicationJobs), func(job int) error {
				idx := publicationJobs[job]
				publicationResults[job] = db.cacheBatchReadAccountLocked(pks[idx], decodedForCache[idx], admitCommon[idx], cacheEpoch)
				return nil
			})
			for _, result := range publicationResults {
				recordAdmission(result)
			}
		}
		db.readCacheEpochMu.RUnlock()
	} else if len(publicationJobs) > 0 {
		publicationResults := make([]batchCacheAdmission, len(publicationJobs))
		publicationWaits := make([]uint64, len(publicationJobs))
		err = runBatchWorkers(ctx, len(publicationJobs), func(job int) error {
			idx := publicationJobs[job]
			acct := decodedForCache[idx]
			publicationResults[job], publicationWaits[job] = db.cacheBatchReadAccount(
				pks[idx], acct, admitCommon[idx], cacheEpoch,
			)
			return nil
		})
		for idx, result := range publicationResults {
			stats.CachePublicationWaitNanoseconds += publicationWaits[idx]
			recordAdmission(result)
		}
	}
	stats.CachePublicationNanoseconds = uint64(time.Since(phaseStart).Nanoseconds())
	if err != nil {
		return nil, stats, err
	}
	return out, stats, nil
}

// batchCacheProbeChunk is the run of keys one goroutine probes at a time, and
// the fewest keys worth a goroutine of their own: a probe costs a few hundred
// nanoseconds, so smaller batches stay on the caller.
const batchCacheProbeChunk = 64

// probeBatchCachesLocked answers every key the pending fold, the account
// caches or the negative cache can, writing those results to out, and returns
// the indexes of the remaining keys in ascending order. A whole block's keys
// are probed by several goroutines, which claim runs of keys as they free up:
// the probes only read state that is fixed while readCacheEpochMu is held,
// which the caller holds (for reading or writing) until this returns.
func (db *AccountsDb) probeBatchCachesLocked(ctx context.Context, pks []solana.PublicKey, out []*accounts.Account, stats *BatchReadStats, budget *accountDataBudget) ([]int, error) {
	cold := make([]int, 0, len(pks))
	workers := batchCacheProbeWorkers(ctx, len(pks))
	if budget != nil {
		workers = 1 // an RPC read, refused at the first value over its budget
	}
	if workers <= 1 {
		err := db.probeBatchCacheRangeLocked(pks, out, 0, len(pks), &cold, stats, budget)
		return cold, err
	}
	// Run k covers keys [k*chunk, (k+1)*chunk) and collects its cold indexes in
	// that same stretch of cold's backing array, so runs never overlap.
	runs := (len(pks) + batchCacheProbeChunk - 1) / batchCacheProbeChunk
	runCold := make([]int, runs)
	workerStats := make([]BatchReadStats, workers)
	backing := cold[:len(pks)]
	var claimed atomic.Int64
	probeRuns := func(worker int) {
		for {
			run := int(claimed.Add(1)) - 1
			if run >= runs {
				return
			}
			lo := run * batchCacheProbeChunk
			hi := min(lo+batchCacheProbeChunk, len(pks))
			part := backing[lo:lo:hi]
			_ = db.probeBatchCacheRangeLocked(pks, out, lo, hi, &part, &workerStats[worker], nil)
			runCold[run] = len(part)
		}
	}
	var wg sync.WaitGroup
	wg.Add(workers - 1)
	for worker := 1; worker < workers; worker++ {
		go func() {
			defer wg.Done()
			probeRuns(worker)
		}()
	}
	probeRuns(0)
	wg.Wait()

	// Close the gaps between the runs' cold indexes, keeping ascending order.
	for run, n := range runCold {
		lo := run * batchCacheProbeChunk
		cold = append(cold, backing[lo:lo+n]...)
	}
	for i := range workerStats {
		stats.PendingFoldHits += workerStats[i].PendingFoldHits
		stats.CacheHits += workerStats[i].CacheHits
		stats.NegativeCacheHits += workerStats[i].NegativeCacheHits
		stats.PlaceholderObjects += workerStats[i].PlaceholderObjects
	}
	return cold, nil
}

func batchCacheProbeWorkers(ctx context.Context, keyCount int) int {
	if batchCacheProbeSerial {
		return 1
	}
	return limitBatchWorkers(ctx, min(runtime.GOMAXPROCS(0), keyCount/batchCacheProbeChunk))
}

// probeBatchCacheRangeLocked probes keys [lo, hi). It writes only out[lo:hi],
// *cold and *stats, so disjoint ranges may run concurrently.
func (db *AccountsDb) probeBatchCacheRangeLocked(pks []solana.PublicKey, out []*accounts.Account, lo, hi int, cold *[]int, stats *BatchReadStats, budget *accountDataBudget) error {
	for i := lo; i < hi; i++ {
		pk := pks[i]
		if acct, ok, pending := db.getCachedAccountLocked(pk); ok {
			if acct != nil {
				if err := budget.reserve(uint64(len(acct.Data))); err != nil {
					return err
				}
			}
			if pending {
				stats.PendingFoldHits++
			} else {
				stats.CacheHits++
			}
			if acct == nil || acct.Lamports == 0 {
				stats.PlaceholderObjects++
			}
			out[i] = batchAccountOrPlaceholder(pk, acct)
			continue
		}
		if db.batchAccountAbsentLocked(pk) {
			stats.NegativeCacheHits++
			stats.PlaceholderObjects++
			out[i] = missingAccount(pk)
			continue
		}
		*cold = append(*cold, i)
	}
	return nil
}

func resolveBatchAccountLocations(
	ctx context.Context,
	snapshot *pebble.Snapshot,
	pks []solana.PublicKey,
	cold []int,
	out []*accounts.Account,
) ([]batchAccountLocation, []bool, error) {
	if !batchIndexIterators || len(cold) < batchIndexIteratorThreshold {
		return resolveBatchAccountLocationsPointGets(ctx, snapshot, pks, cold, out)
	}
	return resolveBatchAccountLocationsIterators(
		ctx,
		snapshot,
		pks,
		cold,
		out,
		limitBatchWorkers(ctx, batchIndexIteratorWorkers(len(cold))),
	)
}

// batchIndexIterators makes account batch reads of batchIndexIteratorThreshold
// or more cold keys use sorted snapshot iterators, as they did before
// (MITHRIL_INDEX_BATCH_ITERATORS=1). Point Gets are the default at every size:
// on a block's keys a merging iterator seeks every level of the index for each
// key, while a Get stops at the first level holding it, and a block's keys are
// too sparse in a billion-key index for the iterator's forward-seek state to
// pay that back.
var batchIndexIterators = os.Getenv("MITHRIL_INDEX_BATCH_ITERATORS") == "1"

func batchIndexIteratorWorkers(keyCount int) int {
	workers := (keyCount + batchIndexKeysPerIterator - 1) / batchIndexKeysPerIterator
	workers = max(workers, batchIndexMinIterators)
	workers = min(workers, batchIndexMaxIterators, runtime.GOMAXPROCS(0))
	return min(keyCount, max(1, workers))
}

// resolveBatchAccountLocationsPointGets retains Pebble's specialized point
// iterator for small batches, where sorting and a full merging iterator cost
// more than the per-key setup it would amortize.
func resolveBatchAccountLocationsPointGets(
	ctx context.Context,
	snapshot *pebble.Snapshot,
	pks []solana.PublicKey,
	cold []int,
	out []*accounts.Account,
) ([]batchAccountLocation, []bool, error) {
	locations := make([]batchAccountLocation, len(cold))
	found := make([]bool, len(cold))
	err := runBatchWorkers(ctx, len(cold), func(job int) error {
		idx := cold[job]
		entryBytes, closer, err := snapshot.Get(pks[idx][:])
		if err != nil {
			if errors.Is(err, pebble.ErrNotFound) {
				out[idx] = missingAccount(pks[idx])
				return nil
			}
			return fmt.Errorf("index get %s: %w", pks[idx], err)
		}
		entry, decodeErr := UnmarshalAcctIdxEntryValue(entryBytes)
		closeErr := closer.Close()
		if decodeErr != nil {
			return fmt.Errorf("unmarshal index entry for %s: %w", pks[idx], decodeErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close index value for %s: %w", pks[idx], closeErr)
		}
		locations[job] = batchAccountLocation{outputIdx: idx, pubkey: pks[idx], entry: entry}
		found[job] = true
		return nil
	})
	return locations, found, err
}

// resolveBatchAccountLocationsIterators sorts the local cold-index slice and
// assigns contiguous key ranges to worker-local iterators created from one
// snapshot. Repeated monotonic SeekGE calls let Pebble reuse forward seek state
// and amortize read-state/iterator setup without scanning sparse key gaps.
func resolveBatchAccountLocationsIterators(
	ctx context.Context,
	snapshot *pebble.Snapshot,
	pks []solana.PublicKey,
	cold []int,
	out []*accounts.Account,
	workerCount int,
) ([]batchAccountLocation, []bool, error) {
	sort.Slice(cold, func(i, j int) bool {
		return bytes.Compare(pks[cold[i]][:], pks[cold[j]][:]) < 0
	})
	locations := make([]batchAccountLocation, len(cold))
	found := make([]bool, len(cold))
	workerCount = min(len(cold), max(1, workerCount))

	g, workerCtx := errgroup.WithContext(ctx)
	upperBounds := make([][32]byte, workerCount)
	for worker := range workerCount {
		start := len(cold) * worker / workerCount
		end := len(cold) * (worker + 1) / workerCount
		g.Go(func() (retErr error) {
			options := pebble.IterOptions{
				KeyTypes:   pebble.IterKeyTypePointsOnly,
				LowerBound: pks[cold[start]][:],
			}
			if nextPubkey(pks[cold[end-1]], &upperBounds[worker]) {
				options.UpperBound = upperBounds[worker][:]
			}
			iter, err := snapshot.NewIterWithContext(workerCtx, &options)
			if err != nil {
				return fmt.Errorf("create account index iterator: %w", err)
			}
			defer func() {
				if closeErr := iter.Close(); retErr == nil && closeErr != nil {
					retErr = fmt.Errorf("close account index iterator: %w", closeErr)
				}
			}()

			for job := start; job < end; job++ {
				if err := workerCtx.Err(); err != nil {
					return err
				}
				idx := cold[job]
				if !iter.SeekGE(pks[idx][:]) {
					if err := iter.Error(); err != nil {
						return fmt.Errorf("index seek %s: %w", pks[idx], err)
					}
					out[idx] = missingAccount(pks[idx])
					continue
				}
				if !bytes.Equal(iter.Key(), pks[idx][:]) {
					out[idx] = missingAccount(pks[idx])
					continue
				}
				entryBytes, err := iter.ValueAndErr()
				if err != nil {
					return fmt.Errorf("read index value for %s: %w", pks[idx], err)
				}
				entry, err := UnmarshalAcctIdxEntryValue(entryBytes)
				if err != nil {
					return fmt.Errorf("unmarshal index entry for %s: %w", pks[idx], err)
				}
				locations[job] = batchAccountLocation{outputIdx: idx, pubkey: pks[idx], entry: entry}
				found[job] = true
			}
			return iter.Error()
		})
	}
	if err := g.Wait(); err != nil {
		return nil, nil, err
	}
	return locations, found, nil
}

// nextPubkey returns the smallest 32-byte key strictly greater than key. A
// false result means key is the maximal all-0xff value and needs no upper bound.
func nextPubkey(key solana.PublicKey, out *[32]byte) bool {
	*out = key
	for idx := len(out) - 1; idx >= 0; idx-- {
		out[idx]++
		if out[idx] != 0 {
			return true
		}
	}
	return false
}

func readBatchAccountAt(file *os.File, path string, location batchAccountLocation) (*accounts.Account, error) {
	return readBatchAccountAtWithBudget(file, path, location, nil)
}

func readBatchAccountAtWithBudget(file *os.File, path string, location batchAccountLocation, budget *accountDataBudget) (*accounts.Account, error) {
	if location.entry.Offset > math.MaxInt64 {
		return nil, fmt.Errorf("account offset %d overflows int64", location.entry.Offset)
	}
	offset := int64(location.entry.Offset)
	var encoded AppendVecAccount
	err := encoded.unmarshalWithBudget(io.NewSectionReader(file, offset, math.MaxInt64-offset), math.MaxUint64, budget)
	if err != nil {
		return nil, fmt.Errorf("unmarshal account at %s@%d: %w", path, location.entry.Offset, err)
	}
	acct := encoded.ToAccount()
	if acct.Key != location.pubkey {
		return nil, fmt.Errorf("record at %s@%d holds %s (stale index entry)", path, location.entry.Offset, acct.Key)
	}
	acct.Slot = location.entry.Slot
	return acct, nil
}

func batchAccountOrPlaceholder(pubkey solana.PublicKey, acct *accounts.Account) *accounts.Account {
	if acct == nil || acct.Lamports == 0 {
		return missingAccount(pubkey)
	}
	return acct
}

func missingAccount(pubkey solana.PublicKey) *accounts.Account {
	return &accounts.Account{Key: pubkey, Owner: systemProgramAddr, RentEpoch: math.MaxUint64}
}

type batchWorkerLimitKey struct{}

// WithBatchWorkerLimit caps the goroutines each batch read made with ctx may
// run at once, so a background reader (account prefetch) cannot crowd out the
// transaction loop. A limit of zero or less leaves the defaults.
func WithBatchWorkerLimit(ctx context.Context, n int) context.Context {
	return context.WithValue(ctx, batchWorkerLimitKey{}, n)
}

func limitBatchWorkers(ctx context.Context, workers int) int {
	if n, ok := ctx.Value(batchWorkerLimitKey{}).(int); ok && n > 0 {
		return min(workers, n)
	}
	return workers
}

// runBatchWorkers executes count indexed jobs using at most 2*GOMAXPROCS
// goroutines (fewer under WithBatchWorkerLimit). The first error stops new work
// and is returned after active jobs drain. This bounds both goroutine count and
// scheduler traffic independently of block size.
func runBatchWorkers(ctx context.Context, count int, work func(int) error) error {
	if count == 0 {
		return nil
	}
	workerCount := limitBatchWorkers(ctx, min(count, max(1, runtime.GOMAXPROCS(0)*2)))
	var next atomic.Uint64
	var stopped atomic.Bool
	var firstErr error
	var errOnce sync.Once
	setError := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			stopped.Store(true)
		})
	}

	var wg sync.WaitGroup
	wg.Add(workerCount)
	for range workerCount {
		go func() {
			defer wg.Done()
			for !stopped.Load() {
				if err := ctx.Err(); err != nil {
					setError(err)
					return
				}
				job := int(next.Add(1) - 1)
				if job >= count {
					return
				}
				if err := work(job); err != nil {
					setError(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}
