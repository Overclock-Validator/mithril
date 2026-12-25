package accountsdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/metrics"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	"github.com/cockroachdb/pebble/v2"
	"github.com/gagliardetto/solana-go"
)

type AccountsDb struct {
	storeLock        *accountsDbStoreLock
	shutdownOnce     sync.Once
	shutdownErr      error
	Index            *pebble.DB
	BankHashStore    *pebble.DB
	AcctsDir         string   // primary accounts directory; its parent holds the metadata
	AcctsDirs        []string // every accounts directory, primary first; see accounts_dirs.go
	LargestFileId    atomic.Uint64
	VoteAcctCache    *WeightedCache[solana.PublicKey, *accounts.Account]
	CommonAcctsCache *commonAccountCache
	ProgramCache     *WeightedCache[solana.PublicKey, *ProgramCacheEntry]

	// readCacheEpochMu protects the cache epoch and the pending fold view.
	// CommitBatch publishes its immutable newest-wins union here before the
	// Pebble index commit. Readers use that view for changed keys while the
	// index and caches catch up, so the expensive durable commit does not hold
	// this mutex and old snapshot reads still cannot publish stale cache bytes.
	readCacheEpochMu metrics.TimedRWMutex
	readCacheEpoch   uint64
	pendingFold      map[[32]byte]dedupedVersion
	commonAdmission  *commonCacheAdmission
	batchHooks       batchReadTestHooks
	// Batch-only absence cache. Both fields use readCacheEpochMu; entries are
	// valid only for the exact publication epoch in which absence was observed.
	batchAbsentEpoch uint64
	batchAbsent      map[solana.PublicKey]struct{}

	// appendVecReadMu pins appendvec paths from before an index snapshot until
	// its file reads complete. Compaction/rewind take the write side across an
	// index move plus source unlink, so a batch never falls through to a
	// different logical epoch.
	appendVecReadMu metrics.TimedRWMutex

	// MinFreeBytes leaves operational headroom before admitting a fold. Set
	// before replay starts; zero disables the admission check for offline tools.
	MinFreeBytes uint64

	// IndexWALDisabled runs the Pebble index without a WAL; the fold manifests
	// are the index redo log (recovery replays the contiguous manifest run
	// above the committed fold meta). Off by default until soaked.
	IndexWALDisabled bool

	// Batch-fold state (segment.go/fold.go/recovery.go). foldMu serializes
	// CommitBatch, recovery, rewind, and compaction publication.
	foldMu         metrics.TimedMutex
	lastBatchSeq   uint64        // guarded by foldMu; seeded by RecoverFoldState
	durableThrough atomic.Uint64 // observability: highest durably folded slot
	foldHooks      foldTestHooks // test-only crash injection
	foldPhase      foldPhase     // what CommitBatch is doing now, for slow-load attribution
	snapshotHold   snapshotHold  // account files a snapshot still needs; compaction leaves them alone

	// Keep compaction cycles serialized across unlocked scans. foldMu guards
	// the inventory generation and the active candidate's validity.
	compactMu         sync.Mutex
	compactGeneration uint64
	compactScan       *compactionView

	compactCursor    string // guarded by foldMu; scan resume point across CompactOnce cycles
	sparseCursor     string // independent cursor so bootstrap scanning cannot starve large segments
	resparseNext     bool   // alternate new and previously sparse segments, even with one-file cycles
	compactScanSeq   uint64
	compactScanned   map[uint64]struct{} // successful sparse scans at compactScanSeq; reset when the head changes
	compactScanClock uint64
	compactLastScan  map[uint64]uint64 // oldest scan first; a growing directory must not postpone cursor wrap forever
	compactCycles    uint64            // periodically serve bootstrap and mostly-empty sparse files too
	compactHooks     compactionTestHooks
	// Guarded by foldMu; report the format requirement once per opened store,
	// including stores converted by an earlier process.
	sparseCompatibilityWarned bool
	// compactInventory is the in-memory view of the accounts directory that
	// compaction scans (nil = rebuild from the directory); compactPinCache holds
	// pins computed from unchanged retained manifests. Both guarded by foldMu.
	compactInventory      *compactionInventory
	compactInventoryDrift uint64
	compactPinCache       *compactionPinCache
	compactCRCBuf         []byte // reused to stream retained manifests through their CRC
	rewindPending         bool   // guarded by foldMu until lowered state is saved
	rewindHooks           rewindTestHooks
}

// silentLogger suppresses informational messages while retaining errors and fatal failures.
// This suppresses verbose WAL recovery messages on startup.
type silentLogger struct{}

func (silentLogger) Infof(format string, args ...any)  {}
func (silentLogger) Errorf(format string, args ...any) { log.Printf(format, args...) }
func (silentLogger) Fatalf(format string, args ...any) { log.Fatalf(format, args...) }

var (
	ErrNoAccount = errors.New("ErrNoAccount")

	ProgramCacheMaxMB       = DefaultProgramCacheMaxMB
	CommonAccountCacheMaxMB = DefaultCommonAccountCacheMaxMB
)

const (
	indexPebbleMemTableSize                = 64 << 20
	indexPebbleMemTableStopWritesThreshold = 4
	DefaultCommonAccountCacheMaxMB         = 768
	DefaultProgramCacheMaxMB               = 4096
	programCacheCostUnitBytes              = 1 << 20
	commonAccountCacheEntryOverheadBytes   = 256
)

// DisableIndexWAL (storage.index_wal=false) runs the account index without a
// Pebble WAL: the fold manifests are the index redo log, and recovery replays
// the contiguous manifest run above the committed fold meta. Set before
// OpenDb. Default false (WAL on) until soaked.
var DisableIndexWAL bool

func NewAccountsIndexPebbleOptions(logger pebble.Logger) *pebble.Options {
	return &pebble.Options{
		Logger:                      logger,
		MemTableSize:                indexPebbleMemTableSize,
		MemTableStopWritesThreshold: indexPebbleMemTableStopWritesThreshold,
		DisableWAL:                  DisableIndexWAL,
	}
}

// OpenDb opens the AccountsDB store while holding the same store guard
// used by genesis initialization.
func OpenDb(accountsDbDir string) (*AccountsDb, error) {
	return OpenDbPaths([]string{accountsDbDir})
}

// OpenDbPaths opens a store whose appendvecs are spread over several
// directories. The first holds all metadata and the store lock.
func OpenDbPaths(accountsPaths []string) (_ *AccountsDb, retErr error) {
	if err := ValidateAccountsPaths(accountsPaths); err != nil {
		return nil, err
	}
	// Report a wrong directory list as such even while the store is in use.
	if err := checkStoreLayout(accountsPaths); err != nil {
		return nil, err
	}
	guard, err := AcquireExclusiveAccountsDbStore(accountsPaths[0])
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, guard.Close()) }()
	return openDbWithStoreGuard(accountsPaths, guard, false, false)
}

// OpenDbWithStoreGuard reopens an existing store, transferring guard ownership
// only after both databases have opened successfully.
func OpenDbWithStoreGuard(root string, guard *AccountsDbStoreGuard) (*AccountsDb, error) {
	return OpenDbPathsWithStoreGuard([]string{root}, guard)
}

func OpenDbPathsWithStoreGuard(accountsPaths []string, guard *AccountsDbStoreGuard) (*AccountsDb, error) {
	return openDbWithStoreGuard(accountsPaths, guard, false, true)
}

// CreateDbWithStoreGuard creates both indexes exclusively. The caller must
// prepare the appendvecs and bootstrap sidecars under this same guard first.
func CreateDbWithStoreGuard(root string, guard *AccountsDbStoreGuard) (*AccountsDb, error) {
	return openDbWithStoreGuard([]string{root}, guard, true, false)
}

func openDbWithStoreGuard(accountsPaths []string, guard *AccountsDbStoreGuard, create, existing bool) (*AccountsDb, error) {
	if err := ValidateAccountsPaths(accountsPaths); err != nil {
		return nil, err
	}
	var result *AccountsDb
	err := guard.transferAccountsDbStoreLockOnSuccess(accountsPaths[0], func(lock *accountsDbStoreLock) error {
		db, err := openDbLocked(accountsPaths, create, existing)
		if err != nil {
			return err
		}
		db.storeLock = lock
		result = db
		return nil
	})
	return result, err
}

func checkStoreLayout(accountsPaths []string) error {
	accountsDbDir := accountsPaths[0]
	if err := RejectUnsupportedIndexArtifacts(accountsDbDir); err != nil {
		return err
	}
	// The per-disk big-file layout (num_shards, accounts/data) was replaced
	// before release; such a store must be rebuilt from a snapshot.
	if _, err := os.Stat(filepath.Join(accountsDbDir, "num_shards")); err == nil {
		return fmt.Errorf("AccountsDB at %s uses the retired per-disk big-file layout; rebuild it from a snapshot", accountsDbDir)
	}
	built, err := readAccountsDirCount(accountsDbDir)
	if err != nil {
		return err
	}
	if built != len(accountsPaths) {
		return fmt.Errorf("configured %d accounts directories but the AccountsDB was built with %d; rebuild required", len(accountsPaths), built)
	}
	return nil
}

func openDbLocked(accountsPaths []string, create, existing bool) (*AccountsDb, error) {
	// The first path holds all metadata (index, manifest, state); every path
	// holds an "accounts" dir with that disk's share of the appendvecs.
	accountsDbDir := accountsPaths[0]
	if err := checkStoreLayout(accountsPaths); err != nil {
		return nil, err
	}
	// check for existence of the 'accounts' directories, which hold the appendvecs
	appendVecsDirs := make([]string, len(accountsPaths))
	for i, p := range accountsPaths {
		appendVecsDirs[i] = filepath.Join(p, "accounts")
		if _, err := os.Stat(appendVecsDirs[i]); err != nil {
			return nil, err
		}
	}
	appendVecsDir := appendVecsDirs[0]
	if err := ValidateCacheSettings(); err != nil {
		return nil, err
	}
	largestFileId, err := ValidateLargestFileID(accountsDbDir)
	if err != nil {
		return nil, fmt.Errorf("reading largest_file_id: %w", err)
	}

	indexDir := filepath.Join(accountsDbDir, "mithril_db")
	opts := NewAccountsIndexPebbleOptions(silentLogger{})
	opts.ErrorIfExists, opts.ErrorIfNotExists = create, existing
	// Creation must durably publish the genesis index even if the caller
	// configured WAL-less replay (which relies on subsequent fold manifests).
	if create {
		opts.DisableWAL = false
	}
	opts.Cache = pebble.NewCache(int64(IndexCacheMaxMB) << 20)
	opts.EventListener = pebbleEventListener("index")
	db, err := openUpgradingPebble(indexDir, opts)
	if opts.Cache != nil {
		opts.Cache.Unref()
	}
	if err != nil {
		return nil, fmt.Errorf("opening indexDir=%s: %w", indexDir, err)
	}

	bankhashDir := filepath.Join(accountsDbDir, "bankhash_db")
	bankhashDb, err := openUpgradingPebble(bankhashDir, &pebble.Options{Logger: silentLogger{}, EventListener: pebbleEventListener("bankhash"), ErrorIfExists: create, ErrorIfNotExists: existing})
	if err != nil {
		return nil, errors.Join(fmt.Errorf("opening bankhashDir=%s: %w", bankhashDir, err), db.Close())
	}

	accountsDb := &AccountsDb{
		IndexWALDisabled: opts.DisableWAL, Index: db, BankHashStore: bankhashDb, AcctsDir: appendVecsDir, AcctsDirs: appendVecsDirs}
	accountsDb.LargestFileId.Store(largestFileId)
	accountsDb.bindLockDiagnostics()
	return accountsDb, nil
}

// Shutdown closes both databases and then releases the store lock.
// Once started it finishes closing even if ctx is cancelled during shutdown.
func (accountsDb *AccountsDb) Shutdown(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	accountsDb.shutdownOnce.Do(func() {
		mlog.Log.Infof("CloseDb: syncing and closing Index...")
		if accountsDb.Index != nil {
			accountsDb.shutdownErr = errors.Join(accountsDb.shutdownErr, accountsDb.Index.Close())
		}
		mlog.Log.Infof("CloseDb: syncing and closing BankHashStore...")
		if accountsDb.BankHashStore != nil {
			accountsDb.shutdownErr = errors.Join(accountsDb.shutdownErr, accountsDb.BankHashStore.Close())
		}
		accountsDb.shutdownErr = errors.Join(accountsDb.shutdownErr, accountsDb.storeLock.Close())
		mlog.Log.Infof("CloseDb: done\n") // extra newline for spacing after close
	})
	return accountsDb.shutdownErr
}

func (accountsDb *AccountsDb) CloseDb() {
	if err := accountsDb.Shutdown(context.Background()); err != nil {
		mlog.Log.Errorf("CloseDb: %v", err)
	}
}

func (accountsDb *AccountsDb) InitCaches() {
	accountsDb.commonAdmission = newCommonCacheAdmission()
	accountsDb.VoteAcctCache = NewWeightedCache(2500, func(key solana.PublicKey, acct *accounts.Account) uint32 {
		return 1
	})
	accountsDb.ProgramCache = NewWeightedCache(uint64(programCacheCapacityUnits()), func(key solana.PublicKey, progEntry *ProgramCacheEntry) uint32 {
		return progEntry.CostUnits()
	})
	accountsDb.CommonAcctsCache = newCommonAccountCache(uint64(commonAccountCacheCapacityBytes()), CommonAccountCacheLayout != "flat")
}

type ProgramCacheEntry struct {
	Program        *sbpf.Program
	DeploymentSlot uint64
	// Executables are reusable across banks only for identical source and loader
	// features. Slot alone is not a version: competing forks can deploy at the
	// same slot. Fields are immutable after cache publication.
	sourceBytes     []byte
	sourceBound     bool
	sourceFeatures  features.Features
	matchedFeatures atomic.Pointer[matchedFeatureSet]
	validatedSource atomic.Pointer[immutableProgramSource]
}

// BindSource must be called before publishing the entry; published bindings
// must never be mutated, including when another bank replaces the cache key.
func (entry *ProgramCacheEntry) BindSource(source []byte, f *features.Features) {
	entry.matchedFeatures.Store(nil)
	entry.validatedSource.Store(nil)
	entry.sourceBytes = bytes.Clone(source)
	entry.sourceBound = true
	entry.sourceFeatures = *f.Clone()
}

func (entry *ProgramCacheEntry) MatchesSource(source []byte, f *features.Features) bool {
	return entry != nil && entry.sourceBound && bytes.Equal(entry.sourceBytes, source) && entry.sourceFeaturesMatch(f)
}

func programCacheCapacityUnits() int {
	mb := ProgramCacheMaxMB
	if mb <= 0 {
		mb = DefaultProgramCacheMaxMB
	}
	scale := (1 << 20) / programCacheCostUnitBytes
	maxInt := int(^uint(0) >> 1)
	if mb > maxInt/scale {
		return maxInt
	}
	return mb * scale
}

func commonAccountCacheCapacityBytes() int {
	maxMB := CommonAccountCacheMaxMB
	if maxMB <= 0 {
		maxMB = DefaultCommonAccountCacheMaxMB
	}
	maxInt := int(^uint(0) >> 1)
	if maxMB > maxInt/(1<<20) {
		return maxInt
	}
	return maxMB << 20
}

func commonAccountCacheCost(acct *accounts.Account) uint32 {
	bytes := uint64(commonAccountCacheEntryOverheadBytes)
	if acct != nil {
		bytes += uint64(len(acct.Data))
	}
	if bytes > uint64(^uint32(0)) {
		return ^uint32(0)
	}
	return uint32(bytes)
}

func (entry *ProgramCacheEntry) CostUnits() uint32 {
	if entry == nil || entry.Program == nil {
		return 1
	}
	bytes := entry.Program.MemoryBytes() + uint64(len(entry.sourceBytes))
	unit := uint64(programCacheCostUnitBytes)
	units := bytes / unit
	if bytes%unit != 0 {
		units++
	}
	if units == 0 {
		return 1
	}
	max := uint64(^uint32(0))
	if units > max {
		return ^uint32(0)
	}
	return uint32(units)
}

func (accountsDb *AccountsDb) MaybeGetProgramFromCache(pubkey solana.PublicKey) (*ProgramCacheEntry, bool) {
	if accountsDb == nil {
		return nil, false
	}
	return accountsDb.ProgramCache.Get(pubkey)
}

// ProgramCached reports whether the program cache holds an entry for pubkey
// without counting the lookup as an access for its eviction policy.
func (accountsDb *AccountsDb) ProgramCached(pubkey solana.PublicKey) bool {
	if accountsDb == nil {
		return false
	}
	return accountsDb.ProgramCache.Has(pubkey)
}

func (accountsDb *AccountsDb) AddProgramToCache(pubkey solana.PublicKey, programEntry *ProgramCacheEntry) {
	accountsDb.ProgramCache.Set(pubkey, programEntry)
}

func (accountsDb *AccountsDb) RemoveProgramFromCache(pubkey solana.PublicKey) {
	accountsDb.ProgramCache.Delete(pubkey)
}

// AccountReadStats is one single-key read's exact wall-time decomposition.
// The sysvar loader records these separately from its decode/update work so a
// fold publication wait cannot hide inside the broad SysvarUpdates timer.
type AccountReadStats struct {
	WorkingSetLookupNanoseconds      uint64
	CloneNanoseconds                 uint64
	AppendVecPinWaitNanoseconds      uint64
	ReadCacheEpochWaitNanoseconds    uint64
	CacheLookupNanoseconds           uint64
	IndexAndAppendVecReadNanoseconds uint64
	CachePublicationWaitNanoseconds  uint64
	CachePublicationNanoseconds      uint64
	WorkingSetHit                    bool
	PendingFoldHit                   bool
	CacheHit                         bool
	DurableRead                      bool
	CachePublicationEpochRejected    bool
}

func (accountsDb *AccountsDb) GetAccount(slot uint64, pubkey solana.PublicKey) (*accounts.Account, error) {
	if accountsDb == nil {
		return nil, ErrNoAccount
	}
	accountsDb.appendVecReadMu.RLock()
	defer accountsDb.appendVecReadMu.RUnlock()
	return accountsDb.getStoredAccountPinned(slot, pubkey)
}

func (accountsDb *AccountsDb) GetAccountWithStats(slot uint64, pubkey solana.PublicKey) (*accounts.Account, AccountReadStats, error) {
	var stats AccountReadStats
	if accountsDb == nil {
		return nil, stats, ErrNoAccount
	}
	start := time.Now()
	accountsDb.appendVecReadMu.RLock()
	stats.AppendVecPinWaitNanoseconds = uint64(time.Since(start).Nanoseconds())
	defer accountsDb.appendVecReadMu.RUnlock()
	acct, err := accountsDb.getStoredAccountPinnedWithStats(slot, pubkey, &stats)
	return acct, stats, err
}

func (accountsDb *AccountsDb) getStoredAccount(slot uint64, pubkey solana.PublicKey) (*accounts.Account, error) {
	accountsDb.appendVecReadMu.RLock()
	defer accountsDb.appendVecReadMu.RUnlock()
	return accountsDb.getStoredAccountPinned(slot, pubkey)
}

// getStoredAccountPinned requires appendVecReadMu to be held for reading.
func (accountsDb *AccountsDb) getStoredAccountPinned(slot uint64, pubkey solana.PublicKey) (*accounts.Account, error) {
	if accountsDb.Index == nil {
		return nil, ErrNoAccount
	}
	r := trace.StartRegion(context.Background(), "GetStoredAccountCache")
	cachedAcct, hasAcct, cacheEpoch := accountsDb.getCachedAccountAndEpoch(pubkey)
	if hasAcct {
		r.End()
		return cachedAcct, nil
	}
	r.End()

	defer trace.StartRegion(context.Background(), "GetStoredAccountDisk").End()
	acct, err := accountsDb.readIndexedAccount(pubkey)
	if err == ErrNoAccount {
		return nil, ErrNoAccount
	}
	if err != nil {
		if acct, err = accountsDb.readIndexedAccount(pubkey); err != nil {
			if err == ErrNoAccount {
				return nil, ErrNoAccount
			}
			return nil, fmt.Errorf("accountsdb: read %s failed after retry: %w", pubkey, err)
		}
	}
	accountsDb.cacheReadAccount(pubkey, acct, cacheEpoch)
	return acct, nil
}

func (accountsDb *AccountsDb) getStoredAccountPinnedWithStats(slot uint64, pubkey solana.PublicKey, stats *AccountReadStats) (*accounts.Account, error) {
	if accountsDb.Index == nil {
		return nil, ErrNoAccount
	}
	r := trace.StartRegion(context.Background(), "GetStoredAccountCache")
	waitStart := time.Now()
	accountsDb.readCacheEpochMu.RLock()
	stats.ReadCacheEpochWaitNanoseconds += uint64(time.Since(waitStart).Nanoseconds())
	cacheStart := time.Now()
	cachedAcct, hasAcct, pending := accountsDb.getCachedAccountLocked(pubkey)
	cacheEpoch := accountsDb.readCacheEpoch
	accountsDb.readCacheEpochMu.RUnlock()
	stats.CacheLookupNanoseconds += uint64(time.Since(cacheStart).Nanoseconds())
	if hasAcct {
		stats.PendingFoldHit = pending
		stats.CacheHit = !pending
		r.End()
		return cachedAcct, nil
	}
	r.End()

	defer trace.StartRegion(context.Background(), "GetStoredAccountDisk").End()
	stats.DurableRead = true
	readStart := time.Now()

	// One-shot retry preserves the single-account path's existing tolerance for
	// an externally removed or stale index location. The appendvec reader pin
	// prevents in-process compaction and legacy stores from racing this read.
	acct, err := accountsDb.readIndexedAccount(pubkey)
	if err == ErrNoAccount {
		return nil, ErrNoAccount
	}
	if err != nil {
		if acct, err = accountsDb.readIndexedAccount(pubkey); err != nil {
			if err == ErrNoAccount {
				return nil, ErrNoAccount
			}
			return nil, fmt.Errorf("accountsdb: read %s failed after retry: %w", pubkey, err)
		}
	}
	stats.IndexAndAppendVecReadNanoseconds += uint64(time.Since(readStart).Nanoseconds())

	publicationStart := time.Now()
	waitNanoseconds, rejected := accountsDb.cacheReadAccountWithStats(pubkey, acct, cacheEpoch)
	stats.CachePublicationNanoseconds += uint64(time.Since(publicationStart).Nanoseconds())
	stats.CachePublicationWaitNanoseconds += waitNanoseconds
	stats.CachePublicationEpochRejected = rejected

	return acct, nil
}

func (accountsDb *AccountsDb) getCachedAccount(pubkey solana.PublicKey) (*accounts.Account, bool) {
	accountsDb.readCacheEpochMu.RLock()
	defer accountsDb.readCacheEpochMu.RUnlock()
	acct, ok, _ := accountsDb.getCachedAccountLocked(pubkey)
	return acct, ok
}

func (accountsDb *AccountsDb) getCachedAccountAndEpoch(pubkey solana.PublicKey) (*accounts.Account, bool, uint64) {
	accountsDb.readCacheEpochMu.RLock()
	defer accountsDb.readCacheEpochMu.RUnlock()
	acct, ok, _ := accountsDb.getCachedAccountLocked(pubkey)
	return acct, ok, accountsDb.readCacheEpoch
}

// getCachedAccountLocked requires readCacheEpochMu to be held for reading or
// writing. Keeping a whole batch's cache probes under one epoch makes its
// cache results coherent with the Pebble snapshot created at that boundary.
func (accountsDb *AccountsDb) getCachedAccountLocked(pubkey solana.PublicKey) (*accounts.Account, bool, bool) {
	if version, ok := accountsDb.pendingFold[[32]byte(pubkey)]; ok {
		return version.acct, true, true
	}
	voteAcct, voteHit := accountsDb.VoteAcctCache.Get(pubkey)
	if voteHit {
		return voteAcct, true, false
	}
	acct, ok := accountsDb.CommonAcctsCache.Get(pubkey)
	return acct, ok, false
}

func (accountsDb *AccountsDb) cacheReadAccount(pubkey solana.PublicKey, acct *accounts.Account, expectedEpoch uint64) {
	accountsDb.readCacheEpochMu.RLock()
	defer accountsDb.readCacheEpochMu.RUnlock()
	accountsDb.cacheReadAccountLocked(pubkey, acct, expectedEpoch)
}

func (accountsDb *AccountsDb) cacheReadAccountWithStats(pubkey solana.PublicKey, acct *accounts.Account, expectedEpoch uint64) (uint64, bool) {
	waitStart := time.Now()
	accountsDb.readCacheEpochMu.RLock()
	waitNanoseconds := uint64(time.Since(waitStart).Nanoseconds())
	defer accountsDb.readCacheEpochMu.RUnlock()
	return waitNanoseconds, !accountsDb.cacheReadAccountLocked(pubkey, acct, expectedEpoch)
}

func (accountsDb *AccountsDb) cacheReadAccountLocked(pubkey solana.PublicKey, acct *accounts.Account, expectedEpoch uint64) bool {
	if expectedEpoch != accountsDb.readCacheEpoch || accountsDb.pendingFoldContainsLocked(pubkey) {
		return false
	}
	if solana.PublicKeyFromBytes(acct.Owner[:]) == addresses.VoteProgramAddr {
		accountsDb.VoteAcctCache.Set(pubkey, acct)
	} else {
		accountsDb.CommonAcctsCache.Set(pubkey, acct)
	}
	return true
}

type batchCacheAdmission uint8

const (
	batchCacheNone batchCacheAdmission = iota
	batchCacheCommonSkipped
	batchCacheVoteSkipped
	batchCacheEpochRejected
	batchCacheCommon
	batchCacheVote
)

// cacheBatchReadAccount publishes a decoded value only if the authoritative
// index/cache epoch captured with its batch snapshot is still current. Large
// common-account scans are filtered by commonCacheAdmission before this call;
// vote accounts retain their dedicated unconditional policy.
func (accountsDb *AccountsDb) cacheBatchReadAccount(
	pubkey solana.PublicKey,
	acct *accounts.Account,
	admitCommon bool,
	expectedEpoch uint64,
) (batchCacheAdmission, uint64) {
	if hook := accountsDb.batchHooks.beforeCacheAdmission; hook != nil {
		hook(pubkey)
	}
	waitStart := time.Now()
	accountsDb.readCacheEpochMu.RLock()
	waitNanoseconds := uint64(time.Since(waitStart).Nanoseconds())
	defer accountsDb.readCacheEpochMu.RUnlock()
	if expectedEpoch != accountsDb.readCacheEpoch || accountsDb.pendingFoldContainsLocked(pubkey) {
		return batchCacheEpochRejected, waitNanoseconds
	}
	return accountsDb.cacheBatchReadAccountLocked(pubkey, acct, admitCommon, expectedEpoch), waitNanoseconds
}

func (accountsDb *AccountsDb) cacheBatchReadAccountLocked(
	pubkey solana.PublicKey,
	acct *accounts.Account,
	admitCommon bool,
	expectedEpoch uint64,
) batchCacheAdmission {
	if expectedEpoch != accountsDb.readCacheEpoch || accountsDb.pendingFoldContainsLocked(pubkey) {
		return batchCacheEpochRejected
	}
	if acct.Owner == [32]byte(addresses.VoteProgramAddr) {
		if accountsDb.VoteAcctCache.Set(pubkey, acct) {
			return batchCacheVote
		}
		return batchCacheVoteSkipped
	}
	if admitCommon && accountsDb.CommonAcctsCache.Set(pubkey, acct) {
		return batchCacheCommon
	}
	return batchCacheCommonSkipped
}

func (accountsDb *AccountsDb) pendingFoldContainsLocked(pubkey solana.PublicKey) bool {
	_, ok := accountsDb.pendingFold[[32]byte(pubkey)]
	return ok
}

// readIndexedAccount performs one index-fetch + file-read attempt.
func (accountsDb *AccountsDb) readIndexedAccount(pubkey solana.PublicKey) (*accounts.Account, error) {
	acctIdxEntryBytes, c, err := accountsDb.Index.Get(pubkey[:])
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, ErrNoAccount
		}
		return nil, fmt.Errorf("index get: %w", err)
	}

	acctIdxEntry, err := UnmarshalAcctIdxEntry(acctIdxEntryBytes)
	c.Close()
	if err != nil {
		return nil, fmt.Errorf("unmarshal index entry: %w", err)
	}

	appendVecFileName := accountsDb.appendVecPath(acctIdxEntry.Slot, acctIdxEntry.FileId)

	appendVecFile, err := os.Open(appendVecFileName)
	if err != nil {
		return nil, err
	}
	defer appendVecFile.Close()

	if _, err := appendVecFile.Seek(int64(acctIdxEntry.Offset), 0); err != nil {
		return nil, fmt.Errorf("seek %s@%d: %w", appendVecFileName, acctIdxEntry.Offset, err)
	}

	acct, err := unmarshalAcctFromAppendVecAcctHeader(appendVecFile)
	if err != nil {
		return nil, fmt.Errorf("unmarshal account at %s@%d: %w", appendVecFileName, acctIdxEntry.Offset, err)
	}
	if acct.Key != pubkey {
		return nil, fmt.Errorf("record at %s@%d holds %s (stale index entry)", appendVecFileName, acctIdxEntry.Offset, acct.Key)
	}

	acct.Slot = acctIdxEntry.Slot
	return acct, nil
}

// refreshReadCacheEntries keeps already-hot common entries coherent after a
// fold, but does not admit every account in a large fold: doing so turns the
// retained byte budget into an expensive write-only churn loop. Vote accounts
// retain their dedicated cache. Deleted and owner-transitioned entries are
// evicted from the cache that can no longer serve them.
//
// It uses only concurrent-safe ordinary Otter operations.
// CommitBatch may call it without readCacheEpochMu while pendingFold masks every
// changed key; Clear remains confined to resetReadCachesLocked.
func (accountsDb *AccountsDb) refreshReadCacheEntries(accts []*accounts.Account) {
	for _, acct := range accts {
		if acct == nil {
			continue
		}
		if acct.Lamports == 0 {
			accountsDb.CommonAcctsCache.Delete(acct.Key)
			accountsDb.VoteAcctCache.Delete(acct.Key)
		} else if solana.PublicKeyFromBytes(acct.Owner[:]) == addresses.VoteProgramAddr {
			accountsDb.CommonAcctsCache.Delete(acct.Key)
			accountsDb.VoteAcctCache.Set(acct.Key, acct)
		} else {
			accountsDb.VoteAcctCache.Delete(acct.Key)
			if accountsDb.CommonAcctsCache.Has(acct.Key) {
				if !accountsDb.CommonAcctsCache.Set(acct.Key, acct) {
					// A weighted entry may outgrow Otter's per-item ceiling.
					// Never retain the prior value when replacement is rejected.
					accountsDb.CommonAcctsCache.Delete(acct.Key)
				}
			}
		}
	}
}

// resetReadCachesLocked requires readCacheEpochMu for writing.
func (accountsDb *AccountsDb) resetReadCachesLocked() {
	clear(accountsDb.batchAbsent)
	accountsDb.CommonAcctsCache.Clear()
	accountsDb.VoteAcctCache.Clear()
	accountsDb.ProgramCache.Clear()
	accountsDb.commonAdmission = newCommonCacheAdmission()
}

func (accountsDb *AccountsDb) GetBankHashForSlot(slot uint64) ([]byte, error) {
	var slotBytes [8]byte
	binary.LittleEndian.PutUint64(slotBytes[:], slot)
	bh, c, err := accountsDb.BankHashStore.Get(slotBytes[:])
	if err != nil {
		return nil, fmt.Errorf("GetBankHashForSlot slot=%d: %w", slot, err)
	}
	out := make([]byte, len(bh))
	copy(out, bh)
	c.Close()
	return out, nil
}

func (accountsDb *AccountsDb) KeysBetweenPrefixes(startPrefix uint64, endPrefix uint64) []solana.PublicKey {
	return nil
	/*keys := accountsDb.IndexDb.KeysBetweenPrefixes(startPrefix, endPrefix)

	keyObjs := make([]solana.PublicKey, 0)
	for _, key := range keys {
		keyObject := solana.PublicKeyFromBytes(key)
		keyObjs = append(keyObjs, keyObject)
	}

	return keyObjs*/
}

func (accountsDb *AccountsDb) AllKeys() [][]byte {
	return nil
}
