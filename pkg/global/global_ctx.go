// This package acts as a singleton for storage and retrieval of data shared between replay and RPC

package global

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/leaderschedule"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

// StakePubkeyIndexFileName is the name of the stake pubkey index file
const StakePubkeyIndexFileName = "stake_pubkeys.idx"

type GlobalCtx struct {
	latestBlockhash            [32]byte
	blockHeight                uint64
	slot                       uint64
	epoch                      uint64
	transactionCount           uint64
	pendingStakeBySlot         map[uint64][]accountsdb.StakeIndexEntry // New stake entries keyed by the slot that created them; flushed to the index file only when that slot FOLDS (branch-safe: unwound slots drop their entries), merged into stake scans from RAM meanwhile
	cachedStakeEntries         []accountsdb.StakeIndexEntry            // Parsed+sorted index, populated on first load
	entriesFlushedSinceCompact int                                     // Appended entries since last compaction
	voteCache                  map[solana.PublicKey]*sealevel.VoteStateVersions
	voteCacheUndo              map[uint64]map[solana.PublicKey]voteCacheBefore
	voteCacheJournalSlot       *uint64
	epochStakes                *epochstakes.EpochStakesCache
	slotsConfirmed             map[uint64]struct{}
	leaderSchedule             *leaderschedule.LeaderSchedule // compatibility schedule installed by SetLeaderSchedule
	leaderSchedules            map[uint64]*leaderschedule.LeaderSchedule
	calcUnixTimeForClockSysvar bool
	manageLeaderSchedule       bool
	// Serialize file reads, appends, and atomic replacement. Acquire this
	// lock before pendingStakeMutex. Enqueuing a hint only needs the latter.
	stakeIndexFileMutex  sync.Mutex
	stakeIndexGeneration uint64 // guarded by stakeIndexFileMutex
	pendingStakeMutex    sync.Mutex
	voteCacheMutex       sync.RWMutex
	slotsConfirmedMutex  sync.Mutex
	leaderScheduleMutex  sync.RWMutex
	mu                   sync.Mutex
}

var instance = GlobalCtx{epochStakes: epochstakes.NewEpochStakesCache()}

func SetLatestBlockHash(blockHash [32]byte) {
	instance.SetLatestBlockhash(blockHash)
}

func SetBlockHeight(blockHeight uint64) {
	instance.SetBlockHeight(blockHeight)
}

func SetSlot(slot uint64) {
	instance.SetSlot(slot)
	notifyWallClockSlot(slot)
}

func SetEpoch(epoch uint64) {
	instance.SetEpoch(epoch)
}

func IncrTransactionCount(num uint64) {
	instance.IncrTransactionCount(num)
}

func SetTransactionCount(num uint64) {
	instance.SetTransactionCount(num)
}

// EnqueuePendingStakePubkey records a stake pubkey created/modified while
// executing `slot`, for later append to the index file. Entries stay in RAM,
// keyed by slot, until that slot FOLDS to durable storage — so a wrong-fork
// block's entries are dropped by the unwind instead of leaking into the file
// — and are merged into stake scans from RAM in the meantime. Deduplication
// happens at scan/load time (last occurrence wins).
func EnqueuePendingStakePubkey(slot uint64, pubkey solana.PublicKey) {
	instance.pendingStakeMutex.Lock()
	defer instance.pendingStakeMutex.Unlock()
	if instance.pendingStakeBySlot == nil {
		instance.pendingStakeBySlot = make(map[uint64][]accountsdb.StakeIndexEntry)
	}
	instance.pendingStakeBySlot[slot] = append(instance.pendingStakeBySlot[slot], accountsdb.StakeIndexEntry{Pubkey: pubkey})
}

// PendingStakeEntriesSnapshot returns a copy of all not-yet-flushed stake
// entries (any slot). Stake scans merge these with the file-backed index so
// the index file itself only ever needs entries for FOLDED slots.
func PendingStakeEntriesSnapshot() []accountsdb.StakeIndexEntry {
	instance.pendingStakeMutex.Lock()
	defer instance.pendingStakeMutex.Unlock()
	var out []accountsdb.StakeIndexEntry
	for _, entries := range instance.pendingStakeBySlot {
		out = append(out, entries...)
	}
	return out
}

// PendingStakePubkeysForSlot returns the stake pubkeys enqueued while
// executing slot (copies; duplicates possible).
func PendingStakePubkeysForSlot(slot uint64) []solana.PublicKey {
	instance.pendingStakeMutex.Lock()
	defer instance.pendingStakeMutex.Unlock()
	entries := instance.pendingStakeBySlot[slot]
	out := make([]solana.PublicKey, len(entries))
	for i, entry := range entries {
		out[i] = entry.Pubkey
	}
	return out
}

// DropPendingStakePubkeys drops only the discarded bank's slot. A local leader
// can have pending entries at later slots even while replay is behind it.
func DropPendingStakePubkeys(slot uint64) int {
	instance.pendingStakeMutex.Lock()
	defer instance.pendingStakeMutex.Unlock()
	dropped := len(instance.pendingStakeBySlot[slot])
	delete(instance.pendingStakeBySlot, slot)
	return dropped
}

// DropPendingStakePubkeysFrom discards pending entries for slots >= fromSlot.
// This is a global reset operation. Per-bank discard and replay unwind must
// use DropPendingStakePubkeys so they preserve independent leader banks.
func DropPendingStakePubkeysFrom(fromSlot uint64) int {
	instance.pendingStakeMutex.Lock()
	defer instance.pendingStakeMutex.Unlock()
	dropped := 0
	for slot, entries := range instance.pendingStakeBySlot {
		if slot >= fromSlot {
			dropped += len(entries)
			delete(instance.pendingStakeBySlot, slot)
		}
	}
	return dropped
}

func PutSlotConfirmed(slot uint64) {
	if instance.slotsConfirmed == nil {
		instance.slotsConfirmed = make(map[uint64]struct{})
	}
	instance.slotsConfirmedMutex.Lock()
	defer instance.slotsConfirmedMutex.Unlock()
	instance.slotsConfirmed[slot] = struct{}{}
}

func SlotConfirmed(slot uint64) bool {
	instance.slotsConfirmedMutex.Lock()
	defer instance.slotsConfirmedMutex.Unlock()
	_, exists := instance.slotsConfirmed[slot]
	return exists
}

func PutVoteCacheItem(pubkey solana.PublicKey, voteState *sealevel.VoteStateVersions) {
	instance.voteCacheMutex.Lock()
	defer instance.voteCacheMutex.Unlock()
	if instance.voteCacheJournalSlot != nil {
		recordVoteCacheBeforeLocked(*instance.voteCacheJournalSlot, pubkey)
	}
	putVoteCacheLocked(pubkey, voteState)
}

func VoteCacheItem(pubkey solana.PublicKey) *sealevel.VoteStateVersions {
	instance.voteCacheMutex.RLock()
	defer instance.voteCacheMutex.RUnlock()
	return instance.voteCache[pubkey]
}

func DeleteVoteCacheItem(pubkey solana.PublicKey) {
	instance.voteCacheMutex.Lock()
	defer instance.voteCacheMutex.Unlock()
	if instance.voteCacheJournalSlot != nil {
		recordVoteCacheBeforeLocked(*instance.voteCacheJournalSlot, pubkey)
	}
	delete(instance.voteCache, pubkey)
}

func VoteCache() map[solana.PublicKey]*sealevel.VoteStateVersions {
	return instance.voteCache
}

func VoteCacheSnapshot() map[solana.PublicKey]*sealevel.VoteStateVersions {
	instance.voteCacheMutex.RLock()
	defer instance.voteCacheMutex.RUnlock()

	if instance.voteCache == nil {
		return nil
	}

	snapshot := make(map[solana.PublicKey]*sealevel.VoteStateVersions, len(instance.voteCache))
	for pk, voteState := range instance.voteCache {
		snapshot[pk] = voteState
	}
	return snapshot
}

func PutEpochStakesEntry(epoch uint64, pubkey solana.PublicKey, stake uint64, voteAcct *epochstakes.VoteAccount) {
	instance.epochStakes.PutEntry(epoch, pubkey, stake, voteAcct)
}

// PutEpochStakes atomically replaces all stake material for epoch.
func PutEpochStakes(epoch uint64, stakes map[solana.PublicKey]uint64, voteAccts map[solana.PublicKey]*epochstakes.VoteAccount, totalStake uint64) uint64 {
	return instance.epochStakes.PutEpoch(epoch, stakes, voteAccts, totalStake)
}

// EpochStakesSnapshot returns one coherent, immutable view of epoch.
func EpochStakesSnapshot(epoch uint64) (epochstakes.Snapshot, bool) {
	return instance.epochStakes.Snapshot(epoch)
}

// EpochStakes returns the immutable, cache-owned epoch view. Callers must not
// mutate it. Epoch publication is copy-on-write, so the view remains valid
// across later updates without copying hundreds of thousands of entries on
// per-slot read paths.
func EpochStakes(epoch uint64) map[solana.PublicKey]uint64 {
	snapshot, ok := instance.epochStakes.Snapshot(epoch)
	if !ok {
		return nil
	}
	return snapshot.Stakes
}

func HasEpochStakes(epoch uint64) bool {
	return instance.epochStakes.HasEpochStakes(epoch)
}

func PutEpochTotalStake(epoch uint64, totalStake uint64) {
	instance.epochStakes.PutTotalEpochStake(epoch, totalStake)
}

func EpochTotalStake(epoch uint64) uint64 {
	return instance.epochStakes.TotalStake(epoch)
}

func EpochStakesGeneration(epoch uint64) uint64 {
	return instance.epochStakes.Generation(epoch)
}

func StakeForVoteAcct(epoch uint64, voteAcct solana.PublicKey) uint64 {
	snapshot, ok := instance.epochStakes.Snapshot(epoch)
	if !ok {
		return 0
	}
	return snapshot.Stakes[voteAcct]
}

// EpochStakesVoteAccts follows the same immutable-view contract as
// EpochStakes.
func EpochStakesVoteAccts(epoch uint64) map[solana.PublicKey]*epochstakes.VoteAccount {
	snapshot, ok := instance.epochStakes.Snapshot(epoch)
	if !ok {
		return nil
	}
	return snapshot.VoteAccounts
}

// ClearEpochStakes removes all stakes for a specific epoch.
// Used on resume to force rebuild from AccountsDB.
func ClearEpochStakes(epoch uint64) {
	instance.epochStakes.ClearEpochStakes(epoch)
}

// SerializeEpochStakes serializes the stakes for a single epoch to JSON.
func SerializeEpochStakes(epoch uint64) ([]byte, error) {
	return instance.epochStakes.SerializeEpoch(epoch)
}

// DeserializeAndLoadEpochStakes deserializes and loads epoch stakes from JSON.
// Returns the epoch number that was loaded.
func DeserializeAndLoadEpochStakes(data []byte) (uint64, error) {
	return instance.epochStakes.DeserializeAndLoadEpoch(data)
}

// GetAllCachedEpochs returns all epochs currently in the epoch stakes cache.
func GetAllCachedEpochs() []uint64 {
	return instance.epochStakes.GetAllEpochs()
}

func LatestBlockHash() [32]byte {
	return instance.LatestBlockhash()
}

func BlockHeight() uint64 {
	return instance.BlockHeight()
}

func Slot() uint64 {
	return instance.Slot()
}

func Epoch() uint64 {
	return instance.Epoch()
}

func TransactionCount() uint64 {
	return instance.TransactionCount()
}

func SetCalcUnixTimeForClockSysvar(calcUnixTime bool) {
	instance.calcUnixTimeForClockSysvar = calcUnixTime
}

func CalcUnixTimeForClockSysvar() bool {
	return instance.calcUnixTimeForClockSysvar
}

func SetManageLeaderSchedule(manageLeaderSchedule bool) {
	instance.manageLeaderSchedule = manageLeaderSchedule
}

func ManageLeaderSchedule() bool {
	return instance.manageLeaderSchedule
}

func SetLeaderSchedule(ls *leaderschedule.LeaderSchedule) {
	instance.leaderScheduleMutex.Lock()
	defer instance.leaderScheduleMutex.Unlock()

	instance.leaderSchedule = ls
	instance.leaderSchedules = nil
}

// SetLeaderScheduleForEpoch installs one epoch's schedule without discarding
// schedules for other epochs. Turbine can receive current live shreds while
// replay repair is still consuming an older epoch, so both must remain
// verifiable concurrently.
func SetLeaderScheduleForEpoch(epoch uint64, ls *leaderschedule.LeaderSchedule) {
	instance.leaderScheduleMutex.Lock()
	defer instance.leaderScheduleMutex.Unlock()

	// Epoch-aware production callers supersede the legacy single-schedule API.
	instance.leaderSchedule = nil
	if ls == nil {
		delete(instance.leaderSchedules, epoch)
		return
	}
	if instance.leaderSchedules == nil {
		instance.leaderSchedules = make(map[uint64]*leaderschedule.LeaderSchedule)
	}
	instance.leaderSchedules[epoch] = ls
}

func LeaderForSlot(slot uint64) (solana.PublicKey, bool) {
	instance.leaderScheduleMutex.RLock()
	defer instance.leaderScheduleMutex.RUnlock()

	if instance.leaderSchedule != nil {
		return instance.leaderSchedule.LeaderForSlot(slot)
	}
	for _, schedule := range instance.leaderSchedules {
		if leader, ok := schedule.LeaderForSlot(slot); ok {
			return leader, true
		}
	}
	return solana.PublicKey{}, false
}

// NextSlotForLeader returns the earliest scheduled slot at or after from
// for identity across installed epoch schedules.
func NextSlotForLeader(identity solana.PublicKey, from uint64) (uint64, bool) {
	instance.leaderScheduleMutex.RLock()
	defer instance.leaderScheduleMutex.RUnlock()

	if instance.leaderSchedule != nil {
		return instance.leaderSchedule.NextSlotForLeader(identity, from)
	}
	var best uint64
	found := false
	for _, schedule := range instance.leaderSchedules {
		slot, ok := schedule.NextSlotForLeader(identity, from)
		if !ok {
			continue
		}
		if !found || slot < best {
			best = slot
			found = true
		}
	}
	return best, found
}

// LeaderForSlotWithVoteAccount returns the coherent node and vote-account pair
// sampled for slot by a locally built vote-keyed schedule. Compatibility
// schedules built from node-keyed RPC data return false.
func LeaderForSlotWithVoteAccount(slot uint64) (solana.PublicKey, solana.PublicKey, bool) {
	instance.leaderScheduleMutex.RLock()
	defer instance.leaderScheduleMutex.RUnlock()

	if instance.leaderSchedule != nil {
		return instance.leaderSchedule.LeaderForSlotWithVoteAccount(slot)
	}
	for _, schedule := range instance.leaderSchedules {
		if _, ok := schedule.LeaderForSlot(slot); !ok {
			continue
		}
		return schedule.LeaderForSlotWithVoteAccount(slot)
	}
	return solana.PublicKey{}, solana.PublicKey{}, false
}

func (globctx *GlobalCtx) SetLatestBlockhash(blockhash [32]byte) {
	globctx.mu.Lock()
	defer globctx.mu.Unlock()
	globctx.latestBlockhash = blockhash
}

func (globctx *GlobalCtx) SetBlockHeight(blockHeight uint64) {
	globctx.mu.Lock()
	defer globctx.mu.Unlock()
	globctx.blockHeight = blockHeight
}

func (globctx *GlobalCtx) SetSlot(slot uint64) {
	globctx.mu.Lock()
	defer globctx.mu.Unlock()
	globctx.slot = slot
}

func (globctx *GlobalCtx) SetEpoch(epoch uint64) {
	globctx.mu.Lock()
	defer globctx.mu.Unlock()
	globctx.epoch = epoch
}

func (globctx *GlobalCtx) IncrTransactionCount(num uint64) {
	globctx.mu.Lock()
	defer globctx.mu.Unlock()
	globctx.transactionCount += num
}

// SetTransactionCount overwrites the running transaction count — used to seed it
// from a resume checkpoint and to restore it after an in-loop fork-switch unwind
// (so a discarded fork's transactions do not linger in the count).
func (globctx *GlobalCtx) SetTransactionCount(num uint64) {
	globctx.mu.Lock()
	defer globctx.mu.Unlock()
	globctx.transactionCount = num
}

func (globctx *GlobalCtx) LatestBlockhash() [32]byte {
	globctx.mu.Lock()
	defer globctx.mu.Unlock()
	return globctx.latestBlockhash
}

func (globctx *GlobalCtx) BlockHeight() uint64 {
	globctx.mu.Lock()
	defer globctx.mu.Unlock()
	return globctx.blockHeight
}

func (globctx *GlobalCtx) Slot() uint64 {
	globctx.mu.Lock()
	defer globctx.mu.Unlock()
	return globctx.slot
}

func (globctx *GlobalCtx) Epoch() uint64 {
	globctx.mu.Lock()
	defer globctx.mu.Unlock()
	return globctx.epoch
}

func (globctx *GlobalCtx) TransactionCount() uint64 {
	globctx.mu.Lock()
	defer globctx.mu.Unlock()
	return globctx.transactionCount
}

// FlushPendingStakePubkeys appends ALL pending stake entries to the index
// file regardless of slot. Only correct where forks are impossible (legacy /
// verify replay modes); the rooted-durable live path must use
// FlushPendingStakePubkeysThrough at fold time instead.
func FlushPendingStakePubkeys(accountsDbDir string) (int, error) {
	return FlushPendingStakePubkeysThrough(accountsDbDir, math.MaxUint64)
}

// FlushPendingStakePubkeysThrough appends pending stake entries for slots <=
// through to the index file and fsyncs. Called at FOLD time, BEFORE the batch
// commit that makes those slots durable: on the index side a crash can then
// only leave a harmless SUPERSET (re-executed slots re-enqueue; dedup at scan
// time), never a subset — the index feeding epoch-stakes enumeration must
// never miss a folded slot's stake accounts. Entries for slots > through stay
// in RAM (merged into scans) until their own fold or unwind decides them.
// committed keys come directly from the accepted fold's account deltas. They
// must be indexed even if speculative bookkeeping discarded a pending hint.
// Each pubkey is appended once per flush, retaining its latest available
// location hint from an eligible slot. Returns the number of entries flushed.
func FlushPendingStakePubkeysThrough(accountsDbDir string, through uint64, committed ...solana.PublicKey) (int, error) {
	instance.stakeIndexFileMutex.Lock()
	defer instance.stakeIndexFileMutex.Unlock()

	instance.pendingStakeMutex.Lock()
	var pending []accountsdb.StakeIndexEntry
	seen := make(map[solana.PublicKey]int, len(committed))
	appendEntry := func(entry accountsdb.StakeIndexEntry) {
		if idx, ok := seen[entry.Pubkey]; ok {
			// A committed key or later hintless write must not erase a usable
			// location hint. Hints only affect scan ordering, not account lookup.
			if entry.FileId != 0 || entry.Offset != 0 {
				pending[idx] = entry
			}
			return
		}
		seen[entry.Pubkey] = len(pending)
		pending = append(pending, entry)
	}
	for _, pubkey := range committed {
		appendEntry(accountsdb.StakeIndexEntry{Pubkey: pubkey})
	}
	var slots []uint64
	for slot := range instance.pendingStakeBySlot {
		if slot <= through {
			slots = append(slots, slot)
		}
	}
	// Map iteration order cannot decide which location hint wins. Process
	// eligible slots oldest first; future slots remain untouched in RAM.
	slices.Sort(slots)
	for _, slot := range slots {
		for _, entry := range instance.pendingStakeBySlot[slot] {
			appendEntry(entry)
		}
		delete(instance.pendingStakeBySlot, slot)
	}
	if len(pending) == 0 {
		instance.pendingStakeMutex.Unlock()
		return 0, nil
	}
	instance.stakeIndexGeneration++   // invalidate any in-progress compaction
	instance.cachedStakeEntries = nil // file is changing, invalidate cache
	instance.pendingStakeMutex.Unlock()

	// Append without blocking the enqueue path on disk I/O.
	indexPath := filepath.Join(accountsDbDir, StakePubkeyIndexFileName)
	f, err := os.OpenFile(indexPath, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return 0, fmt.Errorf("opening stake pubkey index for append: %w", err)
	}
	defer f.Close()

	// If file is empty/new, write header first to avoid a headerless file
	info, err := f.Stat()
	if err != nil {
		return 0, fmt.Errorf("stat stake pubkey index: %w", err)
	}
	recordSize := accountsdb.StakeIndexRecordSize
	if info.Size() == 0 {
		var header [8]byte
		copy(header[0:4], accountsdb.StakeIndexMagic[:])
		binary.LittleEndian.PutUint32(header[4:8], accountsdb.StakeIndexVersion)
		if _, err := f.Write(header[:]); err != nil {
			return 0, fmt.Errorf("writing stake index header: %w", err)
		}
	} else {
		// Headerless V1 files contain only 32-byte keys. Appending 48-byte
		// records can silently shift every second key on the next restart.
		// Keep the existing width until compaction rewrites the file as V2.
		var header [8]byte
		if _, err := f.ReadAt(header[:], 0); err != nil {
			return 0, fmt.Errorf("read stake index header: %w", err)
		}
		if string(header[:4]) == string(accountsdb.StakeIndexMagic[:]) {
			if binary.LittleEndian.Uint32(header[4:]) != accountsdb.StakeIndexVersion || (info.Size()-8)%accountsdb.StakeIndexRecordSize != 0 {
				return 0, fmt.Errorf("invalid V2 stake index header or record length")
			}
		} else {
			recordSize = len(solana.PublicKey{})
			if info.Size()%int64(recordSize) != 0 {
				return 0, fmt.Errorf("invalid V1 stake index record length")
			}
		}
	}

	var record [accountsdb.StakeIndexRecordSize]byte
	for _, e := range pending {
		copy(record[0:32], e.Pubkey[:])
		binary.LittleEndian.PutUint64(record[32:40], e.FileId)
		binary.LittleEndian.PutUint64(record[40:48], e.Offset)
		if _, err := f.Write(record[:recordSize]); err != nil {
			return 0, fmt.Errorf("writing stake index entry: %w", err)
		}
	}

	// Ensure data is flushed to disk before returning.
	// This is critical: the index must be at least as current as the state file.
	if err := f.Sync(); err != nil {
		return 0, fmt.Errorf("syncing stake pubkey index: %w", err)
	}

	instance.pendingStakeMutex.Lock()
	instance.entriesFlushedSinceCompact += len(pending)
	instance.pendingStakeMutex.Unlock()

	return len(pending), nil
}

// ResetStakePubkeyIndexCache forgets the loaded index, so the next
// LoadStakePubkeyIndex reads the file. The cache is not keyed by directory;
// tests that load indexes from different directories reset it.
func ResetStakePubkeyIndexCache() {
	instance.stakeIndexFileMutex.Lock()
	defer instance.stakeIndexFileMutex.Unlock()
	instance.stakeIndexGeneration++
	instance.pendingStakeMutex.Lock()
	instance.cachedStakeEntries = nil
	instance.pendingStakeMutex.Unlock()
}

// ClearPendingStakePubkeys discards any pending stake pubkeys without writing them.
// Used for rollback on failed block replay.
func ClearPendingStakePubkeys() {
	instance.pendingStakeMutex.Lock()
	defer instance.pendingStakeMutex.Unlock()
	instance.pendingStakeBySlot = nil
}

// compactThreshold is the minimum number of appended entries before compaction triggers.
// At ~1 new stake account per block × 432k blocks/epoch ≈ a few thousand new entries max.
// 1000 keeps the file clean without rewriting 24MB every boundary when only a handful changed.
const compactThreshold = 1000

// NeedsStakePubkeyIndexCompaction reports whether enough entries have been
// appended since the last compaction to warrant rewriting the index file.
func NeedsStakePubkeyIndexCompaction() bool {
	instance.pendingStakeMutex.Lock()
	defer instance.pendingStakeMutex.Unlock()
	return instance.entriesFlushedSinceCompact >= compactThreshold
}

// CompactStakePubkeyIndex replaces the enumeration index with a deduplicated
// generation. Cache-backed epoch transitions need not have loaded this file.
func CompactStakePubkeyIndex(accountsDbDir string) error {
	return compactStakePubkeyIndex(accountsDbDir, accountsdb.WriteStakePubkeyIndex)
}

func compactStakePubkeyIndex(accountsDbDir string, writeIndex func(string, []accountsdb.StakeIndexEntry) error) error {
	instance.stakeIndexFileMutex.Lock()
	if !NeedsStakePubkeyIndexCompaction() {
		instance.stakeIndexFileMutex.Unlock()
		return nil
	}
	generation := instance.stakeIndexGeneration
	cached, err := loadStakePubkeyIndexLocked(accountsDbDir)
	instance.stakeIndexFileMutex.Unlock()
	if err != nil {
		return fmt.Errorf("load stake index for compaction: %w", err)
	}

	// Keep the slow rewrite outside the lock. A fold may append and fsync
	// during this phase. In that case the temporary image is obsolete.
	tmp, err := os.CreateTemp(accountsDbDir, StakePubkeyIndexFileName+".*.tmp")
	if err != nil {
		return fmt.Errorf("create compacted stake index: %w", err)
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if err := writeIndex(tmpPath, cached); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("compacting stake pubkey index: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync compacted stake index: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close compacted stake index: %w", err)
	}

	instance.stakeIndexFileMutex.Lock()
	defer instance.stakeIndexFileMutex.Unlock()
	if instance.stakeIndexGeneration != generation {
		return nil // leave the counter intact so a later boundary retries
	}
	indexPath := filepath.Join(accountsDbDir, StakePubkeyIndexFileName)
	if err := os.Rename(tmpPath, indexPath); err != nil {
		return fmt.Errorf("renaming compacted stake pubkey index: %w", err)
	}
	instance.stakeIndexGeneration++
	dir, err := os.Open(accountsDbDir)
	if err != nil {
		return fmt.Errorf("open stake index directory: %w", err)
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return fmt.Errorf("sync stake index directory: %w", err)
	}

	instance.pendingStakeMutex.Lock()
	instance.entriesFlushedSinceCompact = 0
	instance.pendingStakeMutex.Unlock()
	mlog.Log.Infof("compacted stake pubkey index: %d entries", len(cached))
	return nil
}

// LoadStakePubkeyIndex reads the stake pubkey index file, auto-detecting format.
// Returns deduplicated entries sorted by (FileId, Offset) for sequential I/O.
// Results are cached after first load; subsequent calls return the cached slice.
// IMPORTANT: The returned slice is shared — callers must NOT mutate it.
// Legacy format: 32-byte pubkeys with no location hints (FileId=0, Offset=0).
// Current format: 8-byte header ("STKI" + version) + 48-byte records (pubkey + fileId + offset).
func LoadStakePubkeyIndex(accountsDbDir string) ([]accountsdb.StakeIndexEntry, error) {
	instance.stakeIndexFileMutex.Lock()
	defer instance.stakeIndexFileMutex.Unlock()
	return loadStakePubkeyIndexLocked(accountsDbDir)
}

// Caller holds stakeIndexFileMutex through cache publication.
func loadStakePubkeyIndexLocked(accountsDbDir string) ([]accountsdb.StakeIndexEntry, error) {
	instance.pendingStakeMutex.Lock()
	if instance.cachedStakeEntries != nil {
		cached := instance.cachedStakeEntries
		instance.pendingStakeMutex.Unlock()
		return cached, nil
	}
	instance.pendingStakeMutex.Unlock()

	indexPath := filepath.Join(accountsDbDir, StakePubkeyIndexFileName)
	data, err := os.ReadFile(indexPath)
	if err != nil {
		return nil, err
	}

	var entries []accountsdb.StakeIndexEntry

	// Detect format: current format starts with "STKI" magic
	if len(data) >= 8 && string(data[0:4]) == "STKI" {
		entries, err = loadStakePubkeyIndexCurrent(data)
	} else {
		entries, err = loadStakePubkeyIndexLegacy(data)
	}
	if err != nil {
		return nil, err
	}

	if len(entries) == 0 {
		return nil, fmt.Errorf("stake pubkey index file is empty (0 entries) - indicates corrupt or incomplete AccountsDB")
	}

	// Deduplicate by pubkey (keep last occurrence = freshest location hint)
	seen := make(map[solana.PublicKey]int, len(entries))
	deduped := make([]accountsdb.StakeIndexEntry, 0, len(entries))
	for _, e := range entries {
		if idx, exists := seen[e.Pubkey]; exists {
			deduped[idx] = e // overwrite with newer entry
		} else {
			seen[e.Pubkey] = len(deduped)
			deduped = append(deduped, e)
		}
	}

	// Sort by (FileId, Offset) for sequential appendvec I/O
	slices.SortFunc(deduped, func(a, b accountsdb.StakeIndexEntry) int {
		if a.FileId != b.FileId {
			if a.FileId < b.FileId {
				return -1
			}
			return 1
		}
		if a.Offset < b.Offset {
			return -1
		}
		if a.Offset > b.Offset {
			return 1
		}
		return 0
	})

	// Cache for subsequent calls
	instance.pendingStakeMutex.Lock()
	instance.cachedStakeEntries = deduped
	instance.pendingStakeMutex.Unlock()

	return deduped, nil
}

func loadStakePubkeyIndexLegacy(data []byte) ([]accountsdb.StakeIndexEntry, error) {
	if len(data)%32 != 0 {
		return nil, fmt.Errorf("stake pubkey index V1 corrupt: length %d not multiple of 32", len(data))
	}
	count := len(data) / 32
	entries := make([]accountsdb.StakeIndexEntry, count)
	for i := 0; i < count; i++ {
		copy(entries[i].Pubkey[:], data[i*32:(i+1)*32])
		// FileId=0, Offset=0 — no location hint, sort is effectively no-op
	}
	return entries, nil
}

func loadStakePubkeyIndexCurrent(data []byte) ([]accountsdb.StakeIndexEntry, error) {
	version := binary.LittleEndian.Uint32(data[4:8])
	if version != accountsdb.StakeIndexVersion {
		return nil, fmt.Errorf("stake pubkey index: unsupported version %d", version)
	}
	body := data[8:]
	if len(body)%accountsdb.StakeIndexRecordSize != 0 {
		return nil, fmt.Errorf("stake pubkey index corrupt: body length %d not multiple of %d", len(body), accountsdb.StakeIndexRecordSize)
	}
	count := len(body) / accountsdb.StakeIndexRecordSize
	entries := make([]accountsdb.StakeIndexEntry, count)
	for i := 0; i < count; i++ {
		base := i * accountsdb.StakeIndexRecordSize
		copy(entries[i].Pubkey[:], body[base:base+32])
		entries[i].FileId = binary.LittleEndian.Uint64(body[base+32 : base+40])
		entries[i].Offset = binary.LittleEndian.Uint64(body[base+40 : base+48])
	}
	return entries, nil
}

// StreamStakeAccounts iterates all stake accounts from the pubkey index,
// calling fn for each valid delegation. Returns count of processed accounts.
// Uses AccountsDb's cache-bypassing sorted-iterator bulk scanner so cold stake
// scans do not evict CommonAcctsCache or open one file descriptor per account.
func StreamStakeAccounts(
	acctsDb *accountsdb.AccountsDb,
	slot uint64,
	fn func(pubkey solana.PublicKey, delegation *sealevel.Delegation, creditsObserved uint64),
) (int, error) {
	return StreamStakeAccountsContext(context.Background(), acctsDb, slot, fn)
}

// StreamStakeAccountsContext is StreamStakeAccounts with cancellation support
// (e.g. for background StakesCache hydration on startup/shutdown).
func StreamStakeAccountsContext(
	ctx context.Context,
	acctsDb *accountsdb.AccountsDb,
	slot uint64,
	fn func(pubkey solana.PublicKey, delegation *sealevel.Delegation, creditsObserved uint64),
) (int, error) {
	return StreamStakeAccountsWithMeta(ctx, acctsDb, slot,
		func(key solana.PublicKey, d *sealevel.Delegation, credits, _, _ uint64) {
			fn(key, d, credits)
		})
}

// StreamStakeAccountsWithMeta passes the balance and data length from the same
// account version as the delegation. Rent adjustments depend on both values.
func StreamStakeAccountsWithMeta(
	ctx context.Context,
	acctsDb *accountsdb.AccountsDb,
	slot uint64,
	fn func(pubkey solana.PublicKey, delegation *sealevel.Delegation, creditsObserved, accountLamports, dataLen uint64),
) (int, error) {
	return StreamStakeAccountsFrom(ctx, acctsDb, nil, slot, fn)
}

// UnfoldedAccounts holds account versions that AccountsDB does not have yet.
// LookupBatch sets out[i] to the version of keys[i], or leaves it nil.
type UnfoldedAccounts interface {
	LookupBatch(keys []solana.PublicKey, out []*accounts.Account)
}

// unfoldedLookupChunk bounds how long one lookup keeps replay from adding a
// block to the unfolded accounts.
const unfoldedLookupChunk = 16384

// StreamStakeAccountsFrom is StreamStakeAccountsWithMeta for a bank whose
// newest account versions may still be in unfolded, which may be nil.
func StreamStakeAccountsFrom(
	ctx context.Context,
	acctsDb *accountsdb.AccountsDb,
	unfolded UnfoldedAccounts,
	slot uint64,
	fn func(pubkey solana.PublicKey, delegation *sealevel.Delegation, creditsObserved, accountLamports, dataLen uint64),
) (int, error) {
	// Taken before the file is read: a fold moves entries from here to the
	// file, and one doing so in between is then seen twice rather than never.
	pending := PendingStakeEntriesSnapshot()
	// Load stake entries from index file (already deduplicated).
	acctsDbDir := filepath.Join(acctsDb.AcctsDir, "..")
	stakeEntries, err := LoadStakePubkeyIndex(acctsDbDir)
	if err != nil {
		return 0, fmt.Errorf("loading stake pubkey index: %w", err)
	}
	// Merge stake accounts created by not-yet-folded slots: their entries live
	// only in RAM (flushed to the file at fold time; dropped on unwind), so the
	// scan must union them in for completeness at epoch boundaries.
	if len(pending) > 0 {
		inFile := make(map[solana.PublicKey]struct{}, len(stakeEntries))
		for _, e := range stakeEntries {
			inFile[e.Pubkey] = struct{}{}
		}
		merged := stakeEntries
		appended := false
		for _, e := range pending {
			if _, dup := inFile[e.Pubkey]; dup {
				continue
			}
			if !appended {
				// Copy-on-write: LoadStakePubkeyIndex's slice is shared/cached.
				merged = append(append([]accountsdb.StakeIndexEntry(nil), stakeEntries...), e)
				appended = true
			} else {
				merged = append(merged, e)
			}
			inFile[e.Pubkey] = struct{}{}
		}
		stakeEntries = merged
	}

	pks := make([]solana.PublicKey, len(stakeEntries))
	for i := range stakeEntries {
		pks[i] = stakeEntries[i].Pubkey
	}

	var processedCount atomic.Int64
	var unmarshalErrors atomic.Int64
	var statusNotStake atomic.Int64
	stakeOwner := solana.PublicKey(a.StakeProgramAddr)

	visit := func(pk, _ solana.PublicKey, lamports uint64, data []byte, _, _ uint64) {
		delegation, creditsObserved, isStake, decodeErr := sealevel.UnmarshalStakeDelegation(data)
		if decodeErr != nil {
			unmarshalErrors.Add(1)
			return
		}
		if !isStake {
			statusNotStake.Add(1)
			return
		}
		fn(pk, &delegation, creditsObserved, lamports, uint64(len(data)))
		processedCount.Add(1)
	}

	var unfoldedFiltered int64
	if unfolded != nil {
		// Looked up before AccountsDB is read: a fold writes AccountsDB before
		// it drops its slots from unfolded, so a key missing here is there.
		folded := pks[:0]
		newest := make([]*accounts.Account, min(len(pks), unfoldedLookupChunk))
		for keys := range slices.Chunk(pks, unfoldedLookupChunk) {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
			found := newest[:len(keys)]
			clear(found)
			unfolded.LookupBatch(keys, found)
			for i, acct := range found {
				switch {
				case acct == nil:
					folded = append(folded, keys[i])
				case acct.Lamports == 0 || acct.Owner != stakeOwner:
					unfoldedFiltered++
				default:
					visit(keys[i], acct.Owner, acct.Lamports, acct.Data, 0, 0)
				}
			}
		}
		pks = folded
	}

	scanStats, err := acctsDb.ScanAccountsByPubkeysNoCache(ctx, pks, &stakeOwner, visit)
	if err != nil {
		return 0, fmt.Errorf("scanning stake accounts: %w", err)
	}

	mlog.Log.Infof("StreamStakeAccounts: totalEntries=%d processed=%d getAccountErrors=%d unmarshalErrors=%d statusNotStake=%d notStakeAcct=%d",
		len(stakeEntries), processedCount.Load(), scanStats.MissingKeys, unmarshalErrors.Load(), statusNotStake.Load(), scanStats.OwnerFiltered+unfoldedFiltered)

	return int(processedCount.Load()), nil
}
