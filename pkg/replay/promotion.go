package replay

import (
	"encoding/base64"

	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/mr-tron/base58"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/metrics"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/safemath"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/gagliardetto/solana-go"
)

// unrootedTailHaltCap bounds ordinary rooting lag. A partitioned-rewards
// window reserves its known bank count in addition to this allowance; the
// retained-byte budget remains enforced throughout.
const unrootedTailHaltCap = 512

// tailHaltCap is the held-slot allowance for a fold size: at least the
// historical 512, and room for a full fold plus finality lag above that.
func tailHaltCap(foldBatchSlots int) int {
	return max(unrootedTailHaltCap, foldBatchSlots+foldBatchSlots/2)
}

// WorkingSetCompaction keeps superseded finalized versions in the unrooted
// tail as XOR differences instead of full copies (storage.working_set_compaction).
var WorkingSetCompaction bool

var compactionRunning atomic.Bool

// compactWorkingSet starts one background compaction through the gated
// finalized prefix if none is running.
func compactWorkingSet(ws *accounts.WorkingSet, through uint64) {
	if !WorkingSetCompaction || ws == nil || through <= ws.CompactedThrough() {
		return
	}
	if !compactionRunning.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer compactionRunning.Store(false)
		start := time.Now()
		before := ws.RetainedBytes()
		n := ws.CompactThrough(through)
		mlog.Log.FileOnlyf("working set compaction: through %d compacted %d versions in %s, retained %d -> %d bytes, held %d slots",
			through, n, time.Since(start).Round(time.Millisecond), before, ws.RetainedBytes(), ws.HeldSlots())
	}()
}

// batchCommitter durably folds a batch of rooted slots into the canonical
// store as one sequential segment (union-deduped, one fsync, atomic index
// flip). Satisfied by AccountsDb.CommitBatch.
type batchCommitter interface {
	CommitBatch(deltas []accounts.SlotDelta, throughSlot uint64, bankhashes map[uint64][32]byte, resumeCtx []byte) (accountsdb.BatchCommitResult, error)
}

// TransactionStatusCheckpointHooks split immutable status capture from encoding
// and sidecar I/O. Capture runs on replay; the fold worker serializes the captured
// view and then calls Install. Neither worker operation revisits live lineage.
// The later AccountsDB manifest remains the durable checkpoint selector.
type TransactionStatusCheckpointHooks struct {
	Capture func(through uint64) (TransactionStatusSnapshot, error)
	Install func(through uint64, payload []byte) (*state.TransactionStatusCheckpointRef, error)
	// AfterCommit is an advisory retention hook. It runs only after CommitBatch
	// has durably selected the manifest carrying selected. Its error is logged
	// and ignored: once CommitBatch succeeds, the fold must remain successful.
	AfterCommit func(selected *state.TransactionStatusCheckpointRef) error
}

// defaultFoldBatchSlots is the fold chunk size K when none is configured:
// rooted slots fold to disk K at a time (union-deduped), and a trailing
// partial chunk stays in RAM (bounded by K) until it fills or flush() runs.
const defaultFoldBatchSlots = 128

// FoldBatchSlots is the configured fold chunk size (storage.fold_batch_slots),
// set by node startup before ReplayBlocks. Zero uses the default. Larger K =
// better union dedupe and less NVMe wear, more RAM, longer crash re-execution.
var FoldBatchSlots = defaultFoldBatchSlots

const (
	DefaultFoldMaxBytes       = uint64(4 << 30)
	DefaultWorkingSetMaxBytes = uint64(16 << 30)
)

// These budgets count retained account capacities and bookkeeping, not total
// process RAM. Leave headroom for the executing bank, caches and GC. A slot is
// indivisible and can overshoot either budget; GOMEMLIMIT is a separate guard.
var FoldMaxBytes = DefaultFoldMaxBytes
var WorkingSetMaxBytes = DefaultWorkingSetMaxBytes

// blockAccountSource is the slot-scoped read API the block loader needs; both
// AccountsDb and unrootedTail satisfy it, so the loader is mode-agnostic.
type blockAccountSource interface {
	GetAccount(slot uint64, pubkey solana.PublicKey) (*accounts.Account, error)
	GetAccountsBatch(ctx context.Context, slot uint64, pks []solana.PublicKey) ([]*accounts.Account, error)
}

// boundedAccountReader rejects oversized data before copying or decoding it.
// Optional metadata must not fall back to an unbounded read when unavailable.
type boundedAccountReader interface {
	GetAccountWithDataLimit(slot uint64, pubkey solana.PublicKey, maxDataBytes uint64) (*accounts.Account, error)
}

// sharedBlockAccountSource is the read-only fast path used solely to build a
// block's immutable parent snapshot. Public reads retain their owned-copy
// semantics; implementations may return cache/WorkingSet-backed pointers here.
type sharedBlockAccountSource interface {
	GetAccountsBatchShared(ctx context.Context, slot uint64, pks []solana.PublicKey) ([]*accounts.Account, error)
}

type measuredSharedBlockAccountSource interface {
	GetAccountsBatchSharedWithStats(ctx context.Context, slot uint64, pks []solana.PublicKey) ([]*accounts.Account, accountsdb.BatchReadStats, error)
}

type measuredBlockAccountSource interface {
	GetAccountWithStats(slot uint64, pubkey solana.PublicKey) (*accounts.Account, accountsdb.AccountReadStats, error)
}

func getAccountWithStats(source blockAccountSource, slot uint64, pubkey solana.PublicKey) (*accounts.Account, accountsdb.AccountReadStats, error) {
	if measured, ok := source.(measuredBlockAccountSource); ok {
		return measured.GetAccountWithStats(slot, pubkey)
	}
	start := time.Now()
	acct, err := source.GetAccount(slot, pubkey)
	return acct, accountsdb.AccountReadStats{
		IndexAndAppendVecReadNanoseconds: uint64(time.Since(start).Nanoseconds()),
		DurableRead:                      true,
	}, err
}

func getAccountsBatchShared(ctx context.Context, source blockAccountSource, slot uint64, pks []solana.PublicKey) ([]*accounts.Account, error) {
	out, _, err := getAccountsBatchSharedWithStats(ctx, source, slot, pks)
	return out, err
}

func getAccountsBatchSharedWithStats(ctx context.Context, source blockAccountSource, slot uint64, pks []solana.PublicKey) ([]*accounts.Account, accountsdb.BatchReadStats, error) {
	if measured, ok := source.(measuredSharedBlockAccountSource); ok {
		return measured.GetAccountsBatchSharedWithStats(ctx, slot, pks)
	}
	if shared, ok := source.(sharedBlockAccountSource); ok {
		out, err := shared.GetAccountsBatchShared(ctx, slot, pks)
		return out, accountsdb.BatchReadStats{RequestedKeys: uint64(len(pks)), DurableKeys: uint64(len(pks))}, err
	}
	out, err := source.GetAccountsBatch(ctx, slot, pks)
	return out, accountsdb.BatchReadStats{RequestedKeys: uint64(len(pks)), DurableKeys: uint64(len(pks))}, err
}

// unrootedState is the in-RAM speculative-state engine the replay loop drives:
// reads resolve speculative→durable, commits buffer in RAM, rooted slots
// promote to disk. Implemented by unrootedTail (linear) and forkTail
// (fork-aware, over forkCoordinator).
type unrootedState interface {
	blockAccountSource
	Add(slot uint64, delta []*accounts.Account, bankhash []byte)
	SetContext(slot uint64, ctx *state.ResumeContext, bankSysvars ...*sealevel.BankSysvars)
	promote(through uint64) (uint64, *state.ResumeContext, error)
	// flush force-folds the trailing partial chunk <= through. Epoch-boundary
	// scans use it to settle the durable AccountsDB view; graceful shutdown uses
	// it so restart re-execution is bounded by the fold batch size.
	flush(through uint64) (uint64, *state.ResumeContext, error)
	OverCap() bool
}

// normalizeUnrootedState turns a nil *unrootedTail passed through the interface
// into a nil interface, so a missing tail is detected instead of dereferenced.
// Other implementations remain intact.
func normalizeUnrootedState(tail unrootedState) unrootedState {
	if concrete, ok := tail.(*unrootedTail); ok && concrete == nil {
		return nil
	}
	return tail
}

// unrootedTail layers an in-RAM UnrootedOverlay over the durable store: reads
// resolve overlay→durable, commits buffer until rooted slots promote out.
type unrootedTail struct {
	accountIndex   *rpcindex.AccountIndex
	votePrecompute *voteRewardPrecomputeState
	overlay        *accounts.WorkingSet
	// Accessed with sync/atomic. Plain words, as buildRewardsCompletionFoldJob
	// copies the tail.
	tipSlot      uint64
	version      uint64
	durable      blockAccountSource // the canonical rooted store (for read fall-through)
	committer    batchCommitter     // durable promotion of rooted slot batches
	bankhashes   map[uint64][32]byte
	batchSlots   int    // fold chunk size K
	foldMaxBytes uint64 // start a fold before K slots when this byte target is met
	maxBytes     uint64 // stop admitting slots while retained state exceeds this budget
	stakeIdxDir  string // directory of stake_pubkeys.idx; pending stake entries flush here at fold time
	// contexts holds the deep-copied end-of-slot resume context per held slot,
	// retained until promotion so the context as of the last rooted slot survives for resume.
	contexts map[uint64]*state.ResumeContext
	// sigPrefixes holds each held slot's transactions' first-signature
	// prefixes in block order, for account history's signature index (only
	// while history is on).
	sigPrefixes map[uint64][]uint64
	// bankSysvars is the in-memory-only immutable sysvar snapshot paired with
	// each retained context. It is deliberately not part of ResumeContext (and
	// therefore never enters persisted JSON): the durable resume path rebuilds
	// its first snapshot from AccountsDB, while an in-loop fork unwind needs the
	// exact surviving unrooted parent rather than the process-global cache left
	// by the abandoned suffix.
	bankSysvars         map[uint64]*sealevel.BankSysvars
	epochCaches         map[uint64]*global.EpochCacheSnapshot
	forkStates          map[uint64]*replayForkState
	executionBanks      map[uint64]*ChainTipSnapshot
	rootedExecutionBank *ChainTipSnapshot
	// Keep one durable anchor: routine switches often return exactly to the
	// latest applied fold, whose account layers have already left the tail.
	rootContext     *state.ResumeContext
	rootBankSysvars *sealevel.BankSysvars
	rootEpochCaches *global.EpochCacheSnapshot
	rootForkState   *replayForkState
	haltCap         int // halt replay if held slots exceed this (rooting stalled)
	// rewardWindowSlots reserves the boundary bank plus its distribution banks
	// until the completion bank is durably folded. It must not shrink as the
	// RAM-only distribution counter decreases: those banks are still retained.
	rewardWindowSlots uint64

	// stakeTotals carries durable state's delegated stake totals across folds
	// into each fold's resume context (stake_totals.go). nil until the initial
	// block's setup supplies the starting totals.
	stakeTotals *stakeTotalsTracker

	transactionStatusCheckpointHooks TransactionStatusCheckpointHooks
}

func newUnrootedTail(durable blockAccountSource, committer batchCommitter, haltCap int, batchSlots int, stakeIdxDir string) *unrootedTail {
	if batchSlots <= 0 {
		batchSlots = defaultFoldBatchSlots
	}
	return &unrootedTail{
		votePrecompute: new(voteRewardPrecomputeState),
		overlay:        accounts.NewWorkingSet(),
		durable:        durable,
		committer:      committer,
		bankhashes:     make(map[uint64][32]byte),
		batchSlots:     batchSlots,
		foldMaxBytes:   FoldMaxBytes,
		maxBytes:       WorkingSetMaxBytes,
		stakeIdxDir:    stakeIdxDir,
		contexts:       make(map[uint64]*state.ResumeContext),
		sigPrefixes:    make(map[uint64][]uint64),
		bankSysvars:    make(map[uint64]*sealevel.BankSysvars),
		epochCaches:    make(map[uint64]*global.EpochCacheSnapshot),
		forkStates:     make(map[uint64]*replayForkState),
		executionBanks: make(map[uint64]*ChainTipSnapshot),
		haltCap:        haltCap,
	}
}

// SetTransactionStatusCheckpointHooks installs the fold-time durability hooks.
// They must be set before promotion starts and remain immutable thereafter.
// Both async full chunks and synchronous forced partial chunks use them.
func (t *unrootedTail) SetTransactionStatusCheckpointHooks(hooks TransactionStatusCheckpointHooks) error {
	if err := validateTransactionStatusCheckpointHooks(hooks); err != nil {
		return err
	}
	t.transactionStatusCheckpointHooks = hooks
	return nil
}

// GetAccount resolves the newest unrooted write for pubkey, else the durable
// (rooted) value read at slot.
func (t *unrootedTail) GetAccount(slot uint64, pubkey solana.PublicKey) (*accounts.Account, error) {
	if a, ok := t.overlay.Lookup([32]byte(pubkey)); ok {
		return a.Clone(), nil
	}
	a, err := t.durable.GetAccount(slot, pubkey)
	if err != nil || a == nil {
		return a, err
	}
	return a.Clone(), nil
}

// AccountReadVersion changes with every mutation of this tail's account view.
func (t *unrootedTail) AccountReadVersion() uint64 { return t.overlay.Revision() }

// GetAccountWithDataLimit preserves unrooted precedence and owned-copy results
// while checking the data size before either layer can copy or decode it.
func (t *unrootedTail) GetAccountWithDataLimit(slot uint64, pubkey solana.PublicKey, maxDataBytes uint64) (*accounts.Account, error) {
	if a, ok := t.overlay.Lookup([32]byte(pubkey)); ok {
		if uint64(len(a.Data)) > maxDataBytes {
			return nil, fmt.Errorf("%w: %d bytes exceeds %d", accountsdb.ErrAccountDataLimit, len(a.Data), maxDataBytes)
		}
		return a.Clone(), nil
	}
	reader, ok := t.durable.(boundedAccountReader)
	if !ok {
		return nil, errors.New("durable account reader does not support bounded reads")
	}
	a, err := reader.GetAccountWithDataLimit(slot, pubkey, maxDataBytes)
	if err != nil || a == nil {
		return a, err
	}
	if uint64(len(a.Data)) > maxDataBytes {
		return nil, fmt.Errorf("%w: %d bytes exceeds %d", accountsdb.ErrAccountDataLimit, len(a.Data), maxDataBytes)
	}
	return a.Clone(), nil
}

// GetAccountShared resolves the same parent-bank version as GetAccount without
// cloning it. The returned account and its data are immutable: consumers must
// not modify them or hand them to transaction execution as mutable accounts.
// Overlay publication and durable cache replacement preserve existing readers;
// the referenced Go allocation remains live for the duration of a program load.
func (t *unrootedTail) GetAccountShared(slot uint64, pubkey solana.PublicKey) (*accounts.Account, error) {
	if a, ok := t.overlay.Lookup([32]byte(pubkey)); ok {
		return a, nil
	}
	return t.durable.GetAccount(slot, pubkey)
}

// GetAccountDataLen preserves overlay precedence without cloning account data.
// The overlay and durable read-cache values are immutable parent-bank versions;
// returning only a scalar leaves mutable GetAccount ownership unchanged.
func (t *unrootedTail) GetAccountDataLen(slot uint64, pubkey solana.PublicKey) (uint64, error) {
	if a, ok := t.overlay.Lookup([32]byte(pubkey)); ok {
		return uint64(len(a.Data)), nil
	}
	a, err := t.durable.GetAccount(slot, pubkey)
	if err != nil {
		return 0, err
	}
	if a == nil {
		return 0, accountsdb.ErrNoAccount
	}
	return uint64(len(a.Data)), nil
}

func (t *unrootedTail) GetAccountWithStats(slot uint64, pubkey solana.PublicKey) (*accounts.Account, accountsdb.AccountReadStats, error) {
	var stats accountsdb.AccountReadStats
	lookupStart := time.Now()
	if a, ok := t.overlay.Lookup([32]byte(pubkey)); ok {
		stats.WorkingSetLookupNanoseconds = uint64(time.Since(lookupStart).Nanoseconds())
		stats.WorkingSetHit = true
		// Callers receive a mutable account, never the WorkingSet's retained
		// historical value. Fee and reward paths legitimately mutate values
		// returned by this method.
		cloneStart := time.Now()
		acct := a.Clone()
		stats.CloneNanoseconds = uint64(time.Since(cloneStart).Nanoseconds())
		return acct, stats, nil
	}
	stats.WorkingSetLookupNanoseconds = uint64(time.Since(lookupStart).Nanoseconds())
	a, durableStats, err := getAccountWithStats(t.durable, slot, pubkey)
	durableStats.WorkingSetLookupNanoseconds += stats.WorkingSetLookupNanoseconds
	if err != nil || a == nil {
		return a, durableStats, err
	}
	// AccountsDb may satisfy this read from one of its shared read caches.
	// Do not let a speculative caller (notably leader fee distribution) mutate
	// that cached parent in place: ordered replay must observe the same parent
	// value when it reconstructs the locally produced block.
	cloneStart := time.Now()
	acct := a.Clone()
	durableStats.CloneNanoseconds += uint64(time.Since(cloneStart).Nanoseconds())
	return acct, durableStats, nil
}

// GetAccountsBatch returns one entry per requested key, in order, preferring the
// unrooted value and falling through to a single durable batch for the misses.
func (t *unrootedTail) GetAccountsBatch(ctx context.Context, slot uint64, pks []solana.PublicKey) ([]*accounts.Account, error) {
	out, err := t.GetAccountsBatchShared(ctx, slot, pks)
	if err != nil {
		return nil, err
	}
	for i, acct := range out {
		if acct != nil {
			out[i] = acct.Clone()
		}
	}
	return out, nil
}

// GetAccountsBatchShared resolves each key through one WorkingSet read lock,
// then falls through to one durable batch for the misses. Results are borrowed
// immutable values for the block parent snapshot; execution copy-on-writes on
// first mutation.
func (t *unrootedTail) GetAccountsBatchShared(ctx context.Context, slot uint64, pks []solana.PublicKey) ([]*accounts.Account, error) {
	out, _, err := t.GetAccountsBatchSharedWithStats(ctx, slot, pks)
	return out, err
}

func (t *unrootedTail) GetAccountsBatchSharedWithStats(ctx context.Context, slot uint64, pks []solana.PublicKey) ([]*accounts.Account, accountsdb.BatchReadStats, error) {
	stats := accountsdb.BatchReadStats{RequestedKeys: uint64(len(pks))}
	if len(pks) == 0 {
		return nil, stats, nil
	}
	out := make([]*accounts.Account, len(pks))
	lookupStart := time.Now()
	t.overlay.LookupBatch(pks, out)
	stats.WorkingSetLookupNanoseconds = uint64(time.Since(lookupStart).Nanoseconds())
	missCount := 0
	for _, acct := range out {
		if acct == nil {
			missCount++
		}
	}
	stats.WorkingSetHits = uint64(len(pks) - missCount)
	stats.DurableKeys = uint64(missCount)
	if missCount > 0 {
		misses := make([]solana.PublicKey, 0, missCount)
		missIdx := make([]int, 0, missCount)
		for i, acct := range out {
			if acct == nil {
				misses = append(misses, pks[i])
				missIdx = append(missIdx, i)
			}
		}
		loaded, durableStats, err := getAccountsBatchSharedWithStats(ctx, t.durable, slot, misses)
		if err != nil {
			return nil, stats, err
		}
		durableStats.RequestedKeys = stats.RequestedKeys
		durableStats.DurableKeys = stats.DurableKeys
		durableStats.WorkingSetHits += stats.WorkingSetHits
		durableStats.WorkingSetLookupNanoseconds += stats.WorkingSetLookupNanoseconds
		stats = durableStats
		// Durable returns one entry per requested key; guard so a contract
		// violation surfaces as an error, not an index panic.
		if len(loaded) != len(misses) {
			return nil, stats, fmt.Errorf("durable GetAccountsBatch returned %d accounts for %d keys at slot %d", len(loaded), len(misses), slot)
		}
		for j, a := range loaded {
			out[missIdx[j]] = a
		}
	}
	return out, stats, nil
}

// initStakeTotals starts tracking from the totals of durable state that the
// initial block's setup used. A tracker already running (a reconfiguration
// within the same run) keeps its state.
func (t *unrootedTail) initStakeTotals(acctsDb *accountsdb.AccountsDb, totals map[solana.PublicKey]voteDelegation) {
	if t.stakeTotals != nil || totals == nil || acctsDb == nil {
		return
	}
	entries, err := global.LoadStakePubkeyIndex(filepath.Join(acctsDb.AcctsDir, ".."))
	if err != nil {
		mlog.Log.Warnf("delegated stake totals: not tracked this run, stake index unavailable: %v", err)
		return
	}
	t.stakeTotals = newStakeTotalsTracker(totals, newStakeIndexMembers(entries))
}

// durableStakeTotals returns a copy of the delegated stake totals of durable
// state at the last applied fold boundary (what scanDelegatedStake reads), or
// false when they are not tracked this run. Loop thread only: folds apply
// their totals on the loop thread too.
func (t *unrootedTail) durableStakeTotals() (map[solana.PublicKey]voteDelegation, bool) {
	if t == nil || t.stakeTotals == nil || t.stakeTotals.broken {
		return nil, false
	}
	out := make(map[solana.PublicKey]voteDelegation, len(t.stakeTotals.durable))
	for vote, d := range t.stakeTotals.durable {
		out[vote] = d
	}
	return out, true
}

// recordStakeChange records a replayed slot's change in delegated stake,
// before Add buffers the slot's writes (old records are read as of the
// slot's parent).
func (t *unrootedTail) recordStakeChange(slotCtx *sealevel.SlotCtx, modified []*accounts.Account) {
	if t.stakeTotals == nil {
		return
	}
	readStored := func(key solana.PublicKey) (*accounts.Account, error) {
		acct, err := t.GetAccount(slotCtx.Slot, key)
		if errors.Is(err, accountsdb.ErrNoAccount) {
			return nil, nil
		}
		return acct, err
	}
	indexKeys := global.PendingStakePubkeysForSlot(slotCtx.Slot)
	// The fold also derives keys from these accepted writes. Track the same
	// membership here so saved totals and their index digest remain exact even
	// when speculative execution discarded a pending discovery hint.
	indexKeys = append(indexKeys, foldStakePubkeys([]accounts.SlotDelta{{Delta: modified}})...)
	t.stakeTotals.recordSlot(slotCtx.Slot, slotCtx, modified, indexKeys, readStored)
}

// StateVersion returns the newest slot of the tail (0 after an unwind) and a
// number that changes with every slot added or unwound.
func (t *unrootedTail) StateVersion() (tip uint64, ver uint64) {
	if t == nil {
		return 0, 0
	}
	// Writers are serialized by replay. An unstable snapshot is ineligible
	// for precompute. Returning an odd version invalidates an existing job.
	before := atomic.LoadUint64(&t.version)
	tip = atomic.LoadUint64(&t.tipSlot)
	after := atomic.LoadUint64(&t.version)
	if before != after || after&1 != 0 {
		return 0, after | 1
	}
	return tip, after
}

// Add buffers a replayed slot's writes + bankhash in the overlay; it becomes
// durable only via promote(). Resume context is attached separately (SetContext).
func (t *unrootedTail) Add(slot uint64, delta []*accounts.Account, bankhash []byte) {
	atomic.AddUint64(&t.version, 1)
	t.overlay.Add(slot, delta)
	var slotBankhash [32]byte
	copy(slotBankhash[:], bankhash)
	t.bankhashes[slot] = slotBankhash
	atomic.StoreUint64(&t.tipSlot, slot)
	atomic.AddUint64(&t.version, 1)
}

func (t *unrootedTail) AddPrepared(slot uint64, prepared *accounts.PreparedSlotLayer, bankhash []byte) {
	atomic.AddUint64(&t.version, 1)
	t.overlay.AddPrepared(slot, prepared)
	var slotBankhash [32]byte
	copy(slotBankhash[:], bankhash)
	t.bankhashes[slot] = slotBankhash
	atomic.StoreUint64(&t.tipSlot, slot)
	atomic.AddUint64(&t.version, 1)
}

// SetContext attaches a held slot's end-of-slot resume context and, when
// supplied, its immutable bank-local sysvar snapshot. ctx MUST be deep-copied
// (no pointers into the global SysvarCache); both values are retained until
// promotion. The variadic snapshot preserves compatibility for test/bootstrap
// callers that only exercise durable context persistence; such entries are
// intentionally ineligible for an in-loop fork unwind.
func (t *unrootedTail) SetContext(slot uint64, ctx *state.ResumeContext, bankSysvars ...*sealevel.BankSysvars) {
	t.setContext(slot, ctx, nil, bankSysvars...)
}

func (t *unrootedTail) setContext(slot uint64, ctx *state.ResumeContext, epochs *global.EpochCacheSnapshot, bankSysvars ...*sealevel.BankSysvars) {
	if ctx != nil {
		t.contexts[slot] = ctx
		if epochs == nil {
			epochs = global.CaptureEpochCaches()
		}
		t.epochCaches[slot] = epochs
		delete(t.bankSysvars, slot)
		delete(t.executionBanks, slot)
		if len(bankSysvars) > 0 && bankSysvars[0] != nil {
			t.bankSysvars[slot] = bankSysvars[0]
		}
	}
}

// SetSignatures records a held slot's transactions for account history's
// signature index; it does nothing while history is off.
func (t *unrootedTail) SetSignatures(slot uint64, txs []*solana.Transaction) {
	if hb, ok := t.committer.(historyBankStager); !ok || !hb.HistoryEnabled() {
		return
	}
	p := make([]uint64, len(txs))
	for i, tx := range txs {
		if len(tx.Signatures) > 0 {
			p[i] = history.SignaturePrefix(tx.Signatures[0][:])
		}
	}
	t.sigPrefixes[slot] = p
}

// promote folds full K-slot chunks of the rooted prefix <= through to disk;
// a trailing partial chunk stays in RAM until it fills (or flush() forces it).
// Returns the highest slot now durable and its resume context (nil if none).
func (t *unrootedTail) promote(through uint64) (uint64, *state.ResumeContext, error) {
	return t.promoteChunked(through, false)
}

// flush force-folds everything <= through including the partial trailing
// chunk for epoch-boundary settlement and graceful shutdown.
func (t *unrootedTail) flush(through uint64) (uint64, *state.ResumeContext, error) {
	return t.promoteChunked(through, true)
}

// stageHistory returns what stages account history's bank records, hints and
// signature index for each chunk of a fold made on the replay thread, or nil
// when account history is off. The fold worker does the same in buildFoldJob
// and runFoldJob; without it a forced fold (the flush at an epoch boundary
// and at shutdown) wrote the accounts of its slots to history and nothing
// else, so no query could find a transaction in them or rebuild their bank.
func (t *unrootedTail) stageHistory() func(chunk []accounts.SlotDelta, through uint64) {
	hb, ok := t.committer.(historyBankStager)
	if !ok || !hb.HistoryEnabled() {
		return nil
	}
	root := t.rootContext
	return func(chunk []accounts.SlotDelta, through uint64) {
		bank := foldHistoryBank(chunk, t.contexts, t.sigPrefixes, through, root)
		attachReplayHints(bank)
		hb.StageHistoryBank(bank)
		// The next chunk of the same fold starts after this one's top.
		if top := t.contexts[through]; top != nil {
			root = top
		}
	}
}

func (t *unrootedTail) promoteChunked(through uint64, force bool) (uint64, *state.ResumeContext, error) {
	promotedThrough, err := promoteRootedBatchedWithStakeTotals(t.overlay, through, t.bankhashes, t.contexts, t.committer, t.batchSlots, t.stakeIdxDir, force, t.stakeTotals, t.stageHistory(), t.transactionStatusCheckpointHooks)
	if promotedThrough == 0 {
		return 0, nil, err
	}
	ctx := t.contexts[promotedThrough] // context as of the last rooted slot (read before pruning)
	t.retainRootAnchor(promotedThrough, ctx)
	t.rootedExecutionBank = t.executionBanks[promotedThrough]
	for s := range t.contexts {
		if s <= promotedThrough {
			delete(t.contexts, s)
		}
	}
	for s := range t.sigPrefixes {
		if s <= promotedThrough {
			delete(t.sigPrefixes, s)
		}
	}
	for s := range t.bankSysvars {
		if s <= promotedThrough {
			delete(t.bankSysvars, s)
		}
	}
	for s := range t.executionBanks {
		if s <= promotedThrough {
			delete(t.executionBanks, s)
		}
	}
	return promotedThrough, ctx, err
}

// ── Async promotion ─────────────────────────────────────────────────────────
//
// CommitBatch is the replay loop's only heavy synchronous stall (segment write
// + fsync + index flip, ~hundreds of ms per K-slot chunk). The async promoter
// moves it off the loop: the loop BUILDS an immutable fold job (chunk snapshot
// + marshaled context), a worker goroutine runs the durable part (stake-index
// flush + CommitBatch), and the loop APPLIES the completion on a later
// iteration (PromotePrefix + map pruning + watermark bookkeeping). All
// WorkingSet/map mutation stays on the loop thread — the worker touches only
// its job and the committer.
//
// Safety notes:
// - While a fold is in flight the chunk's overlay layers are retained (reads
//   stay correct: overlay wins over durable) and are immutable. Mutable tail
//   reads clone; the block-parent fast path only borrows values and transaction
//   execution copy-on-writes them. Add only appends new slots, and the
//   fork-switch unwind DRAINS the promoter before evicting (block.go), so
//   EvictFrom can never race the worker's reads.
// - One job in flight at a time; the next chunk builds only after apply, so
//   the alpenglow promotion gate re-checks every span it folds.
// - A completed-but-unapplied fold on exit is identical to the supported
//   "crash after commit, before state-file update" case: RecoverFoldState
//   reconciles the store frontier forward on the next start.
// - A failed durable write halts replay until recovery reconciles its manifest.

// foldJob is an immutable snapshot of one K-slot fold chunk. Account values
// reference immutable retained WorkingSet layers; the layers are not removed
// until this job completes and applies.
type foldJob struct {
	chunk                                  []accounts.SlotDelta
	slotCount                              int
	retainedBytes                          uint64
	through                                uint64
	bankhashes                             map[uint64][32]byte
	ctx                                    *state.ResumeContext
	executionBank                          *ChainTipSnapshot
	stakeTotals                            map[solana.PublicKey]voteDelegation // the totals ctx carries (nil: none)
	ctxJSON                                []byte
	stakeIdxDir                            string
	transactionStatusSnapshot              TransactionStatusSnapshot
	checkpointCaptureTime                  time.Duration
	checkpointEncodeTime                   time.Duration
	checkpointBytes                        int
	installTransactionStatusCheckpoint     func(through uint64, payload []byte) (*state.TransactionStatusCheckpointRef, error)
	afterTransactionStatusCheckpointCommit func(selected *state.TransactionStatusCheckpointRef) error
	historyBank                            *history.BankData // per-slot bank context for account history; nil when off
}

// historyBankStager is the committer side of account history's bank context.
type historyBankStager interface {
	HistoryEnabled() bool
	StageHistoryBank(*history.BankData)
}

func decode32(s string) (out [32]byte, ok bool) {
	b, err := base58.Decode(s)
	if err != nil || len(b) != 32 {
		return out, false
	}
	copy(out[:], b)
	return out, true
}

// foldHistoryBank turns the chunk's per-slot resume contexts into history bank
// records, with the chunk top's heavier context. A context that does not
// decode is left out rather than recorded with zero hashes. The chunk's
// transactions are indexed by signature only when every slot's are known, so
// the index never claims a slot it lacks. root, the context of the durable
// block before the chunk, becomes the base record history keeps when the
// chunk starts a segment.
func foldHistoryBank(chunk []accounts.SlotDelta, contexts map[uint64]*state.ResumeContext, sigPrefixes map[uint64][]uint64, through uint64, root *state.ResumeContext) *history.BankData {
	b := &history.BankData{Signatures: make([]history.SlotSignatures, 0, len(chunk))}
	for _, sd := range chunk {
		p, ok := sigPrefixes[sd.Slot]
		if !ok {
			b.Signatures = nil
			break
		}
		b.Signatures = append(b.Signatures, history.SlotSignatures{Slot: sd.Slot, Prefixes: p})
	}
	for _, sd := range chunk {
		ctx := contexts[sd.Slot]
		if ctx == nil {
			continue
		}
		if r, ok := foldSlotBank(ctx, sd.Slot); ok {
			b.Slots = append(b.Slots, r)
		}
	}
	if ctx := contexts[through]; ctx != nil {
		b.Top = foldChunkBank(ctx, through)
	}
	if root != nil && len(chunk) > 0 && root.Slot < chunk[0].Slot {
		r, ok := foldSlotBank(root, root.Slot)
		if c := foldChunkBank(root, root.Slot); ok && c != nil {
			b.Base = &history.BaseBank{Slot: r, Chunk: *c}
		}
	}
	return b
}

func foldSlotBank(ctx *state.ResumeContext, slot uint64) (history.SlotBank, bool) {
	r := history.SlotBank{Slot: slot, BlockHeight: ctx.BlockHeight, LamportsPerSignature: ctx.LamportsPerSignature,
		PrevLamportsPerSignature: ctx.PrevLamportsPerSig, NumSignatures: ctx.NumSignatures}
	var ok1, ok2 bool
	r.Bankhash, ok1 = decode32(ctx.Bankhash)
	r.Blockhash, ok2 = decode32(ctx.Blockhash)
	return r, ok1 && ok2
}

func foldChunkBank(ctx *state.ResumeContext, through uint64) *history.ChunkBank {
	top := &history.ChunkBank{Slot: through}
	var err error
	if top.AccountsLtHash, err = base64.StdEncoding.DecodeString(ctx.AcctsLtHash); err != nil || len(top.AccountsLtHash) == 0 {
		return nil
	}
	for _, e := range ctx.RecentBlockhashes {
		var f history.BlockhashFee
		var ok bool
		if f.Blockhash, ok = decode32(e.Blockhash); !ok {
			return nil
		}
		f.LamportsPerSignature = e.LamportsPerSignature
		top.RecentBlockhashes = append(top.RecentBlockhashes, f)
	}
	if ctx.EvictedBlockhash != "" {
		var ok bool
		if top.EvictedBlockhash, ok = decode32(ctx.EvictedBlockhash); !ok {
			return nil
		}
	}
	return top
}

type foldResult struct {
	job *foldJob
	err error
}

// buildRewardsCompletionFoldJob puts the entire rewards window in one commit.
// A normal batch cutoff inside that window would leave an active EpochRewards
// checkpoint without the RAM-only spool bookkeeping needed to resume it. The
// retained tail already bounds the size of this once-per-epoch fold.
func (t *unrootedTail) buildRewardsCompletionFoldJob(through uint64) (*foldJob, error) {
	whole := *t
	whole.batchSlots = t.overlay.HeldSlots()
	whole.foldMaxBytes = 0 // the rewards completion checkpoint must stay atomic
	job, err := whole.buildFoldJob(through, true)
	if err != nil {
		return nil, err
	}
	if job == nil || job.through != through {
		return nil, fmt.Errorf("rewards completion bank %d is absent from retained fold prefix", through)
	}
	return job, nil
}

// buildFoldJob snapshots the FIRST fold chunk of the rooted prefix <= through
// (loop thread). force also takes a trailing partial chunk. Returns nil when
// no chunk is ready. A missing chunk-top context is an error — a context-less
// fold manifest would be unrecoverable, so it must not commit. An optional
// hooks overrides the tail's configured hooks, primarily for focused tests.
func (t *unrootedTail) buildFoldJob(through uint64, force bool, hookOverrides ...TransactionStatusCheckpointHooks) (*foldJob, error) {
	hooks, err := resolveTransactionStatusCheckpointHooks(t.transactionStatusCheckpointHooks, hookOverrides)
	if err != nil {
		return nil, err
	}
	// Check chunk eligibility before materializing account-write lists. Replay
	// calls this on every iteration, including skipped slots; a partial batch
	// remains in RAM without rescanning all of its accounts each time.
	chunk := t.overlay.PromotionChunkWithByteLimit(through, t.batchSlots, t.foldMaxBytes, force || t.overMemoryLimit())
	if len(chunk) == 0 {
		return nil, nil
	}
	through = chunk[len(chunk)-1].Slot

	ctx := t.contexts[through]
	if ctx == nil {
		return nil, fmt.Errorf("fold chunk through slot %d: no resume context recorded for chunk-top slot", through)
	}
	ctx = cloneResumeContextForFold(ctx)
	stakeTotals, encodedStakeTotals := t.stakeTotals.encodedThrough(through)
	ctx.DelegatedStake = encodedStakeTotals
	var snapshot TransactionStatusSnapshot
	var captureTime time.Duration
	if hooks.Capture != nil {
		start := time.Now()
		snapshot, err = hooks.Capture(through)
		captureTime = time.Since(start)
		if err != nil {
			return nil, fmt.Errorf("fold chunk through slot %d: capture transaction status checkpoint: %w", through, err)
		}
		if snapshot == nil {
			return nil, fmt.Errorf("fold chunk through slot %d: transaction status checkpoint capture is nil", through)
		}
	}
	bankhashes := make(map[uint64][32]byte, len(chunk))
	var retainedBytes uint64
	for _, sd := range chunk {
		for _, a := range sd.Delta {
			retainedBytes += accounts.RetainedAccountBytes(a)
		}
		if bh, ok := t.bankhashes[sd.Slot]; ok {
			bankhashes[sd.Slot] = bh
		}
	}
	var historyBank *history.BankData
	if hb, ok := t.committer.(historyBankStager); ok && hb.HistoryEnabled() {
		historyBank = foldHistoryBank(chunk, t.contexts, t.sigPrefixes, through, t.rootContext)
		attachReplayHints(historyBank)
	}
	return &foldJob{
		historyBank:                            historyBank,
		chunk:                                  append([]accounts.SlotDelta(nil), chunk...),
		slotCount:                              len(chunk),
		retainedBytes:                          retainedBytes,
		through:                                through,
		bankhashes:                             bankhashes,
		ctx:                                    ctx,
		executionBank:                          t.executionBanks[through],
		stakeTotals:                            stakeTotals,
		stakeIdxDir:                            t.stakeIdxDir,
		transactionStatusSnapshot:              snapshot,
		checkpointCaptureTime:                  captureTime,
		installTransactionStatusCheckpoint:     hooks.Install,
		afterTransactionStatusCheckpointCommit: hooks.AfterCommit,
	}, nil
}

// runFoldJob performs the durable half of a fold (worker-safe: no tail
// state). Stake-index entries flush (fsync'd) BEFORE the batch commit — see
// promoteRootedBatched for why that order is a correctness requirement.
// foldJobTask budgets one background fold: stake-index flush, CommitBatch and
// the transaction-status checkpoint cleanup after it.
var foldJobTask = metrics.Background("replay.fold_job", 2*time.Second)

// foldStakePubkeys makes the durable enumeration index follow the actual
// accepted account writes, independently of speculative execution's pending
// hints. The index is a superset: stale keys are harmless because scans read
// their current account state, but omitting a committed stake account changes
// epoch stake history and rewards.
func foldStakePubkeys(chunk []accounts.SlotDelta) []solana.PublicKey {
	var keys []solana.PublicKey
	for _, delta := range chunk {
		for _, acct := range delta.Delta {
			if acct == nil || acct.Owner != addresses.StakeProgramAddr || acct.Lamports == 0 || len(acct.Data) < 4 {
				continue
			}
			if binary.LittleEndian.Uint32(acct.Data) != sealevel.StakeStateV2StatusUninitialized {
				keys = append(keys, acct.Key)
			}
		}
	}
	return keys
}

func runFoldJob(committer batchCommitter, job *foldJob) (err error) {
	if job == nil {
		return errors.New("fold job has no resume context")
	}
	run := foldJobTask.Start()
	through := job.through
	// Sequential steps of the fold, logged once per fold and in over-budget
	// warnings: checkpoint preparation, stake-index flush, CommitBatch (with its
	// own breakdown) and the checkpoint cleanup after it.
	var prepare, stakeFlush, commit, cleanup time.Duration
	var result accountsdb.BatchCommitResult
	describe := func() string {
		return fmt.Sprintf("fold through slot %d: %d keys, %d MiB | checkpoint_prepare=%s stake_flush=%s commit=%s (%s) cleanup=%s | %s",
			through, result.Keys, result.Bytes>>20, prepare.Round(time.Microsecond), stakeFlush.Round(time.Microsecond),
			commit.Round(time.Microsecond), result.Timings, cleanup.Round(time.Microsecond), result.Writeback)
	}
	defer func() {
		total := run.EndErr(err, describe)
		if err == nil {
			mlog.Log.FileOnlyf("fold timing: total=%s %s", total.Round(time.Microsecond), describe())
		}
	}()
	// The overlay owns the versions until apply. Do not also retain an entire
	// completed batch on the idle worker's stack or its result channel.
	defer func() {
		job.transactionStatusSnapshot = nil
		job.chunk = nil
		job.ctxJSON = nil
	}()
	if job.ctx == nil {
		return errors.New("fold job has no resume context")
	}
	var selectedCheckpoint *state.TransactionStatusCheckpointRef
	step := time.Now()
	if job.installTransactionStatusCheckpoint != nil {
		start := time.Now()
		payload, err := encodeTransactionStatusCheckpoint(job.transactionStatusSnapshot)
		job.checkpointEncodeTime = time.Since(start)
		job.transactionStatusSnapshot = nil
		if err != nil {
			return fmt.Errorf("fold chunk through slot %d: encode transaction status checkpoint: %w", job.through, err)
		}
		job.checkpointBytes = len(payload)
		ref, err := job.installTransactionStatusCheckpoint(job.through, payload)
		if err != nil {
			return fmt.Errorf("fold chunk through slot %d: prepare transaction status checkpoint: %w", job.through, err)
		}
		if err := ValidateTransactionStatusCheckpointRef(ref, job.through); err != nil {
			return fmt.Errorf("fold chunk through slot %d: prepared transaction status checkpoint is invalid: %w", job.through, err)
		}
		refCopy := *ref
		job.ctx.TransactionStatusCheckpoint = &refCopy
		selectedCopy := refCopy
		selectedCheckpoint = &selectedCopy
	}
	ctxJSON, err := json.Marshal(job.ctx)
	if err != nil {
		return fmt.Errorf("fold chunk through slot %d: marshal resume context: %w", job.through, err)
	}
	job.ctxJSON = ctxJSON
	prepare = time.Since(step)

	step = time.Now()
	if job.stakeIdxDir != "" {
		if _, err := global.FlushPendingStakePubkeysThrough(job.stakeIdxDir, job.through, foldStakePubkeys(job.chunk)...); err != nil {
			return fmt.Errorf("fold chunk through slot %d: flush stake index: %w", job.through, err)
		}
	}
	stakeFlush = time.Since(step)
	step = time.Now()
	if hb, ok := committer.(historyBankStager); ok && job.historyBank != nil {
		hb.StageHistoryBank(job.historyBank)
	}
	result, err = committer.CommitBatch(job.chunk, job.through, job.bankhashes, job.ctxJSON)
	commit = time.Since(step)
	if err != nil {
		return fmt.Errorf("fold chunk through slot %d: %w", job.through, err)
	}
	step = time.Now()
	if job.afterTransactionStatusCheckpointCommit != nil {
		if err := job.afterTransactionStatusCheckpointCommit(selectedCheckpoint); err != nil {
			mlog.Log.Warnf("fold chunk through slot %d: transaction status checkpoint cleanup failed after durable commit: %v", job.through, err)
		}
	}
	cleanup = time.Since(step)
	return nil
}

// applyFoldJob applies a completed fold on the loop thread: the overlay drops
// the now-durable prefix and the per-slot maps prune. Returns the rooted
// context (the job snapshot — identical to what the manifest carries).
func (t *unrootedTail) applyFoldJob(job *foldJob) *state.ResumeContext {
	t.retainRootAnchor(job.through, job.ctx)
	t.stakeTotals.commitThrough(job.through, job.stakeTotals)
	t.overlay.PromotePrefix(job.through)
	t.rootedExecutionBank = job.executionBank
	for s := range t.bankhashes {
		if s <= job.through {
			delete(t.bankhashes, s)
		}
	}
	for s := range t.contexts {
		if s <= job.through {
			delete(t.contexts, s)
		}
	}
	for s := range t.sigPrefixes {
		if s <= job.through {
			delete(t.sigPrefixes, s)
		}
	}
	for s := range t.bankSysvars {
		if s <= job.through {
			delete(t.bankSysvars, s)
		}
	}
	for s := range t.executionBanks {
		if s <= job.through {
			delete(t.executionBanks, s)
		}
	}
	return job.ctx
}

// asyncPromoter runs fold jobs on a worker goroutine, one in flight at a time.
// inFlight is loop-thread-owned; jobs/results carry the handoff.
type asyncPromoter struct {
	committer batchCommitter
	jobs      chan *foldJob
	results   chan foldResult
	inFlight  bool
	failure   error // latched until reopen/recovery; never retry a failed durable write in place
	done      chan struct{}

	// Worker busy time, for measuring overlap with replay.
	busyMu    sync.Mutex
	busyTotal time.Duration
	busySince time.Time // zero while idle
}

// busyThrough returns the worker's cumulative busy time up to now.
func (p *asyncPromoter) busyThrough(now time.Time) time.Duration {
	if p == nil {
		return 0
	}
	p.busyMu.Lock()
	defer p.busyMu.Unlock()
	total := p.busyTotal
	if !p.busySince.IsZero() && now.After(p.busySince) {
		total += now.Sub(p.busySince)
	}
	return total
}

func (p *asyncPromoter) setBusy(busy bool) {
	now := time.Now()
	p.busyMu.Lock()
	defer p.busyMu.Unlock()
	if busy {
		p.busySince = now
		return
	}
	if !p.busySince.IsZero() {
		p.busyTotal += now.Sub(p.busySince)
		p.busySince = time.Time{}
	}
}

func newAsyncPromoter(committer batchCommitter) *asyncPromoter {
	p := &asyncPromoter{
		committer: committer,
		jobs:      make(chan *foldJob, 1),
		results:   make(chan foldResult, 1),
		done:      make(chan struct{}),
	}
	go p.run()
	return p
}

func (p *asyncPromoter) run() {
	defer close(p.done)
	for job := range p.jobs {
		start := time.Now()
		p.setBusy(true)
		err := runFoldJob(p.committer, job)
		p.setBusy(false)
		if err == nil {
			mlog.Log.FileOnlyf("async fold: committed %d slots through %d in %s retained_bytes=%d checkpoint_capture=%s checkpoint_encode=%s checkpoint_bytes=%d",
				job.slotCount, job.through, time.Since(start).Round(time.Millisecond), job.retainedBytes,
				job.checkpointCaptureTime, job.checkpointEncodeTime, job.checkpointBytes)
		}
		p.results <- foldResult{job: job, err: err}
	}
}

// enqueue hands a job to the worker (loop thread; requires !inFlight).
func (p *asyncPromoter) enqueue(job *foldJob) error {
	if p.failure != nil {
		return p.failure
	}
	p.jobs <- job
	p.inFlight = true
	return nil
}

// poll returns a completed result without blocking (nil when none / none in
// flight).
func (p *asyncPromoter) poll() *foldResult {
	if !p.inFlight {
		return nil
	}
	select {
	case res := <-p.results:
		p.inFlight = false
		p.failure = res.err
		return &res
	default:
		return nil
	}
}

// drain blocks until the in-flight job (if any) completes and returns it.
// Called before fork unwinds, the shutdown flush, and loop exit — anywhere
// that must not race the worker or needs the durable frontier settled.
func (p *asyncPromoter) drain() *foldResult {
	if !p.inFlight {
		return nil
	}
	res := <-p.results
	p.inFlight = false
	p.failure = res.err
	return &res
}

// stop drains any in-flight job and terminates the worker. The result of a
// drained-but-unapplied fold is intentionally discarded: the store is ahead
// of the state file, which RecoverFoldState reconciles on the next start.
func (p *asyncPromoter) stop() {
	p.drain()
	close(p.jobs)
	<-p.done
}

// unwind drops all held slots >= fromSlot (the execute-on-receipt fork
// switch) and returns the retained resume context and immutable bank-sysvar
// snapshot of the last surviving executed slot so the replay loop can rebuild
// execution state and re-run the certified version. Either result may be nil;
// the caller validates the pair and falls back to rooted-checkpoint re-replay.
// retainedParent reads the prospective parent without mutating any state, so a
// failed context/sysvar validation cannot partially discard the live branch.
func (t *unrootedTail) retainedParent(fromSlot uint64) (*state.ResumeContext, *sealevel.BankSysvars) {
	ctx, sysvars := t.rootContext, t.rootBankSysvars
	if ctx != nil && ctx.Slot >= fromSlot {
		ctx, sysvars = nil, nil
	}
	for slot, candidate := range t.contexts {
		if slot < fromSlot && (ctx == nil || slot > ctx.Slot) {
			ctx, sysvars = candidate, t.bankSysvars[slot]
		}
	}
	return ctx, sysvars
}

func (t *unrootedTail) SetForkState(slot uint64, forkState *replayForkState) {
	t.forkStates[slot] = forkState
}

func (t *unrootedTail) retainedForkState(fromSlot uint64) *replayForkState {
	ctx, _ := t.retainedParent(fromSlot)
	if ctx == nil {
		return nil
	}
	if t.rootContext != nil && ctx.Slot == t.rootContext.Slot {
		return t.rootForkState
	}
	return t.forkStates[ctx.Slot]
}

// retainRootAnchor releases journal history only after the accounts commit has
// succeeded. It retains constant-size parent metadata, not the folded accounts.
func (t *unrootedTail) retainRootAnchor(slot uint64, ctx *state.ResumeContext) {
	t.rootContext = ctx
	t.rootBankSysvars = t.bankSysvars[slot]
	t.rootEpochCaches = t.epochCaches[slot]
	t.rootForkState = t.forkStates[slot]
	global.PruneVoteCacheJournal(slot)
	for held := range t.epochCaches {
		if held <= slot {
			delete(t.epochCaches, held)
			delete(t.forkStates, held)
		}
	}
}

func (t *unrootedTail) unwind(fromSlot uint64) (*state.ResumeContext, *sealevel.BankSysvars) {
	ctx, bankSysvars := t.retainedParent(fromSlot)
	var epochCaches *global.EpochCacheSnapshot
	if ctx != nil {
		if t.rootContext != nil && ctx.Slot == t.rootContext.Slot {
			epochCaches = t.rootEpochCaches
		} else {
			epochCaches = t.epochCaches[ctx.Slot]
		}
	}
	atomic.AddUint64(&t.version, 1)
	atomic.StoreUint64(&t.tipSlot, 0)
	t.overlay.EvictFrom(fromSlot)
	t.stakeTotals.dropFrom(fromSlot)
	// Only replay-owned accepted banks enter the journal and tail. Future
	// leader banks keep vote/stake changes private until their ordered adopt.
	global.RewindVoteCache(fromSlot)
	global.RestoreEpochCaches(epochCaches)
	for slot := range t.bankhashes {
		if slot >= fromSlot {
			global.DropPendingStakePubkeys(slot)
			delete(t.bankhashes, slot)
		}
	}
	for slot := range t.sigPrefixes {
		if slot >= fromSlot {
			delete(t.sigPrefixes, slot)
		}
	}
	for slot := range t.contexts {
		if slot >= fromSlot {
			delete(t.contexts, slot)
			delete(t.bankSysvars, slot)
			delete(t.epochCaches, slot)
			delete(t.forkStates, slot)
		}
	}
	for slot := range t.executionBanks {
		if slot >= fromSlot {
			delete(t.executionBanks, slot)
		}
	}
	atomic.AddUint64(&t.version, 1)
	return ctx, bankSysvars
}

// reserveRewardWindow is called once at the boundary, before distributing any
// partitions, and with zero only after the completion fold becomes durable.
// Distribution starts at boundary block height + 1, so skipped slots do not
// consume this reservation. Normal finality lag still has a bounded allowance.
func (t *unrootedTail) reserveRewardWindow(partitions uint64) {
	t.rewardWindowSlots = 0
	if partitions > 0 {
		t.rewardWindowSlots = safemath.SaturatingAddU64(partitions, 1)
	}
}

func (t *unrootedTail) slotLimit() uint64 {
	if t.haltCap <= 0 {
		return 0
	}
	return safemath.SaturatingAddU64(uint64(t.haltCap), t.rewardWindowSlots)
}

// OverCap enforces both the finite bank allowance and the unchanged byte
// budget, including while an atomic rewards window prevents promotion.
func (t *unrootedTail) OverCap() bool {
	return (t.haltCap > 0 && uint64(t.overlay.HeldSlots()) > t.slotLimit()) || t.overMemoryLimit()
}

func (t *unrootedTail) overMemoryLimit() bool {
	return t.maxBytes > 0 && t.overlay.RetainedBytes() >= t.maxBytes
}

// promoteRootedBatched folds held slots <= through in chunks of batchSlots.
// Each chunk = one CommitBatch (one segment + one fsync + one index flip),
// then the chunk drops from RAM. A trailing partial chunk folds only when
// force is set; otherwise it stays in RAM, so restart re-execution from the
// blockstore is bounded by the chunk size. Crash-safe: an error stops at the
// last fully durable chunk boundary (a failed chunk leaves only an orphan
// segment that recovery GCs).
// safePromoteTarget is the dual-watermark fold target: certificate finality
// clamped by the trailing-verification watermark (only when the verifier is
// required) and never at or beyond a persisted-divergence floor. Promotion is
// driven by this target exceeding the durable watermark, so verified progress
// alone can advance it even when certificate finality is momentarily flat.
func safePromoteTarget(finality uint64, verifierRequired bool, verifiedWatermark, divergenceFloor uint64) uint64 {
	target := finality
	if verifierRequired && verifiedWatermark < target {
		target = verifiedWatermark
	}
	if divergenceFloor > 0 && target >= divergenceFloor {
		target = divergenceFloor - 1
	}
	return target
}

func promoteRootedBatched(
	overlay *accounts.WorkingSet,
	through uint64,
	bankhashes map[uint64][32]byte,
	contexts map[uint64]*state.ResumeContext,
	committer batchCommitter,
	batchSlots int,
	stakeIdxDir string,
	force bool,
	hookOverrides ...TransactionStatusCheckpointHooks,
) (promotedThrough uint64, err error) {
	return promoteRootedBatchedWithStakeTotals(overlay, through, bankhashes, contexts, committer, batchSlots, stakeIdxDir, force, nil, nil, hookOverrides...)
}

// promoteRootedBatchedWithStakeTotals is promoteRootedBatched that also writes
// stakeTotals' totals for each chunk into the chunk's resume context and
// commits them once the chunk is durable.
func promoteRootedBatchedWithStakeTotals(
	overlay *accounts.WorkingSet,
	through uint64,
	bankhashes map[uint64][32]byte,
	contexts map[uint64]*state.ResumeContext,
	committer batchCommitter,
	batchSlots int,
	stakeIdxDir string,
	force bool,
	stakeTotals *stakeTotalsTracker,
	stage func(chunk []accounts.SlotDelta, through uint64),
	hookOverrides ...TransactionStatusCheckpointHooks,
) (promotedThrough uint64, err error) {
	hooks, err := resolveTransactionStatusCheckpointHooks(TransactionStatusCheckpointHooks{}, hookOverrides)
	if err != nil {
		return 0, err
	}
	prefix := overlay.PromotionPrefix(through)
	if len(prefix) == 0 {
		return 0, nil
	}

	for start := 0; start < len(prefix); start += batchSlots {
		end := start + batchSlots
		if end > len(prefix) {
			if !force {
				break // trailing partial chunk stays in RAM
			}
			end = len(prefix)
		}
		chunk := prefix[start:end]
		chunkThrough := chunk[len(chunk)-1].Slot

		chunkBankhashes := make(map[uint64][32]byte, len(chunk))
		for _, sd := range chunk {
			if bh, ok := bankhashes[sd.Slot]; ok {
				chunkBankhashes[sd.Slot] = bh
			}
		}

		// The chunk-top resume context rides in the manifest so the durable
		// watermark + context survive a hard crash without the state file. A
		// missing or unmarshalable context would produce a manifest that
		// recovery cannot resume from — it fatals when the store outruns the
		// state file. Fail the fold here instead of committing an unrecoverable
		// batch; the caller holds the watermark and the slots stay in RAM.
		ctx := contexts[chunkThrough]
		if ctx == nil {
			err = fmt.Errorf("promote chunk through slot %d: no resume context recorded for chunk-top slot", chunkThrough)
			break
		}
		ctx = cloneResumeContextForFold(ctx)
		chunkStakeTotals, encodedStakeTotals := stakeTotals.encodedThrough(chunkThrough)
		ctx.DelegatedStake = encodedStakeTotals
		var selectedCheckpoint *state.TransactionStatusCheckpointRef
		if hooks.Capture != nil {
			snapshot, serr := hooks.Capture(chunkThrough)
			if serr != nil {
				err = fmt.Errorf("promote chunk through slot %d: capture transaction status checkpoint: %w", chunkThrough, serr)
				break
			}
			payload, serr := encodeTransactionStatusCheckpoint(snapshot)
			if serr != nil {
				err = fmt.Errorf("promote chunk through slot %d: encode transaction status checkpoint: %w", chunkThrough, serr)
				break
			}
			ref, perr := hooks.Install(chunkThrough, payload)
			if perr != nil {
				err = fmt.Errorf("promote chunk through slot %d: prepare transaction status checkpoint: %w", chunkThrough, perr)
				break
			}
			if verr := ValidateTransactionStatusCheckpointRef(ref, chunkThrough); verr != nil {
				err = fmt.Errorf("promote chunk through slot %d: prepared transaction status checkpoint is invalid: %w", chunkThrough, verr)
				break
			}
			refCopy := *ref
			ctx.TransactionStatusCheckpoint = &refCopy
			selectedCopy := refCopy
			selectedCheckpoint = &selectedCopy
		}
		ctxJSON, merr := json.Marshal(ctx)
		if merr != nil {
			err = fmt.Errorf("promote chunk through slot %d: marshal resume context: %w", chunkThrough, merr)
			break
		}

		// Stake-index entries for this chunk's slots flush (fsync'd) BEFORE the
		// batch commit: if we crash between the two, the index holds a harmless
		// superset (those slots re-execute and re-enqueue; scans dedup). The
		// reverse order could leave folded slots' stake accounts missing from
		// the index — a subset — which would silently corrupt the epoch-stakes
		// scan. Entries for unfolded slots stay in RAM (branch-scoped).
		if stakeIdxDir != "" {
			if _, ferr := global.FlushPendingStakePubkeysThrough(stakeIdxDir, chunkThrough, foldStakePubkeys(chunk)...); ferr != nil {
				err = fmt.Errorf("promote chunk through slot %d: flush stake index: %w", chunkThrough, ferr)
				break
			}
		}

		if stage != nil {
			stage(chunk, chunkThrough)
		}
		if _, cerr := committer.CommitBatch(chunk, chunkThrough, chunkBankhashes, ctxJSON); cerr != nil {
			err = fmt.Errorf("promote chunk through slot %d: %w", chunkThrough, cerr)
			break
		}
		if hooks.AfterCommit != nil {
			if gcErr := hooks.AfterCommit(selectedCheckpoint); gcErr != nil {
				mlog.Log.Warnf("promote chunk through slot %d: transaction status checkpoint cleanup failed after durable commit: %v", chunkThrough, gcErr)
			}
		}
		// Publish the exact context selected by the committed manifest. The caller
		// returns this context into MithrilState after the overlay apply.
		contexts[chunkThrough] = ctx
		stakeTotals.commitThrough(chunkThrough, chunkStakeTotals)

		overlay.PromotePrefix(chunkThrough)
		for _, sd := range chunk {
			delete(bankhashes, sd.Slot)
		}
		promotedThrough = chunkThrough
	}
	return promotedThrough, err
}

func resolveTransactionStatusCheckpointHooks(configured TransactionStatusCheckpointHooks, overrides []TransactionStatusCheckpointHooks) (TransactionStatusCheckpointHooks, error) {
	if len(overrides) > 1 {
		return TransactionStatusCheckpointHooks{}, fmt.Errorf("at most one transaction status checkpoint hook set may be supplied, got %d", len(overrides))
	}
	if len(overrides) == 1 {
		configured = overrides[0]
	}
	if err := validateTransactionStatusCheckpointHooks(configured); err != nil {
		return TransactionStatusCheckpointHooks{}, err
	}
	return configured, nil
}

func validateTransactionStatusCheckpointHooks(hooks TransactionStatusCheckpointHooks) error {
	if (hooks.Capture == nil) != (hooks.Install == nil) {
		return errors.New("transaction status checkpoint Capture and Install hooks must either both be set or both be nil")
	}
	if hooks.AfterCommit != nil && hooks.Install == nil {
		return errors.New("transaction status checkpoint AfterCommit hook requires Capture and Install hooks")
	}
	return nil
}

func encodeTransactionStatusCheckpoint(snapshot TransactionStatusSnapshot) ([]byte, error) {
	if snapshot == nil {
		return nil, errors.New("transaction status checkpoint capture is nil")
	}
	payload, err := snapshot.MarshalBinary()
	if err != nil {
		return nil, err
	}
	if len(payload) == 0 {
		return nil, errors.New("transaction status checkpoint snapshot is empty")
	}
	return payload, nil
}

func cloneResumeContextForFold(ctx *state.ResumeContext) *state.ResumeContext {
	if ctx == nil {
		return nil
	}
	clone := *ctx
	clone.RecentBlockhashes = append([]state.BlockhashEntry(nil), ctx.RecentBlockhashes...)
	clone.SlotHashes = append([]state.SlotHashEntry(nil), ctx.SlotHashes...)
	if ctx.TransactionCount != nil {
		count := *ctx.TransactionCount
		clone.TransactionCount = &count
	}
	if ctx.TransactionStatusCheckpoint != nil {
		ref := *ctx.TransactionStatusCheckpoint
		clone.TransactionStatusCheckpoint = &ref
	}
	if ctx.DelegatedStake != nil {
		totals := *ctx.DelegatedStake
		clone.DelegatedStake = &totals
	}
	return &clone
}
