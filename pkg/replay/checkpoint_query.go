package replay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

// A query for what one transaction did, answered by replaying privately from
// the fold boundary before its slot up to and including its block.
//
// The blocks before the target run with this node's stored hints where it has
// them. The target block runs in full for the target transaction (a recorded
// failure is executed so its real error and logs come back) and its metadata
// is captured. Every replayed block's bank hash is compared with the one the
// node recorded; a result is returned only if all of them match. If a hinted
// replay disagrees anywhere, the query runs again without hints.

var (
	// ErrSlotNotCheckpointed means the slot is newer than the last fold or
	// older than the oldest fold boundary still kept.
	ErrSlotNotCheckpointed = errors.New("the slot is not inside a fold this node can replay from")
	// ErrNoBlockAtSlot means the node recorded no block at the slot.
	ErrNoBlockAtSlot = errors.New("this node recorded no block at the slot")
	// ErrTransactionNotInBlock means the block does not hold the signature.
	ErrTransactionNotInBlock = errors.New("the block at the slot does not contain the transaction")
)

// CheckpointQuerier answers transaction queries from fold checkpoints and
// this node's spooled shreds.
type CheckpointQuerier struct {
	DB        *accountsdb.AccountsDb
	Persisted *state.MithrilState
	firstHeld firstHeld

	// ShredDir holds the spooled shred files of the slots to replay.
	ShredDir string
	// BlockDir, when set, holds the shred files of slots the spool has
	// already dropped: the node's kept blocks. A slot missing from ShredDir
	// is read from here.
	BlockDir string
	// ArchiveDir, when set, holds older slots in compact form (data shreds
	// only, compressed), read when neither of the others has the slot.
	ArchiveDir string
	// Workers is the transaction parallelism of the private replay. A node
	// answering RPC queries beside its own replay should use 1, so queries
	// never take more than one core from it.
	Workers int
	// BlockWorkers is the parallelism of a whole-block query (ReplayBlock):
	// its execution and its comparison with account history. Zero means
	// Workers.
	BlockWorkers int
	// NoHints replays every block as declared instead of using replay hints.
	NoHints bool
	// KeepFolds, when above zero, keeps that many most recently queried
	// folds replayed in memory (FoldReplay). The first query in a fold then
	// replays the whole fold; later ones execute only their own block.
	KeepFolds int

	// ConcurrentReplays is how many queries that execute (a transaction, a
	// whole block) may run side by side. Zero or one means one at a time:
	// queries then queue, and together use no more than Workers cores (a
	// whole block BlockWorkers). Each further one can take that many more
	// cores from the node's own replay while it runs.
	ConcurrentReplays int

	// PrefixLogMB bounds the memory of the blocks kept for simulating inside
	// them (block_writes.go): what every transaction of a block wrote, so a
	// position in it is a lookup. Zero means defaultPrefixLogMB; below zero
	// keeps none, and every such simulation runs its cone.
	PrefixLogMB int
	// NoPrefixNeighbors keeps only the blocks asked about, not also the
	// block before and the block after each.
	NoPrefixNeighbors bool
	prefixLogs        prefixLogs

	kept keptFolds
	// turn admits ConcurrentReplays queries at a time; the rest queue.
	turnOnce sync.Once
	turn     chan struct{}
	// epochFeatures caches decoded feature gate state per epoch
	// (history_query.go).
	featuresMu          sync.Mutex
	featureKeys         []solana.PublicKey
	featureHistoryStore *history.Store
	featureHistoryGen   uint64
	featureRewindEpoch  uint64
	epochFeatures       map[uint64]*cachedEpochFeatures
	// epochStakes caches the decoded epoch stakes per stake generation
	// (epoch+1), used only while the persisted bytes are still the same.
	stakesMu    sync.Mutex
	epochStakes map[uint64]cachedEpochStakes
	// newest is the view of the durable store at its newest fold boundary,
	// kept while the store's committed state is at newestVersion
	// (newestView).
	newestMu      sync.Mutex
	newest        *accountsdb.CheckpointView
	newestVersion uint64
}

type activatedFeatureGate struct {
	gate        features.FeatureGate
	activatedAt uint64
}

type cachedEpochFeatures struct {
	settledKeys  []solana.PublicKey
	settledAccts []*accounts.Account
	activated    []activatedFeatureGate
}

type cachedEpochStakes struct {
	raw  []byte
	snap epochstakes.Snapshot
}

// takeTurn waits for one of the querier's execution turns; endTurn gives it
// back. The turns limit how much of the machine queries take, not what they
// may touch: everything queries share is guarded by its own lock.
func (q *CheckpointQuerier) takeTurn(ctx context.Context) error {
	q.turnOnce.Do(func() { q.turn = make(chan struct{}, max(1, q.ConcurrentReplays)) })
	select {
	case q.turn <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *CheckpointQuerier) endTurn() { <-q.turn }

// HistorySetup is where the time before execution goes in a query answered
// from account history.
type HistorySetup struct {
	// View is opening the durable store at its newest fold boundary; Records
	// reading the bank records of the block and its parent; Block reading and
	// decoding the block from its shreds; Queue rebuilding the blockhash
	// queue and reading the clock and slot hashes; BankAccounts reading the
	// sysvar and feature accounts; Bank building the bank from them.
	View, Records, Block, Queue, BankAccounts, Features, Bank time.Duration
}

// TransactionReplay is what a transaction did, as replayed.
type TransactionReplay struct {
	Slot      uint64
	Signature solana.Signature
	// Boundary is the fold boundary the replay started from.
	Boundary uint64
	// BlocksReplayed counts the blocks executed, the target's included.
	BlocksReplayed int

	Fee                  uint64
	Error                json.RawMessage // nil when the transaction succeeded
	ComputeUnitsConsumed uint64
	AccountKeys          []solana.PublicKey
	PreBalances          []uint64
	PostBalances         []uint64
	LogMessages          []string
	InnerInstructions    []InnerInstructionsList
	ReturnData           *TransactionReturnData
	// Index is the original block position when IndexKnown, including zero.
	Index      int
	IndexKnown bool
	// Cone lists the block's transactions that ran to produce the answer (the target
	// last), and PostAccounts the accounts the target changed, as it left
	// them. Filled by ReplayBlockTransaction only.
	Cone         []int
	PostAccounts []ReplayedAccount
	// Record is the answer in the form transaction history stores and
	// getTransaction encodes; RecordErr says why there is none.
	Record    transactionhistory.Record
	RecordErr error
	// BlockTime is the block's clock, when the replay had it at hand.
	BlockTime *int64

	// FromKeptFold is set when the answer came from a fold kept in memory;
	// BuiltFold when this query was the one that replayed and kept it.
	FromKeptFold, BuiltFold bool
	// FromHistory is set when the bank and the accounts came from account
	// history, with no fold replayed (history_query.go).
	FromHistory bool
	// HistorySetup splits Setup for an answer from account history, and
	// HistoryExecute is the part of Replay spent running the cone (the rest
	// is the comparison with the recorded state).
	HistorySetup   HistorySetup
	HistoryExecute time.Duration
	// ConeLoad is resolving lookups and loading the cone's accounts and the
	// bank's sysvars inside the block; ConeLoop running the transactions.
	ConeLoad, ConeLoop time.Duration
	// ConeLookups is the part of ConeLoad spent resolving the block's address
	// lookups; ConeBatch the part reading the cone's ConeAccounts accounts.
	ConeLookups, ConeBatch time.Duration
	ConeAccounts           int
	// FromCone is set when only the transaction's cone inside its block was
	// executed and checked against the recorded state; ConeFellBack when
	// that was tried, did not reproduce it, and the whole block answered.
	FromCone, ConeFellBack bool
	// BlockTransactions counts the block's transactions; ConeExecuted the
	// ones a cone replay executed in full, the target included; ConeSkipped
	// the recorded failures in the cone, whose fee alone was applied.
	BlockTransactions, ConeExecuted, ConeSkipped int
	// ConeUnchecked counts the accounts the target wrote that were not
	// compared with the recorded state because the block changes them after
	// its transactions (fees, vote rewards, the incinerator).
	ConeUnchecked int
	// ConeUncheckedDiffer lists the ones the block did change, each with
	// why it was left out.
	ConeUncheckedDiffer []string
	// KeptFoldBytes estimates the memory the kept fold holds.
	KeptFoldBytes uint64
	// UsedHints reports whether stored hints sped the replay up; FellBack is
	// set when a hinted attempt disagreed and the query ran again without.
	UsedHints, FellBack bool
	// Queued is the wait behind earlier queries; Setup is opening the
	// checkpoint and building the starting bank; Replay is executing the
	// blocks; Total is the whole query, the wait included.
	Queued, Setup, Replay, Total time.Duration
}

// ReplayTransaction replays up to the transaction's block and returns what it
// did there.
func (q *CheckpointQuerier) ReplayTransaction(ctx context.Context, slot uint64, signature solana.Signature) (*TransactionReplay, error) {
	if err := q.readyAt(ctx, slot); err != nil {
		return nil, err
	}
	start := time.Now()
	if err := q.takeTurn(ctx); err != nil {
		return nil, err
	}
	defer q.endTurn()
	queued := time.Since(start)
	if store := q.DB.History(); store != nil && storedHints.store.Load() != store {
		UseStoredReplayHints(store)
	}
	if !q.NoHints {
		// Account history first: nothing is replayed before the block. It
		// declines whatever it cannot serve, and a result it cannot
		// reproduce is answered by the replay from a fold boundary below.
		result, err := q.attemptHistory(ctx, slot, signature)
		if err == nil {
			result.Queued, result.Total = queued, time.Since(start)
			return result, nil
		}
		if errors.Is(err, ErrTransactionNotInBlock) || ctx.Err() != nil {
			return nil, err
		}
		// The fold replay that answers instead takes seconds, not
		// milliseconds: say why, so a slow query can be explained.
		mlog.Log.FileOnlyf("transaction query: slot %d %s not answered from account history, replaying its fold: %v", slot, signature, err)
	}
	attempt := q.attempt
	if q.KeepFolds > 0 {
		attempt = q.attemptKept
	}
	result, err := attempt(ctx, slot, signature, !q.NoHints)
	if err != nil && !q.NoHints && ctx.Err() == nil && (errors.Is(err, ErrReplayHintsDisagree) || errors.Is(err, errBankHashDiffers)) {
		// Without hints, and without a kept fold a hinted replay built.
		result, err = q.attempt(ctx, slot, signature, false)
		if result != nil {
			result.FellBack = true
		}
	}
	if result != nil {
		result.Queued, result.Total = queued, time.Since(start)
	}
	return result, err
}

var errBankHashDiffers = errors.New("a replayed block's bank hash differs from the recorded one")

// boundaryBefore returns the latest fold boundary before slot.
func (q *CheckpointQuerier) boundaryBefore(slot uint64) (uint64, error) {
	boundaries, err := q.DB.CheckpointBoundaries()
	if err != nil {
		return 0, err
	}
	at := sort.Search(len(boundaries), func(i int) bool { return boundaries[i] >= slot })
	if at == 0 {
		return 0, ErrSlotNotCheckpointed
	}
	return boundaries[at-1], nil
}

// attemptKept answers from the kept replay of the slot's fold, building it
// first if this is the fold's first query.
func (q *CheckpointQuerier) attemptKept(ctx context.Context, slot uint64, signature solana.Signature, hints bool) (*TransactionReplay, error) {
	boundary, err := q.boundaryBefore(slot)
	if err != nil {
		return nil, err
	}
	epoch := q.DB.RewindEpoch()
	fold, built, err := q.kept.get(epoch, boundary, q.KeepFolds, func() (*FoldReplay, error) {
		f, err := q.buildFold(ctx, boundary, hints)
		if err != nil {
			return nil, err
		}
		if q.DB.RewindEpoch() != epoch {
			return nil, ErrSlotNotCheckpointed
		}
		return f, nil
	})
	if err != nil {
		return nil, err
	}
	if len(fold.slots) == 0 || fold.slots[len(fold.slots)-1] < slot {
		return nil, ErrSlotNotCheckpointed
	}
	result, err := fold.transaction(ctx, q, slot, signature, hints)
	if err != nil {
		if errors.Is(err, accountsdb.ErrCheckpointExpired) || errors.Is(err, ErrSlotNotCheckpointed) {
			q.kept.evict(epoch, boundary, fold)
			return nil, ErrSlotNotCheckpointed
		}
		if q.DB.RewindEpoch() != epoch {
			return nil, ErrSlotNotCheckpointed
		}
		return nil, err
	}
	if q.DB.RewindEpoch() != epoch {
		return nil, ErrSlotNotCheckpointed
	}
	if result != nil {
		result.BuiltFold, result.KeptFoldBytes = built, fold.Bytes
	}
	return result, nil
}

// take copies the captured transaction into the result.
func (result *TransactionReplay) take(capture *blockMetadataCapture) error {
	if capture.Err != nil {
		return fmt.Errorf("capture the transaction: %w", capture.Err)
	}
	if capture.Record == nil || len(capture.Record.Transactions) == 0 {
		return ErrTransactionNotInBlock
	}
	record := capture.Record.Transactions[0]
	result.Fee, result.ComputeUnitsConsumed = record.Fee, record.ComputeUnitsConsumed
	if len(record.Error) > 0 && string(record.Error) != "null" {
		result.Error = record.Error
	}
	result.AccountKeys, result.PreBalances, result.PostBalances = record.AccountKeys, record.PreBalances, record.PostBalances
	result.LogMessages, result.InnerInstructions, result.ReturnData = record.LogMessages, record.InnerInstructions, record.ReturnData
	result.Record, result.RecordErr = record.historyRecord()
	return nil
}

// stamp records the block's time from the clock the replay left.
func (result *TransactionReplay) stamp(slotCtx *sealevel.SlotCtx) {
	if slotCtx == nil {
		return
	}
	acct, err := slotCtx.GetAccountShared(sealevel.SysvarClockAddr)
	if err != nil {
		return
	}
	result.BlockTime = clockTimeAt(acct, result.Slot)
}

// clockTimeAt returns the time in a Clock sysvar account, if it is the clock
// of slot.
func clockTimeAt(acct *accounts.Account, slot uint64) *int64 {
	if acct == nil {
		return nil
	}
	var clock sealevel.SysvarClock
	if clock.UnmarshalWithDecoder(bin.NewBinDecoder(acct.Data)) != nil || clock.Slot != slot {
		return nil
	}
	return &clock.UnixTimestamp
}

func (q *CheckpointQuerier) attempt(ctx context.Context, slot uint64, signature solana.Signature, hints bool) (*TransactionReplay, error) {
	run, err := q.replayFoldTo(ctx, slot, hints, &blockMetadataCapture{watch: watchSignature(signature)}, &signature, q.Workers)
	if err != nil {
		return nil, err
	}
	result := &TransactionReplay{Slot: slot, Signature: signature, Boundary: run.boundary, BlocksReplayed: run.blocks}
	if err := result.take(run.capture); err != nil {
		return nil, fmt.Errorf("slot %d: %w", slot, err)
	}
	result.stamp(run.slotCtx)
	result.Setup, result.Replay, result.UsedHints = run.setup, run.replay, run.usedHints
	return result, nil
}

// foldRun is a replay from a fold boundary up to and including one block.
type foldRun struct {
	boundary      uint64
	blocks        int
	usedHints     bool
	setup, replay time.Duration
	// block and slotCtx are the last block and the bank it left; capture is
	// what was captured in it.
	block   *b.Block
	slotCtx *sealevel.SlotCtx
	capture *blockMetadataCapture
}

// replayFoldTo replays from the fold boundary before slot up to the block at
// slot, comparing every bank hash with the recorded one. The last block runs
// with capture. With execute set, that transaction of it runs in full even if
// it is a recorded failure; with execute nil, the whole last block runs as
// declared, without hints.
func (q *CheckpointQuerier) replayFoldTo(ctx context.Context, slot uint64, hints bool, capture *blockMetadataCapture, execute *solana.Signature, workers int) (*foldRun, error) {
	start := time.Now()
	boundary, err := q.boundaryBefore(slot)
	if err != nil {
		return nil, err
	}
	view, err := q.DB.OpenCheckpointView(boundary)
	if err != nil {
		if errors.Is(err, accountsdb.ErrCheckpointExpired) {
			return nil, ErrSlotNotCheckpointed
		}
		return nil, err
	}
	fold, err := view.FoldAfter()
	if err != nil {
		if errors.Is(err, accountsdb.ErrCheckpointExpired) {
			return nil, ErrSlotNotCheckpointed
		}
		return nil, err
	}
	if fold == nil || fold.ThroughSlot < slot {
		return nil, ErrSlotNotCheckpointed
	}
	var slots []uint64
	var recorded [][32]byte
	found := false
	for _, block := range fold.Bankhashes {
		if block.Slot > slot {
			break
		}
		slots = append(slots, block.Slot)
		recorded = append(recorded, block.Bankhash)
		found = block.Slot == slot
	}
	if !found {
		return nil, ErrNoBlockAtSlot
	}

	// Decoding the first blocks, warming the fold's changed accounts and
	// building the starting bank overlap. The replay does not wait for the
	// warming: an account it needs first it reads itself.
	work, stop := context.WithCancel(ctx)
	var warming sync.WaitGroup
	var decoded <-chan SpooledBlock
	defer func() {
		stop()
		if decoded != nil {
			for range decoded {
			}
		}
		warming.Wait()
	}()
	decoded = DecodeSpooledBlocksAhead(work, q.ShredDir, slots, spooledDecodeAhead, q.BlockDir, q.ArchiveDir)
	replay, err := NewCheckpointReplay(ctx, q.DB, view, q.Persisted, workers)
	if err != nil {
		if errors.Is(err, accountsdb.ErrCheckpointExpired) {
			return nil, ErrSlotNotCheckpointed
		}
		return nil, err
	}
	replay.UseHints(hints)
	if len(slots) > queryWarmFromBlocks {
		warming.Add(1)
		go func() {
			defer warming.Done()
			replay.tail.warm(work, fold.Keys, queryWarmChunk, queryWarmWorkers)
		}()
	}
	run := &foldRun{boundary: boundary, capture: capture}
	run.setup = time.Since(start)

	replayStart := time.Now()
	for i, blockSlot := range slots {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		next, open := <-decoded
		if !open {
			return nil, ctx.Err()
		}
		if next.Err != nil {
			return nil, next.Err
		}
		var blockCapture *blockMetadataCapture
		var blockExecute *solana.Signature
		if blockSlot == slot {
			blockCapture, blockExecute = capture, execute
			if execute == nil {
				replay.UseHints(false)
			}
		}
		slotCtx, err := replay.next(next.Block, blockCapture, blockExecute)
		if err != nil {
			if errors.Is(err, accountsdb.ErrCheckpointExpired) {
				return nil, ErrSlotNotCheckpointed
			}
			return nil, err
		}
		run.blocks++
		if !bytes.Equal(slotCtx.FinalBankhash, recorded[i][:]) {
			return nil, fmt.Errorf("slot %d: %w", blockSlot, errBankHashDiffers)
		}
		run.block, run.slotCtx = next.Block, slotCtx
	}
	run.replay = time.Since(replayStart)
	run.usedHints = replay.HintedBlocks > 0
	return run, nil
}

const (
	// A query for one of a fold's first blocks touches few of the fold's
	// changed accounts; warming them all would cost more than it saves.
	queryWarmFromBlocks = 8
	queryWarmChunk      = 4096
	queryWarmWorkers    = 2
)
