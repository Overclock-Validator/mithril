package replay

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/Overclock-Validator/mithril/pkg/rewardcerts"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
)

// A query for a whole folded block, answered by executing it again.
//
// The block is read from this node's spooled shreds. Its header (height,
// hashes, parent, time and signatures) comes from account history's bank
// records and the clock, with nothing executed. Its transactions' results
// and its rewards come from running the block on the bank account history
// rebuilds for its parent (history_query.go), every transaction in full.
//
// That bank has no running account hash, so the run has no bank hash to
// compare. It is checked against what the node recorded instead: every
// account the run wrote must be byte for byte what account history holds as
// of the block, and every transaction must fail or succeed as its stored
// hint says. A block account history cannot serve, or a run that does not
// match, is answered by the replay from a fold boundary, whose bank hashes
// are compared.

// BlockReplay is a folded block, as read and (when Executed) replayed.
type BlockReplay struct {
	Slot, ParentSlot, BlockHeight uint64
	Blockhash, PreviousBlockhash  [32]byte
	// BlockTime is the block's clock; nil when it could not be read.
	BlockTime           *int64
	NumRewardPartitions uint64
	Signatures          []solana.Signature
	// SignaturesMissing is set on a header (BlockHeader) whose block's
	// shreds the node no longer holds: everything else is answered from
	// account history, the signatures cannot be.
	SignaturesMissing bool

	// Executed is set when the block was run; Rewards and Records are filled
	// only then. Records are in block order, one per transaction.
	Executed bool
	Rewards  []rpc.BlockReward
	Records  []transactionhistory.Record
	// Logs holds each transaction's log messages, in block order. The stored
	// record form has no logs; a replay has them.
	Logs [][]string

	// FromHistory is set when no fold was replayed; HistoryRefused says why
	// account history could not answer when it was asked first.
	FromHistory    bool
	HistoryRefused string
	BlocksReplayed int
	// AccountsChecked and OutcomesChecked count what a run from account
	// history was compared with: accounts it wrote, and stored outcomes.
	AccountsChecked, OutcomesChecked int
	// Queued is the wait behind earlier queries; Setup building the bank;
	// Replay running the block (and the fold before it); Check the
	// comparison with the recorded state.
	Queued, Setup, Replay, Check, Total time.Duration
	// AccountReads is the time the run spent reading accounts as of the
	// block's parent (summed over workers), in ReadCalls calls for
	// AccountsRead accounts. History path only.
	AccountReads            time.Duration
	AccountsRead, ReadCalls int
	// SingleReads is the part of AccountReads made one account at a time,
	// in SingleCalls calls.
	SingleReads time.Duration
	SingleCalls int
}

var errBlockDisagrees = errors.New("a block replayed from account history did not match the recorded state")

func (q *CheckpointQuerier) ready() error {
	if q == nil || q.DB == nil || q.Persisted == nil || q.ShredDir == "" || q.Workers < 1 {
		return errors.New("checkpoint query needs a store, the node's persisted state, a shred directory and workers")
	}
	return nil
}

// readyAt is ready for a question about slot. A slot whose fold is published
// but not committed has left the unfolded tail and is not readable as folded
// for a moment: it is waited for, so that a block the node holds is never
// answered as not available.
func (q *CheckpointQuerier) readyAt(ctx context.Context, slot uint64) error {
	if err := q.ready(); err != nil {
		return err
	}
	return q.DB.AwaitFold(ctx, slot)
}

// folded reports whether the node folded a block at slot: nil when it did,
// ErrNoBlockAtSlot when the folds cover the slot and hold no block there,
// and ErrSlotNotCheckpointed when no fold this node keeps covers it.
func (q *CheckpointQuerier) folded(slot uint64) error {
	boundary, err := q.boundaryBefore(slot)
	if errors.Is(err, ErrSlotNotCheckpointed) {
		// The first fold after a start has no checkpoint before it, but
		// account history may still cover the slot.
		if store := q.DB.History(); store != nil {
			_, bankErr := store.BankAt(slot)
			if bankErr == nil {
				return nil
			}
			if errors.Is(bankErr, history.ErrViewChanged) {
				return ErrSlotNotCheckpointed
			}
			// No bank record is not yet "no block": a fold kept without
			// its bank records has none for real blocks either. The slot
			// was skipped only when the records around it say so.
			if errors.Is(bankErr, history.ErrNoBank) {
				skipped, skipErr := store.Skipped(slot)
				if errors.Is(skipErr, history.ErrViewChanged) {
					return ErrSlotNotCheckpointed
				}
				if skipErr != nil {
					return skipErr
				}
				if skipped {
					return ErrNoBlockAtSlot
				}
			}
		}
	}
	if err != nil {
		return err
	}
	view, err := q.DB.OpenCheckpointView(boundary)
	if err != nil {
		if errors.Is(err, accountsdb.ErrCheckpointExpired) {
			return ErrSlotNotCheckpointed
		}
		return err
	}
	fold, err := view.FoldAfter()
	if err != nil {
		if errors.Is(err, accountsdb.ErrCheckpointExpired) {
			return ErrSlotNotCheckpointed
		}
		return err
	}
	if fold == nil || fold.ThroughSlot < slot {
		return ErrSlotNotCheckpointed
	}
	for _, block := range fold.Bankhashes {
		if block.Slot == slot {
			return nil
		}
	}
	return ErrNoBlockAtSlot
}

func blockSignatures(block *b.Block) []solana.Signature {
	out := make([]solana.Signature, 0, len(block.Transactions))
	for _, tx := range block.Transactions {
		if tx != nil && len(tx.Signatures) > 0 {
			out = append(out, tx.Signatures[0])
		}
	}
	return out
}

// BlockHeader returns the folded block at slot without executing it: no
// rewards and no transaction results. A block account history cannot
// describe is replayed instead (the result then has Executed set).
func (q *CheckpointQuerier) BlockHeader(ctx context.Context, slot uint64) (*BlockReplay, error) {
	return q.blockHeader(ctx, slot, true)
}

// BlockHeaderOnly is BlockHeader without the list of signatures: the block's
// shreds are then neither read nor decoded, and the answer does not depend
// on the node still holding them. The result has SignaturesMissing set.
func (q *CheckpointQuerier) BlockHeaderOnly(ctx context.Context, slot uint64) (*BlockReplay, error) {
	return q.blockHeader(ctx, slot, false)
}

func (q *CheckpointQuerier) blockHeader(ctx context.Context, slot uint64, signatures bool) (*BlockReplay, error) {
	if err := q.readyAt(ctx, slot); err != nil {
		return nil, err
	}
	start := time.Now()
	result, err := q.headerFromHistory(ctx, slot, signatures)
	if err == nil {
		result.Total = time.Since(start)
		return result, nil
	}
	if !errors.Is(err, errHistoryCannotAnswer) || ctx.Err() != nil {
		return nil, err
	}
	return q.ReplayBlock(ctx, slot)
}

func (q *CheckpointQuerier) headerFromHistory(ctx context.Context, slot uint64, wantSignatures bool) (*BlockReplay, error) {
	store := q.DB.History()
	if store == nil {
		return nil, fmt.Errorf("%w: account history is off", errHistoryCannotAnswer)
	}
	// The durable store first, then history: see historyAccounts.
	rewindEpoch := q.DB.RewindEpoch()
	gen := store.Generation()
	view, err := q.newestView()
	if err != nil {
		if errors.Is(err, accountsdb.ErrCheckpointExpired) || q.DB.RewindEpoch() != rewindEpoch || store.Generation() != gen {
			return nil, fmt.Errorf("%w: history view expired or rewound", errHistoryCannotAnswer)
		}
		return nil, err
	}
	if view == nil || view.ThroughSlot() < slot {
		return nil, ErrSlotNotCheckpointed
	}
	target, err := store.BankAt(slot)
	if errors.Is(err, history.ErrNoBank) {
		if err := q.folded(slot); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: no bank record for slot %d", errHistoryCannotAnswer, slot)
	}
	if errors.Is(err, history.ErrViewChanged) || store.Generation() != gen || q.DB.RewindEpoch() != rewindEpoch {
		return nil, fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer)
	}
	if err != nil {
		return nil, err
	}
	if target.Parent == 0 || target.Parent >= slot {
		return nil, fmt.Errorf("%w: bank record of slot %d names no parent", errHistoryCannotAnswer, slot)
	}
	parent, err := store.BankAt(target.Parent)
	if err != nil {
		return nil, fmt.Errorf("%w: bank record of slot %d: %v", errHistoryCannotAnswer, target.Parent, err)
	}
	if err := followsByHeight(parent, target); err != nil {
		return nil, err
	}
	// The header itself is all in account history. Only the list of
	// signatures needs the block's shreds, which the node may no longer
	// hold: the header is still answered, marked as lacking them.
	var signatures []solana.Signature
	signaturesMissing := !wantSignatures
	if wantSignatures {
		packets, err := ReadSpooledSlot(slot, q.ShredDir, q.BlockDir, q.ArchiveDir)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			signaturesMissing = true
		case err != nil:
			return nil, fmt.Errorf("read spooled slot %d: %w", slot, err)
		default:
			block, err := turbine.BlockFromSpooledPackets(slot, packets)
			if err != nil {
				return nil, fmt.Errorf("decode spooled slot %d: %w", slot, err)
			}
			if block.Blockhash != target.Blockhash {
				return nil, fmt.Errorf("%w: the spooled block at slot %d is not the folded one", errHistoryCannotAnswer, slot)
			}
			signatures = blockSignatures(block)
		}
	}
	source := &historyAccounts{store: store, view: view, db: q.DB, gen: gen, rewindEpoch: rewindEpoch}
	clock, err := source.at(ctx, slot, []solana.PublicKey{sealevel.SysvarClockAddr})
	if err != nil {
		return nil, err
	}
	if source.stale() {
		return nil, fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer)
	}
	return &BlockReplay{
		Slot: slot, ParentSlot: target.Parent, BlockHeight: target.BlockHeight,
		Blockhash: target.Blockhash, PreviousBlockhash: parent.Blockhash,
		BlockTime: clockTimeAt(clock[0], slot), Signatures: signatures, SignaturesMissing: signaturesMissing, FromHistory: true,
	}, nil
}

// ReplayBlock executes the folded block at slot again and returns what every
// transaction of it did, with the block's rewards.
func (q *CheckpointQuerier) ReplayBlock(ctx context.Context, slot uint64) (*BlockReplay, error) {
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
	refused := ""
	if result, err := q.blockFromHistory(ctx, slot); err == nil {
		result.Queued, result.Total = queued, time.Since(start)
		return result, nil
	} else {
		if ctx.Err() != nil || errors.Is(err, ErrNoBlockAtSlot) || errors.Is(err, ErrSlotNotCheckpointed) {
			return nil, err
		}
		refused = err.Error()
	}
	result, err := q.blockFromFold(ctx, slot, !q.NoHints)
	if err != nil && !q.NoHints && ctx.Err() == nil && (errors.Is(err, ErrReplayHintsDisagree) || errors.Is(err, errBankHashDiffers)) {
		result, err = q.blockFromFold(ctx, slot, false)
	}
	if err != nil {
		return nil, err
	}
	result.HistoryRefused = refused
	result.Queued, result.Total = queued, time.Since(start)
	return result, nil
}

// fill copies an executed block and its capture into the result.
func (result *BlockReplay) fill(block *b.Block, slotCtx *sealevel.SlotCtx, capture *blockMetadataCapture) error {
	if capture.Err != nil {
		return fmt.Errorf("capture the block: %w", capture.Err)
	}
	if capture.Record == nil || len(capture.Record.Transactions) != len(block.Transactions) {
		return errors.New("the block's capture is incomplete")
	}
	result.Slot, result.ParentSlot, result.BlockHeight = block.Slot, block.ParentSlot, block.BlockHeight
	result.Blockhash, result.PreviousBlockhash = block.Blockhash, block.LastBlockhash
	result.Signatures = blockSignatures(block)
	result.Rewards = append([]rpc.BlockReward(nil), block.Rewards...)
	result.NumRewardPartitions = block.RewardPartitions()
	result.Records = make([]transactionhistory.Record, len(capture.Record.Transactions))
	result.Logs = make([][]string, len(capture.Record.Transactions))
	for i, tx := range capture.Record.Transactions {
		record, err := tx.historyRecord()
		if err != nil {
			return fmt.Errorf("transaction %d: %w", i, err)
		}
		result.Records[i], result.Logs[i] = record, tx.LogMessages
	}
	if acct, err := slotCtx.GetAccountShared(sealevel.SysvarClockAddr); err == nil {
		result.BlockTime = clockTimeAt(acct, block.Slot)
	}
	result.Executed = true
	return nil
}

func (q *CheckpointQuerier) blockFromFold(ctx context.Context, slot uint64, hints bool) (*BlockReplay, error) {
	capture := &blockMetadataCapture{}
	run, err := q.replayFoldTo(ctx, slot, hints, capture, nil, q.blockWorkers())
	if err != nil {
		return nil, err
	}
	result := &BlockReplay{BlocksReplayed: run.blocks, Setup: run.setup, Replay: run.replay}
	if err := result.fill(run.block, run.slotCtx, capture); err != nil {
		return nil, fmt.Errorf("slot %d: %w", slot, err)
	}
	return result, nil
}

// maxVotePrefetch bounds the vote accounts read ahead of a block.
const maxVotePrefetch = 8192

// stakedVoteAccounts lists the vote accounts with stake in the epoch whose
// votes the block at slot rewards, or nil when that is unknown or too many.
func stakedVoteAccounts(schedule *sealevel.SysvarEpochSchedule, slot uint64) []solana.PublicKey {
	rewardSlot, ok := rewardcerts.RewardSlotForLeader(slot)
	if !ok || schedule == nil {
		return nil
	}
	stakes := global.EpochStakes(schedule.GetEpoch(rewardSlot))
	if len(stakes) > maxVotePrefetch {
		return nil
	}
	keys := make([]solana.PublicKey, 0, len(stakes))
	for key, stake := range stakes {
		if stake > 0 {
			keys = append(keys, key)
		}
	}
	return keys
}

// blockWorkers is the parallelism of a whole-block query.
func (q *CheckpointQuerier) blockWorkers() int {
	if q.BlockWorkers > 0 {
		return q.BlockWorkers
	}
	return q.Workers
}

// accountsAtInParts is source.at with the keys split over workers.
func accountsAtInParts(ctx context.Context, source slotAccounts, slot uint64, keys []solana.PublicKey, workers int) ([]*accounts.Account, error) {
	const smallest = 64
	parts := min(workers, len(keys)/smallest)
	if parts < 2 {
		return source.at(ctx, slot, keys)
	}
	out := make([]*accounts.Account, len(keys))
	errs := make([]error, parts)
	var wg sync.WaitGroup
	for p := 0; p < parts; p++ {
		lo, hi := p*len(keys)/parts, (p+1)*len(keys)/parts
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := source.at(ctx, slot, keys[lo:hi])
			if err != nil {
				errs[p] = err
				return
			}
			copy(out[lo:hi], got)
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (q *CheckpointQuerier) blockFromHistory(ctx context.Context, slot uint64) (*BlockReplay, error) {
	start := time.Now()
	from, err := q.startFromHistory(ctx, slot, q.blockWorkers())
	if err != nil {
		if errors.Is(err, errHistoryCannotAnswer) {
			// Not folded, or folded with no block, is the answer itself.
			if exists := q.folded(slot); exists != nil {
				return nil, exists
			}
		}
		return nil, err
	}
	return q.blockFromStart(ctx, from, slot, start)
}

// blockFromStart executes from's block on its bank and checks every account
// the run wrote against the state recorded for the slot.
func (q *CheckpointQuerier) blockFromStart(ctx context.Context, from *historyStart, slot uint64, start time.Time) (*BlockReplay, error) {
	return q.blockFromStartInto(ctx, from, slot, start, &blockMetadataCapture{})
}

// blockFromStartInto is blockFromStart with the caller's capture, which may
// ask for more than the block's metadata.
func (q *CheckpointQuerier) blockFromStartInto(ctx context.Context, from *historyStart, slot uint64, start time.Time, capture *blockMetadataCapture) (*BlockReplay, error) {
	result := &BlockReplay{FromHistory: true, BlocksReplayed: 1, Setup: time.Since(start)}
	replayStart := time.Now()
	// The rebuilt bank has no running account hash, so the bank hash this
	// run computes is not the block's: it is not compared with the footer.
	from.block.PrivateNoBankhash = true
	// Each block credits vote rewards to the validators that voted, reading
	// their vote accounts one at a time. The staked vote accounts of the
	// epoch are a superset: read them in one batch first.
	if err := from.replay.tail.read(ctx, stakedVoteAccounts(from.replay.epochSchedule, slot)); err != nil {
		return nil, err
	}
	slotCtx, err := from.replay.next(from.block, capture, nil)
	if err != nil {
		return nil, err
	}
	if from.block.BlockHeight != from.target.BlockHeight {
		return nil, fmt.Errorf("%w: block height %d, recorded %d", errBlockDisagrees, from.block.BlockHeight, from.target.BlockHeight)
	}
	if err := result.fill(from.block, slotCtx, capture); err != nil {
		return nil, fmt.Errorf("slot %d: %w", slot, err)
	}
	result.Replay = time.Since(replayStart)
	tail := from.replay.tail
	result.AccountReads, result.AccountsRead, result.ReadCalls = time.Duration(tail.readNanos.Load()), int(tail.readKeys.Load()), int(tail.readCalls.Load())
	result.SingleReads, result.SingleCalls = time.Duration(tail.singleNanos.Load()), int(tail.singleCalls.Load())

	checkStart := time.Now()
	checked, err := q.checkWrites(ctx, from, slot)
	if err != nil {
		return nil, err
	}
	result.AccountsChecked = checked
	// Every transaction, against the outcome the node stored for it.
	if encoded := storedHints.encodedFor(slot); encoded != nil {
		blockhash, hints, err := DecodeReplayHints(encoded)
		if err == nil && blockhash == from.block.Blockhash && len(hints) == len(result.Records) {
			for i, hint := range hints {
				if !hint.Present {
					continue
				}
				recordErr := capture.Record.Transactions[i].Error
				failed := len(recordErr) > 0 && string(recordErr) != "null"
				if failed != hint.Failed {
					return nil, fmt.Errorf("%w: transaction %d of slot %d failed=%t, recorded %t", errBlockDisagrees, i, slot, failed, hint.Failed)
				}
				result.OutcomesChecked++
			}
		}
	}
	result.Check = time.Since(checkStart)
	return result, nil
}

// checkWrites compares every account a run of from's block wrote with the
// state recorded for the slot, and returns how many it compared.
func (q *CheckpointQuerier) checkWrites(ctx context.Context, from *historyStart, slot uint64) (int, error) {
	var keys []solana.PublicKey
	var wrote []*accounts.Account
	from.replay.tail.overlay.RangeVersions(func(at uint64, acct *accounts.Account) {
		if at == slot && acct != nil {
			keys = append(keys, acct.Key)
			wrote = append(wrote, acct)
		}
	})
	if len(keys) == 0 && len(from.block.Transactions) > 0 {
		return 0, fmt.Errorf("%w: the run of slot %d left no accounts to compare", errBlockDisagrees, slot)
	}
	recorded, err := accountsAtInParts(ctx, from.source, slot, keys, q.blockWorkers())
	if err != nil {
		return 0, err
	}
	for i, key := range keys {
		if !sameAccountState(wrote[i], recorded[i]) {
			return 0, fmt.Errorf("%w: %s at slot %d", errBlockDisagrees, key, slot)
		}
	}
	return len(keys), nil
}

// followsByHeight checks that next is the block right after prev: a bank
// record written after a fold kept without its bank records could name the
// block before that fold as its parent, and nothing may be answered from, or
// executed on, a parent that is not the block's own.
func followsByHeight(prev, next history.SlotBank) error {
	if prev.BlockHeight+1 != next.BlockHeight {
		return fmt.Errorf("%w: the bank record of slot %d (height %d) names slot %d (height %d) as its parent, which is not the block before it",
			errHistoryCannotAnswer, next.Slot, next.BlockHeight, prev.Slot, prev.BlockHeight)
	}
	return nil
}
