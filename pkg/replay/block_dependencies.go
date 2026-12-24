package replay

import (
	"context"
	"errors"
	"fmt"
	"time"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

// Inspecting a folded block: what each of its transactions depends on, and
// re-running any one of them.
//
// BlockDependencies executes nothing. It lists every transaction with the
// accounts it declared and the accounts it really changed, from the hints the
// node stored when it replayed the block. Two transactions depend on each
// other when both use an account and at least one changed it; the caller
// builds whatever graph it wants from that.
//
// ReplayBlockTransaction executes one transaction together with the earlier
// transactions of its block it depends on (its cone), on the bank rebuilt
// from account history, and returns what it did and the accounts it left.
// Each call starts from the block's parent state, so calls are independent
// and may be made in any order.

// BlockDependencyTransaction is one transaction of an inspected block.
// Accounts are indices into BlockDependencies.Keys.
type BlockDependencyTransaction struct {
	Signature solana.Signature
	// Recorded is set when the node stored the transaction's outcome. Without
	// it Failed and ComputeUnits are unknown and Changed is every account the
	// transaction declared writable.
	Recorded bool
	Failed   bool
	Error    *ReplayHintError
	// ComputeUnits is the consumed compute rounded down to a thousand.
	ComputeUnits uint64
	Payer        int
	// Programs are the programs of the top-level instructions, in order.
	Programs []int
	// Writable and Readonly are the accounts as the transaction declared
	// them, with address lookups resolved.
	Writable, Readonly []int
	// Changed lists the accounts the transaction really changed: for a
	// success the fee payer and the accounts whose contents differ, for a
	// failure the fee payer and an advanced nonce.
	Changed []int
}

// BlockDependencies is an inspected block.
type BlockDependencies struct {
	Slot, ParentSlot, BlockHeight uint64
	Blockhash                     [32]byte
	Keys                          []solana.PublicKey
	Transactions                  []BlockDependencyTransaction
	Total                         time.Duration
}

// ReplayedAccount is an account as a replayed transaction left it. Data is
// nil unless it was asked for and is no larger than the limit given.
type ReplayedAccount struct {
	Key        solana.PublicKey
	Lamports   uint64
	Owner      solana.PublicKey
	Executable bool
	Space      int
	Data       []byte
}

// errNoHints means the node stored no outcomes for the block.
var errNoHints = errors.New("this node stored no transaction outcomes for the block")

// inspectable prepares the folded block at slot for inspection: its bank
// context, its stored hints, and its address lookups resolved.
func (q *CheckpointQuerier) inspectable(ctx context.Context, slot uint64) (*historyStart, *blockHints, error) {
	if store := q.DB.History(); store != nil && storedHints.store.Load() != store {
		UseStoredReplayHints(store)
	}
	from, err := q.startFromHistory(ctx, slot, 1)
	if err != nil {
		if errors.Is(err, errHistoryCannotAnswer) {
			if exists := q.folded(slot); exists != nil {
				return nil, nil, exists
			}
			return nil, nil, fmt.Errorf("%w: slot %d: %v", ErrSlotNotCheckpointed, slot, err)
		}
		return nil, nil, err
	}
	block, replay := from.block, from.replay
	block.PrivateReplay = true
	block.Epoch = replay.epochSchedule.GetEpoch(block.Slot)
	if block.Epoch != replay.epoch {
		return nil, nil, ErrCheckpointReplayCrossesEpoch
	}
	if err := configureBlockFromParent(block, replay.parent, replay.epochSchedule, false); err != nil {
		return nil, nil, err
	}
	block.LastBlockhash = replay.parent.Blockhash
	block.BlockHeight = replay.blockHeight + 1
	block.Features = replay.parent.Features
	hints := hintsFor(block)
	if hints == nil {
		return nil, nil, fmt.Errorf("%w (slot %d)", errNoHints, slot)
	}
	slotHashes, err := blockSlotHashes(replay.tail, block, replay.parentSysvars)
	if err != nil {
		if errors.Is(err, errHistoryCannotAnswer) {
			return nil, nil, fmt.Errorf("%w: slot %d: %v", ErrSlotNotCheckpointed, slot, err)
		}
		return nil, nil, err
	}
	if err := resolveAddrTableLookups(replay.tail, block, slotHashes); err != nil {
		if errors.Is(err, errHistoryCannotAnswer) {
			return nil, nil, fmt.Errorf("%w: slot %d: %v", ErrSlotNotCheckpointed, slot, err)
		}
		return nil, nil, fmt.Errorf("resolve address lookups of slot %d: %w", slot, err)
	}
	if hints.pending != nil {
		hints.complete(block)
	}
	return from, hints, nil
}

// BlockDependencies describes the folded block at slot without executing it.
func (q *CheckpointQuerier) BlockDependencies(ctx context.Context, slot uint64) (*BlockDependencies, error) {
	if err := q.readyAt(ctx, slot); err != nil {
		return nil, err
	}
	start := time.Now()
	from, hints, err := q.inspectable(ctx, slot)
	if err != nil {
		return nil, err
	}
	block := from.block
	out := &BlockDependencies{Slot: slot, ParentSlot: from.parent.Slot, BlockHeight: from.target.BlockHeight, Blockhash: block.Blockhash,
		Transactions: make([]BlockDependencyTransaction, len(block.Transactions))}
	index := make(map[solana.PublicKey]int, 4*len(block.Transactions))
	key := func(k solana.PublicKey) int {
		if i, ok := index[k]; ok {
			return i
		}
		index[k] = len(out.Keys)
		out.Keys = append(out.Keys, k)
		return len(out.Keys) - 1
	}
	for i, tx := range block.Transactions {
		t := &out.Transactions[i]
		t.Payer = -1
		if tx == nil || len(tx.Signatures) == 0 || len(tx.Message.AccountKeys) == 0 {
			continue
		}
		t.Signature = tx.Signatures[0]
		t.Payer = key(tx.Message.AccountKeys[0])
		for _, instr := range tx.Message.Instructions {
			if int(instr.ProgramIDIndex) < len(tx.Message.AccountKeys) {
				t.Programs = append(t.Programs, key(tx.Message.AccountKeys[instr.ProgramIDIndex]))
			}
		}
		for _, access := range plannerAccountsFromMessage(&tx.Message).accounts {
			if access.writable {
				t.Writable = append(t.Writable, key(access.publicKey))
			} else {
				t.Readonly = append(t.Readonly, key(access.publicKey))
			}
		}
		hint, known := hints.bySig[t.Signature]
		t.Recorded = known
		if known {
			t.Failed, t.Error = hint.failed, hint.err
			if hint.kcu > 0 {
				t.ComputeUnits = uint64(hint.kcu-1) * 1000
			}
		}
		coneWrites(tx, hint, known, func(k solana.PublicKey) { t.Changed = append(t.Changed, key(k)) })
	}
	out.Total = time.Since(start)
	return out, nil
}

// ReplayBlockTransaction executes transaction index of the folded block at
// slot, with the earlier transactions of the block it depends on, and
// returns what it did. maxData, when above zero, also returns the data of
// each account the transaction changed that is no larger than that.
func (q *CheckpointQuerier) ReplayBlockTransaction(ctx context.Context, slot uint64, index int, maxData int) (*TransactionReplay, error) {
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
	from, err := q.startFromHistory(ctx, slot, q.Workers)
	if err != nil {
		if errors.Is(err, errHistoryCannotAnswer) {
			if exists := q.folded(slot); exists != nil {
				return nil, exists
			}
			return nil, fmt.Errorf("%w: slot %d: %v", ErrSlotNotCheckpointed, slot, err)
		}
		return nil, err
	}
	txs := from.block.Transactions
	if index < 0 || index >= len(txs) || txs[index] == nil || len(txs[index].Signatures) == 0 {
		return nil, fmt.Errorf("%w: the block at slot %d has %d transactions", ErrTransactionNotInBlock, slot, len(txs))
	}
	signature := txs[index].Signatures[0]
	result, err := q.coneFromHistory(ctx, from, slot, signature, start, func(slotCtx *sealevel.SlotCtx, block *b.Block, cone *blockCone, result *TransactionReplay) {
		result.Index = cone.index
		for i, chosen := range cone.mask {
			if chosen {
				result.Cone = append(result.Cone, i)
			}
		}
		hints := hintsFor(block)
		if hints == nil {
			return
		}
		if hints.pending != nil {
			hints.complete(block)
		}
		target := block.Transactions[cone.index]
		hint, known := hints.bySig[signature]
		coneWrites(target, hint, known, func(key solana.PublicKey) {
			acct, err := slotCtx.GetAccountShared(key)
			if err != nil || acct == nil {
				result.PostAccounts = append(result.PostAccounts, ReplayedAccount{Key: key})
				return
			}
			left := ReplayedAccount{Key: key, Lamports: acct.Lamports, Owner: acct.Owner, Executable: acct.Executable, Space: len(acct.Data)}
			if maxData > 0 && len(acct.Data) <= maxData {
				left.Data = append([]byte{}, acct.Data...)
			}
			result.PostAccounts = append(result.PostAccounts, left)
		})
	})
	if err != nil {
		if errors.Is(err, errNoHints) {
			return nil, err
		}
		if errors.Is(err, errHistoryCannotAnswer) {
			return nil, fmt.Errorf("%w: slot %d: %v", ErrSlotNotCheckpointed, slot, err)
		}
		return nil, err
	}
	result.Queued, result.Total = queued, time.Since(start)
	return result, nil
}
