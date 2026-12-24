package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/gagliardetto/solana-go"
)

// ErrSignatureIndexIncomplete means the signature was not found, but the
// signature index does not cover the newest folded blocks, so it cannot be
// called absent.
var ErrSignatureIndexIncomplete = errors.New("the signature index does not cover every folded block")

// ErrNoSignatureIndex means this node keeps no account history, and with it
// no signature index.
var ErrNoSignatureIndex = errors.New("this node keeps no signature index")

// locate finds the folded block that holds the transaction. The signature
// index of account history names candidate blocks by the first eight bytes
// of the signature; each is confirmed against the block's own full signature,
// since another signature can share those bytes. A nil block with a nil error
// means no folded block the index covers holds the transaction.
func (q *CheckpointQuerier) locate(ctx context.Context, signature solana.Signature) (block *b.Block, position int, err error) {
	if q == nil || q.DB == nil || q.ShredDir == "" {
		return nil, 0, ErrNoSignatureIndex
	}
	store := q.DB.History()
	if store == nil {
		return nil, 0, ErrNoSignatureIndex
	}
	gen := store.Generation()
	rewindEpoch := q.DB.RewindEpoch()
	candidates, indexedFrom, _, complete, err := store.TransactionsBySignature(signature[:])
	if err != nil {
		return nil, 0, fmt.Errorf("signature index: %w", err)
	}
	complete = complete && signatureIndexReachesBack(store, indexedFrom)
	var unread error
	// Newest first: a block's shreds are likelier to still be here.
	for i := len(candidates) - 1; i >= 0; i-- {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		at := candidates[i]
		packets, err := ReadSpooledSlot(at.Slot, q.ShredDir, q.BlockDir, q.ArchiveDir)
		if err != nil {
			unread = fmt.Errorf("read spooled slot %d: %w", at.Slot, err)
			continue
		}
		block, err := turbine.BlockFromSpooledPackets(at.Slot, packets)
		if err != nil {
			unread = fmt.Errorf("decode spooled slot %d: %w", at.Slot, err)
			continue
		}
		match, err := indexedSignatureMatches(store, block, at.Position, signature, gen)
		if err != nil {
			unread = fmt.Errorf("signature index at slot %d position %d: %w", at.Slot, at.Position, err)
			continue
		}
		if match {
			if store.Generation() != gen || q.DB.RewindEpoch() != rewindEpoch {
				return nil, 0, ErrSignatureIndexIncomplete
			}
			return block, int(at.Position), nil
		}
	}
	if unread != nil {
		// A candidate could not be checked: not a "not found".
		return nil, 0, unread
	}
	if !complete || store.Generation() != gen || q.DB.RewindEpoch() != rewindEpoch {
		return nil, 0, ErrSignatureIndexIncomplete
	}
	return nil, 0, nil
}

// Only a different signature with the same prefix in the folded block
// rules out a candidate. An unreadable candidate is not proof of absence.
func indexedSignatureMatches(store *history.Store, block *b.Block, pos uint32, signature solana.Signature, gen uint64) (bool, error) {
	if uint64(pos) >= uint64(len(block.Transactions)) {
		return false, ErrSignatureIndexIncomplete
	}
	tx := block.Transactions[pos]
	if tx == nil || len(tx.Signatures) == 0 || history.SignaturePrefix(tx.Signatures[0][:]) != history.SignaturePrefix(signature[:]) {
		return false, ErrSignatureIndexIncomplete
	}
	match := tx.Signatures[0] == signature
	bank, err := store.BankAt(block.Slot)
	if store.Generation() != gen {
		return false, ErrSignatureIndexIncomplete
	}
	if match && errors.Is(err, history.ErrNoBank) {
		// Older folds lack bank records. A hit can still be checked by replay.
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if bank.Blockhash == ([32]byte{}) || bank.Blockhash != block.Blockhash {
		return false, ErrSignatureIndexIncomplete
	}
	return match, nil
}

// signatureIndexReachesBack reports whether the signature index, unbroken
// from indexedFrom to the newest fold, starts where account history does. A
// fold recorded without its signatures (one made by a build that did not
// index a forced fold, or whose index file was damaged) leaves the folds
// before it outside that span: a transaction in them would not be found, so
// "no candidate" does not mean "no such transaction".
func signatureIndexReachesBack(store *history.Store, indexedFrom uint64) bool {
	first, _, held := store.Range()
	return !held || indexedFrom <= first
}

// FindTransaction answers for a transaction known only by its signature, by
// executing it again. It returns nil, nil when no folded block the index
// covers holds the transaction.
func (q *CheckpointQuerier) FindTransaction(ctx context.Context, signature solana.Signature) (*TransactionReplay, error) {
	block, position, err := q.locate(ctx, signature)
	if err != nil || block == nil {
		return nil, err
	}
	result, err := q.ReplayTransaction(ctx, block.Slot, signature)
	if result != nil {
		result.Index, result.IndexKnown = position, true
	}
	return result, err
}

// TransactionStatus is where a transaction landed and how it ended.
type TransactionStatus struct {
	Slot uint64
	// Error is the transaction's error as JSON, nil when it succeeded.
	Error json.RawMessage
	// Replayed is set when the outcome was not in the stored hints of the
	// block and the transaction was executed again to get it.
	Replayed bool
}

// FindStatus answers where a transaction landed and whether it failed. The
// outcome is read from the hints the node stored for the block when it has
// them (nothing is executed); otherwise the transaction is replayed. It
// returns nil, nil when no folded block the index covers holds it.
func (q *CheckpointQuerier) FindStatus(ctx context.Context, signature solana.Signature) (*TransactionStatus, error) {
	block, position, err := q.locate(ctx, signature)
	if err != nil || block == nil {
		return nil, err
	}
	if store := q.DB.History(); store != nil && storedHints.store.Load() != store {
		UseStoredReplayHints(store)
	}
	if encoded := storedHints.encodedFor(block.Slot); encoded != nil {
		// The hints name their block: another block at the slot has none.
		blockhash, records, err := DecodeReplayHints(encoded)
		if err == nil && blockhash == block.Blockhash && len(records) == len(block.Transactions) && records[position].Present {
			record := records[position]
			if !record.Failed {
				return &TransactionStatus{Slot: block.Slot}, nil
			}
			if record.Error != nil {
				encodedErr, err := json.Marshal(record.Error)
				if err != nil {
					return nil, err
				}
				return &TransactionStatus{Slot: block.Slot, Error: encodedErr}, nil
			}
		}
	}
	result, err := q.ReplayTransaction(ctx, block.Slot, signature)
	if err != nil {
		return nil, err
	}
	return &TransactionStatus{Slot: result.Slot, Error: result.Error, Replayed: true}, nil
}
