package rpcserver

import (
	"context"
	"errors"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/blockhistory"
)

// blockLister lists the blocks a TransactionReplayer can answer for. A node
// that stores no block history answers getBlocks, getBlocksWithLimit,
// getFirstAvailableBlock and minimumLedgerSlot from it, so that they agree
// with what its getBlock serves.
type blockLister interface {
	FoldedBlocks(ctx context.Context, from, to uint64) ([]uint64, error)
	FirstHeldBlock(ctx context.Context) (uint64, bool, error)
	// FoldedThrough is the last slot account history covers.
	FoldedThrough() (uint64, bool)
}

func (server *RpcServer) replayedBlockLister() blockLister {
	if server.blockHistory != nil || server.transactionReplayer == nil {
		return nil
	}
	lister, _ := server.transactionReplayer.(blockLister)
	return lister
}

// A fold records account history before committing the account store and
// publishing its root. The history writer's position is not a finalized tip.
func (server *RpcServer) publishedFoldedTip(lister blockLister) (uint64, bool) {
	root := server.rootedBank.Load()
	db := server.acctsDb
	if root == nil || db == nil || db.AccountStateUncertain() || root.Slot > db.DurableThrough() {
		return 0, false
	}
	through, ok := lister.FoldedThrough()
	return root.Slot, ok && through >= root.Slot
}

// unfoldedBlocks lists the finalized blocks that are not folded yet, oldest
// first. covered is the slot they start after: every block above it, up to
// the finalized tip, is listed.
//
// On a node that has published no finalized bank yet, folded blocks are all
// there is.
func (server *RpcServer) unfoldedBlocks(ctx context.Context, lister blockLister) (slots []uint64, covered, tip uint64, err error) {
	err = server.bankViews.Do(ctx, bankview.Finalized, 0, func(r *bankview.Read) error {
		slots, tip, covered = nil, r.View.Slot, r.DurableSlot()
		for at := r.View; at.Slot > covered; {
			if !at.Replayable { // A snapshot root is not an unfolded block.
				if at == r.View {
					return bankview.ErrNotReady
				}
				covered = at.Slot
				break
			}
			slots = append(slots, at.Slot)
			parent, _, ok := r.ViewAtSlot(at.ParentSlot)
			if !ok {
				if at.ParentSlot > covered {
					// Blocks between it and the durable one are not retained.
					covered = at.Slot - 1
				}
				break
			}
			at = parent
		}
		return nil
	})
	if errors.Is(err, bankview.ErrNotReady) {
		if through, ok := server.publishedFoldedTip(lister); ok {
			return nil, through, through, nil
		}
	}
	for i, j := 0, len(slots)-1; i < j; i, j = i+1, j-1 {
		slots[i], slots[j] = slots[j], slots[i]
	}
	return slots, covered, tip, err
}

// replayedBlocks lists the finalized blocks from start through last, with the
// finalized tip the answer was read at.
func (server *RpcServer) replayedBlocks(ctx context.Context, lister blockLister, start, last uint64, config blocksConfig) ([]uint64, uint64, error) {
	var slots []uint64
	var tip uint64
	err := server.readReplaySlot(start, func() (err error) {
		slots, tip, err = server.readReplayedBlocks(ctx, lister, start, last, config)
		return err
	})
	if err != nil {
		return nil, 0, err
	}
	return slots, tip, nil
}

func (server *RpcServer) readReplayedBlocks(ctx context.Context, lister blockLister, start, last uint64, config blocksConfig) ([]uint64, uint64, error) {
	// The tail before account history: a block folded in between is then in
	// both, and is dropped from the tail's part by covered.
	tail, covered, tip, err := server.unfoldedBlocks(ctx, lister)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, 0, ctxErr
		}
		return nil, 0, &BlockNotAvailableError{Slot: start}
	}
	if config.MinContextSlot != nil && tip < *config.MinContextSlot {
		return nil, 0, &MinContextSlotNotReachedError{ContextSlot: tip}
	}
	if config.hasLimit && config.limit == 0 {
		return []uint64{}, tip, nil
	}
	last = min(last, tip)
	if start > last {
		return []uint64{}, tip, nil
	}
	if last-start > blockhistory.MaxBlocksRange {
		return nil, 0, &InvalidParamsError{Message: "slot range too large; max 500000"}
	}
	slots := []uint64{}
	if start <= covered {
		end := min(last, covered)
		if pager, ok := lister.(interface {
			FoldedBlocksLimit(context.Context, uint64, uint64, uint64) ([]uint64, error)
		}); ok && config.limit != 0 {
			slots, err = pager.FoldedBlocksLimit(ctx, start, end, config.limit)
		} else {
			slots, err = lister.FoldedBlocks(ctx, start, end)
		}
		if err != nil {
			return nil, 0, replayedBlockRPCError(ctx, start, err)
		}
		if config.limit != 0 && uint64(len(slots)) >= config.limit {
			return slots[:config.limit], tip, nil
		}
	}
	for _, slot := range tail {
		if slot > covered && slot >= start && slot <= last {
			slots = append(slots, slot)
			if uint64(len(slots)) == config.limit {
				break
			}
		}
	}
	return slots, tip, nil
}

// firstReplayedBlock is the first block getBlock serves whole.
func (server *RpcServer) firstReplayedBlock(ctx context.Context, lister blockLister) (slot uint64, err error) {
	err = server.outsideRecoveryGate(func() (err error) {
		var ok bool
		slot, ok, err = lister.FirstHeldBlock(ctx)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return replayUnavailable(err)
		}
		if !ok {
			return errors.New("node has no retained block history")
		}
		if final, _, err := server.bankViews.Current(bankview.Finalized); err == nil && final.Replayable {
			if slot <= final.Slot {
				return nil
			}
		} else if through, published := server.publishedFoldedTip(lister); published && slot <= through {
			return nil
		}
		return blockhistory.ErrNotAvailable
	})
	if err != nil {
		return 0, err
	}
	return slot, nil
}
