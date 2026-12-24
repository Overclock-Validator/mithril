package replay

import (
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

// newBankView captures a completed bank for RPC: scalars and the shared
// feature set only, with no per-account work and nothing that keeps the slot's
// execution state alive.
func newBankView(block *b.Block, slotCtx *sealevel.SlotCtx, transactionCount uint64, replayCtx *ReplayCtx) *bankview.View {
	v := &bankview.View{
		Slot:                block.Slot,
		ParentSlot:          block.ParentSlot,
		BlockHeight:         block.BlockHeight,
		BlockTime:           block.HistoryTime(),
		NumRewardPartitions: block.RewardPartitions(),
		TransactionCount:    transactionCount,
		BlockID:             solana.Hash(block.AlpenglowBlockID),
		HasBlockID:          block.HasAlpenglowBlockID,
		Blockhash:           solana.Hash(slotCtx.Blockhash),
		Features:            slotCtx.Features,
	}
	if len(slotCtx.FinalBankhash) == 32 {
		v.Bankhash = solana.HashFromBytes(slotCtx.FinalBankhash)
		// Ordered replay has applied rewards but deducts the burn only after
		// publication. A failed subtraction invalidates this fork's descendants.
		if slotCtx.Slot == block.Slot && !block.PrivateReplay && !slotCtx.PrivateReplay && !block.IsSkipped {
			if total, known := replayCtx.postBurnCapitalization(slotCtx); known {
				v.Capitalization, v.CapitalizationKnown = total, true
			}
		}
	}
	if slotCtx.FeeRateGovernor != nil {
		v.LamportsPerSignature = slotCtx.FeeRateGovernor.LamportsPerSignature
		v.FeeRateGovernor = *slotCtx.FeeRateGovernor
	}
	v.LatestEvictedBlockhash = solana.Hash(slotCtx.LatestEvictedBlockhash)
	v.EpochStakes = slotCtx.VoteAccts
	v.TotalEpochStake = slotCtx.TotalEpochStake
	v.Replayable, v.NumSignatures = true, slotCtx.NumSignatures
	if publishViewSignatures.Load() {
		prefixes := make([]uint64, len(block.Transactions))
		for i, tx := range block.Transactions {
			if tx != nil && len(tx.Signatures) > 0 {
				prefixes[i] = bankview.SignaturePrefix(tx.Signatures[0][:])
			}
		}
		v.SignaturePrefixes = prefixes
	}
	return v
}

// publishViewSignatures makes each published bank list its block's
// signature prefixes, for queries about finalized blocks that are not folded
// yet. Off by default: it is one small allocation per block on the replay
// thread, wanted only by a node that answers such queries.
var publishViewSignatures atomic.Bool

// PublishViewSignatures turns the listing on or off. Set before replay
// starts.
func PublishViewSignatures(on bool) { publishViewSignatures.Store(on) }
