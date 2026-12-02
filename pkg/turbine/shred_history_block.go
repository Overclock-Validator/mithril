package turbine

import (
	"slices"

	"github.com/gagliardetto/solana-go"
)

// ShredHistoryBlockRoots identifies the ordered FEC roots committed by one
// accepted Alpenglow assembly. Receipts matching these roots are authenticated
// occurrences; they need not have been used by this assembly or by replay.
type ShredHistoryBlockRoots struct {
	Slot, ParentSlot, SourceGeneration uint64
	BlockID, ParentBlockID             solana.Hash
	Roots                              []solana.Hash
}

// ponytail: keep 48 accepted blocks, about one selected replay page. A longer
// operator history would need an independently bounded or archived index.
const shredHistoryBlockLimit = 48

func (s *ShredHistoryHandle) recordBlockRoots(proof ShredHistoryBlockRoots) {
	if len(proof.Roots) == 0 || len(proof.Roots) > maxDataShredsPerSlot/dataShredsPerFECBlock ||
		proof.ParentSlot >= proof.Slot || proof.BlockID == (solana.Hash{}) || proof.ParentBlockID == (solana.Hash{}) {
		return
	}
	h := s.owner
	// Admission and publication are optional. A diagnostic reader or close
	// operation must not delay block delivery.
	if !h.gate.TryRLock() {
		return
	}
	defer h.gate.RUnlock()
	if s.retirement.retired || h.closing || h.exhausted.Load() {
		return
	}
	if !h.blockRootsMu.TryLock() {
		return
	}
	defer h.blockRootsMu.Unlock()
	for _, old := range h.blockRoots {
		if old.Slot == proof.Slot && old.BlockID == proof.BlockID {
			return
		}
	}
	proof.SourceGeneration = s.generation
	proof.Roots = slices.Clone(proof.Roots)
	if len(h.blockRoots) < shredHistoryBlockLimit {
		h.blockRoots = append(h.blockRoots, proof)
		return
	}
	h.blockRoots[h.nextBlock] = proof
	h.nextBlock = (h.nextBlock + 1) % shredHistoryBlockLimit
}

// BlockRoots returns a detached proof for an exact block while retained.
func (h *ShredHistory) BlockRoots(slot uint64, id solana.Hash) (ShredHistoryBlockRoots, bool) {
	h.blockRootsMu.RLock()
	for _, proof := range h.blockRoots {
		if proof.Slot == slot && proof.BlockID == id {
			h.blockRootsMu.RUnlock()
			proof.Roots = slices.Clone(proof.Roots)
			return proof, true
		}
	}
	h.blockRootsMu.RUnlock()
	return ShredHistoryBlockRoots{}, false
}
