package turbine

import (
	"slices"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/gagliardetto/solana-go"
)

func TestShredHistoryBlockRootsFromAcceptedAssembly(t *testing.T) {
	const slot = 120
	h := historyOwner(t, historyLimits())
	handle := historySource(t, h, ShredHistoryLive)
	parent := solana.Hash{7}
	roots := []solana.Hash{{8}, {9}}
	id := DoubleMerkleBlockID(slot-1, parent, roots)
	alternateID := DoubleMerkleBlockID(slot-1, parent, []solana.Hash{{9}, {8}})

	complete := func(expected solana.Hash) *block.Block {
		r := NewUDPReceiver("")
		r.SetShredHistoryBeforeRun(handle)
		a := r.assembler
		a.SetKnownAlpenglowBlockID(slot-1, parent)
		a.SetKnownAlpenglowBlockID(slot, expected)
		state := &slotState{slot: slot, parentSlot: slot - 1, completing: true}
		a.slots[slot] = state
		got, err := a.finalizeCompletion(&slotCompletionWork{state: state}, processedSlotCompletion{
			block: &block.Block{Slot: slot}, roots: roots,
		})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := complete(alternateID); got != nil {
		t.Fatal("noncanonical assembly was delivered")
	}
	if _, ok := h.BlockRoots(slot, id); ok {
		t.Fatal("noncanonical assembly published roots")
	}
	h.blockRootsMu.Lock()
	got := complete(id)
	h.blockRootsMu.Unlock()
	if got == nil {
		t.Fatal("busy recording interfered with assembly")
	}
	if _, ok := h.BlockRoots(slot, id); ok {
		t.Fatal("proof recorded while its retention lock was busy")
	}
	if got := complete(id); got == nil || got.AlpenglowBlockID != id {
		t.Fatal("canonical completion missing")
	}
	proof, ok := h.BlockRoots(slot, id)
	if !ok || proof.ParentSlot != slot-1 || proof.ParentBlockID != parent ||
		proof.SourceGeneration != handle.Generation() || !slices.Equal(proof.Roots, roots) {
		t.Fatalf("proof mismatch: %+v", proof)
	}
	proof.Roots[0] = solana.Hash{33}
	roots[1] = solana.Hash{44}
	proof, ok = h.BlockRoots(slot, id)
	if !ok || DoubleMerkleBlockID(proof.ParentSlot, proof.ParentBlockID, proof.Roots) != id {
		t.Fatal("caller could mutate stored roots")
	}
	if _, ok := h.BlockRoots(slot, alternateID); ok {
		t.Fatal("same slot returned proof for another block")
	}
	for newer := uint64(slot + 1); newer <= slot+shredHistoryBlockLimit; newer++ {
		otherID := DoubleMerkleBlockID(newer-1, parent, roots)
		handle.recordBlockRoots(ShredHistoryBlockRoots{
			Slot: newer, BlockID: otherID, ParentSlot: newer - 1, ParentBlockID: parent, Roots: roots,
		})
	}
	if _, ok := h.BlockRoots(slot, id); ok {
		t.Fatal("old proof survived bounded retention")
	}
	roots[1] = solana.Hash{9}
	handle.Retire()
	if got := complete(id); got == nil {
		t.Fatal("retired recording interfered with assembly")
	}
	if _, ok := h.BlockRoots(slot, id); ok {
		t.Fatal("retired recording accepted a new proof")
	}
}
