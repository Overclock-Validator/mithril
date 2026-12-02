package dashboard

import (
	"encoding/json"
	"net/http"

	"github.com/gagliardetto/solana-go"
)

const maxReceptionBlockRoots = 2048
const maxReceptionBlockRootsBytes = 128 << 10

// ReceptionBlockRoots describes a single assembled block commitment. It is
// independent of the replay-selected bank and of reception completeness.
type ReceptionBlockRoots struct {
	Slot             uint64        `json:"slot,string"`
	BlockID          solana.Hash   `json:"block_id"`
	ParentSlot       uint64        `json:"parent_slot,string"`
	ParentBlockID    solana.Hash   `json:"parent_block_id"`
	SourceGeneration uint64        `json:"source_generation,string"`
	Roots            []solana.Hash `json:"fec_set_roots"`
}

type receptionBlockRootsWire struct {
	SchemaVersion int    `json:"schema_version"`
	Scope         string `json:"scope"`
	RecordingID   string `json:"recording_id"`
	ReceptionBlockRoots
}

func (proof ReceptionBlockRoots) matches(slot uint64, id solana.Hash) bool {
	return proof.Slot == slot && proof.BlockID == id && proof.ParentSlot < slot &&
		proof.ParentBlockID != (solana.Hash{}) && proof.SourceGeneration != 0 &&
		len(proof.Roots) > 0 && len(proof.Roots) <= maxReceptionBlockRoots
}

func (s *receptionHistorySource) blockRootsReply(q receptionHistoryRequest, selected receptionHistorySelection) receptionHistoryReply {
	proof, ok := s.sample.BlockRoots(*selected.binding, q.slot, q.blockID)
	if !ok {
		return receptionHistoryError(http.StatusConflict, "block_unavailable", q.recording, selected.bounds, nil)
	}
	if !proof.matches(q.slot, q.blockID) {
		return receptionHistoryError(http.StatusServiceUnavailable, "source_invalid", q.recording, selected.bounds, nil)
	}
	body, err := json.Marshal(receptionBlockRootsWire{1, "assembled_fec_commitment", q.recording, proof})
	if err != nil || len(body) > maxReceptionBlockRootsBytes {
		return receptionHistoryError(http.StatusServiceUnavailable, "response_limit", q.recording, selected.bounds, nil)
	}
	selected.reply.body = string(body)
	return selected.reply
}
