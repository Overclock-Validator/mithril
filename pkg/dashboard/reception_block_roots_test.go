package dashboard

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/gagliardetto/solana-go"
)

func TestReceptionBlockRootsPrivateExactAndLeased(t *testing.T) {
	c, bodies, snapshot := receptionSourceFixture(t, 1)
	s := receptionSourceForTest(&c, bodies, snapshot)
	proof := ReceptionBlockRoots{
		Slot: 2, ParentSlot: 1, ParentBlockID: solana.Hash{1}, SourceGeneration: 1,
		Roots: []solana.Hash{{2}, {3}},
	}
	proof.BlockID = turbine.DoubleMerkleBlockID(proof.ParentSlot, proof.ParentBlockID, proof.Roots)
	calls := 0
	s.sample.BlockRoots = func(b ReceptionRecordingBinding, slot uint64, id solana.Hash) (ReceptionBlockRoots, bool) {
		calls++
		return proof, b == c.Metadata.Binding && slot == proof.Slot && id == proof.BlockID
	}
	s.poll(context.Background())
	root, _ := receptionSourceRoot(t, s, time.Now())
	suffix := path.Join("block", root.RecordingID, "2", proof.BlockID.String())
	w := httptest.NewRecorder()
	s.serveHTTP(w, httptest.NewRequest("GET", path.Join(receptionHistoryPath, suffix), nil))
	var reply struct {
		Scope       string `json:"scope"`
		RecordingID string `json:"recording_id"`
		ReceptionBlockRoots
	}
	if w.Code != http.StatusOK || w.Header().Get(replayDetailRemainingHeader) == "" ||
		json.Unmarshal(w.Body.Bytes(), &reply) != nil || reply.Scope != "assembled_fec_commitment" ||
		reply.RecordingID != root.RecordingID || reply.Slot != proof.Slot || reply.BlockID != proof.BlockID ||
		turbine.DoubleMerkleBlockID(reply.ParentSlot, reply.ParentBlockID, reply.Roots) != proof.BlockID {
		t.Fatalf("private proof code=%d body=%s", w.Code, w.Body.String())
	}
	if _, code := parseReceptionPublicRequest(httptest.NewRequest("GET", path.Join(receptionHistoryPublicPath, suffix), nil)); code != http.StatusNotFound {
		t.Fatal("private assembly proof was exposed without a selected-replay join")
	}
	wrong := httptest.NewRecorder()
	s.serveHTTP(wrong, httptest.NewRequest("GET", path.Join(receptionHistoryPath, "block", root.RecordingID, "2", solana.Hash{9}.String()), nil))
	if wrong.Code != http.StatusConflict {
		t.Fatal("a same-slot request for a different block obtained a proof")
	}
	q, code := parseReceptionHistoryRequest(httptest.NewRequest("GET", path.Join(receptionHistoryPath, suffix), nil))
	if code != 0 {
		t.Fatalf("parse code=%d", code)
	}
	inFlight := s.reply(q, time.Now())
	if got := s.admitReply(inFlight, s.freshUntil); got.status != http.StatusServiceUnavailable {
		t.Fatal("expired proof passed the final lease gate")
	}
	snapshot.RunID += "-replacement"
	s.observeStatus(snapshot, time.Now())
	if got := s.admitReply(inFlight, time.Now()); got.status != http.StatusConflict {
		t.Fatal("proof survived a receiver status change")
	}
	if calls != 3 {
		t.Fatalf("lookup calls=%d, want 3", calls)
	}
}
