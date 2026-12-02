package dashboard

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/gagliardetto/solana-go"
)

func TestReceptionSelectedWindowUsesExactRootAndBothStatusFences(t *testing.T) {
	now := time.Now()
	replayAt := now.Add(-time.Second).UTC()
	first := replayAt.Add(-500 * time.Millisecond)
	last := replayAt.Add(-100 * time.Millisecond)
	parent, fec := solana.Hash{2}, solana.Hash{3}
	blockID := turbine.DoubleMerkleBlockID(9, parent, []solana.Hash{fec})
	bankhash := solana.Hash{5}.String()

	rows := []receptionChunkRow{
		{At: first, Slot: 10, Origin: 1, Root: fec},
		{At: replayAt.Add(-900 * time.Millisecond), Slot: 10, Origin: 1, Root: solana.Hash{6}},
		{At: replayAt.Add(-800 * time.Millisecond), Slot: 11, Origin: 1, Root: fec},
		{At: replayAt.Add(-700 * time.Millisecond), Slot: 10, Origin: 3, Root: fec},
		{At: replayAt.Add(-600 * time.Millisecond), Slot: 10, FEC: 32, Origin: 1, Root: fec},
		{At: replayAt.Add(time.Millisecond), Slot: 10, Origin: 1, Root: fec},
		{At: last, Slot: 10, Origin: 2, Root: fec},
	}
	chunk := receptionChunkWire{First: 12, Last: 18, Columns: receptionChunkColumns[:]}
	chunk.Rows.count = len(rows)
	for i, row := range rows {
		row.Sequence, row.Source = 12+uint64(i), 1
		chunk.Rows.values[i] = row
	}
	encoded, err := json.Marshal(chunk)
	if err != nil {
		t.Fatal(err)
	}
	descriptor := ReceptionChunkDescriptor{FirstSequence: 12, LastSequence: 18, Count: uint64(len(rows)),
		MinAt: rows[1].At, MaxAt: rows[5].At, Digest: receptionDigest(encoded), Bytes: uint64(len(encoded))}
	m := receptionCollectorMetadata()
	m.PublishedAt = now.UTC()

	m.Sources = []ReceptionSource{{Generation: 1, StartedAt: m.PublishedAt, Kind: "live"}}
	root := receptionTestRoot(t, m)
	root.SourceBounds = ReceptionSequenceBounds{First: &descriptor.FirstSequence, Last: &descriptor.LastSequence}
	root.ConsumedThrough = descriptor.LastSequence
	r, c := receptionCollectorForTest(t, root)
	c.statusNodeEpoch = 1
	c.observeReceptionHistoryStatus("fresh", now)
	receptionAcceptTest(t, r, root, 2*time.Second)
	if err := r.cache.ImportChunks(root.RecordingID, []ReceptionHistoryChunkInput{{Descriptor: descriptor, Body: string(encoded)}}); err != nil {
		t.Fatal(err)
	}
	r.cursor = root.ConsumedThrough
	receptionInstallTest(t, r, m)
	rec := r.status()
	binding := ReplayDetailBinding{RunID: rec.run, NodeStartedAt: rec.started, GenesisHash: &rec.genesis,
		Attempt: 1, AttemptStartedAt: rec.started, SourceGeneration: 1, ResetAt: rec.started}
	stamp := statusStamp{nodeEpoch: 1, familyEpoch: 1}
	gate := replayDetailGate{RunID: rec.run, NodeStartedAt: rec.started, HasGenesis: true, GenesisHash: rec.genesis,
		Attempt: 1, AttemptStartedAt: rec.started, ObservedAt: now, State: "fresh", revision: 1, stamp: stamp}
	c.detailGate.Store(&gate)
	selected := &selectedWindowReader{gate: &c.detailGate, revision: 1}
	prepared := &replayDetailPrepared{binding: binding, generation: "selected", capturedAt: now,
		selectedBanks: []receptionSelectedBank{{10, blockID.String(), bankhash, replayAt}}}
	if err := selected.cache.publish(prepared, gate, now); err != nil {
		t.Fatal(err)
	}
	frame := &frameSet{freshUntil: now.Add(2 * time.Second), clockOrigin: now, clockUncertain: new(atomic.Bool)}
	frame.fence.nodeEpoch = 1
	frame.fence.families[statusReplay], frame.fence.families[statusReception] = stamp.familyEpoch, rec.epoch
	c.latest.Store(frame)

	wire := receptionBlockRootsWire{1, "assembled_fec_commitment", root.RecordingID,
		ReceptionBlockRoots{Slot: 10, BlockID: blockID, ParentSlot: 9, ParentBlockID: parent,
			SourceGeneration: 2, Roots: []solana.Hash{fec}}}
	var duringFetch func()
	r.client.Transport = receptionFixtureTransport(func(w http.ResponseWriter, req *http.Request) {
		if want := receptionHistoryPath + "/block/" + root.RecordingID + "/10/" + blockID.String(); req.URL.Path != want {
			t.Fatalf("wrong private request %s", req.URL.Path)
		}
		if duringFetch != nil {
			duringFetch()
		}
		body, err := json.Marshal(wire)
		if err != nil {
			t.Fatal(err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(replayDetailRemainingHeader, "1000")
		_, _ = w.Write(body)
	})
	w := receptionPublicGet(r.selectedHandler(c, selected), receptionSelectedPath+"10/"+blockID.String())
	var result receptionSelectedWindow
	if w.Code != http.StatusOK || w.Header().Get(replayDetailRemainingHeader) == "" ||
		w.Header().Get(statusRemainingHeader) == "" || json.Unmarshal(w.Body.Bytes(), &result) != nil ||
		result.Scope != "retained_selected_block_receipts" || result.Bankhash != bankhash ||
		result.LowerBoundNS != 400_000_000 || result.TVU != 1 || result.MatchedRepair != 1 {
		t.Fatalf("unexpected selected receipt response %d: %s", w.Code, w.Body.String())
	}
	// A provisional span uses the shared occurrence scan, independently of a
	// selected window, and includes only the current fast replay binding.
	gate.completed = receptionSelectedBank{slot: 10, bankhash: bankhash, replayAt: replayAt}
	gate.hasDurable, gate.durable = true, 9
	blockText := blockID.String()
	fastBinding := FastExecutedBinding{RunID: rec.run, NodeStartedAt: rec.started, GenesisHash: &rec.genesis,
		Attempt: 1, AttemptStartedAt: rec.started}
	fast := &fastExecutedPublication{
		value: FastExecuted{Binding: fastBinding, Sequence: 1, Records: []ExecutedSlot{
			{Slot: 10, Bankhash: bankhash, BlockID: &blockText, At: replayAt},
		}},
		stamp: stamp, freshUntil: now.Add(2 * time.Second),
	}
	c.fast = &fastExecutedReader{}
	c.fast.latest.Store(fast)
	w = receptionPublicGet(r.selectedHandler(c, selected), receptionReplayedPath+"10/"+blockText)
	var replayed struct {
		receptionSelectedWindow
		Binding FastExecutedBinding `json:"binding"`
	}
	if w.Code != http.StatusOK || w.Header().Get(replayDetailRemainingHeader) == "" ||
		w.Header().Get(statusRemainingHeader) == "" || json.Unmarshal(w.Body.Bytes(), &replayed) != nil ||
		replayed.Scope != "retained_replayed_block_receipts" || !sameFastBinding(replayed.Binding, fastBinding) ||
		replayed.Bankhash != bankhash || replayed.LowerBoundNS != 400_000_000 {
		t.Fatalf("unexpected replayed receipt response %d: %s", w.Code, w.Body.String())
	}
	// Refresh the fast tail and completed head during the actual commitment
	// fetch. The requested bank is unchanged and still above durable replay.
	original := *fast
	original.freshUntil = time.Now().Add(500 * time.Millisecond)
	c.fast.latest.Store(&original)
	next := gate
	next.completed = receptionSelectedBank{slot: 11, bankhash: solana.Hash{12}.String(), replayAt: now.UTC()}
	advanced := *fast
	advanced.value.Sequence++
	advanced.value.Records = append(append([]ExecutedSlot(nil), fast.value.Records...), ExecutedSlot{
		Slot: next.completed.slot, Bankhash: next.completed.bankhash, At: next.completed.replayAt,
	})
	duringFetch = func() {
		c.detailGate.Store(&next)
		c.fast.latest.Store(&advanced)
	}
	continued := r.receiptWindow(context.Background(), c, selected, 10, blockID, true)
	if continued.status != http.StatusOK || continued.remaining < 1 || continued.remaining > 500 ||
		string(continued.encoded) != string(w.Body.Bytes()) {
		t.Fatalf("unchanged bank across fast publication rollover: status=%d reason=%q remaining=%d", continued.status, continued.reason, continued.remaining)
	}
	c.detailGate.Store(&gate)
	c.fast.latest.Store(fast)
	for _, change := range []struct {
		name  string
		apply func(*replayDetailGate, *fastExecutedPublication) *fastExecutedPublication
	}{
		{"removed bank", func(_ *replayDetailGate, p *fastExecutedPublication) *fastExecutedPublication {
			p.value.Records = p.value.Records[1:]
			return p
		}},
		{"durable bank", func(g *replayDetailGate, p *fastExecutedPublication) *fastExecutedPublication {
			g.durable = 10
			return p
		}},
		{"different attempt", func(g *replayDetailGate, p *fastExecutedPublication) *fastExecutedPublication {
			g.Attempt++
			p.value.Binding.Attempt++
			return p
		}},
		{"nonadvancing publication", func(_ *replayDetailGate, p *fastExecutedPublication) *fastExecutedPublication {
			p.value.Sequence = fast.value.Sequence
			return p
		}},
		{"withdrawn publication", func(_ *replayDetailGate, _ *fastExecutedPublication) *fastExecutedPublication {
			return nil
		}},
	} {
		duringFetch = func() {
			g, p := next, advanced
			publication := change.apply(&g, &p)
			c.detailGate.Store(&g)
			c.fast.latest.Store(publication)
		}
		reply := r.receiptWindow(context.Background(), c, selected, 10, blockID, true)
		if reply.status != http.StatusServiceUnavailable || reply.remaining != 0 {
			t.Errorf("%s inherited a replayed receipt: status=%d remaining=%d", change.name, reply.status, reply.remaining)
		}
		c.detailGate.Store(&gate)
		c.fast.latest.Store(fast)
	}
	duringFetch = func() {
		other := gate
		other.completed.bankhash = solana.Hash{11}.String()
		c.detailGate.Store(&other)
	}
	replayOnly := r.receiptWindow(context.Background(), c, selected, 10, blockID, true)
	if replayOnly.status != http.StatusServiceUnavailable || replayOnly.remaining != 0 {
		t.Fatal("a replaced replay bank inherited the receipt")
	}
	duringFetch = nil
	c.detailGate.Store(&gate)

	// A normal recorder publication may advance during the bank proof.
	baseline := r.selectedWindow(context.Background(), c, selected, 10, blockID)
	r.publication.until = time.Now().Add(500 * time.Millisecond)
	oldRoot := r.selectPublic(receptionHistoryRequest{kind: "root"}, time.Now())
	duringFetch = func() {
		advancedRoot := root
		advancedRoot.PublishedAt = root.PublishedAt.Add(time.Millisecond)
		receptionAcceptTest(t, r, advancedRoot, 2*time.Second)
		if err := r.publish(context.Background(), r.status(), true); err != nil {
			t.Fatal(err)
		}
	}
	refreshed := r.selectedWindow(context.Background(), c, selected, 10, blockID)
	duringFetch = nil
	if refreshed.status != http.StatusOK || refreshed.remaining < 1 || refreshed.remaining > 500 || string(refreshed.encoded) != string(baseline.encoded) {
		t.Fatalf("recorder refresh lost or extended the exact bank result: status=%d reason=%q remaining=%d", refreshed.status, refreshed.reason, refreshed.remaining)
	}
	if _, ok := c.admitReceptionHistory(r, oldRoot); ok {
		t.Fatal("superseded raw root was admitted")
	}

	duringFetch = func() { r.fail(r.status(), "source_invalid") }
	withdrawn := r.selectedWindow(context.Background(), c, selected, 10, blockID)
	if withdrawn.status != http.StatusServiceUnavailable || withdrawn.remaining != 0 {
		t.Fatalf("withdrawn recorder returned a receipt: status=%d remaining=%d", withdrawn.status, withdrawn.remaining)
	}
	duringFetch = nil
	if err := r.publish(context.Background(), r.status(), true); err != nil {
		t.Fatal(err)
	}

	wire.ParentBlockID = solana.Hash{9}
	reply := r.selectedWindow(context.Background(), c, selected, 10, blockID)
	if reply.status != http.StatusConflict || reply.remaining != 0 {
		t.Fatal("inconsistent parent commitment leaked an observation")
	}
	wire.ParentBlockID = parent
	duringFetch = func() {
		selected.mu.Lock()
		selected.failure = &selectedWindowFailure{revision: 1, stamp: stamp, reason: "source_invalid"}
		selected.mu.Unlock()
	}
	reply = r.selectedWindow(context.Background(), c, selected, 10, blockID)
	if reply.status != http.StatusServiceUnavailable || reply.remaining != 0 || c.latest.Load() != frame {
		t.Fatal("same-frame selected withdrawal leaked an observation")
	}
	selected.failure = nil
	duringFetch = func() {
		changed := gate
		changed.Rewinds++
		c.detailGate.Store(&changed)
	}
	reply = r.selectedWindow(context.Background(), c, selected, 10, blockID)
	if reply.status != http.StatusServiceUnavailable || reply.remaining != 0 {
		t.Fatal("rewind during proof request leaked an observation")
	}
}

func TestReceptionReceiptSpanChunkBounds(t *testing.T) {
	c, _, id := receptionReaderFixture(t)
	replayAt := time.Now().UTC()
	start := replayAt.Add(-time.Minute)
	fec := solana.Hash{1}
	proof := ReceptionBlockRoots{Slot: 10, Roots: []solana.Hash{fec}}
	inputs := make([]ReceptionHistoryChunkInput, 0, 5)
	for i, at := range []time.Time{start.Add(-time.Nanosecond), replayAt.Add(time.Nanosecond), replayAt, start, start.Add(time.Second)} {
		seq := uint64(i + 1)
		wire := receptionChunkWire{First: seq, Last: seq, Columns: receptionChunkColumns[:]}
		wire.Rows.count = 1
		wire.Rows.values[0] = receptionChunkRow{Sequence: seq, Source: 1, Origin: 1, Slot: proof.Slot, At: at, Root: fec}
		body, err := json.Marshal(wire)
		if err != nil {
			t.Fatal(err)
		}
		inputs = append(inputs, ReceptionHistoryChunkInput{Body: string(body), Descriptor: ReceptionChunkDescriptor{
			FirstSequence: seq, LastSequence: seq, Count: 1, MinAt: at, MaxAt: at,
			Digest: receptionDigest(body), Bytes: uint64(len(body)),
		}})
	}
	if err := c.ImportChunks(id, inputs); err != nil {
		t.Fatal(err)
	}
	span, ok := c.receiptSpan(context.Background(), id, 4, proof, replayAt)
	if !ok || span.TVU != 2 || span.MatchedRepair != 0 || !span.FirstAt.Equal(start) || !span.LastAt.Equal(replayAt) {
		t.Fatalf("receipt changed across chunk boundaries: %+v, admitted=%t", span, ok)
	}
}
