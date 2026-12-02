package dashboard

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/merkletree"
	"github.com/gagliardetto/solana-go"
	"golang.org/x/time/rate"
)

const (
	receptionSelectedPath = receptionHistoryPublicPath + "/selected/"
	receptionReplayedPath = receptionHistoryPublicPath + "/replayed/"
)

type receptionSelectedBank struct {
	slot              uint64
	blockID, bankhash string
	replayAt          time.Time
}

type receptionSelectedReplay struct {
	bank    receptionSelectedBank
	binding ReplayDetailBinding
	stamp   statusStamp
	until   time.Time
	fast    *fastExecutedPublication
}

func (r *selectedWindowReader) receptionBank(slot uint64, blockID string, now time.Time) (receptionSelectedReplay, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	gate := r.gate.Load()
	if gate == nil || gate.retired || gate.stopping || !gate.stamp.valid() ||
		gate.State != "fresh" || gate.revision != r.revision ||
		r.failure != nil && r.failure.revision == gate.revision && r.failure.stamp == gate.stamp {
		return receptionSelectedReplay{}, false
	}
	reply := r.cache.lookupWithBudget("", false, *gate, now, time.Millisecond)
	if reply.status != http.StatusOK {
		return receptionSelectedReplay{}, false
	}
	p := reply.publication
	for _, bank := range p.prepared.selectedBanks {
		if bank.slot == slot && bank.blockID == blockID {
			return receptionSelectedReplay{bank: bank, binding: p.prepared.binding, stamp: p.stamp,
				until: minTime(p.holdUntil, p.prepared.capturedAt.Add(replayDetailFreshFor))}, true
		}
	}
	return receptionSelectedReplay{}, false
}

// A recent replayed bank is provisional. Require the same fast publication
// to contain the independently sampled completed bank before using its tail.
func (c *collector) receptionReplayedBank(slot uint64, blockID string, now time.Time) (receptionSelectedReplay, bool) {
	if c.fast == nil {
		return receptionSelectedReplay{}, false
	}
	g := c.detailGate.Load()
	if g == nil || !g.hasDurable || g.completed.replayAt.IsZero() || slot <= g.durable || slot > g.completed.slot {
		return receptionSelectedReplay{}, false
	}
	p, until, ok := currentFastExecutedV1(c, c.fast.latest.Load(), now)
	if !ok || p == nil || p.stamp != g.stamp {
		return receptionSelectedReplay{}, false
	}
	var bank receptionSelectedBank
	var anchored bool
	for _, row := range p.value.Records {
		if row.Slot == g.completed.slot && row.Bankhash == g.completed.bankhash && row.At.Equal(g.completed.replayAt) {
			anchored = true
		}
		if row.Slot == slot && row.BlockID != nil && *row.BlockID == blockID && !row.At.After(g.completed.replayAt) {
			bank = receptionSelectedBank{slot: slot, bankhash: row.Bankhash, blockID: blockID, replayAt: row.At.UTC()}
		}
	}
	if !anchored || bank.blockID == "" || c.detailGate.Load() != g {
		return receptionSelectedReplay{}, false
	}
	b := p.value.Binding
	binding := ReplayDetailBinding{RunID: b.RunID, GenesisHash: b.GenesisHash, NodeStartedAt: b.NodeStartedAt,
		Attempt: b.Attempt, Rewinds: b.Rewinds, AttemptStartedAt: b.AttemptStartedAt}
	return receptionSelectedReplay{bank: bank, binding: binding, stamp: p.stamp, until: until, fast: p}, true
}

type receptionReceiptSpan struct {
	FirstAt       time.Time `json:"first_at"`
	LastAt        time.Time `json:"last_at"`
	TVU           int       `json:"tvu_occurrences"`
	MatchedRepair int       `json:"matched_repair_occurrences"`
}

// The ring may contain holes. Scanning retained rows is sufficient for a lower
// bound, even with eviction, prewarm or an explicitly recorded gap.
func (c *ReceptionHistoryReaderCache) receiptSpan(ctx context.Context, id string, through uint64,
	proof ReceptionBlockRoots, replayAt time.Time) (receptionReceiptSpan, bool) {
	if !c.scanMu.TryLock() {
		return receptionReceiptSpan{}, false
	}
	defer c.scanMu.Unlock()
	if !c.mu.TryRLock() {
		return receptionReceiptSpan{}, false
	}
	defer c.mu.RUnlock()
	if id != c.encoded.recordingID {
		return receptionReceiptSpan{}, false
	}
	var span receptionReceiptSpan
	deadline := time.Now().Add(receptionReaderScanBudget)
	start := replayAt.Add(-time.Minute)
	for i := range c.encoded.count {
		index := (c.encoded.first + i) % maxReceptionChunks
		bounds := c.encoded.chunks[index].descriptor
		if bounds.FirstSequence > through || bounds.MaxAt.Before(start) || bounds.MinAt.After(replayAt) {
			continue
		}
		for j := range c.rows[index].count {
			if j%32 == 0 && (ctx.Err() != nil || !time.Now().Before(deadline)) {
				return receptionReceiptSpan{}, false
			}
			row := c.rows[index].values[j]
			fec := row.FEC / 32
			if row.Sequence > through || row.Slot != proof.Slot || row.At.Before(start) || row.At.After(replayAt) ||
				(row.Origin != 1 && row.Origin != 2) || row.FEC%32 != 0 || fec >= uint32(len(proof.Roots)) ||
				row.Root == (solana.Hash{}) || row.Root != proof.Roots[fec] {
				continue
			}
			if row.Origin == 1 {
				span.TVU++
			} else {
				span.MatchedRepair++
			}
			if span.FirstAt.IsZero() || row.At.Before(span.FirstAt) {
				span.FirstAt = row.At
			}
			if row.At.After(span.LastAt) {
				span.LastAt = row.At
			}
		}
	}
	return span, ctx.Err() == nil && time.Now().Before(deadline)
}

type receptionSelectedWindow struct {
	SchemaVersion int                 `json:"schema_version"`
	Family        string              `json:"family"`
	Scope         string              `json:"scope"`
	RecordingID   string              `json:"recording_id"`
	Binding       ReplayDetailBinding `json:"binding"`
	Slot          uint64              `json:"slot,string"`
	BlockID       string              `json:"block_id"`
	Bankhash      string              `json:"bankhash"`
	ReplayAt      time.Time           `json:"replay_at"`
	LowerBoundNS  int64               `json:"lower_bound_nanoseconds,string"`
	receptionReceiptSpan
}

func (r *receptionHistoryReader) selectedHandler(c *collector, selected *selectedWindowReader) http.HandlerFunc {
	limit, active := rate.NewLimiter(2, 2), make(chan struct{}, 1)
	return func(w http.ResponseWriter, req *http.Request) {
		prefix := receptionSelectedPath
		replayed := strings.HasPrefix(req.URL.Path, receptionReplayedPath)
		if replayed {
			prefix = receptionReplayedPath
		}
		parts := strings.Split(strings.TrimPrefix(req.URL.Path, prefix), "/")
		if !strings.HasPrefix(req.URL.Path, prefix) || len(parts) != 2 || !validDetailGet(req, req.URL.Path) {
			writeReceptionPublicReply(w, receptionPublicSelection{status: http.StatusBadRequest, reason: "invalid_request"})
			return
		}
		slot, blockID, ok := receptionBlockTarget(parts[0], parts[1])
		if !ok {
			writeReceptionPublicReply(w, receptionPublicSelection{status: http.StatusBadRequest, reason: "invalid_request"})
			return
		}
		if limit.Allow() {
			select {
			case active <- struct{}{}:
				defer func() { <-active }()
				reply := r.receiptWindow(req.Context(), c, selected, slot, blockID, replayed)
				writeReceptionPublicReply(w, reply)
				return
			default:
			}
		}
		writeReceptionPublicReply(w, receptionPublicSelection{status: http.StatusTooManyRequests, reason: "rate_limited"})
	}
}

func (r *receptionHistoryReader) selectedWindow(ctx context.Context, c *collector, selected *selectedWindowReader,
	slot uint64, blockID solana.Hash) receptionPublicSelection {
	return r.receiptWindow(ctx, c, selected, slot, blockID, false)
}

func (r *receptionHistoryReader) receiptWindow(ctx context.Context, c *collector, selected *selectedWindowReader,
	slot uint64, blockID solana.Hash, replayed bool) receptionPublicSelection {
	unavailable := receptionPublicSelection{status: http.StatusServiceUnavailable, reason: "status_stale"}
	bank := selected.receptionBank
	if replayed {
		bank = c.receptionReplayedBank
	}
	started := time.Now()
	replay, ok := bank(slot, blockID.String(), started)
	if !ok || replay.binding.GenesisHash == nil {
		return unavailable
	}
	root := r.admitPublic(r.selectPublic(receptionHistoryRequest{kind: "root"}, started), time.Now())
	if root.status != http.StatusOK || root.remaining < 1 || root.gate.nodeEpoch != replay.stamp.nodeEpoch ||
		root.gate.run != replay.binding.RunID || !root.gate.started.Equal(replay.binding.NodeStartedAt) ||
		root.gate.genesis != *replay.binding.GenesisHash {
		return unavailable
	}
	r.mu.Lock()
	cache, capture := r.cache, r.publication.root
	bound := cache != nil && r.publication.body == root.body
	r.mu.Unlock()
	if !bound {
		return unavailable
	}
	path := receptionHistoryPath + "/block/" + root.recording + "/" + strconv.FormatUint(slot, 10) + "/" + blockID.String()
	response := r.fetch(ctx, new(receptionCycleBudget), path, "", maxReceptionBlockRootsBytes, true)
	var wire receptionBlockRootsWire
	if response.reason != "" || response.remaining <= 0 || json.Unmarshal(response.body, &wire) != nil ||
		!receptionCanonical(response.body, wire) || wire.SchemaVersion != 1 || wire.Scope != "assembled_fec_commitment" ||
		wire.RecordingID != root.recording || !wire.matches(slot, blockID) ||
		merkletree.DoubleMerkleBlockID(wire.ParentSlot, wire.ParentBlockID, wire.Roots) != blockID {
		return receptionPublicSelection{status: http.StatusConflict, reason: "block_unavailable"}
	}
	span, ok := cache.receiptSpan(ctx, root.recording, capture.ConsumedThrough, wire.ReceptionBlockRoots, replay.bank.replayAt)
	if !ok || !span.LastAt.After(span.FirstAt) {
		return receptionPublicSelection{status: http.StatusConflict, reason: "block_unavailable"}
	}
	value := receptionSelectedWindow{
		SchemaVersion: 1, Family: "reception", Scope: "retained_selected_block_receipts", RecordingID: root.recording,
		Binding: replay.binding, Slot: slot, BlockID: replay.bank.blockID, Bankhash: replay.bank.bankhash,
		ReplayAt: replay.bank.replayAt, LowerBoundNS: span.LastAt.Sub(span.FirstAt).Nanoseconds(), receptionReceiptSpan: span,
	}
	var body []byte
	var err error
	if replayed {
		value.Scope = "retained_replayed_block_receipts"
		body, err = json.Marshal(struct {
			receptionSelectedWindow
			Binding FastExecutedBinding `json:"binding"`
		}{value, replay.fast.value.Binding})
	} else {
		body, err = json.Marshal(value)
	}
	if err != nil {
		return unavailable
	}
	now := time.Now()
	deadline := minTime(replay.until, minTime(root.expires, response.started.Add(response.remaining)))
	rootStamp := statusStamp{nodeEpoch: root.gate.nodeEpoch, familyEpoch: root.gate.epoch}
	status, ok := c.admitLiveDetail(statusReception, rootStamp, func() (statusStamp, bool) {
		frame := c.latest.Load()
		current, present := bank(slot, blockID.String(), time.Now())
		if !present || frame.statusStamp(statusReplay) != replay.stamp || current.stamp != replay.stamp ||
			current.bank != replay.bank || !replayed && !sameReplayDetailBinding(current.binding, replay.binding) {
			return statusStamp{}, false
		}
		// The current fast tail must independently admit the same bank. Its
		// publication may advance during the proof without renewing the lease.
		if replayed && current.fast != replay.fast &&
			(current.fast.value.Sequence <= replay.fast.value.Sequence ||
				!sameFastBinding(current.fast.value.Binding, replay.fast.value.Binding)) {
			return statusStamp{}, false
		}
		deadline = minTime(deadline, current.until)
		return r.liveStamp(root, &capture)
	}, now)
	if !ok || ctx.Err() != nil {
		return unavailable
	}
	statusRemaining := min(status, time.Until(now.Add(status))).Milliseconds()
	remaining := min(time.Until(deadline).Milliseconds(), statusRemaining)
	if remaining < 1 {
		return unavailable
	}
	return receptionPublicSelection{status: http.StatusOK, encoded: body, remaining: remaining, statusRemaining: statusRemaining}
}
