package turbine

// Completion metrics for shreds that arrive both from Turbine and from trusted
// forwarders (a shred mesh). For every verified shred on the Turbine socket the
// tracker records the first arrival from each path. Once a slot is old enough
// that no more copies matter, it computes when each FEC set became recoverable
// (its k-th distinct shred, k = data shreds in the set) from Turbine alone and
// from both paths together. The difference is what the forwarders saved on the
// same blocks, so one run measures "with" and "without" the mesh. Repair
// responses are left out of both sides.
//
// The hot path is one mutex, a cached slot pointer, a small map lookup and two
// slice writes per packet; all per-slot work runs on a background goroutine.
// The tracker is on only when trusted sources are configured or a trace file
// is named.

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// A slot is finalized once a slot this many higher has arrived (about 6 s
	// at mainnet pace); later copies would be repaired long before.
	shredSourceHorizonSlots = 16
	// Bound on open slots, against a stalled tip or garbage far-future slots.
	shredSourceMaxOpenSlots = 256
	// A Turbine copy later than this after the mesh copy, or never arriving,
	// would have cost a repair round trip.
	shredSourceRepairWindow = 50 * time.Millisecond
	// Merkle FEC sets carry 32 data shreds; used when no coding shred of a set
	// arrived to give the real count.
	shredSourceDefaultDataShreds = 32
	shredSourceMaxLinks          = 32
	shredSourceFinalizeQueue     = 64
)

// shredSourceTracePath names a JSONL file that receives one record per
// finalized slot. Diagnostic only.
var shredSourceTracePath = os.Getenv("MITHRIL_SHRED_SOURCE_TRACE_FILE")

// ShredLeadBucketUpperMs are the upper bounds (exclusive, milliseconds) of the
// per-shred lead histogram for shreds the mesh delivered first and Turbine
// delivered later. Leads at or above the last bound go in a final bucket.
var ShredLeadBucketUpperMs = [...]int64{1, 2, 5, 10, 20, 50, 100}

// ShredSourceStats summarizes finalized slots. Leads are Turbine-only time
// minus time with both paths, so they are never negative.
type ShredSourceStats struct {
	Enabled bool
	Slots   uint64

	// FEC sets recoverable from both paths together.
	Sets uint64
	// Sets that became recoverable earlier with the mesh than from Turbine
	// alone, and the summed and largest lead over those sets.
	SetsMeshEarlier uint64
	SetLeadSum      time.Duration
	SetLeadMax      time.Duration
	// Sets Turbine alone never made recoverable, or made recoverable more
	// than the repair window later: each would have needed repair.
	SetsTurbineIncomplete uint64
	SetsTurbineLate       uint64

	// Blocks whose every FEC set, up to the last-in-slot shred, was
	// recoverable from both paths; Turbine-only completion is the latest set.
	Blocks                  uint64
	BlocksMeshEarlier       uint64
	BlockLeadSum            time.Duration
	BlockLeadMax            time.Duration
	BlocksTurbineIncomplete uint64
	BlocksTurbineLate       uint64
	// Slots seen but not measurable as blocks (no last shred, or a set
	// missing from both paths).
	BlocksUnmeasured uint64

	// Shreds the mesh delivered: before Turbine, after it, or with no
	// Turbine copy at all. Late counts mesh-first shreds whose Turbine copy
	// came more than the repair window later.
	MeshShreds         uint64
	MeshFirst          uint64
	MeshAfter          uint64
	TurbineMissing     uint64
	TurbineLate        uint64
	MeshFirstLeadSum   time.Duration
	MeshFirstLeadHisto [len(ShredLeadBucketUpperMs) + 1]uint64

	// Matched repair responses for shreds of tracked slots, split by the
	// state of their FEC set from the feeds (Turbine and mesh) alone: the
	// feeds had already made the set recoverable (the response was wasted),
	// made it recoverable later (the lead sum bounds what repair saved), or
	// never did.
	RepairShreds        uint64
	RepairAfterFeedSet  uint64
	RepairBeforeFeedSet uint64
	RepairFeedLeadSum   time.Duration
	RepairNoFeedSet     uint64

	Links []ShredSourceLinkStats

	FinalizeDropped uint64
	TraceDropped    uint64
}

// ShredSourceLinkStats is the per-forwarder share of the mesh counts.
type ShredSourceLinkStats struct {
	Addr             netip.AddrPort
	Shreds           uint64
	First            uint64
	After            uint64
	TurbineMissing   uint64
	MeshFirstLeadSum time.Duration
}

type shredArrival struct {
	turbine int64
	mesh    int64
	repair  int64 // first matched repair response
	link    uint8 // 1-based index into links; 0 when no mesh copy
}

type fecArrivals struct {
	data      []shredArrival
	coding    []shredArrival
	numData   uint16
	numCoding uint16
}

func (f *fecArrivals) at(shred *Shred) *shredArrival {
	var list *[]shredArrival
	var pos int
	if shred.Type == ShredTypeCode {
		list, pos = &f.coding, int(shred.Position)
		if shred.NumDataShreds != 0 {
			f.numData, f.numCoding = shred.NumDataShreds, shred.NumCodingShreds
		}
	} else {
		if shred.Index < shred.FECSetIndex {
			return nil
		}
		list, pos = &f.data, int(shred.Index-shred.FECSetIndex)
	}
	// Merkle sets are at most a few dozen shreds of each type; a larger
	// position is malformed and not worth tracking.
	if pos >= 256 {
		return nil
	}
	if pos >= len(*list) {
		*list = slices.Grow(*list, pos+1-len(*list))[:pos+1]
	}
	return &(*list)[pos]
}

type slotArrivals struct {
	slot      uint64
	first     int64
	lastIndex int64 // data index carrying LAST_IN_SLOT, -1 when unseen
	// lastFromBlock is set when lastIndex came from the assembled block
	// rather than a received shred (the last data shred was recovered).
	lastFromBlock bool
	sets          map[uint32]*fecArrivals
}

type shredLinkCounts struct {
	addr                                 netip.AddrPort
	shreds, first, after, turbineMissing uint64
	leadSum                              time.Duration
}

type shredSourceTracker struct {
	mu        sync.Mutex
	slots     map[uint64]*slotArrivals
	last      *slotArrivals
	maxSlot   uint64
	watermark uint64 // slots below this are finalized and ignored
	linkIDs   map[netip.AddrPort]uint8
	links     []netip.AddrPort

	finalize chan *slotArrivals // nil: finalize inline (tests, no Run)

	statsMu    sync.Mutex
	stats      ShredSourceStats
	linkCounts []shredLinkCounts

	trace        *bufio.Writer
	traceFile    *os.File
	traceDropped atomic.Uint64
	finalDropped atomic.Uint64
}

func newShredSourceTracker(tracePath string) *shredSourceTracker {
	t := &shredSourceTracker{
		slots:   make(map[uint64]*slotArrivals),
		linkIDs: make(map[netip.AddrPort]uint8),
	}
	t.stats.Enabled = true
	if tracePath != "" {
		f, err := os.OpenFile(tracePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			fmt.Fprintf(os.Stderr, "shred source trace disabled: %v\n", err)
		} else {
			t.traceFile = f
			t.trace = bufio.NewWriter(f)
		}
	}
	return t
}

// start moves slot finalization to a goroutine that ends with ctx; anything
// still open is finalized then.
func (t *shredSourceTracker) start(ctx context.Context) (done <-chan struct{}) {
	ch := make(chan *slotArrivals, shredSourceFinalizeQueue)
	finished := make(chan struct{})
	t.mu.Lock()
	t.finalize = ch
	t.mu.Unlock()
	go func() {
		defer close(finished)
		for {
			select {
			case s := <-ch:
				t.finalizeSlot(s)
			case <-ctx.Done():
				t.mu.Lock()
				t.finalize = nil
				t.mu.Unlock()
				for drained := false; !drained; {
					select {
					case s := <-ch:
						t.finalizeSlot(s)
					default:
						drained = true
					}
				}
				t.flushAll()
				t.closeTrace()
				return
			}
		}
	}()
	return finished
}

// flushAll finalizes every open slot on the caller's goroutine.
func (t *shredSourceTracker) flushAll() {
	t.mu.Lock()
	open := t.drainLocked(^uint64(0))
	t.mu.Unlock()
	for _, s := range open {
		t.finalizeSlot(s)
	}
}

func (t *shredSourceTracker) closeTrace() {
	t.statsMu.Lock()
	defer t.statsMu.Unlock()
	if t.trace != nil {
		_ = t.trace.Flush()
		_ = t.traceFile.Close()
		t.trace, t.traceFile = nil, nil
	}
}

// noteBlockEnd records the last data index of a completed block. It covers a
// last-in-slot shred recovered from coding, which observe never sees. A slot
// already finalized is left as it was.
func (t *shredSourceTracker) noteBlockEnd(slot uint64, lastIndex uint32) {
	if t == nil {
		return
	}
	t.mu.Lock()
	if s := t.slots[slot]; s != nil && s.lastIndex < 0 {
		s.lastIndex = int64(lastIndex)
		s.lastFromBlock = true
	}
	t.mu.Unlock()
}

// observeRepair records a matched repair response for a slot the feeds have
// already opened. It never opens a slot or moves the horizon, and its time
// takes no part in the Turbine or mesh completion times.
func (t *shredSourceTracker) observeRepair(shred *Shred, nowNanos int64) {
	if t == nil {
		return
	}
	t.mu.Lock()
	s := t.last
	if s == nil || s.slot != shred.Slot {
		s = t.slots[shred.Slot]
	}
	if s != nil {
		if shred.Type == ShredTypeData && shred.LastInSlot() && s.lastIndex < 0 {
			s.lastIndex = int64(shred.Index)
		}
		set := s.sets[shred.FECSetIndex]
		if set == nil {
			set = &fecArrivals{}
			s.sets[shred.FECSetIndex] = set
		}
		if a := set.at(shred); a != nil && a.repair == 0 {
			a.repair = nowNanos
		}
	}
	t.mu.Unlock()
}

// observe records one verified shred from the Turbine socket. mesh is true for
// a trusted forwarder; addr identifies the link. nowNanos is the receive time
// in unix nanoseconds.
func (t *shredSourceTracker) observe(shred *Shred, mesh bool, addr *net.UDPAddr, nowNanos int64) {
	t.mu.Lock()
	if shred.Slot < t.watermark {
		t.mu.Unlock()
		return
	}
	var link uint8
	if mesh && addr != nil {
		link = t.linkIDLocked(addr.AddrPort())
	}
	s := t.last
	if s == nil || s.slot != shred.Slot {
		s = t.slots[shred.Slot]
		if s == nil {
			s = &slotArrivals{slot: shred.Slot, first: nowNanos, lastIndex: -1, sets: make(map[uint32]*fecArrivals, 64)}
			t.slots[shred.Slot] = s
		}
		t.last = s
	}
	set := s.sets[shred.FECSetIndex]
	if set == nil {
		set = &fecArrivals{}
		s.sets[shred.FECSetIndex] = set
	}
	if shred.Type == ShredTypeData && shred.LastInSlot() {
		s.lastIndex = int64(shred.Index)
	}
	if a := set.at(shred); a != nil {
		if mesh {
			if a.mesh == 0 {
				a.mesh, a.link = nowNanos, link
			}
		} else if a.turbine == 0 {
			a.turbine = nowNanos
		}
	}
	var ready []*slotArrivals
	if shred.Slot > t.maxSlot {
		t.maxSlot = shred.Slot
		if t.maxSlot >= shredSourceHorizonSlots {
			ready = t.drainLocked(t.maxSlot - shredSourceHorizonSlots + 1)
		}
	}
	if len(t.slots) > shredSourceMaxOpenSlots {
		ready = append(ready, t.drainOldestLocked()...)
	}
	queue := t.finalize
	t.mu.Unlock()
	for _, s := range ready {
		if queue == nil {
			t.finalizeSlot(s)
			continue
		}
		select {
		case queue <- s:
		default:
			t.finalDropped.Add(1)
		}
	}
}

func (t *shredSourceTracker) linkIDLocked(addr netip.AddrPort) uint8 {
	addr = netip.AddrPortFrom(addr.Addr().Unmap(), addr.Port())
	if id, ok := t.linkIDs[addr]; ok {
		return id
	}
	if len(t.links) >= shredSourceMaxLinks {
		return 0
	}
	t.links = append(t.links, addr)
	id := uint8(len(t.links))
	t.linkIDs[addr] = id
	return id
}

// drainLocked removes and returns open slots below watermark, oldest first,
// and stops later copies of them from reopening a slot.
func (t *shredSourceTracker) drainLocked(watermark uint64) []*slotArrivals {
	var out []*slotArrivals
	for slot, s := range t.slots {
		if slot < watermark {
			out = append(out, s)
			delete(t.slots, slot)
		}
	}
	if watermark > t.watermark {
		t.watermark = watermark
	}
	if t.last != nil && t.last.slot < t.watermark {
		t.last = nil
	}
	slices.SortFunc(out, func(a, b *slotArrivals) int {
		switch {
		case a.slot < b.slot:
			return -1
		case a.slot > b.slot:
			return 1
		}
		return 0
	})
	return out
}

func (t *shredSourceTracker) drainOldestLocked() []*slotArrivals {
	oldest := ^uint64(0)
	for slot := range t.slots {
		if slot < oldest {
			oldest = slot
		}
	}
	return t.drainLocked(oldest + 1)
}

// fecResult is one FEC set's recoverable times, unix nanoseconds, 0 = never.
type fecResult struct {
	index   uint32
	k       int
	turbine int64
	union   int64
}

func (f *fecArrivals) recoverable() (k int, turbine, union int64) {
	k = int(f.numData)
	if k == 0 {
		k = shredSourceDefaultDataShreds
	}
	var tTimes, uTimes []int64
	add := func(list []shredArrival) {
		for _, a := range list {
			if a.turbine != 0 {
				tTimes = append(tTimes, a.turbine)
			}
			u := a.turbine
			if a.mesh != 0 && (u == 0 || a.mesh < u) {
				u = a.mesh
			}
			if u != 0 {
				uTimes = append(uTimes, u)
			}
		}
	}
	add(f.data)
	add(f.coding)
	kth := func(times []int64) int64 {
		if len(times) < k {
			return 0
		}
		slices.Sort(times)
		return times[k-1]
	}
	return k, kth(tTimes), kth(uTimes)
}

// shredSourceSlotRecord is one trace line. Times are microseconds after the
// slot's first tracked shred; -1 means never.
type shredSourceSlotRecord struct {
	Slot             uint64     `json:"slot"`
	FirstUnixNs      int64      `json:"first_unix_ns"`
	LastIndex        int64      `json:"last_index"`
	LastFromBlock    bool       `json:"last_from_block,omitempty"`
	Sets             [][4]int64 `json:"sets"` // fec index, k, turbine us, both us
	BlockTurbineUs   int64      `json:"block_turbine_us"`
	BlockBothUs      int64      `json:"block_both_us"`
	BlockMeasured    bool       `json:"block_measured"`
	MeshShreds       int        `json:"mesh_shreds"`
	MeshFirst        int        `json:"mesh_first"`
	TurbineMissing   int        `json:"turbine_missing"`
	TurbineLate      int        `json:"turbine_late"`
	TurbineShreds    int        `json:"turbine_shreds"`
	MeshFirstLeadSum int64      `json:"mesh_first_lead_sum_us"`
	RepairShreds     int        `json:"repair_shreds,omitempty"`
	RepairAfterFeed  int        `json:"repair_after_feed_set,omitempty"`
	RepairBeforeFeed int        `json:"repair_before_feed_set,omitempty"`
	RepairFeedLead   int64      `json:"repair_feed_lead_sum_us,omitempty"`
	RepairNoFeed     int        `json:"repair_no_feed_set,omitempty"`
}

func (t *shredSourceTracker) finalizeSlot(s *slotArrivals) {
	repairWindow := shredSourceRepairWindow.Nanoseconds()
	rel := func(ns int64) int64 {
		if ns == 0 {
			return -1
		}
		return (ns - s.first) / 1000
	}
	rec := shredSourceSlotRecord{Slot: s.slot, FirstUnixNs: s.first, LastIndex: s.lastIndex, LastFromBlock: s.lastFromBlock, BlockTurbineUs: -1, BlockBothUs: -1}

	results := make([]fecResult, 0, len(s.sets))
	links := make(map[uint8]*shredLinkCounts)
	var meshFirstLead time.Duration
	var histo [len(ShredLeadBucketUpperMs) + 1]uint64
	for index, set := range s.sets {
		k, tDone, uDone := set.recoverable()
		results = append(results, fecResult{index: index, k: k, turbine: tDone, union: uDone})
		for _, list := range [2][]shredArrival{set.data, set.coding} {
			for _, a := range list {
				switch {
				case a.repair == 0:
					continue
				case uDone == 0:
					rec.RepairNoFeed++
				case uDone <= a.repair:
					rec.RepairAfterFeed++
				default:
					rec.RepairBeforeFeed++
					rec.RepairFeedLead += (uDone - a.repair) / 1000
				}
				rec.RepairShreds++
			}
		}
		for _, list := range [2][]shredArrival{set.data, set.coding} {
			for _, a := range list {
				if a.turbine != 0 {
					rec.TurbineShreds++
				}
				if a.mesh == 0 {
					continue
				}
				rec.MeshShreds++
				lc := links[a.link]
				if lc == nil {
					lc = &shredLinkCounts{}
					links[a.link] = lc
				}
				lc.shreds++
				switch {
				case a.turbine == 0:
					rec.TurbineMissing++
					lc.turbineMissing++
				case a.mesh < a.turbine:
					rec.MeshFirst++
					lc.first++
					lead := time.Duration(a.turbine - a.mesh)
					meshFirstLead += lead
					lc.leadSum += lead
					if lead.Nanoseconds() > repairWindow {
						rec.TurbineLate++
					}
					histo[leadBucket(lead)]++
				default:
					lc.after++
				}
			}
		}
	}
	slices.SortFunc(results, func(a, b fecResult) int {
		switch {
		case a.index < b.index:
			return -1
		case a.index > b.index:
			return 1
		}
		return 0
	})
	rec.MeshFirstLeadSum = meshFirstLead.Microseconds()

	var sets, setsEarlier, setsIncomplete, setsLate uint64
	var setLeadSum, setLeadMax time.Duration
	rec.Sets = make([][4]int64, 0, len(results))
	for _, r := range results {
		rec.Sets = append(rec.Sets, [4]int64{int64(r.index), int64(r.k), rel(r.turbine), rel(r.union)})
		if r.union == 0 {
			continue
		}
		sets++
		switch {
		case r.turbine == 0:
			setsIncomplete++
		default:
			lead := time.Duration(r.turbine - r.union)
			if lead > 0 {
				setsEarlier++
				setLeadSum += lead
				setLeadMax = max(setLeadMax, lead)
			}
			if lead.Nanoseconds() > repairWindow {
				setsLate++
			}
		}
	}

	// A block is measurable when the sets are contiguous from index 0 and
	// the last one covers the last-in-slot shred, all recoverable with both
	// paths.
	var blockTurbine, blockUnion int64
	measured := s.lastIndex >= 0 && len(results) > 0 && results[0].index == 0
	if measured {
		next := uint32(0)
		turbineComplete := true
		for i, r := range results {
			if r.index != next || r.union == 0 {
				measured = false
				break
			}
			blockUnion = max(blockUnion, r.union)
			if r.turbine == 0 {
				turbineComplete = false
			} else {
				blockTurbine = max(blockTurbine, r.turbine)
			}
			next = r.index + uint32(r.k)
			if int64(next) > s.lastIndex {
				// Sets past the last shred belong to no block; a
				// conflicting version is not measurable.
				measured = i == len(results)-1
				break
			}
		}
		if measured && int64(next) <= s.lastIndex {
			measured = false
		}
		if !turbineComplete {
			blockTurbine = 0
		}
	}
	rec.BlockMeasured = measured
	if measured {
		rec.BlockTurbineUs, rec.BlockBothUs = rel(blockTurbine), rel(blockUnion)
	}

	t.mu.Lock()
	linkAddrs := slices.Clone(t.links)
	t.mu.Unlock()

	t.statsMu.Lock()
	defer t.statsMu.Unlock()
	st := &t.stats
	st.Slots++
	st.Sets += sets
	st.SetsMeshEarlier += setsEarlier
	st.SetLeadSum += setLeadSum
	st.SetLeadMax = max(st.SetLeadMax, setLeadMax)
	st.SetsTurbineIncomplete += setsIncomplete
	st.SetsTurbineLate += setsLate
	if measured {
		st.Blocks++
		if blockTurbine == 0 {
			st.BlocksTurbineIncomplete++
		} else {
			lead := time.Duration(blockTurbine - blockUnion)
			if lead > 0 {
				st.BlocksMeshEarlier++
				st.BlockLeadSum += lead
				st.BlockLeadMax = max(st.BlockLeadMax, lead)
			}
			if lead.Nanoseconds() > repairWindow {
				st.BlocksTurbineLate++
			}
		}
	} else {
		st.BlocksUnmeasured++
	}
	st.MeshShreds += uint64(rec.MeshShreds)
	st.MeshFirst += uint64(rec.MeshFirst)
	st.MeshAfter += uint64(rec.MeshShreds - rec.MeshFirst - rec.TurbineMissing)
	st.TurbineMissing += uint64(rec.TurbineMissing)
	st.TurbineLate += uint64(rec.TurbineLate)
	st.MeshFirstLeadSum += meshFirstLead
	st.RepairShreds += uint64(rec.RepairShreds)
	st.RepairAfterFeedSet += uint64(rec.RepairAfterFeed)
	st.RepairBeforeFeedSet += uint64(rec.RepairBeforeFeed)
	st.RepairFeedLeadSum += time.Duration(rec.RepairFeedLead) * time.Microsecond
	st.RepairNoFeedSet += uint64(rec.RepairNoFeed)
	for i := range histo {
		st.MeshFirstLeadHisto[i] += histo[i]
	}
	for id, lc := range links {
		if id == 0 || int(id) > len(linkAddrs) {
			continue
		}
		for len(t.linkCounts) < int(id) {
			t.linkCounts = append(t.linkCounts, shredLinkCounts{addr: linkAddrs[len(t.linkCounts)]})
		}
		dst := &t.linkCounts[id-1]
		dst.shreds += lc.shreds
		dst.first += lc.first
		dst.after += lc.after
		dst.turbineMissing += lc.turbineMissing
		dst.leadSum += lc.leadSum
	}
	if t.trace != nil {
		line, err := json.Marshal(rec)
		if err == nil {
			line = append(line, '\n')
			_, err = t.trace.Write(line)
		}
		if err == nil {
			err = t.trace.Flush()
		}
		if err != nil {
			t.traceDropped.Add(1)
		}
	}
}

func leadBucket(lead time.Duration) int {
	ms := lead.Milliseconds()
	for i, upper := range ShredLeadBucketUpperMs {
		if ms < upper {
			return i
		}
	}
	return len(ShredLeadBucketUpperMs)
}

func (t *shredSourceTracker) snapshot() ShredSourceStats {
	if t == nil {
		return ShredSourceStats{}
	}
	t.statsMu.Lock()
	out := t.stats
	out.Links = make([]ShredSourceLinkStats, 0, len(t.linkCounts))
	for _, lc := range t.linkCounts {
		out.Links = append(out.Links, ShredSourceLinkStats{
			Addr: lc.addr, Shreds: lc.shreds, First: lc.first, After: lc.after,
			TurbineMissing: lc.turbineMissing, MeshFirstLeadSum: lc.leadSum,
		})
	}
	t.statsMu.Unlock()
	out.FinalizeDropped = t.finalDropped.Load()
	out.TraceDropped = t.traceDropped.Load()
	return out
}

// String is the compact form for the periodic receiver log line.
func (s ShredSourceStats) String() string {
	if !s.Enabled {
		return "off"
	}
	avg := func(sum time.Duration, n uint64) float64 {
		if n == 0 {
			return 0
		}
		return float64(sum.Microseconds()) / 1000 / float64(n)
	}
	out := fmt.Sprintf("slots=%d blocks=%d blocks_mesh_earlier=%d block_lead_avg_ms=%.2f block_lead_max_ms=%.2f blocks_turbine_incomplete=%d blocks_turbine_late=%d blocks_unmeasured=%d sets=%d sets_mesh_earlier=%d set_lead_avg_ms=%.2f set_lead_max_ms=%.2f sets_turbine_incomplete=%d sets_turbine_late=%d mesh_shreds=%d mesh_first=%d mesh_after=%d turbine_missing=%d turbine_late=%d mesh_first_lead_avg_ms=%.2f lead_histo_ms=%v repair_shreds=%d repair_after_feed_set=%d repair_before_feed_set=%d repair_feed_lead_avg_ms=%.2f repair_no_feed_set=%d finalize_dropped=%d trace_dropped=%d",
		s.Slots, s.Blocks, s.BlocksMeshEarlier, avg(s.BlockLeadSum, s.BlocksMeshEarlier), float64(s.BlockLeadMax.Microseconds())/1000,
		s.BlocksTurbineIncomplete, s.BlocksTurbineLate, s.BlocksUnmeasured,
		s.Sets, s.SetsMeshEarlier, avg(s.SetLeadSum, s.SetsMeshEarlier), float64(s.SetLeadMax.Microseconds())/1000,
		s.SetsTurbineIncomplete, s.SetsTurbineLate,
		s.MeshShreds, s.MeshFirst, s.MeshAfter, s.TurbineMissing, s.TurbineLate, avg(s.MeshFirstLeadSum, s.MeshFirst),
		s.MeshFirstLeadHisto, s.RepairShreds, s.RepairAfterFeedSet, s.RepairBeforeFeedSet, avg(s.RepairFeedLeadSum, s.RepairBeforeFeedSet), s.RepairNoFeedSet,
		s.FinalizeDropped, s.TraceDropped)
	for _, l := range s.Links {
		out += fmt.Sprintf(" link[%s]=shreds:%d,first:%d,after:%d,turbine_missing:%d,first_lead_avg_ms:%.2f",
			l.Addr, l.Shreds, l.First, l.After, l.TurbineMissing, avg(l.MeshFirstLeadSum, l.First))
	}
	return out
}
