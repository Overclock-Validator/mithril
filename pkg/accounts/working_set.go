package accounts

import (
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/gagliardetto/solana-go"
)

// WorkingSet is the canonical timeline's mutable suffix: confirmed-but-unrooted
// slot writes buffered in RAM over the durable rooted store. Reads hit the
// flat map (newest unrooted value per key, O(1)); the per-slot undo journal
// makes suffix eviction — the execute-on-receipt fork switch — O(evicted
// writes) instead of a full rescan. Siblings are never materialized as state:
// a switch unwinds this suffix and re-executes the certified block.
type WorkingSet struct {
	mu            sync.RWMutex
	bySlot        map[uint64]*slotLayer
	order         []uint64               // held slots, ascending
	flat          map[[32]byte]flatEntry // newest unrooted value per key
	retainedBytes uint64                 // account capacities plus estimated per-version bookkeeping
}

type flatEntry struct {
	slot uint64 // owner slot of acct (load-bearing for undo application)
	acct *Account
}

type slotLayer struct {
	slot          uint64
	writes        map[[32]byte]*Account
	retainedBytes uint64
	// undo records, one per FIRST write of a key in this slot: what the flat
	// entry pointed at before this slot overwrote it. Applying a suffix's
	// undos newest-layer-first restores the flat map exactly.
	undo []undoPtr
}

// Include account structs, map entries and undo records as well as the backing
// array capacity. This is a conservative budget, not a measurement of the heap;
// shared account values in different slots are deliberately counted per version.
const workingSetVersionOverhead = 512

// RetainedAccountBytes estimates the cost of one immutable working-set version.
func RetainedAccountBytes(a *Account) uint64 {
	return uint64(cap(a.Data)) + workingSetVersionOverhead
}

type undoPtr struct {
	key      [32]byte
	prevSlot uint64 // meaningful when existed
	existed  bool   // false: the key had no unrooted value before this slot
}

// NewWorkingSet creates an empty suffix; reads compose Lookup over the durable
// store externally (see pkg/replay).
func NewWorkingSet() *WorkingSet {
	return &WorkingSet{
		bySlot: make(map[uint64]*slotLayer),
		flat:   make(map[[32]byte]flatEntry),
	}
}

// Add appends slot's account writes at the tip, capturing one undo record per
// first-written key. Slots must arrive in ascending order (one confirmed
// chain), so an added slot is always >= every held slot.
func (w *WorkingSet) Add(slot uint64, delta []*Account) {
	// The slot's own map and byte total need nothing of the working set, so
	// they are built before the write lock is taken: lookups by other
	// goroutines wait only for the flat map to be updated.
	writes := make(map[[32]byte]*Account, len(delta))
	var layerBytes uint64
	duplicates := false
	for _, a := range delta {
		if a == nil {
			continue
		}
		key := [32]byte(a.Key)
		if prev, exists := writes[key]; exists {
			layerBytes -= RetainedAccountBytes(prev)
			duplicates = true
		}
		writes[key] = a
		layerBytes += RetainedAccountBytes(a)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	layer, held := w.bySlot[slot]
	if held {
		w.addToHeldSlotLocked(layer, writes)
		return
	}
	layer = &slotLayer{slot: slot, writes: writes, undo: make([]undoPtr, 0, len(writes)), retainedBytes: layerBytes}
	w.bySlot[slot] = layer
	w.order = append(w.order, slot)
	w.retainedBytes += layerBytes
	// Walk the delta, not the map: a slice is cheaper to iterate, and flat
	// holds every retained key, so it is read once per key.
	for _, a := range delta {
		if a == nil {
			continue
		}
		key := [32]byte(a.Key)
		if duplicates && writes[key] != a {
			continue // a later write of the key in this delta replaced it
		}
		previous, inFlat := w.flat[key]
		switch {
		case !inFlat:
			layer.undo = append(layer.undo, undoPtr{key: key})
		case previous.slot != slot:
			// First write of this key in this slot: journal what flat held.
			layer.undo = append(layer.undo, undoPtr{key: key, prevSlot: previous.slot, existed: true})
		}
		// Newest wins. Guard on owner slot so an out-of-order add can never
		// install an older value over a newer one.
		if !inFlat || slot >= previous.slot {
			w.flat[key] = flatEntry{slot: slot, acct: a}
		}
	}
}

// addToHeldSlotLocked merges further writes into a slot the working set
// already holds.
func (w *WorkingSet) addToHeldSlotLocked(layer *slotLayer, writes map[[32]byte]*Account) {
	slot := layer.slot
	for key, a := range writes {
		previous, again := layer.writes[key]
		cost := RetainedAccountBytes(a)
		if again {
			cost -= RetainedAccountBytes(previous) // may wrap; the sums below still come out right
		}
		layer.retainedBytes += cost
		w.retainedBytes += cost
		held, inFlat := w.flat[key]
		if !again {
			if inFlat && held.slot != slot {
				layer.undo = append(layer.undo, undoPtr{key: key, prevSlot: held.slot, existed: true})
			} else if !inFlat {
				layer.undo = append(layer.undo, undoPtr{key: key})
			}
		}
		layer.writes[key] = a
		if !inFlat || slot >= held.slot {
			w.flat[key] = flatEntry{slot: slot, acct: a}
		}
	}
}

// HeldSlots reports the number of buffered unrooted slots (for RAM bounding).
func (w *WorkingSet) HeldSlots() int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return len(w.order)
}

// RetainedBytes includes every buffered slot version, not only newest keys.
func (w *WorkingSet) RetainedBytes() uint64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.retainedBytes
}

// Lookup returns the newest unrooted value for pubkey (nil, false if none held).
// No fall-through to durable; the newest held value is the correct pre-root value.
func (w *WorkingSet) Lookup(pubkey [32]byte) (*Account, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if e, ok := w.flat[pubkey]; ok {
		return e.acct, true
	}
	return nil, false
}

// LookupBatch fills out with the newest unrooted value for every matching
// pubkey. Misses are left nil. The returned accounts are retained immutable
// WorkingSet values; callers must copy-on-write before mutation.
//
// A block may contain tens of thousands of unique keys. Holding one read lock
// for the whole lookup avoids two atomic lock operations per key while still
// giving the caller a coherent view of the speculative suffix.
func (w *WorkingSet) LookupBatch(pubkeys []solana.PublicKey, out []*Account) {
	if len(pubkeys) != len(out) {
		panic("working set batch lookup length mismatch")
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	workers := min(runtime.GOMAXPROCS(0), len(pubkeys)/lookupBatchChunk)
	if workers <= 1 {
		w.lookupRangeLocked(pubkeys, out, 0, len(pubkeys))
		return
	}
	// The flat map is only read here and cannot change while the read lock is
	// held, and each run of keys writes its own part of out. Goroutines claim
	// runs as they free up, so one that starts late does less.
	var claimed atomic.Int64
	lookupRuns := func() {
		for {
			lo := int(claimed.Add(lookupBatchChunk)) - lookupBatchChunk
			if lo >= len(pubkeys) {
				return
			}
			w.lookupRangeLocked(pubkeys, out, lo, min(lo+lookupBatchChunk, len(pubkeys)))
		}
	}
	var wg sync.WaitGroup
	wg.Add(workers - 1)
	for range workers - 1 {
		go func() {
			defer wg.Done()
			lookupRuns()
		}()
	}
	lookupRuns()
	wg.Wait()
}

// lookupBatchChunk is the run of keys one goroutine looks up at a time, and
// the fewest keys worth a goroutine of their own.
const lookupBatchChunk = 512

func (w *WorkingSet) lookupRangeLocked(pubkeys []solana.PublicKey, out []*Account, lo, hi int) {
	for i := lo; i < hi; i++ {
		if e, ok := w.flat[[32]byte(pubkeys[i])]; ok {
			out[i] = e.acct
		}
	}
}

// SlotDelta is one held slot's account writes, returned for durable promotion.
type SlotDelta struct {
	Slot  uint64
	Delta []*Account
}

// PromotionPrefix returns held slots <= through (ascending) with their writes,
// to durably commit before PromotePrefix(through). Values reference the stored
// accounts.
func (w *WorkingSet) PromotionPrefix(through uint64) []SlotDelta {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.promotionChunkLocked(through, len(w.order), 0, true)
}

// PromotionChunk returns at most maxSlots oldest held slots through the caller's
// verified promotion bound. Unless allowPartial is set, an incomplete chunk
// returns nil before allocating or collecting account writes. Selection and
// collection share one read lock, so pruning cannot change the selected prefix.
// This only prepares borrowed account pointers; it does not commit, prune, or
// advance durability. Callers still own finality checks and durable commit order.
func (w *WorkingSet) PromotionChunk(through uint64, maxSlots int, allowPartial bool) []SlotDelta {
	return w.PromotionChunkWithByteLimit(through, maxSlots, 0, allowPartial)
}

// PromotionChunkWithByteLimit admits a shorter chunk once maxBytes is reached.
// Slots are atomic: the last slot may overshoot the byte target. The caller's
// verified through bound is always respected, including under memory pressure.
// Zero maxBytes preserves slot-only batching.
func (w *WorkingSet) PromotionChunkWithByteLimit(through uint64, maxSlots int, maxBytes uint64, allowPartial bool) []SlotDelta {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.promotionChunkLocked(through, maxSlots, maxBytes, allowPartial)
}

func (w *WorkingSet) promotionChunkLocked(through uint64, maxSlots int, maxBytes uint64, allowPartial bool) []SlotDelta {
	count := 0
	var bytes uint64
	for count < len(w.order) && count < maxSlots && w.order[count] <= through {
		bytes += w.bySlot[w.order[count]].retainedBytes
		count++
		if maxBytes > 0 && bytes >= maxBytes {
			break
		}
	}
	if count == 0 || (!allowPartial && count < maxSlots && (maxBytes == 0 || bytes < maxBytes)) {
		return nil
	}
	batch := make([]SlotDelta, count)
	for i, slot := range w.order[:count] {
		layer := w.bySlot[slot]
		delta := make([]*Account, 0, len(layer.writes))
		for _, a := range layer.writes {
			delta = append(delta, a)
		}
		batch[i] = SlotDelta{Slot: slot, Delta: delta}
	}
	return batch
}

// PromotePrefix drops the rooted prefix (held slots <= through); keys with no
// newer held writer fall through to durable. Caller MUST make them durable
// BEFORE this.
func (w *WorkingSet) PromotePrefix(through uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()

	kept := make([]uint64, 0, len(w.order))
	for _, slot := range w.order {
		if slot > through {
			kept = append(kept, slot)
			continue
		}
		for key := range w.bySlot[slot].writes {
			if e, ok := w.flat[key]; ok && e.slot <= through {
				delete(w.flat, key) // no surviving held writer -> durable
			}
		}
		w.retainedBytes -= w.bySlot[slot].retainedBytes
		delete(w.bySlot, slot)
	}
	w.order = kept
	// Undo records pointing into the promoted prefix now dangle; surviving
	// layers' undos are rewritten to "restore = fall through to durable",
	// which is exactly right: the promoted value IS the durable value.
	for _, slot := range w.order {
		layer := w.bySlot[slot]
		for i := range layer.undo {
			if layer.undo[i].existed && layer.undo[i].prevSlot <= through {
				layer.undo[i].existed = false
			}
		}
	}
}

// EvictFrom drops the abandoned suffix (held slots >= slot) — the fork-switch
// unwind. Undo journals apply newest-layer-first, restoring each affected key
// to its newest surviving value (or removing it so reads fall through to
// durable). Cost is O(evicted writes).
func (w *WorkingSet) EvictFrom(slot uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Identify the suffix (order is ascending).
	cut := len(w.order)
	for i, s := range w.order {
		if s >= slot {
			cut = i
			break
		}
	}
	suffix := w.order[cut:]
	if len(suffix) == 0 {
		return
	}

	// Apply undos newest layer first: for keys written in several evicted
	// layers, the OLDEST layer's undo applies last and wins — restoring the
	// pre-suffix state exactly.
	for i := len(suffix) - 1; i >= 0; i-- {
		layer := w.bySlot[suffix[i]]
		for _, u := range layer.undo {
			if !u.existed {
				delete(w.flat, u.key)
				continue
			}
			if prev, held := w.bySlot[u.prevSlot]; held && u.prevSlot < slot {
				if acct, ok := prev.writes[u.key]; ok {
					w.flat[u.key] = flatEntry{slot: u.prevSlot, acct: acct}
					continue
				}
			}
			// Previous writer already promoted (or missing): durable owns it.
			delete(w.flat, u.key)
		}
	}
	for _, s := range suffix {
		w.retainedBytes -= w.bySlot[s].retainedBytes
		delete(w.bySlot, s)
	}
	w.order = w.order[:cut]
}

// CheckInvariants verifies flat ≡ fold(bySlot in order) — test hook (I6).
func (w *WorkingSet) CheckInvariants() error {
	w.mu.RLock()
	defer w.mu.RUnlock()

	want := make(map[[32]byte]flatEntry)
	var retainedBytes uint64
	for _, slot := range w.order {
		var layerBytes uint64
		for key, acct := range w.bySlot[slot].writes {
			want[key] = flatEntry{slot: slot, acct: acct}
			layerBytes += RetainedAccountBytes(acct)
		}
		if layerBytes != w.bySlot[slot].retainedBytes {
			return errInvariant("slot retained bytes", w.bySlot[slot].retainedBytes, layerBytes)
		}
		retainedBytes += layerBytes
	}
	if retainedBytes != w.retainedBytes {
		return errInvariant("retained bytes", w.retainedBytes, retainedBytes)
	}
	if len(want) != len(w.flat) {
		return errInvariant("flat size", len(w.flat), len(want))
	}
	for key, e := range want {
		got, ok := w.flat[key]
		if !ok || got.slot != e.slot || got.acct != e.acct {
			return errInvariant("flat entry", got, e)
		}
	}
	return nil
}

type invariantError struct {
	what string
	got  any
	want any
}

func (e *invariantError) Error() string {
	return "working set invariant violated: " + e.what
}

func errInvariant(what string, got, want any) error {
	return &invariantError{what: what, got: got, want: want}
}
