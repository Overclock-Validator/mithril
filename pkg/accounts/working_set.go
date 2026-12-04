package accounts

import (
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/gagliardetto/solana-go"
)

const (
	workingSetFlatShards      = 16
	workingSetParallelMinKeys = 128
	workingSetAddMaxWorkers   = 8
)

func workingSetShardIndex(key [32]byte) int {
	return int(key[0] >> 4)
}

// WorkingSet is the canonical timeline's mutable suffix: confirmed-but-unrooted
// slot writes buffered in RAM over the durable rooted store. Reads hit the
// sharded flat map (newest unrooted value per key, O(1)); the per-slot undo
// journal makes suffix eviction (the execute-on-receipt fork switch)
// O(evicted writes) instead of a full rescan. Siblings are never materialized
// as state: a switch unwinds this suffix and re-executes the certified block.
type WorkingSet struct {
	mu            sync.RWMutex
	bySlot        map[uint64]*slotLayer
	order         []uint64                                     // held slots, ascending
	flat          [workingSetFlatShards]map[[32]byte]flatEntry // newest unrooted value per key, sharded by key[0]>>4
	retainedBytes uint64                                       // account capacities plus estimated per-version bookkeeping
}

type flatEntry struct {
	slot uint64 // owner slot of acct (load-bearing for undo application)
	acct *Account
}

type slotLayer struct {
	slot          uint64
	writes        map[[32]byte]*Account
	unique        []*Account
	shardAccts    [workingSetFlatShards][]*Account
	merged        bool // true if addToHeldSlotLocked merged extra writes into this slot
	retainedBytes uint64
	// undo records, partitioned by flat shard, one per FIRST write of a key in
	// this slot: what the flat entry pointed at before this slot overwrote it.
	// Applying a suffix's undos newest-layer-first restores the flat map exactly.
	shardUndos [workingSetFlatShards][]undoPtr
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
	w := &WorkingSet{
		bySlot: make(map[uint64]*slotLayer),
	}
	for s := range w.flat {
		w.flat[s] = make(map[[32]byte]flatEntry)
	}
	return w
}

// PreparedSlotLayer holds the lock-free per-slot write map, shard partitions,
// and byte count computed ahead of WorkingSet.AddPrepared so callers can
// overlap map construction with bank hash calculation.
type PreparedSlotLayer struct {
	writes     map[[32]byte]*Account
	unique     []*Account
	shardAccts [workingSetFlatShards][]*Account
	layerBytes uint64
}

// PrepareSlotLayer builds a slot's write map, per-shard account slices, and
// retained-byte total without touching the WorkingSet. delta and its accounts
// must remain immutable until AddPrepared finishes.
func PrepareSlotLayer(delta []*Account) *PreparedSlotLayer {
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

	unique := make([]*Account, 0, len(writes))
	var shardCounts [workingSetFlatShards]int
	for _, a := range delta {
		if a == nil {
			continue
		}
		key := [32]byte(a.Key)
		if duplicates && writes[key] != a {
			continue
		}
		unique = append(unique, a)
		shardCounts[workingSetShardIndex(key)]++
	}

	var shardAccts [workingSetFlatShards][]*Account
	if len(unique) > 0 {
		backing := make([]*Account, len(unique))
		off := 0
		for s := range shardAccts {
			n := shardCounts[s]
			shardAccts[s] = backing[off : off : off+n]
			off += n
		}
		for _, a := range unique {
			s := workingSetShardIndex([32]byte(a.Key))
			shardAccts[s] = append(shardAccts[s], a)
		}
	}

	return &PreparedSlotLayer{
		writes:     writes,
		unique:     unique,
		shardAccts: shardAccts,
		layerBytes: layerBytes,
	}
}

// Add appends slot's account writes at the tip, capturing one undo record per
// first-written key. Slots must arrive in ascending order (one confirmed
// chain), so an added slot is always >= every held slot.
func (w *WorkingSet) Add(slot uint64, delta []*Account) {
	w.AddPrepared(slot, PrepareSlotLayer(delta))
}

// AddPrepared attaches a prebuilt PreparedSlotLayer to the working set under
// the write lock, updating the 16 flat shards in parallel when worthwhile.
func (w *WorkingSet) AddPrepared(slot uint64, prepared *PreparedSlotLayer) {
	if prepared == nil {
		prepared = PrepareSlotLayer(nil)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	layer, held := w.bySlot[slot]
	if held {
		w.addToHeldSlotLocked(layer, prepared.writes)
		return
	}
	layer = &slotLayer{
		slot:          slot,
		writes:        prepared.writes,
		unique:        prepared.unique,
		shardAccts:    prepared.shardAccts,
		retainedBytes: prepared.layerBytes,
	}
	w.bySlot[slot] = layer
	w.order = append(w.order, slot)
	w.retainedBytes += prepared.layerBytes

	updateShard := func(s int) {
		accts := layer.shardAccts[s]
		if len(accts) == 0 {
			return
		}
		flat := w.flat[s]
		undos := make([]undoPtr, 0, len(accts))
		for _, a := range accts {
			key := [32]byte(a.Key)
			previous, inFlat := flat[key]
			switch {
			case !inFlat:
				undos = append(undos, undoPtr{key: key})
			case previous.slot != slot:
				// First write of this key in this slot: journal what flat held.
				undos = append(undos, undoPtr{key: key, prevSlot: previous.slot, existed: true})
			}
			// Newest wins. Guard on owner slot so an out-of-order add can never
			// install an older value over a newer one.
			if !inFlat || slot >= previous.slot {
				flat[key] = flatEntry{slot: slot, acct: a}
			}
		}
		layer.shardUndos[s] = undos
	}

	workers := min(workingSetAddMaxWorkers, runtime.GOMAXPROCS(0))
	if len(prepared.unique) < workingSetParallelMinKeys || workers <= 1 {
		for s := range workingSetFlatShards {
			updateShard(s)
		}
		return
	}

	var nextShard atomic.Int32
	run := func() {
		for {
			s := int(nextShard.Add(1)) - 1
			if s >= workingSetFlatShards {
				return
			}
			updateShard(s)
		}
	}
	var wg sync.WaitGroup
	wg.Add(workers - 1)
	for range workers - 1 {
		go func() {
			defer wg.Done()
			run()
		}()
	}
	run()
	wg.Wait()
}

// addToHeldSlotLocked merges further writes into a slot the working set
// already holds.
func (w *WorkingSet) addToHeldSlotLocked(layer *slotLayer, writes map[[32]byte]*Account) {
	slot := layer.slot
	layer.merged = true
	for key, a := range writes {
		s := workingSetShardIndex(key)
		flat := w.flat[s]
		previous, again := layer.writes[key]
		cost := RetainedAccountBytes(a)
		if again {
			cost -= RetainedAccountBytes(previous) // may wrap; the sums below still come out right
		}
		layer.retainedBytes += cost
		w.retainedBytes += cost
		held, inFlat := flat[key]
		if !again {
			layer.shardAccts[s] = append(layer.shardAccts[s], a)
			if inFlat && held.slot != slot {
				layer.shardUndos[s] = append(layer.shardUndos[s], undoPtr{key: key, prevSlot: held.slot, existed: true})
			} else if !inFlat {
				layer.shardUndos[s] = append(layer.shardUndos[s], undoPtr{key: key})
			}
		}
		layer.writes[key] = a
		if !inFlat || slot >= held.slot {
			flat[key] = flatEntry{slot: slot, acct: a}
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
	if e, ok := w.flat[workingSetShardIndex(pubkey)][pubkey]; ok {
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
		key := [32]byte(pubkeys[i])
		if e, ok := w.flat[workingSetShardIndex(key)][key]; ok {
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
		var delta []*Account
		if !layer.merged && len(layer.unique) == len(layer.writes) {
			delta = make([]*Account, len(layer.unique))
			copy(delta, layer.unique)
		} else {
			delta = make([]*Account, 0, len(layer.writes))
			for _, a := range layer.writes {
				delta = append(delta, a)
			}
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

	promoted := make([]*slotLayer, 0, len(w.order))
	surviving := make([]*slotLayer, 0, len(w.order))
	kept := make([]uint64, 0, len(w.order))
	for _, slot := range w.order {
		layer := w.bySlot[slot]
		if slot > through {
			kept = append(kept, slot)
			surviving = append(surviving, layer)
			continue
		}
		promoted = append(promoted, layer)
		w.retainedBytes -= layer.retainedBytes
		delete(w.bySlot, slot)
	}
	w.order = kept
	if len(promoted) == 0 {
		return
	}

	pruneShard := func(s int) {
		flat := w.flat[s]
		for _, layer := range promoted {
			for _, a := range layer.shardAccts[s] {
				key := [32]byte(a.Key)
				if e, ok := flat[key]; ok && e.slot <= through {
					delete(flat, key) // no surviving held writer -> durable
				}
			}
		}
		// Undo records pointing into the promoted prefix now dangle; surviving
		// layers' undos are rewritten to "restore = fall through to durable",
		// which is exactly right: the promoted value IS the durable value.
		for _, layer := range surviving {
			undos := layer.shardUndos[s]
			for i := range undos {
				if undos[i].existed && undos[i].prevSlot <= through {
					undos[i].existed = false
				}
			}
		}
	}

	workers := min(workingSetFlatShards, runtime.GOMAXPROCS(0))
	if len(promoted) < 4 || workers <= 1 {
		for s := range workingSetFlatShards {
			pruneShard(s)
		}
		return
	}

	var nextShard atomic.Int32
	run := func() {
		for {
			s := int(nextShard.Add(1)) - 1
			if s >= workingSetFlatShards {
				return
			}
			pruneShard(s)
		}
	}
	var wg sync.WaitGroup
	wg.Add(workers - 1)
	for range workers - 1 {
		go func() {
			defer wg.Done()
			run()
		}()
	}
	run()
	wg.Wait()
}

// EvictFrom discards held slots >= slot, restoring the flat map to the exact
// pre-slot state via the undo journal (newest layer first). Fork-switch unwind.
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
	// layers, the OLDEST layer's undo applies last and wins, restoring the
	// pre-suffix state exactly.
	for i := len(suffix) - 1; i >= 0; i-- {
		layer := w.bySlot[suffix[i]]
		for s := range workingSetFlatShards {
			flat := w.flat[s]
			for _, u := range layer.shardUndos[s] {
				if !u.existed {
					delete(flat, u.key)
					continue
				}
				if prev, held := w.bySlot[u.prevSlot]; held && u.prevSlot < slot {
					if acct, ok := prev.writes[u.key]; ok {
						flat[u.key] = flatEntry{slot: u.prevSlot, acct: acct}
						continue
					}
				}
				// Previous writer already promoted (or missing): durable owns it.
				delete(flat, u.key)
			}
		}
	}
	for _, s := range suffix {
		w.retainedBytes -= w.bySlot[s].retainedBytes
		delete(w.bySlot, s)
	}
	w.order = w.order[:cut]
}

// CheckInvariants verifies flat === fold(bySlot in order) — test hook (I6).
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
	flatTotal := 0
	for s := range workingSetFlatShards {
		flatTotal += len(w.flat[s])
	}
	if len(want) != flatTotal {
		return errInvariant("flat size", flatTotal, len(want))
	}
	for key, e := range want {
		got, ok := w.flat[workingSetShardIndex(key)][key]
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
