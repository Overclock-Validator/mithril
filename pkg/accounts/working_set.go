package accounts

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/gagliardetto/solana-go"
)

// AccountHeader holds an account's scalar metadata and data length without
// allocating or copying its payload bytes.
type AccountHeader struct {
	Key        solana.PublicKey
	Lamports   uint64
	Owner      [32]byte
	Executable bool
	RentEpoch  uint64
	DataLen    uint64
}

// ErrAccountDataLimit means a working-set lookup refused an account before
// rebuilding or returning payload data larger than the caller's budget.
var ErrAccountDataLimit = errors.New("working set: account data limit exceeded")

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
	revision      uint64                                       // changes under mu with every visible account-view mutation
	// generation is odd while EvictFrom rewrites the suffix and even otherwise.
	// Add and PromotePrefix leave it unchanged: they never alter the value a
	// key had at an already held slot. Readers outside the lock use it as a
	// seqlock to detect that a fork switch replaced slots they may have read.
	generation atomic.Uint64

	// Compaction: once a key has two finalized versions, the older one is kept
	// as the XOR difference from the next newer version instead of a full
	// copy. Values are unchanged (readers rebuild them), so revision and
	// generation do not move. compactedThrough is the highest slot compacted;
	// lastFinal maps each key to the newest compacted-range layer holding it
	// in full.
	compactedThrough uint64
	mergeEpoch       uint64
	lastFinal        map[[32]byte]uint64
}

type flatEntry struct {
	slot uint64 // owner slot of acct (load-bearing for undo application)
	acct *Account
}

type slotLayer struct {
	slot          uint64
	writes        map[[32]byte]*Account
	compacted     map[[32]byte]compactedVersion // versions kept as differences; disjoint from writes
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

// compactedVersion is an account version stored as the XOR difference that
// turns the next newer held version of the same key back into it.
type compactedVersion struct {
	diff []byte
	slot uint64 // the account's Slot field
}

// compactMinData is the smallest account data compacted; below it a full copy
// costs little more than a difference.
const compactMinData = 512

// compactedVersionOverhead budgets the map entry and slice header of one
// compacted version.
const compactedVersionOverhead = 128

func compactedBytes(c compactedVersion) uint64 { return uint64(cap(c.diff)) + compactedVersionOverhead }

func historyVersion(a *Account) *history.Version {
	return &history.Version{Lamports: a.Lamports, Owner: a.Owner, Executable: a.Executable, RentEpoch: a.RentEpoch, Data: a.Data}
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
	w.revision++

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
	w.mergeEpoch++
	if slot <= w.compactedThrough {
		w.expandLocked()
	}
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
			if !inFlat {
				layer.shardUndos[s] = append(layer.shardUndos[s], undoPtr{key: key})
			} else if held.slot < slot {
				layer.shardUndos[s] = append(layer.shardUndos[s], undoPtr{key: key, prevSlot: held.slot, existed: true})
			} else if held.slot > slot {
				// Non-tip insert: find the previous older writer for this
				// layer's undo, and re-link the next newer writer's undo to slot.
				var prevSlot uint64
				hasPrev := false
				var nextLayer *slotLayer
				for _, ordSlot := range w.order {
					if ordSlot == slot {
						continue
					}
					other := w.bySlot[ordSlot]
					_, wrote := other.writes[key]
					_, comp := other.compacted[key]
					if !wrote && !comp {
						continue
					}
					if ordSlot < slot {
						prevSlot = ordSlot
						hasPrev = true
					} else if nextLayer == nil {
						nextLayer = other
						break
					}
				}
				if hasPrev {
					layer.shardUndos[s] = append(layer.shardUndos[s], undoPtr{key: key, prevSlot: prevSlot, existed: true})
				} else {
					layer.shardUndos[s] = append(layer.shardUndos[s], undoPtr{key: key})
				}
				if nextLayer != nil {
					for i := range nextLayer.shardUndos[s] {
						if nextLayer.shardUndos[s][i].key == key {
							nextLayer.shardUndos[s][i] = undoPtr{key: key, prevSlot: slot, existed: true}
							break
						}
					}
				}
			}
		}
		layer.writes[key] = a
		if !inFlat || slot >= held.slot {
			flat[key] = flatEntry{slot: slot, acct: a}
		}
	}
}

// Revision identifies one account view for this WorkingSet's lifetime. Capture
// it when publishing a completed bank, then check it around request-local reads.
func (w *WorkingSet) Revision() uint64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.revision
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

// LookupAt returns the newest unrooted value for pubkey written at or below
// maxSlot, so a reader can resolve a key as of an older replayed bank while
// replay keeps adding slots. A miss means no held slot at or below maxSlot
// wrote the key and the durable store owns the value.
func (w *WorkingSet) LookupAt(pubkey [32]byte, maxSlot uint64) (*Account, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	e, ok := w.flat[workingSetShardIndex(pubkey)][pubkey]
	if !ok {
		return nil, false // flat is the fold of every held layer
	}
	if e.slot <= maxSlot {
		return e.acct, true
	}
	for i := len(w.order) - 1; i >= 0; i-- {
		slot := w.order[i]
		if slot > maxSlot {
			continue
		}
		layer := w.bySlot[slot]
		if a, ok := layer.writes[pubkey]; ok {
			return a, true
		}
		if _, ok := layer.compacted[pubkey]; ok {
			return w.rebuildLocked(i, pubkey), true
		}
	}
	return nil, false
}

// LookupAtWithDataLimit is LookupAt that rejects an account whose payload at
// maxSlot exceeds maxDataBytes before cloning/rebuilding a compacted version.
func (w *WorkingSet) LookupAtWithDataLimit(pubkey [32]byte, maxSlot uint64, maxDataBytes uint64) (*Account, bool, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	e, ok := w.flat[workingSetShardIndex(pubkey)][pubkey]
	if !ok {
		return nil, false, nil
	}
	if e.slot <= maxSlot {
		if e.acct != nil && e.acct.Lamports != 0 && uint64(len(e.acct.Data)) > maxDataBytes {
			return nil, false, ErrAccountDataLimit
		}
		return e.acct, true, nil
	}
	for i := len(w.order) - 1; i >= 0; i-- {
		slot := w.order[i]
		if slot > maxSlot {
			continue
		}
		layer := w.bySlot[slot]
		if a, ok := layer.writes[pubkey]; ok {
			if a != nil && a.Lamports != 0 && uint64(len(a.Data)) > maxDataBytes {
				return nil, false, ErrAccountDataLimit
			}
			return a, true, nil
		}
		if _, ok := layer.compacted[pubkey]; ok {
			hdr := w.rebuildHeaderLocked(i, pubkey)
			if hdr.Lamports != 0 && hdr.DataLen > maxDataBytes {
				return nil, false, ErrAccountDataLimit
			}
			return w.rebuildLocked(i, pubkey), true, nil
		}
	}
	return nil, false, nil
}

// LookupHeaderAt returns an account's metadata at or below maxSlot without
// cloning or rebuilding compacted account payload bytes.
func (w *WorkingSet) LookupHeaderAt(pubkey [32]byte, maxSlot uint64) (*AccountHeader, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	headerFromAccount := func(a *Account) *AccountHeader {
		if a == nil {
			return nil
		}
		return &AccountHeader{
			Key:        solana.PublicKey(pubkey),
			Lamports:   a.Lamports,
			Owner:      a.Owner,
			Executable: a.Executable,
			RentEpoch:  a.RentEpoch,
			DataLen:    uint64(len(a.Data)),
		}
	}
	e, ok := w.flat[workingSetShardIndex(pubkey)][pubkey]
	if !ok {
		return nil, false
	}
	if e.slot <= maxSlot {
		return headerFromAccount(e.acct), true
	}
	for i := len(w.order) - 1; i >= 0; i-- {
		slot := w.order[i]
		if slot > maxSlot {
			continue
		}
		layer := w.bySlot[slot]
		if a, ok := layer.writes[pubkey]; ok {
			return headerFromAccount(a), true
		}
		if _, ok := layer.compacted[pubkey]; ok {
			hdr := w.rebuildHeaderLocked(i, pubkey)
			return &hdr, true
		}
	}
	return nil, false
}

func (w *WorkingSet) rebuildHeaderLocked(i int, key [32]byte) AccountHeader {
	var chain []compactedVersion
	var base *Account
	for j := i; j < len(w.order) && base == nil; j++ {
		layer := w.bySlot[w.order[j]]
		if a, ok := layer.writes[key]; ok {
			base = a
		} else if c, ok := layer.compacted[key]; ok {
			chain = append(chain, c)
		}
	}
	if base == nil {
		panic("working set: compacted version without a newer full version")
	}
	h := history.VersionHeader{
		Lamports:   base.Lamports,
		Owner:      base.Owner,
		Executable: base.Executable,
		RentEpoch:  base.RentEpoch,
		DataLen:    uint64(len(base.Data)),
	}
	for k := len(chain) - 1; k >= 0; k-- {
		if err := history.ApplyXorHeader(&h, chain[k].diff, false); err != nil {
			panic("working set: corrupt compacted version: " + err.Error())
		}
	}
	return AccountHeader{
		Key:        solana.PublicKey(key),
		Lamports:   h.Lamports,
		Owner:      h.Owner,
		Executable: h.Executable,
		RentEpoch:  h.RentEpoch,
		DataLen:    h.DataLen,
	}
}

// rebuildLocked returns the version of key held compacted in the layer at
// order[i], by applying differences backward from the next full version.
func (w *WorkingSet) rebuildLocked(i int, key [32]byte) *Account {
	var chain []compactedVersion
	var base *Account
	for j := i; j < len(w.order) && base == nil; j++ {
		layer := w.bySlot[w.order[j]]
		if a, ok := layer.writes[key]; ok {
			base = a
		} else if c, ok := layer.compacted[key]; ok {
			chain = append(chain, c)
		}
	}
	if base == nil {
		panic("working set: compacted version without a newer full version")
	}
	v := historyVersion(base).Clone()
	for k := len(chain) - 1; k >= 0; k-- {
		if err := history.ApplyXor(v, chain[k].diff, false); err != nil {
			panic("working set: corrupt compacted version: " + err.Error())
		}
	}
	return &Account{Key: solana.PublicKey(key), Lamports: v.Lamports, Data: v.Data, Owner: v.Owner, Executable: v.Executable, RentEpoch: v.RentEpoch, Slot: chain[0].slot}
}

// layerVersionsLocked returns every version held in the layers order[lo:hi],
// rebuilding compacted ones in a single newest-to-oldest pass per key.
func (w *WorkingSet) layerVersionsLocked(lo, hi int) [][]*Account {
	out := make([][]*Account, hi-lo)
	need := make(map[[32]byte]bool)
	for i := lo; i < hi; i++ {
		layer := w.bySlot[w.order[i]]
		out[i-lo] = make([]*Account, 0, len(layer.writes)+len(layer.compacted))
		for _, a := range layer.writes {
			out[i-lo] = append(out[i-lo], a)
		}
		for k := range layer.compacted {
			need[k] = true
		}
	}
	if len(need) == 0 {
		return out
	}
	cur := make(map[[32]byte]*history.Version, len(need))
	for i := len(w.order) - 1; i >= lo; i-- {
		layer := w.bySlot[w.order[i]]
		for k := range need {
			if a, ok := layer.writes[k]; ok {
				cur[k] = historyVersion(a)
				continue
			}
			c, ok := layer.compacted[k]
			if !ok {
				continue
			}
			v := cur[k].Clone()
			if err := history.ApplyXor(v, c.diff, false); err != nil {
				panic("working set: corrupt compacted version: " + err.Error())
			}
			cur[k] = v
			if i < hi {
				out[i-lo] = append(out[i-lo], &Account{Key: solana.PublicKey(k), Lamports: v.Lamports, Data: v.Data, Owner: v.Owner, Executable: v.Executable, RentEpoch: v.RentEpoch, Slot: c.slot})
			}
		}
	}
	return out
}

// ModifiedKeys groups the writes from a single retained bank. Do not hold the
// replay lock while reconstructing older versions whose owner is compacted.
func (w *WorkingSet) ModifiedKeys(slot uint64, programs map[solana.PublicKey]bool, limit int) (map[solana.PublicKey][]solana.PublicKey, bool) {
	w.mu.RLock()
	layer := w.bySlot[slot]
	if layer == nil || len(layer.writes)+len(layer.compacted) > limit {
		w.mu.RUnlock()
		return nil, false
	}
	keys := make(map[solana.PublicKey][]solana.PublicKey)
	add := func(a *Account) {
		if a.Lamports != 0 && programs[a.Owner] {
			keys[a.Owner] = append(keys[a.Owner], a.Key)
		}
	}
	for _, a := range layer.writes {
		add(a)
	}
	compacted := make([][32]byte, 0, len(layer.compacted))
	for k := range layer.compacted {
		compacted = append(compacted, k)
	}
	w.mu.RUnlock()
	for _, k := range compacted {
		hdr, ok := w.LookupHeaderAt(k, slot)
		if !ok {
			return nil, false
		}
		if hdr != nil && hdr.Lamports != 0 && programs[hdr.Owner] {
			keys[hdr.Owner] = append(keys[hdr.Owner], hdr.Key)
		}
	}
	return keys, true
}

// ModifiedAccountKeys returns the subset of wanted keys modified (written,
// updated, or deleted) in the retained bank at slot without reading account
// payloads. ok is false when slot is no longer retained in the working set.
func (w *WorkingSet) ModifiedAccountKeys(slot uint64, wanted map[[32]byte]struct{}) (map[[32]byte]struct{}, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	layer := w.bySlot[slot]
	if layer == nil {
		return nil, false
	}
	if len(wanted) == 0 {
		return nil, true
	}
	var matched map[[32]byte]struct{}
	if len(wanted) <= len(layer.writes)+len(layer.compacted) {
		for k := range wanted {
			if _, ok := layer.writes[k]; ok {
				if matched == nil {
					matched = make(map[[32]byte]struct{})
				}
				matched[k] = struct{}{}
				continue
			}
			if _, ok := layer.compacted[k]; ok {
				if matched == nil {
					matched = make(map[[32]byte]struct{})
				}
				matched[k] = struct{}{}
			}
		}
		return matched, true
	}
	for k := range layer.writes {
		if _, ok := wanted[k]; ok {
			if matched == nil {
				matched = make(map[[32]byte]struct{})
			}
			matched[k] = struct{}{}
		}
	}
	for k := range layer.compacted {
		if _, ok := wanted[k]; ok {
			if matched == nil {
				matched = make(map[[32]byte]struct{})
			}
			matched[k] = struct{}{}
		}
	}
	return matched, true
}

// Generation returns the eviction seqlock counter (odd while an eviction is
// in progress).
func (w *WorkingSet) Generation() uint64 {
	return w.generation.Load()
}

// RangeVersions calls fn for every held version of every account, oldest slot
// first. It holds the read lock throughout, so replay's next Add waits for it:
// keep fn to a cheap filter. fn must not retain or modify a.
func (w *WorkingSet) RangeVersions(fn func(slot uint64, a *Account)) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	for i, versions := range w.layerVersionsLocked(0, len(w.order)) {
		for _, a := range versions {
			fn(w.order[i], a)
		}
	}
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
	// Compacted holds this slot's versions that the working set keeps as
	// differences. Each one turns the next newer version of the same key in
	// the same promotion batch back into this version; the newest version of
	// every key in a batch is always in Delta, so a newest-wins fold can ignore
	// Compacted entirely. History rebuilds them (ResolveVersions).
	Compacted []CompactedAccount
}

// CompactedAccount is one version stored as an XOR difference (history.AppendXor
// of this version and the next newer one).
type CompactedAccount struct {
	Key  [32]byte
	Diff []byte
	Slot uint64 // the account's Slot field
}

// ResolveVersions calls fn for every version in a promotion batch, slot by
// slot ascending, rebuilding compacted versions from the batch itself. Within
// a slot the order is unspecified. fn must not retain the account's data past
// the call for rebuilt versions; full versions are the stored values.
func ResolveVersions(batch []SlotDelta, fn func(slot uint64, a *Account)) {
	rebuilt := make([]map[[32]byte]*Account, len(batch))
	// Newest to oldest: a compacted version is rebuilt from the next newer one.
	next := make(map[[32]byte]*history.Version)
	for i := len(batch) - 1; i >= 0; i-- {
		for _, a := range batch[i].Delta {
			next[[32]byte(a.Key)] = historyVersion(a)
		}
		if len(batch[i].Compacted) == 0 {
			continue
		}
		rebuilt[i] = make(map[[32]byte]*Account, len(batch[i].Compacted))
		for _, c := range batch[i].Compacted {
			newer, ok := next[c.Key]
			if !ok {
				panic("working set: compacted version without a newer version in its batch")
			}
			v := newer.Clone()
			if err := history.ApplyXor(v, c.Diff, false); err != nil {
				panic("working set: corrupt compacted version: " + err.Error())
			}
			next[c.Key] = v
			rebuilt[i][c.Key] = &Account{Key: solana.PublicKey(c.Key), Lamports: v.Lamports, Data: v.Data, Owner: v.Owner, Executable: v.Executable, RentEpoch: v.RentEpoch, Slot: c.Slot}
		}
	}
	for i, sd := range batch {
		for _, a := range sd.Delta {
			fn(sd.Slot, a)
		}
		for _, a := range rebuilt[i] {
			fn(sd.Slot, a)
		}
	}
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
	// Full versions are handed over as stored; compacted ones stay differences
	// (cheap under the read lock). A key whose newest version in the batch is
	// compacted (its next version lies beyond the batch) is rebuilt here, so
	// every key's newest batch version is full.
	batch := make([]SlotDelta, count)
	anyCompacted := false
	for _, slot := range w.order[:count] {
		if len(w.bySlot[slot].compacted) > 0 {
			anyCompacted = true
			break
		}
	}
	if !anyCompacted {
		// Nothing to rebuild: hand every layer's writes over as stored.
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
	newest := make(map[[32]byte]bool)
	for i := count - 1; i >= 0; i-- {
		layer := w.bySlot[w.order[i]]
		sd := SlotDelta{Slot: w.order[i], Delta: make([]*Account, 0, len(layer.writes))}
		for k, a := range layer.writes {
			sd.Delta = append(sd.Delta, a)
			newest[k] = true
		}
		for k, c := range layer.compacted {
			if newest[k] {
				sd.Compacted = append(sd.Compacted, CompactedAccount{Key: k, Diff: c.diff, Slot: c.slot})
				continue
			}
			sd.Delta = append(sd.Delta, w.rebuildLocked(i, k))
			newest[k] = true
		}
		batch[i] = sd
	}
	return batch
}

// PromotePrefix drops the rooted prefix (held slots <= through); keys with no
// newer held writer fall through to durable. Caller MUST make them durable
// BEFORE this.
func (w *WorkingSet) PromotePrefix(through uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.order) == 0 || w.order[0] > through {
		return
	}
	w.revision++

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
	for k, s := range w.lastFinal {
		if s <= through {
			delete(w.lastFinal, k)
		}
	}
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
		if slot > 0 && slot <= w.compactedThrough {
			w.compactedThrough = slot - 1 // nothing held there; compaction resumes from slot
		}
		return
	}
	w.revision++
	w.generation.Add(1) // odd: the suffix is being rewritten
	defer w.generation.Add(1)
	if slot <= w.compactedThrough {
		// Compaction covers only finalized slots, so this is unexpected: keep
		// it correct by restoring every compacted version in full first.
		w.expandLocked()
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

// expandLocked turns every compacted version back into a full one.
func (w *WorkingSet) expandLocked() {
	versions := w.layerVersionsLocked(0, len(w.order))
	for i, slot := range w.order {
		layer := w.bySlot[slot]
		if len(layer.compacted) == 0 {
			continue
		}
		for _, a := range versions[i] {
			k := [32]byte(a.Key)
			c, ok := layer.compacted[k]
			if !ok {
				continue
			}
			layer.writes[k] = a
			shard := workingSetShardIndex(k)
			layer.shardAccts[shard] = append(layer.shardAccts[shard], a)
			cost := RetainedAccountBytes(a)
			old := compactedBytes(c)
			layer.retainedBytes += cost - old
			w.retainedBytes += cost - old
		}
		layer.compacted = nil
	}
	w.compactedThrough = 0
	w.lastFinal = nil
}

// CompactThrough keeps older versions of finalized slots (<= through) as
// differences from the next newer finalized version. Finalized slots are never
// evicted, so differences never point into a suffix a fork switch removes.
// Differences are computed under the read lock; the swap takes the write lock
// briefly. It returns the number of versions compacted.
func (w *WorkingSet) CompactThrough(through uint64) int {
	type swap struct {
		slot uint64
		key  [32]byte
		full *Account
		c    compactedVersion
	}
	w.mu.RLock()
	from := w.compactedThrough
	mergeEpoch := w.mergeEpoch
	gen := w.generation.Load()
	if through <= from || gen&1 == 1 {
		w.mu.RUnlock()
		return 0
	}
	last := make(map[[32]byte]uint64)
	lookupLast := func(k [32]byte) (uint64, bool) {
		if s, ok := last[k]; ok {
			return s, true
		}
		s, ok := w.lastFinal[k]
		return s, ok
	}
	// Under the read lock, only copy references: which full version each new
	// finalized version supersedes. Differences are computed after releasing
	// it, so a pending Add never waits on compaction and, behind it, every
	// reader (Go's RWMutex queues new readers behind a waiting writer).
	type pair struct {
		slot      uint64 // layer holding the superseded full version
		key       [32]byte
		full, cur *Account
	}
	var pairs []pair
	covered := from // the highest held slot processed: finality can run ahead of the tail
	for _, slot := range w.order {
		if slot <= from {
			continue
		}
		if slot > through {
			break
		}
		covered = slot
		layer := w.bySlot[slot]
		for k, cur := range layer.writes {
			// A dummy placeholder still ends the chain: no difference may span
			// it, since rebuilding walks to the next layer holding the key.
			if p, ok := lookupLast(k); ok && !cur.IsDummy {
				if prevLayer := w.bySlot[p]; prevLayer != nil {
					// Small accounts save too little to be worth a difference.
					if full, ok := prevLayer.writes[k]; ok && !full.IsDummy && len(full.Data) >= compactMinData {
						pairs = append(pairs, pair{slot: p, key: k, full: full, cur: cur})
					}
				}
			}
			last[k] = slot
		}
	}
	w.mu.RUnlock()
	if covered == from {
		return 0
	}
	// Account values are immutable once added, so this needs no lock.
	// Differences share slabs: one allocation per 256 KiB instead of one per
	// version, which keeps garbage collection work down.
	swaps := make([]swap, len(pairs))
	var scratch, slab []byte
	for i, p := range pairs {
		scratch = history.AppendXor(scratch[:0], historyVersion(p.full), historyVersion(p.cur))
		if cap(slab)-len(slab) < len(scratch) {
			slab = make([]byte, 0, max(256<<10, len(scratch)))
		}
		start := len(slab)
		slab = append(slab, scratch...)
		d := slab[start:len(slab):len(slab)]
		swaps[i] = swap{slot: p.slot, key: p.key, full: p.full, c: compactedVersion{diff: d, slot: p.full.Slot}}
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.compactedThrough != from || w.generation.Load() != gen || w.mergeEpoch != mergeEpoch {
		return 0 // a fork switch, held-slot merge, or another compaction ran; try again later
	}
	done := 0
	touched := make(map[*slotLayer]uint16) // per layer, the shards that lost a full version
	for _, sw := range swaps {
		layer := w.bySlot[sw.slot]
		if layer == nil || layer.writes[sw.key] != sw.full {
			continue // promoted meanwhile
		}
		delete(layer.writes, sw.key)
		touched[layer] |= 1 << workingSetShardIndex(sw.key)
		if layer.compacted == nil {
			layer.compacted = make(map[[32]byte]compactedVersion)
		}
		layer.compacted[sw.key] = sw.c
		freed := RetainedAccountBytes(sw.full)
		added := compactedBytes(sw.c)
		layer.retainedBytes = layer.retainedBytes - freed + added
		w.retainedBytes = w.retainedBytes - freed + added
		done++
	}
	for layer, shards := range touched {
		layer.forgetCompacted(shards)
	}
	if w.lastFinal == nil {
		w.lastFinal = make(map[[32]byte]uint64, len(last))
	}
	for k, s := range last {
		if _, held := w.bySlot[s]; held {
			w.lastFinal[k] = s
		}
	}
	w.compactedThrough = covered
	return done
}

// forgetCompacted drops the layer's other references to the versions it now
// holds as differences, so that their data can be freed. shards has a bit for
// every flat shard that lost a version; each such list is filtered once. A
// compacted key's newest version is always held in full by a later layer,
// whose own entry prunes the flat map when that layer is promoted.
func (l *slotLayer) forgetCompacted(shards uint16) {
	l.unique = nil
	l.merged = true // promotion reads this layer from writes, not unique
	for shard := range workingSetFlatShards {
		if shards&(1<<shard) == 0 {
			continue
		}
		accts := l.shardAccts[shard]
		kept := accts[:0]
		for _, a := range accts {
			if _, compacted := l.compacted[[32]byte(a.Key)]; !compacted {
				kept = append(kept, a)
			}
		}
		clear(accts[len(kept):])
		l.shardAccts[shard] = kept
	}
}

// CompactedThrough returns the highest slot compaction has covered.
func (w *WorkingSet) CompactedThrough() uint64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.compactedThrough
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
		for key, c := range w.bySlot[slot].compacted {
			if _, both := w.bySlot[slot].writes[key]; both {
				return errInvariant("version both full and compacted", key, slot)
			}
			delete(want, key) // a newer layer must hold it in full
			layerBytes += compactedBytes(c)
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
