package gossip

import (
	"encoding/binary"
	"errors"
	"math/bits"
	"math/rand/v2"
)

// A pull request carries a filter of the values its sender already has: a Bloom
// filter over value hashes, limited to the hashes that share a prefix so a large
// table can be asked for in parts.

const (
	// One filter of 4,096 bits and 3 keys holds about 850 values at a 10 %
	// false positive rate, and fits a packet beside the sender's contact.
	crdsFilterBlocks = 64
	crdsFilterKeys   = 3
	crdsFilterItems  = 850
	// maxCrdsFilterKeys bounds the work a received filter can ask for.
	maxCrdsFilterKeys = 64
)

var errBadCrdsFilter = errors.New("invalid CRDS filter")

type crdsFilter struct {
	keys     []uint64
	blocks   []uint64
	numBits  uint64
	mask     uint64
	maskBits uint32
}

// newCrdsFilter returns a filter of the known hashes in one random part of the
// hash space. A table that fits one filter has one part.
func newCrdsFilter(known [][32]byte) crdsFilter {
	f := crdsFilter{
		keys:    make([]uint64, crdsFilterKeys),
		blocks:  make([]uint64, crdsFilterBlocks),
		numBits: crdsFilterBlocks * 64,
	}
	for i := range f.keys {
		f.keys[i] = rand.Uint64()
	}
	if parts := (len(known) + crdsFilterItems - 1) / crdsFilterItems; parts > 1 {
		f.maskBits = uint32(bits.Len(uint(parts - 1)))
	}
	// The prefix is in the top bits; every bit below it is set.
	f.mask = rand.Uint64() | ^uint64(0)>>f.maskBits
	for i := range known {
		if f.covers(&known[i]) {
			f.add(&known[i])
		}
	}
	return f
}

// covers reports whether the filter speaks for hash at all.
func (f *crdsFilter) covers(hash *[32]byte) bool {
	low := ^uint64(0) >> f.maskBits // zero once maskBits reaches 64
	return binary.LittleEndian.Uint64(hash[:])|low == f.mask|low
}

// bloomPosition is FNV-1a over the hash, started from the key.
func (f *crdsFilter) bloomPosition(hash *[32]byte, key uint64) uint64 {
	for _, b := range hash {
		key = (key ^ uint64(b)) * 0x100000001b3
	}
	return key % f.numBits
}

func (f *crdsFilter) add(hash *[32]byte) {
	for _, key := range f.keys {
		pos := f.bloomPosition(hash, key)
		f.blocks[pos/64] |= 1 << (pos % 64)
	}
}

// missing reports whether the filter's sender lacks the value.
func (f *crdsFilter) missing(hash *[32]byte) bool {
	if !f.covers(hash) {
		return false
	}
	for _, key := range f.keys {
		pos := f.bloomPosition(hash, key)
		if f.blocks[pos/64]&(1<<(pos%64)) == 0 {
			return true
		}
	}
	return false
}

func (f *crdsFilter) encode(e *encoder) {
	e.u64(uint64(len(f.keys)))
	for _, key := range f.keys {
		e.u64(key)
	}
	// BitVec<u64>: an optional boxed slice of blocks, then its length in bits.
	e.u8(1)
	e.u64(uint64(len(f.blocks)))
	set := 0
	for _, block := range f.blocks {
		e.u64(block)
		set += bits.OnesCount64(block)
	}
	e.u64(f.numBits)
	e.u64(uint64(set))
	e.u64(f.mask)
	e.u32(f.maskBits)
}

func decodeCrdsFilter(d *decoder) (crdsFilter, error) {
	var f crdsFilter
	var err error
	if f.keys, err = d.u64s(maxCrdsFilterKeys); err != nil {
		return f, err
	}
	some, err := d.bool()
	if err != nil {
		return f, err
	}
	if some {
		if f.blocks, err = d.u64s(packetDataSize / 8); err != nil {
			return f, err
		}
	}
	if f.numBits, err = d.u64(); err != nil {
		return f, err
	}
	if _, err = d.u64(); err != nil { // number of bits set
		return f, err
	}
	if f.mask, err = d.u64(); err != nil {
		return f, err
	}
	if f.maskBits, err = d.u32(); err != nil {
		return f, err
	}
	if f.numBits == 0 || f.numBits > uint64(len(f.blocks))*64 {
		return f, errBadCrdsFilter
	}
	return f, nil
}

func (d *decoder) u64s(maxLen uint64) ([]uint64, error) {
	n, err := d.u64()
	if err != nil {
		return nil, err
	}
	if n > maxLen {
		return nil, errBadCrdsFilter
	}
	out := make([]uint64, n)
	for i := range out {
		if out[i], err = d.u64(); err != nil {
			return nil, err
		}
	}
	return out, nil
}
