package turbine

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/klauspost/compress/zstd"
)

// Compact blocks: the tier behind the kept raw shreds
// (SetArchiveRetention). A slot leaving the raw window is rewritten as its
// data shreds 0..last only, zstd-compressed, about a seventh of the raw size:
// enough to execute the block again, not enough to answer a repair request
// for a coding shred. The tier is bounded by bytes; the oldest slots go
// first.
//
// File: zstd( magic, then per data shred a little-endian uint32 length and the
// shred payload ), named c<slot>.shreds.zst.

var compactFileMagic = [8]byte{'M', 'I', 'T', 'H', 'C', 'B', 1, 0}

// maxCompactSlotBytes bounds a decompressed compact file: a slot's data
// shreds are far below it.
const maxCompactSlotBytes = 256 << 20

// CompactFileName is the name of slot's file in a compact block directory.
func CompactFileName(slot uint64) string { return fmt.Sprintf("c%d.shreds.zst", slot) }

// CompactSlotFromName parses a compact block file name (CompactFileName).
func CompactSlotFromName(name string) (uint64, bool) { return compactSlotFromName(name) }

func compactSlotFromName(name string) (uint64, bool) {
	if !strings.HasPrefix(name, "c") || !strings.HasSuffix(name, ".shreds.zst") {
		return 0, false
	}
	slot, err := strconv.ParseUint(name[1:len(name)-len(".shreds.zst")], 10, 64)
	return slot, err == nil
}

// EncodeCompactSlot returns slot's compact form from its spooled packets
// (data and coding shreds in any order). Data shreds that were never received
// are recovered from the coding shreds first. It fails for a slot that does
// not assemble, which could not be executed again either.
func EncodeCompactSlot(slot uint64, packets [][]byte) ([]byte, error) {
	data, err := RecoverSlotDataShreds(slot, packets)
	if err != nil {
		return nil, err
	}
	size := len(compactFileMagic)
	for _, shred := range data {
		size += 4 + len(shred)
	}
	plain := make([]byte, 0, size)
	plain = append(plain, compactFileMagic[:]...)
	for _, shred := range data {
		plain = binary.LittleEndian.AppendUint32(plain, uint32(len(shred)))
		plain = append(plain, shred...)
	}
	return compressCompact(plain)
}

func compressCompact(plain []byte) ([]byte, error) {
	encoder, _ := compactEncoders.Get().(*zstd.Encoder)
	if encoder == nil {
		var err error
		if encoder, err = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1)); err != nil {
			return nil, err
		}
	}
	defer compactEncoders.Put(encoder)
	return encoder.EncodeAll(plain, nil), nil
}

// Building a zstd encoder or decoder costs more than coding one slot with
// it, so they are kept between slots. EncodeAll and DecodeAll hold no state
// from one call to the next.
var compactEncoders, compactDecoders sync.Pool

// DecodeCompactSlot returns the data shred packets of a compact file.
func DecodeCompactSlot(encoded []byte) ([][]byte, error) {
	decoder, _ := compactDecoders.Get().(*zstd.Decoder)
	if decoder == nil {
		var err error
		if decoder, err = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(maxCompactSlotBytes)); err != nil {
			return nil, err
		}
	}
	defer compactDecoders.Put(decoder)
	plain, err := decoder.DecodeAll(encoded, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: compact block: %w", ErrCorruptSpool, err)
	}
	if len(plain) < len(compactFileMagic) || string(plain[:len(compactFileMagic)]) != string(compactFileMagic[:]) {
		return nil, fmt.Errorf("%w: not a compact block file", ErrCorruptSpool)
	}
	var packets [][]byte
	for rest := plain[len(compactFileMagic):]; len(rest) > 0; {
		if len(rest) < 4 {
			return nil, fmt.Errorf("%w: compact block: truncated record", ErrCorruptSpool)
		}
		n := int(binary.LittleEndian.Uint32(rest))
		if n <= 0 || n > len(rest)-4 {
			return nil, fmt.Errorf("%w: compact block: bad record length", ErrCorruptSpool)
		}
		packets = append(packets, rest[4:4+n])
		rest = rest[4+n:]
	}
	return packets, nil
}

// ReadCompactSlotFile reads one compact block file.
func ReadCompactSlotFile(path string) ([][]byte, error) {
	encoded, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	packets, err := DecodeCompactSlot(encoded)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return packets, nil
}

// BlockCompactor moves slots from a raw kept-block directory into a compact
// directory in the background, and keeps that directory within maxBytes.
type BlockCompactor struct {
	rawDir, dir string
	maxBytes    int64
	queue       chan uint64
	done        chan struct{}
	closeOnce   sync.Once
	wg          sync.WaitGroup

	mu    sync.Mutex
	held  []compactHeld // ascending by slot
	bytes int64
	// counters, for the log and tests
	compacted, unassembled, evicted, overflowed int64
}

type compactHeld struct {
	slot uint64
	size int64
}

// compactQueueSlots is how many slots may wait for the compactor. Past it a
// slot is deleted uncompacted; at about 2.5 slots a second this is over half
// an hour of backlog.
const compactQueueSlots = 4096

// StartBlockCompactor opens dir, counts what an earlier run left there, and
// starts the background worker.
func StartBlockCompactor(rawDir, dir string, maxBytes int64) (*BlockCompactor, error) {
	if maxBytes <= 0 {
		return nil, fmt.Errorf("compact block limit of %d bytes", maxBytes)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	c := &BlockCompactor{rawDir: rawDir, dir: dir, maxBytes: maxBytes, queue: make(chan uint64, compactQueueSlots), done: make(chan struct{})}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".tmp") {
			_ = os.Remove(filepath.Join(dir, entry.Name())) // a write a crash cut short
			continue
		}
		slot, ok := compactSlotFromName(entry.Name())
		if !ok {
			continue
		}
		if info, err := entry.Info(); err == nil {
			c.held = append(c.held, compactHeld{slot, info.Size()})
			c.bytes += info.Size()
		}
	}
	sort.Slice(c.held, func(i, j int) bool { return c.held[i].slot < c.held[j].slot })
	c.evictLocked()
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.run()
	}()
	return c, nil
}

// blockArchiveFloor is the first slot worth compacting: see
// SetBlockArchiveFloor.
var blockArchiveFloor atomic.Uint64

// SetBlockArchiveFloor makes the compact tier leave out every slot below
// floor: they are deleted when they leave the raw window. The node sets it
// to the slot after its snapshot, below which no block can be executed
// again. A node fresh from a snapshot otherwise offers thousands of such
// slots at once, which fills the compactor's queue and pushes useful slots
// out of it.
func SetBlockArchiveFloor(floor uint64) { blockArchiveFloor.Store(floor) }

// Offer hands slot's raw file to the compactor, which deletes it once the
// compact form is written. It reports false, leaving the file to the caller,
// when the compactor is closed or its queue is full.
func (c *BlockCompactor) Offer(slot uint64) bool {
	if c == nil || slot < blockArchiveFloor.Load() {
		return false
	}
	select {
	case <-c.done:
		return false
	default:
	}
	select {
	case c.queue <- slot:
		return true
	default:
		c.mu.Lock()
		c.overflowed++
		first := c.overflowed == 1
		c.mu.Unlock()
		if first {
			mlog.Log.Warnf("compact blocks: the compactor is %d slots behind; slots leaving the raw window are deleted until it catches up", compactQueueSlots)
		}
		return false
	}
}

func (c *BlockCompactor) run() {
	for {
		select {
		case <-c.done:
			return
		case slot := <-c.queue:
			c.compact(slot)
		}
	}
}

// compact rewrites one raw slot file as a compact one and removes the raw
// file. The compact file is in place before the raw one goes, so a reader
// that misses the raw file finds the compact one.
func (c *BlockCompactor) compact(slot uint64) {
	raw := filepath.Join(c.rawDir, SpoolFileName(slot))
	defer os.Remove(raw)
	packets, _, err := ReadSpoolFileIntact(raw)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			mlog.Log.FileOnlyf("compact blocks: slot %d not kept: %v", slot, err)
		}
		return
	}
	encoded, err := EncodeCompactSlot(slot, packets)
	if err != nil {
		// An abandoned fork's incomplete slot, usually: nothing could
		// execute it.
		c.mu.Lock()
		c.unassembled++
		c.mu.Unlock()
		return
	}
	path := filepath.Join(c.dir, CompactFileName(slot))
	if err := os.WriteFile(path+".tmp", encoded, 0o644); err != nil {
		mlog.Log.FileOnlyf("compact blocks: slot %d not kept: %v", slot, err)
		_ = os.Remove(path + ".tmp")
		return
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		mlog.Log.FileOnlyf("compact blocks: slot %d not kept: %v", slot, err)
		_ = os.Remove(path + ".tmp")
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.compacted++
	at := sort.Search(len(c.held), func(i int) bool { return c.held[i].slot >= slot })
	if at < len(c.held) && c.held[at].slot == slot {
		c.bytes += int64(len(encoded)) - c.held[at].size
		c.held[at].size = int64(len(encoded))
	} else {
		c.held = append(c.held, compactHeld{})
		copy(c.held[at+1:], c.held[at:])
		c.held[at] = compactHeld{slot, int64(len(encoded))}
		c.bytes += int64(len(encoded))
	}
	c.evictLocked()
}

// evictLocked deletes the oldest slots until the directory is within its
// limit.
func (c *BlockCompactor) evictLocked() {
	drop := 0
	for drop < len(c.held) && c.bytes > c.maxBytes {
		_ = os.Remove(filepath.Join(c.dir, CompactFileName(c.held[drop].slot)))
		c.bytes -= c.held[drop].size
		c.evicted++
		drop++
	}
	c.held = c.held[drop:]
}

// Stats reports the slots and bytes held, and how many slots were compacted,
// left out because they did not assemble, and evicted for space.
func (c *BlockCompactor) Stats() (slots int, bytes, compacted, unassembled, evicted int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.held), c.bytes, c.compacted, c.unassembled, c.evicted
}

// Close stops the worker and waits for any in-flight compaction to finish.
// Slots still queued keep their raw files, which the next run offers again.
func (c *BlockCompactor) Close() {
	if c != nil {
		c.closeOnce.Do(func() { close(c.done) })
		c.wg.Wait()
	}
}
