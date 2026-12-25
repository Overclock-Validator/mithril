package turbine

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
)

// ShredSpool is a disposable on-disk cache of VERIFIED raw shreds, one
// append-only file per slot. It exists so catchup never has to hold either
// far-future decoded blocks or far-future shred state in RAM: shreds outside
// the assembly windows are appended here at receive time, and the hydrator
// reads whole slots back in batches as replay approaches. Repaired shreds
// are written too, so a slot reset re-hydrates from disk instead of
// re-fetching one shred per round trip.
//
// Durability is explicitly NOT a goal: no fsync. Each record is checksummed,
// though, and an interrupted tail is truncated before either hydration or a
// later append. That distinction matters: appending after a torn record and
// merely stopping at it on read would make all later repairs unreachable and
// could feed a packet assembled across the crash boundary back into replay.
// Files below the floor are deleted as replay advances; when the byte cap is
// exceeded the HIGHEST slots are dropped first — the live edge is cheap to
// re-fetch near the tip, the low end borders replay and is what repair would
// otherwise pay for dearly.
type ShredSpool struct {
	mu              sync.Mutex
	dir             string
	open            map[uint64]*spoolFile
	sizes           map[uint64]int64                      // per-slot bytes on disk (open writers included)
	seen            map[uint64]map[spoolShredKey]struct{} // distinct shreds appended this run
	validated       map[uint64]bool                       // adopted files whose record tail was checked this run
	complete        map[uint64]SpoolSlotMeta
	parents         map[uint64]uint64       // parent slot of complete slots, read lazily from a data shred
	served          map[uint64]*spoolIndex  // data-shred record offsets for repair serving (shredspool_serve.go)
	journal         *spoolCompletionJournal // ordered completeness hints (complete.idx)
	journalOverflow bool                    // Close must retry the current hints after queue overflow
	bytes           int64
	maxBytes        int64
	highestSlot     uint64
	haveHighest     bool
	floor           uint64
	closed          bool
	// archiveDir, when set, receives slot files the retention floor drops
	// instead of their being deleted (SetArchive).
	archiveDir string
	// history, when set, takes over those files so repair can keep serving
	// them (SetRepairHistory).
	history *RepairHistory
}

// SpoolSlotMeta records a slot proven FULLY assembled: every data shred
// 0..LastIndex was held when the assembler completed it. The completeness
// index is a repair hint, not proof that all buffered packets survived a crash.
// The assembler still validates coverage when hydrating a slot. This turns
// the spool from a byte cache into the seed of a
// repair-serving shredstore: complete slots need zero network on restart,
// answer HighestWindowIndex honestly, and define the serving/retention set.
type SpoolSlotMeta struct {
	LastIndex uint32
	Shreds    uint32
}

const spoolJournalName = "complete.idx"
const spoolJournalRecordSize = 8 + 4 + 4

var spoolFileMagic = [8]byte{'M', 'I', 'T', 'H', 'S', 'P', 2, 0}

const spoolRecordHeaderSize = 4 + 4 // packet length + CRC32

type spoolFile struct {
	f *os.File
	w *bufio.Writer
}

type spoolShredKey struct {
	type_       ShredType
	index       uint32
	fecSetIndex uint32
	position    uint16
}

const (
	spoolOpenFilesCap = 32
	// Slots this close to the shred edge always assemble in RAM — broadcast
	// plus FEC recovery completes them essentially free.
	spoolLiveAssemblyLag = uint64(64)
)

// OpenShredSpool opens (or creates) a spool directory, adopting any slot
// files a previous process left behind — after a restart they hydrate
// instead of re-repairing.
func OpenShredSpool(dir string, maxBytes int64) (*ShredSpool, error) {
	if dir == "" {
		return nil, fmt.Errorf("shred spool needs a directory")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &ShredSpool{
		dir:       dir,
		open:      make(map[uint64]*spoolFile),
		sizes:     make(map[uint64]int64),
		seen:      make(map[uint64]map[spoolShredKey]struct{}),
		validated: make(map[uint64]bool),
		complete:  make(map[uint64]SpoolSlotMeta),
		parents:   make(map[uint64]uint64),
		served:    make(map[uint64]*spoolIndex),
		maxBytes:  maxBytes,
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		slot, ok := spoolSlotFromName(e.Name())
		if !ok {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		// The pre-v2 format had no integrity check. It cannot distinguish a
		// valid packet from one completed with bytes belonging to the next
		// post-crash append, so a disposable legacy cache must be re-repaired.
		f, err := os.Open(filepath.Join(dir, e.Name()))
		if err != nil {
			continue
		}
		var magic [len(spoolFileMagic)]byte
		_, readErr := io.ReadFull(f, magic[:])
		_ = f.Close()
		if readErr != nil || magic != spoolFileMagic {
			_ = os.Remove(filepath.Join(dir, e.Name()))
			continue
		}
		s.sizes[slot] = info.Size()
		s.bytes += info.Size()
		if !s.haveHighest || slot > s.highestSlot {
			s.highestSlot, s.haveHighest = slot, true
		}
	}
	s.loadJournal()
	return s, nil
}

// loadJournal restores completeness markers for slot files that still
// exist, then rewrites the journal compacted (dropping entries for deleted
// slots). A truncated tail record is discarded.
func (s *ShredSpool) loadJournal() {
	path := filepath.Join(s.dir, spoolJournalName)
	data, err := os.ReadFile(path)
	if err == nil {
		for off := 0; off+spoolJournalRecordSize <= len(data); off += spoolJournalRecordSize {
			slot := binary.LittleEndian.Uint64(data[off:])
			meta := SpoolSlotMeta{
				LastIndex: binary.LittleEndian.Uint32(data[off+8:]),
				Shreds:    binary.LittleEndian.Uint32(data[off+12:]),
			}
			// A zero-shred record is a tombstone. Process it even when a
			// newly-created partial file for this slot already exists: it
			// supersedes an older completion record for the discarded file.
			if meta.Shreds == 0 {
				delete(s.complete, slot)
				continue
			}
			if _, exists := s.sizes[slot]; !exists {
				continue // slot file gone: stale entry
			}
			s.complete[slot] = meta
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return // journal unavailable: completeness degrades to per-run only
	}
	s.journal = newSpoolCompletionJournal(f)
	for slot, meta := range s.complete {
		s.journal.complete(slot, meta)
	}
}

func spoolJournalRecord(slot uint64, meta SpoolSlotMeta) []byte {
	rec := make([]byte, spoolJournalRecordSize)
	binary.LittleEndian.PutUint64(rec, slot)
	binary.LittleEndian.PutUint32(rec[8:], meta.LastIndex)
	binary.LittleEndian.PutUint32(rec[12:], meta.Shreds)
	return rec
}

// MarkComplete records that the slot fully assembled (data shreds
// 0..lastIndex all held). Called by the assembler's completion hook, so
// hydrating an adopted file re-marks it for free. Idempotent. Journal submission
// never waits for storage or queue space; a crash may lose this repair hint,
// causing reassembly/repair, but cannot authorize a vote or advance a checkpoint.
func (s *ShredSpool) MarkComplete(slot uint64, lastIndex uint32, shreds uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || slot < s.floor || shreds == 0 {
		return
	}
	if _, done := s.complete[slot]; done {
		return
	}
	meta := SpoolSlotMeta{LastIndex: lastIndex, Shreds: shreds}
	s.complete[slot] = meta
	if s.journal != nil && !s.journal.tryComplete(slot, meta) {
		s.journalOverflow = true
	}
}

// IsComplete reports whether the slot was proven fully assembled, with its
// metadata.
func (s *ShredSpool) IsComplete(slot uint64) (SpoolSlotMeta, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	meta, ok := s.complete[slot]
	return meta, ok
}

// CompleteSlots reports how many spooled slots are proven complete.
func (s *ShredSpool) CompleteSlots() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.complete)
}

func spoolSlotFromName(name string) (uint64, bool) {
	if !strings.HasPrefix(name, "s") || !strings.HasSuffix(name, ".shreds") {
		return 0, false
	}
	slot, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimPrefix(name, "s"), ".shreds"), 10, 64)
	return slot, err == nil
}

func (s *ShredSpool) pathFor(slot uint64) string {
	return filepath.Join(s.dir, SpoolFileName(slot))
}

// Append stores one verified shred packet under its slot. It consumes packet
// synchronously and does not retain the slice after returning.
func (s *ShredSpool) Append(slot uint64, packet []byte) {
	if len(packet) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = s.appendLocked(slot, packet)
}

// AppendShred stores a verified shred only once per process run. Network
// Turbine and serve-repair commonly deliver the same packet many times; those
// duplicates must not consume disk bandwidth or repeatedly exercise cap
// eviction before the assembler gets a chance to classify them. The packet is
// consumed synchronously and is not retained after this method returns.
func (s *ShredSpool) AppendShred(shred *Shred, packet []byte) bool {
	if shred == nil || len(packet) == 0 {
		return false
	}
	key := spoolShredKey{
		type_:       shred.Type,
		index:       shred.Index,
		fecSetIndex: shred.FECSetIndex,
		position:    shred.Position,
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if slotSeen := s.seen[shred.Slot]; slotSeen != nil {
		if _, duplicate := slotSeen[key]; duplicate {
			return false
		}
	}
	// A repair response carries its request's nonce after the shred. The nonce
	// belongs to that response, so only the shred itself is stored.
	if len(shred.Payload) > 0 && len(shred.Payload) < len(packet) {
		packet = packet[:len(shred.Payload)]
	}
	offset, ok := s.appendLocked(shred.Slot, packet)
	if !ok {
		return false
	}
	if s.seen[shred.Slot] == nil {
		s.seen[shred.Slot] = make(map[spoolShredKey]struct{})
	}
	s.seen[shred.Slot][key] = struct{}{}
	if shred.Type == ShredTypeData {
		s.indexAppendLocked(shred.Slot, shred.Index, offset)
	}
	return true
}

// appendLocked writes one record and returns its offset in the slot file.
func (s *ShredSpool) appendLocked(slot uint64, packet []byte) (int64, bool) {
	if s.closed || slot < s.floor {
		return 0, false
	}
	additional := int64(spoolRecordHeaderSize + len(packet))
	if s.sizes[slot] == 0 {
		additional += int64(len(spoolFileMagic))
	}
	if !s.ensureRoomLocked(slot, additional) {
		return 0, false
	}
	sf := s.open[slot]
	if sf == nil {
		if s.sizes[slot] > 0 && !s.validated[slot] {
			if _, err := s.readSlotLocked(slot, nil); err != nil {
				return 0, false
			}
		}
		if len(s.open) >= spoolOpenFilesCap {
			s.closeOldestLocked()
		}
		f, err := os.OpenFile(s.pathFor(slot), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return 0, false // disposable cache: failures degrade to repair
		}
		sf = &spoolFile{f: f, w: bufio.NewWriterSize(f, 64<<10)}
		s.open[slot] = sf
		if s.sizes[slot] == 0 {
			if _, err := sf.w.Write(spoolFileMagic[:]); err != nil {
				s.closeSlotLocked(slot)
				_ = os.Remove(s.pathFor(slot))
				return 0, false
			}
			s.sizes[slot] = int64(len(spoolFileMagic))
			s.bytes += int64(len(spoolFileMagic))
			s.validated[slot] = true
			if !s.haveHighest || slot > s.highestSlot {
				s.highestSlot, s.haveHighest = slot, true
			}
		}
	}
	var hdr [spoolRecordHeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(packet)))
	binary.LittleEndian.PutUint32(hdr[4:], crc32.ChecksumIEEE(packet))
	if _, err := sf.w.Write(hdr[:]); err != nil {
		return 0, false
	}
	if _, err := sf.w.Write(packet); err != nil {
		return 0, false
	}
	offset := s.sizes[slot]
	written := int64(spoolRecordHeaderSize + len(packet))
	s.sizes[slot] += written
	s.bytes += written
	return offset, true
}

// closeOldestLocked flushes and closes one open handle (lowest slot: it is
// the most likely to be hydrated soon, so its buffered tail must be on disk).
func (s *ShredSpool) closeOldestLocked() {
	var victim uint64
	first := true
	for slot := range s.open {
		if first || slot < victim {
			victim = slot
			first = false
		}
	}
	if !first {
		s.closeSlotLocked(victim)
	}
}

func (s *ShredSpool) closeSlotLocked(slot uint64) {
	if sf := s.open[slot]; sf != nil {
		_ = sf.w.Flush()
		_ = sf.f.Close()
		delete(s.open, slot)
	}
}

// ensureRoomLocked applies the retention policy before writing. Once the
// spool is full, a new slot at/above the highest retained slot is rejected in
// O(1): writing and immediately deleting it was both useless and, formerly,
// performed an O(number-of-slots) highest-slot scan for every packet. A lower
// catch-up slot may evict whole future slots; recomputing the maximum once per
// evicted slot is rare and preserves the low-end-first retention contract.
func (s *ShredSpool) ensureRoomLocked(slot uint64, additional int64) bool {
	if s.maxBytes <= 0 || s.bytes+additional <= s.maxBytes {
		return true
	}
	for s.bytes+additional > s.maxBytes {
		if !s.haveHighest {
			return additional <= s.maxBytes
		}
		if slot >= s.highestSlot {
			return false
		}
		if !s.dropSlotLocked(s.highestSlot) {
			return false
		}
	}
	return true
}

func (s *ShredSpool) dropSlotLocked(slot uint64) bool {
	return s.removeSlotLocked(slot, false)
}

// removeSlotLocked takes slot out of the spool. With archive set and an
// archive directory configured, the slot's file moves there instead of being
// deleted.
func (s *ShredSpool) removeSlotLocked(slot uint64, archive bool) bool {
	if err := s.invalidateCompleteLocked(slot); err != nil {
		mlog.Log.Warnf("shred spool: retaining slot %d after completion invalidation failed: %v", slot, err)
		return false
	}
	s.closeSlotLocked(slot)
	s.bytes -= s.sizes[slot]
	delete(s.sizes, slot)
	delete(s.seen, slot)
	delete(s.validated, slot)
	delete(s.complete, slot)
	delete(s.served, slot)
	if archive && s.history != nil {
		s.history.retire(slot, s.pathFor(slot), s.archiveDir != "")
	}
	if archive && s.archiveDir != "" {
		if err := moveFile(s.pathFor(slot), filepath.Join(s.archiveDir, SpoolFileName(slot))); err != nil {
			mlog.Log.Warnf("shred spool: archiving slot %d failed, deleting it: %v", slot, err)
			_ = os.Remove(s.pathFor(slot))
		}
	} else {
		_ = os.Remove(s.pathFor(slot))
	}
	if s.haveHighest && slot == s.highestSlot {
		s.recomputeHighestLocked()
	}
	return true
}

// Remove the live hint immediately, but do not mutate its file until older
// journal hints have been superseded. A failed fence leaves the file intact.
func (s *ShredSpool) invalidateCompleteLocked(slot uint64) error {
	delete(s.complete, slot)
	delete(s.parents, slot)
	if s.journal != nil {
		return s.journal.invalidate(slot)
	}
	return nil
}

func (s *ShredSpool) recomputeHighestLocked() {
	s.haveHighest = false
	s.highestSlot = 0
	for slot := range s.sizes {
		if !s.haveHighest || slot > s.highestSlot {
			s.highestSlot, s.haveHighest = slot, true
		}
	}
}

// DiscardSlot removes both persisted packets and the completeness marker for
// a poisoned or rejected slot. The journal tombstone prevents an older
// completion record from being resurrected if repair immediately recreates a
// partial file with the same slot number. If the journal cannot durably fence
// the old marker, retain the old file and reject replacement writes until a
// retry succeeds; deleting it would permit stale completeness to certify new data.
func (s *ShredSpool) DiscardSlot(slot uint64) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.dropSlotLocked(slot)
}

// HasSlot reports whether any shreds are spooled for slot.
func (s *ShredSpool) HasSlot(slot uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sizes[slot] > int64(len(spoolFileMagic))
}

// SlotsInRange returns spooled slots within [lo, hi], ascending.
func (s *ShredSpool) SlotsInRange(lo, hi uint64) []uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []uint64
	for slot, size := range s.sizes {
		if size > int64(len(spoolFileMagic)) && slot >= lo && slot <= hi {
			out = append(out, slot)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// ReadSlot returns every intact spooled shred packet for slot. A truncated or
// corrupt tail is removed atomically under the spool lock, so later repairs
// append at the last valid record rather than behind unreachable garbage.
func (s *ShredSpool) ReadSlot(slot uint64) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readSlotLocked(slot, nil)
}

// SpoolReadBuffer is caller-owned storage for ReadSlotInto. Packets returned
// by ReadSlotInto alias it and are valid only until the next call with the
// same buffer. It is not safe for concurrent use.
type SpoolReadBuffer struct {
	data    []byte
	packets [][]byte
}

// ReadSlotInto is ReadSlot reading into buf. The caller must be done with
// every returned packet (for example, ParseShred copies it) before reusing
// buf; validation and truncation are identical to ReadSlot.
func (s *ShredSpool) ReadSlotInto(slot uint64, buf *SpoolReadBuffer) ([][]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readSlotLocked(slot, buf)
}

func (s *ShredSpool) readSlotLocked(slot uint64, buf *SpoolReadBuffer) ([][]byte, error) {
	s.closeSlotLocked(slot) // flush any buffered tail
	path := s.pathFor(slot)
	var data []byte
	var err error
	if buf == nil {
		data, err = os.ReadFile(path)
	} else {
		data, err = readFileInto(path, buf.data[:0])
		buf.data = data
	}
	if err != nil {
		return nil, err
	}
	if len(data) < len(spoolFileMagic) || string(data[:len(spoolFileMagic)]) != string(spoolFileMagic[:]) {
		s.dropSlotLocked(slot)
		return nil, fmt.Errorf("invalid shred spool header for slot %d", slot)
	}
	var scratch [][]byte
	if buf != nil {
		clear(buf.packets)
		scratch = buf.packets[:0]
	}
	packets, validEnd := parseSpoolRecordsInto(data, scratch)
	if buf != nil {
		buf.packets = packets
	}
	if validEnd != len(data) {
		if err := s.invalidateCompleteLocked(slot); err != nil {
			return nil, err
		}
		if err := os.Truncate(path, int64(validEnd)); err != nil {
			return nil, fmt.Errorf("truncate corrupt shred spool tail for slot %d: %w", slot, err)
		}
		oldSize := s.sizes[slot]
		s.sizes[slot] = int64(validEnd)
		s.bytes += int64(validEnd) - oldSize
		delete(s.served, slot)
	}
	s.validated[slot] = true
	return packets, nil
}

// parseSpoolRecords returns the intact packets of a slot file that starts
// with the spool magic, and the offset where the intact records end.
func parseSpoolRecords(data []byte) ([][]byte, int) {
	return parseSpoolRecordsInto(data, nil)
}

func parseSpoolRecordsInto(data []byte, packets [][]byte) ([][]byte, int) {
	validEnd := len(spoolFileMagic)
	for off := validEnd; off < len(data); {
		if off+spoolRecordHeaderSize > len(data) {
			break
		}
		n := int(binary.LittleEndian.Uint32(data[off : off+4]))
		wantCRC := binary.LittleEndian.Uint32(data[off+4 : off+spoolRecordHeaderSize])
		packetStart := off + spoolRecordHeaderSize
		packetEnd := packetStart + n
		if n <= 0 || packetEnd < packetStart || packetEnd > len(data) {
			break
		}
		packet := data[packetStart:packetEnd]
		if crc32.ChecksumIEEE(packet) != wantCRC {
			break
		}
		packets = append(packets, packet)
		off = packetEnd
		validEnd = packetEnd
	}
	return packets, validEnd
}

// ReadSpoolFile reads one spooled slot file without opening the spool, so a
// frozen corpus is never modified. A torn or corrupt record is an error.
func ReadSpoolFile(path string) ([][]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(data) < len(spoolFileMagic) || string(data[:len(spoolFileMagic)]) != string(spoolFileMagic[:]) {
		return nil, fmt.Errorf("%s: not a shred spool file", path)
	}
	packets, validEnd := parseSpoolRecords(data)
	if validEnd != len(data) {
		return nil, fmt.Errorf("%s: corrupt record at byte %d", path, validEnd)
	}
	return packets, nil
}

// ReadSpoolFileIntact reads one spooled slot file without opening the spool,
// keeping every intact record. A torn or corrupt tail, as a node stopped
// mid-append leaves, is skipped and reported by torn.
func ReadSpoolFileIntact(path string) (packets [][]byte, torn bool, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, false, err
	}
	if len(data) < len(spoolFileMagic) || string(data[:len(spoolFileMagic)]) != string(spoolFileMagic[:]) {
		return nil, false, fmt.Errorf("%s: not a shred spool file", path)
	}
	packets, validEnd := parseSpoolRecords(data)
	return packets, validEnd != len(data), nil
}

// SpoolSlotFromName parses a spool file name (s<slot>.shreds).
func SpoolSlotFromName(name string) (uint64, bool) { return spoolSlotFromName(name) }

// SpoolFileName is the name of slot's file in a spool directory.
func SpoolFileName(slot uint64) string {
	return fmt.Sprintf("s%d.shreds", slot)
}

// SpoolJournalName is the spool's completion index file.
const SpoolJournalName = spoolJournalName

// CompleteParents returns the parent slot of every complete spooled slot in
// [lo, hi], read from the slot's first intact data shred and cached until the
// slot is discarded. Slots whose parent cannot be read are left out.
//
// This is the shred header's parent. An Alpenglow UpdateParent marker in the
// block's entries can name an older parent, which this does not see: such a
// skip is not detected here, and the block source handles the parent change
// as it would without the spool.
func (s *ShredSpool) CompleteParents(lo, hi uint64) map[uint64]uint64 {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[uint64]uint64)
	for slot := range s.complete {
		if slot < lo || slot > hi {
			continue
		}
		parent, ok := s.parents[slot]
		if !ok {
			parent, ok = s.readParentLocked(slot)
			if !ok {
				continue
			}
			s.parents[slot] = parent
		}
		out[slot] = parent
	}
	return out
}

// readParentLocked scans the slot file up to its first intact data shred of
// that slot. It stops at a torn or corrupt record without repairing it;
// readSlotLocked owns tail truncation.
func (s *ShredSpool) readParentLocked(slot uint64) (uint64, bool) {
	if sf := s.open[slot]; sf != nil {
		_ = sf.w.Flush()
	}
	f, err := os.Open(s.pathFor(slot))
	if err != nil {
		return 0, false
	}
	defer f.Close()
	r := bufio.NewReader(f)
	var magic [len(spoolFileMagic)]byte
	if _, err := io.ReadFull(r, magic[:]); err != nil || magic != spoolFileMagic {
		return 0, false
	}
	var header [spoolRecordHeaderSize]byte
	for {
		if _, err := io.ReadFull(r, header[:]); err != nil {
			return 0, false
		}
		n := binary.LittleEndian.Uint32(header[:4])
		if n == 0 || n > packetDataSize {
			return 0, false
		}
		packet := make([]byte, n)
		if _, err := io.ReadFull(r, packet); err != nil {
			return 0, false
		}
		if crc32.ChecksumIEEE(packet) != binary.LittleEndian.Uint32(header[4:]) {
			return 0, false
		}
		shred, err := ParseShred(packet)
		if err != nil || shred.Type != ShredTypeData || shred.Slot != slot {
			continue
		}
		// An offset of zero or past the slot is malformed, not a parent.
		if shred.ParentOffset == 0 || uint64(shred.ParentOffset) > slot {
			return 0, false
		}
		return shred.ParentSlot(), true
	}
}

// SetFloor advances the retention floor, deleting slot files strictly below
// it. Idempotent, monotonic.
func (s *ShredSpool) SetFloor(slot uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || slot <= s.floor {
		return
	}
	s.floor = slot
	for spooled := range s.sizes {
		if spooled < slot {
			s.removeSlotLocked(spooled, true)
		}
	}
}

// SetArchive keeps every slot the retention floor drops: its file moves into
// dir instead of being deleted. Slots dropped for space or discarded as
// invalid are still deleted. A node run with an archive keeps the shreds of
// every block it replayed, for building a replay corpus afterwards (mithril
// corpus from-spool).
func (s *ShredSpool) SetArchive(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.archiveDir = dir
	return nil
}

// SetRepairHistory hands every slot the retention floor drops to history, which
// keeps serving it to other nodes.
func (s *ShredSpool) SetRepairHistory(history *RepairHistory) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.history = history
}

// ShredArchiveEnv names the environment variable that turns on SetArchive for
// a node's shred spool.
const ShredArchiveEnv = "MITHRIL_SHRED_ARCHIVE_DIR"

// ArchiveFromEnv calls SetArchive with the directory ShredArchiveEnv names,
// if any, and reports the directory it set.
func ArchiveFromEnv(s *ShredSpool) (string, error) {
	dir := os.Getenv(ShredArchiveEnv)
	if dir == "" || s == nil {
		return "", nil
	}
	return dir, s.SetArchive(dir)
}

// moveFile renames src to dst, copying across filesystems. An existing dst
// (the same slot archived by an earlier run) is replaced.
func moveFile(src, dst string) error {
	if err := os.Rename(src, dst); err == nil {
		return nil
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp := dst + ".tmp"
	out, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		os.Remove(tmp)
		return err
	}
	if err := out.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dst); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Remove(src)
}

// Stats reports spooled slot count and total bytes.
func (s *ShredSpool) Stats() (slots int, bytes int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, size := range s.sizes {
		if size > int64(len(spoolFileMagic)) {
			slots++
		}
	}
	return slots, s.bytes
}

// Close flushes and closes all open handles (files remain for the next
// opener — a stream restart or the block source after a prewarm handoff).
// Buffered tails MUST reach disk here: the next opener sizes and reads the
// directory fresh and can only see flushed bytes. Later writes no-op.
func (s *ShredSpool) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	for slot := range s.open {
		s.closeSlotLocked(slot)
	}
	if s.journal != nil {
		if s.journalOverflow {
			for slot, meta := range s.complete {
				s.journal.complete(slot, meta)
			}
		}
		s.journal.close()
		s.journal = nil
	}
}

// readFileInto reads the whole file into dst's backing array, growing it if
// needed, like os.ReadFile without a fresh allocation per call.
func readFileInto(path string, dst []byte) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if info, err := f.Stat(); err == nil && info.Size() > 0 && int64(cap(dst)) < info.Size()+1 {
		dst = make([]byte, 0, info.Size()+512)
	}
	dst = dst[:0]
	for {
		if len(dst) == cap(dst) {
			dst = append(dst, 0)[:len(dst)]
		}
		n, err := f.Read(dst[len(dst):cap(dst)])
		dst = dst[:len(dst)+n]
		if err == io.EOF {
			return dst, nil
		}
		if err != nil {
			return nil, err
		}
	}
}
