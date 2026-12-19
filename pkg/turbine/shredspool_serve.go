package turbine

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math"
	"os"
)

// Repair serving looks up single data shreds in the spool. The live receive
// path appends to the spool under the same mutex, so serving holds that mutex
// only to look up a record's offset. File reads, including the scan of a file
// left by an earlier process, happen outside it.

// spoolIndex maps a slot's data-shred indexes to record offsets in its file.
// Offset 0 is the file magic, so it marks an absent shred. Shreds number from
// zero without large gaps, which makes a slice of 4-byte offsets far smaller
// than a map.
type spoolIndex struct {
	offsets []uint32
	// ready is closed once the records on disk before this index existed have
	// been scanned. Appends are recorded without waiting for it.
	ready chan struct{}
}

var closedSpoolIndex = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

func (x *spoolIndex) set(index uint32, offset int64) {
	if index >= maxDataShredsPerSlot || offset <= 0 || offset > math.MaxUint32 {
		return
	}
	if int(index) >= len(x.offsets) {
		if int(index) >= cap(x.offsets) {
			grown := make([]uint32, index+1, max(2*cap(x.offsets), int(index)+1, 64))
			copy(grown, x.offsets)
			x.offsets = grown
		} else {
			x.offsets = x.offsets[:index+1]
		}
	}
	if x.offsets[index] == 0 {
		x.offsets[index] = uint32(offset)
	}
}

// indexAppendLocked records a data shred that was just appended. A file with
// earlier records and no index is left for the first request to scan: an
// index started here would hide those records.
func (s *ShredSpool) indexAppendLocked(slot uint64, index uint32, offset int64) {
	x := s.served[slot]
	if x == nil {
		if offset != int64(len(spoolFileMagic)) {
			return
		}
		x = &spoolIndex{ready: closedSpoolIndex}
		s.served[slot] = x
	}
	x.set(index, offset)
}

// GetDataShred returns the stored data shred at index, without a trailing
// repair nonce.
func (s *ShredSpool) GetDataShred(slot, index uint64) ([]byte, bool, error) {
	return s.serveDataShred(slot, func(offsets []uint32) (uint32, bool) {
		if index >= uint64(len(offsets)) || offsets[index] == 0 {
			return 0, false
		}
		return uint32(index), true
	})
}

// GetHighestDataShredFrom returns the stored data shred with the highest
// index, if that index is at least minIndex.
func (s *ShredSpool) GetHighestDataShredFrom(slot, minIndex uint64) ([]byte, bool, error) {
	return s.serveDataShred(slot, func(offsets []uint32) (uint32, bool) {
		for i := len(offsets) - 1; i >= 0 && uint64(i) >= minIndex; i-- {
			if offsets[i] != 0 {
				return uint32(i), true
			}
		}
		return 0, false
	})
}

func (s *ShredSpool) serveDataShred(slot uint64, pick func([]uint32) (uint32, bool)) ([]byte, bool, error) {
	if err := s.ensureIndex(slot); err != nil {
		return nil, false, err
	}
	s.mu.Lock()
	x := s.served[slot]
	if s.closed || x == nil || slot < s.floor {
		s.mu.Unlock()
		return nil, false, nil
	}
	index, ok := pick(x.offsets)
	if !ok {
		s.mu.Unlock()
		return nil, false, nil
	}
	offset := int64(x.offsets[index])
	err := s.flushThroughLocked(slot, offset)
	path := s.pathFor(slot)
	s.mu.Unlock()
	if err != nil {
		return nil, false, err
	}

	packet, err := readSpoolRecord(path, offset)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil // dropped since the lookup
	}
	if err != nil {
		return nil, false, fmt.Errorf("shred spool slot %d shred %d: %w", slot, index, err)
	}
	// The file may have been dropped and started again since the lookup, so
	// check what the record holds rather than trusting its offset.
	got, ok := spoolDataShredIndex(slot, packet)
	if !ok || got != index {
		return nil, false, nil
	}
	return canonicalDataShred(packet), true, nil
}

// ensureIndex scans the slot's file once if an earlier process wrote it.
func (s *ShredSpool) ensureIndex(slot uint64) error {
	s.mu.Lock()
	size := s.sizes[slot]
	if s.closed || slot < s.floor || size <= int64(len(spoolFileMagic)) {
		s.mu.Unlock()
		return nil
	}
	if x := s.served[slot]; x != nil {
		s.mu.Unlock()
		<-x.ready
		return nil
	}
	x := &spoolIndex{ready: make(chan struct{})}
	s.served[slot] = x
	err := s.flushThroughLocked(slot, size-1)
	path := s.pathFor(slot)
	s.mu.Unlock()
	defer close(x.ready)

	var scanned spoolIndex
	if err == nil {
		err = scanSpoolDataShreds(path, size, slot, &scanned)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.served[slot] != x {
		return nil // dropped or truncated during the scan
	}
	if err != nil {
		delete(s.served, slot)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("index shred spool slot %d: %w", slot, err)
	}
	for index, offset := range scanned.offsets {
		x.set(uint32(index), int64(offset))
	}
	return nil
}

// flushThroughLocked makes the byte at offset visible to a separate reader.
func (s *ShredSpool) flushThroughLocked(slot uint64, offset int64) error {
	sf := s.open[slot]
	if sf == nil || offset+spoolRecordHeaderSize+packetDataSize < s.sizes[slot]-int64(sf.w.Buffered()) {
		return nil
	}
	return sf.w.Flush()
}

// scanSpoolDataShreds indexes the intact data-shred records in the first size
// bytes of a slot file. It only reads: the append and hydration paths own
// truncating a torn tail.
func scanSpoolDataShreds(path string, size int64, slot uint64, x *spoolIndex) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	data := make([]byte, size)
	n, err := io.ReadFull(f, data)
	if err != nil && err != io.ErrUnexpectedEOF {
		return err
	}
	data = data[:n]
	if len(data) < len(spoolFileMagic) || [len(spoolFileMagic)]byte(data[:len(spoolFileMagic)]) != spoolFileMagic {
		return errors.New("not a shred spool file")
	}
	packets, _ := parseSpoolRecords(data)
	offset := int64(len(spoolFileMagic))
	for _, packet := range packets {
		if index, ok := spoolDataShredIndex(slot, packet); ok {
			x.set(index, offset)
		}
		offset += int64(spoolRecordHeaderSize + len(packet))
	}
	return nil
}

func readSpoolRecord(path string, offset int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var record [spoolRecordHeaderSize + packetDataSize]byte
	n, err := f.ReadAt(record[:], offset)
	if err != nil && err != io.EOF {
		return nil, err
	}
	if n < spoolRecordHeaderSize {
		return nil, errors.New("record is truncated")
	}
	length := binary.LittleEndian.Uint32(record[:4])
	if length == 0 || int64(length) > int64(n-spoolRecordHeaderSize) {
		return nil, errors.New("record length is invalid")
	}
	packet := record[spoolRecordHeaderSize : spoolRecordHeaderSize+length]
	if crc32.ChecksumIEEE(packet) != binary.LittleEndian.Uint32(record[4:]) {
		return nil, errors.New("record checksum mismatch")
	}
	return packet, nil
}

// spoolDataShredIndex returns the index of a Merkle data shred of slot.
func spoolDataShredIndex(slot uint64, packet []byte) (uint32, bool) {
	if len(packet) < dataPayloadSize {
		return 0, false
	}
	variant := packet[shredVariantOffset]
	kind, err := classifyVariant(variant)
	if err != nil || kind != ShredTypeData || !isMerkleVariant(variant) ||
		binary.LittleEndian.Uint64(packet[shredSlotOffset:]) != slot {
		return 0, false
	}
	return binary.LittleEndian.Uint32(packet[shredIndexOffset:]), true
}

// canonicalDataShred drops the repair nonce that older spool files may hold
// after a Merkle data shred, whose size is fixed.
func canonicalDataShred(packet []byte) []byte {
	return packet[:dataPayloadSize]
}
