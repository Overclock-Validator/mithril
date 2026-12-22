// Package txstatus contains transaction-status identities and interchange
// types shared by snapshot ingestion, replay, and block production.
package txstatus

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"sort"

	"github.com/Overclock-Validator/mithril/pkg/wincode"
)

const (
	// SnapshotSeedFileName is the raw snapshots/status_cache member retained
	// from the latest Agave snapshot archive used to build AccountsDB.
	SnapshotSeedFileName = "snapshot_status_cache.bin"

	CachedKeySize = 20
	// Agave clamps the offset with len(key)-(CACHED_KEY_SIZE+1). Transaction
	// message hashes are 32 bytes, so an imported offset greater than 11 could
	// not be queried with the runtime key and must be rejected.
	MaxCachedKeyIndex = 11
)

// SnapshotSlotDelta is one slot entry from Agave's snapshots/status_cache.
// Statuses contains both transaction-message and signature key slices. Agave
// intentionally mixes them in the same 160-bit KeyMap, so consumers must keep
// every key to preserve its lookup semantics.
type SnapshotSlotDelta struct {
	Slot     uint64
	IsRoot   bool
	Statuses []SnapshotStatus
}

// SnapshotStatus groups cached key slices by the transaction recent
// blockhash and by Agave's per-blockhash slice offset.
type SnapshotStatus struct {
	RecentBlockhash [32]byte
	KeyIndex        uint64
	Keys            [][CachedKeySize]byte
}

// DecodeAgaveSnapshot decodes the raw snapshots/status_cache member written by
// Agave v4.2's wincode SerdeBankSlotDelta format. Transaction results are
// validated and skipped: AlreadyProcessed admission only needs their keys.
// Unknown enum variants fail closed so a format upgrade cannot silently seed
// an incomplete cache.
func DecodeAgaveSnapshot(data []byte) ([]SnapshotSlotDelta, error) {
	r := wincode.NewReader(data)
	slotCount, err := readCount(r, "slot deltas", 17)
	if err != nil {
		return nil, err
	}

	deltas := make([]SnapshotSlotDelta, 0, slotCount)
	for slotIdx := 0; slotIdx < slotCount; slotIdx++ {
		slot, err := r.ReadU64()
		if err != nil {
			return nil, fmt.Errorf("status cache slot delta %d: read slot: %w", slotIdx, err)
		}
		rootByte, err := r.ReadU8()
		if err != nil {
			return nil, fmt.Errorf("status cache slot delta %d: read root flag: %w", slotIdx, err)
		}
		if rootByte > 1 {
			return nil, fmt.Errorf("status cache slot delta %d: invalid root flag %d", slotIdx, rootByte)
		}

		statusCount, err := readCount(r, fmt.Sprintf("slot delta %d statuses", slotIdx), 48)
		if err != nil {
			return nil, err
		}
		delta := SnapshotSlotDelta{
			Slot:     slot,
			IsRoot:   rootByte == 1,
			Statuses: make([]SnapshotStatus, 0, statusCount),
		}
		for statusIdx := 0; statusIdx < statusCount; statusIdx++ {
			blockhash, err := r.ReadBytes(32)
			if err != nil {
				return nil, fmt.Errorf("status cache slot delta %d status %d: read blockhash: %w", slotIdx, statusIdx, err)
			}
			keyIndex, err := r.ReadU64() // usize is encoded as u64 on Agave's 64-bit target
			if err != nil {
				return nil, fmt.Errorf("status cache slot delta %d status %d: read key index: %w", slotIdx, statusIdx, err)
			}
			if keyIndex > MaxCachedKeyIndex {
				return nil, fmt.Errorf("status cache slot delta %d status %d: key index %d exceeds maximum %d for a 32-byte key", slotIdx, statusIdx, keyIndex, MaxCachedKeyIndex)
			}

			keyCount, err := readCount(r, fmt.Sprintf("slot delta %d status %d keys", slotIdx, statusIdx), CachedKeySize+4)
			if err != nil {
				return nil, err
			}
			status := SnapshotStatus{KeyIndex: keyIndex, Keys: make([][CachedKeySize]byte, 0, keyCount)}
			copy(status.RecentBlockhash[:], blockhash)
			for keyIdx := 0; keyIdx < keyCount; keyIdx++ {
				keyBytes, err := r.ReadBytes(CachedKeySize)
				if err != nil {
					return nil, fmt.Errorf("status cache slot delta %d status %d key %d: read key: %w", slotIdx, statusIdx, keyIdx, err)
				}
				var key [CachedKeySize]byte
				copy(key[:], keyBytes)
				if err := skipTransactionResult(r); err != nil {
					return nil, fmt.Errorf("status cache slot delta %d status %d key %d: %w", slotIdx, statusIdx, keyIdx, err)
				}
				status.Keys = append(status.Keys, key)
			}
			delta.Statuses = append(delta.Statuses, status)
		}
		deltas = append(deltas, delta)
	}

	if err := r.EnsureEOF(); err != nil {
		return nil, fmt.Errorf("status cache: %w", err)
	}
	return deltas, nil
}

func readCount(r *wincode.Reader, name string, minElementBytes uint64) (int, error) {
	n, err := r.ReadU64()
	if err != nil {
		return 0, fmt.Errorf("status cache: read %s length: %w", name, err)
	}
	if n > uint64(math.MaxInt) {
		return 0, fmt.Errorf("status cache: %s length %d exceeds platform int", name, n)
	}
	if minElementBytes != 0 && n > uint64(r.Remaining())/minElementBytes {
		return 0, fmt.Errorf("status cache: %s length %d cannot fit in %d remaining bytes", name, n, r.Remaining())
	}
	return int(n), nil
}

// Result<(), SerdeTransactionError> uses wincode's configured u32 tag.
func skipTransactionResult(r *wincode.Reader) error {
	resultTag, err := r.ReadU32()
	if err != nil {
		return fmt.Errorf("read transaction result tag: %w", err)
	}
	switch resultTag {
	case 0: // Ok(())
		return nil
	case 1: // Err(SerdeTransactionError)
		return skipTransactionError(r)
	default:
		return fmt.Errorf("unknown transaction result tag %d", resultTag)
	}
}

func skipTransactionError(r *wincode.Reader) error {
	tag, err := r.ReadU32()
	if err != nil {
		return fmt.Errorf("read transaction error tag: %w", err)
	}
	switch tag {
	case 8: // InstructionError(u8, SerdeInstructionError)
		if _, err := r.ReadU8(); err != nil {
			return fmt.Errorf("read instruction index: %w", err)
		}
		return skipInstructionError(r)
	case 30, // DuplicateInstruction(u8)
		31, // InsufficientFundsForRent { account_index: u8 }
		35: // ProgramExecutionTemporarilyRestricted { account_index: u8 }
		if _, err := r.ReadU8(); err != nil {
			return fmt.Errorf("read transaction error %d payload: %w", tag, err)
		}
		return nil
	default:
		// All remaining v4.2 variants are unit variants. The highest is
		// CommitCancelled (38). WouldExceedAccountDataTotalLimit (29) and
		// ResanitizationNeeded (34) also have no payload.
		if tag <= 38 {
			return nil
		}
		return fmt.Errorf("unknown transaction error tag %d", tag)
	}
}

func skipInstructionError(r *wincode.Reader) error {
	tag, err := r.ReadU32()
	if err != nil {
		return fmt.Errorf("read instruction error tag: %w", err)
	}
	switch tag {
	case 25: // Custom(u32)
		if _, err := r.ReadU32(); err != nil {
			return fmt.Errorf("read custom instruction error: %w", err)
		}
		return nil
	case 44: // BorshIoError(String)
		n, err := readCount(r, "BorshIoError string", 1)
		if err != nil {
			return err
		}
		if _, err := r.ReadBytes(n); err != nil {
			return fmt.Errorf("read BorshIoError string: %w", err)
		}
		return nil
	default:
		// All remaining v4.2 variants are unit variants. The highest is
		// BuiltinProgramsMustConsumeComputeUnits (53).
		if tag <= 53 {
			return nil
		}
		return fmt.Errorf("unknown instruction error tag %d", tag)
	}
}

// AgaveSnapshotHeaderSize and AgaveSlotSize give the exact size of a status
// cache file before it is written, which a tar header needs.
const AgaveSnapshotHeaderSize = 8

// AgaveSlotSize is the encoded size of one slot with the given number of
// cached keys spread over groups. Each key is followed by a four-byte
// Result::Ok(()) tag.
func AgaveSlotSize(groups, keys int) int64 {
	return 8 + 1 + 8 + int64(groups)*(32+8+8) + int64(keys)*(CachedKeySize+4)
}

// AgaveSnapshotSize returns the encoded size of deltas.
func AgaveSnapshotSize(deltas []SnapshotSlotDelta) int64 {
	size := int64(AgaveSnapshotHeaderSize)
	for _, d := range deltas {
		keys := 0
		for i := range d.Statuses {
			keys += len(d.Statuses[i].Keys)
		}
		size += AgaveSlotSize(len(d.Statuses), keys)
	}
	return size
}

// AgaveSnapshotWriter writes a status cache one slot at a time, so that the
// caller need not hold every slot's keys at once.
type AgaveSnapshotWriter struct{ buf *bufio.Writer }

// NewAgaveSnapshotWriter starts a status cache of exactly slots slots.
func NewAgaveSnapshotWriter(dst io.Writer, slots int) *AgaveSnapshotWriter {
	w := &AgaveSnapshotWriter{buf: bufio.NewWriterSize(dst, 64<<10)}
	w.uint64(uint64(slots))
	return w
}

func (w *AgaveSnapshotWriter) uint64(v uint64) {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], v)
	w.buf.Write(b[:]) // bufio keeps the first error and returns it from Flush
}

// Write appends one slot. Slots must be given in ascending order.
func (w *AgaveSnapshotWriter) Write(d SnapshotSlotDelta) error {
	w.uint64(d.Slot)
	if d.IsRoot {
		w.buf.WriteByte(1)
	} else {
		w.buf.WriteByte(0)
	}
	w.uint64(uint64(len(d.Statuses)))
	for i := range d.Statuses {
		s := &d.Statuses[i]
		if s.KeyIndex > MaxCachedKeyIndex {
			return fmt.Errorf("status cache slot %d: key index %d exceeds %d", d.Slot, s.KeyIndex, MaxCachedKeyIndex)
		}
		w.buf.Write(s.RecentBlockhash[:])
		w.uint64(s.KeyIndex)
		w.uint64(uint64(len(s.Keys)))
		for keys := s.Keys; len(keys) > 0; {
			if w.buf.Available() < CachedKeySize+4 {
				if err := w.buf.Flush(); err != nil {
					return err
				}
			}
			chunk := w.buf.AvailableBuffer()
			n := min(len(keys), cap(chunk)/(CachedKeySize+4))
			for i := range n {
				chunk = append(chunk, keys[i][:]...)
				chunk = binary.LittleEndian.AppendUint32(chunk, 0)
			}
			if _, err := w.buf.Write(chunk); err != nil {
				return err
			}
			keys = keys[n:]
		}
	}
	return nil
}

func (w *AgaveSnapshotWriter) Flush() error { return w.buf.Flush() }

// WriteAgaveSnapshot writes deltas in slot order.
func WriteAgaveSnapshot(dst io.Writer, deltas []SnapshotSlotDelta) error {
	sorted := append([]SnapshotSlotDelta(nil), deltas...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].Slot < sorted[j].Slot
	})
	w := NewAgaveSnapshotWriter(dst, len(sorted))
	for _, d := range sorted {
		if err := w.Write(d); err != nil {
			return err
		}
	}
	return w.Flush()
}

// EncodeAgaveSnapshot returns the status cache for callers needing a byte slice.
func EncodeAgaveSnapshot(deltas []SnapshotSlotDelta) ([]byte, error) {
	for _, d := range deltas {
		for i := range d.Statuses {
			if d.Statuses[i].KeyIndex > MaxCachedKeyIndex {
				return nil, fmt.Errorf("status cache slot %d: key index %d exceeds %d", d.Slot, d.Statuses[i].KeyIndex, MaxCachedKeyIndex)
			}
		}
	}
	size := AgaveSnapshotSize(deltas)
	if size < 0 || size > int64(math.MaxInt) {
		return nil, fmt.Errorf("status cache size %d overflows int", size)
	}
	var buf bytes.Buffer
	buf.Grow(int(size))
	if err := WriteAgaveSnapshot(&buf, deltas); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
