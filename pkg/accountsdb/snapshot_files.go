package accountsdb

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/directio"
)

// snapshotHold keeps account files unchanged while a snapshot depends on
// them. Files are immutable once written except for compaction, which is the
// only code that consults it. Values are slot+1; zero means no hold.
//
// Setting a hold is one atomic store, so replay can do it between blocks and
// never waits for a compaction in progress. Compaction reads the hold while
// it owns foldMu, right before it changes a file. A change that read the old
// value finishes before SnapshotFiles or SnapshotFolds, which pass through
// foldMu once, look at the directory.
type snapshotHold struct {
	through    atomic.Uint64 // files at or below this slot
	foldsAfter atomic.Uint64 // files above this slot
}

func (h *snapshotHold) holds(slot uint64) bool {
	through, after := h.through.Load(), h.foldsAfter.Load()
	return slot < through || (after != 0 && slot >= after)
}

// HoldSnapshotFiles keeps every file at or below through as it is. Call it at
// a fold boundary, while the index is exactly at slot through.
func (db *AccountsDb) HoldSnapshotFiles(through uint64) { db.snapshotHold.through.Store(through + 1) }

// ReleaseSnapshotFiles ends HoldSnapshotFiles.
func (db *AccountsDb) ReleaseSnapshotFiles() { db.snapshotHold.through.Store(0) }

// HoldFoldsAfter keeps every fold segment above base as it was committed, so
// that an incremental snapshot can be made from them.
func (db *AccountsDb) HoldFoldsAfter(base uint64) { db.snapshotHold.foldsAfter.Store(base + 1) }

// ReleaseFolds ends HoldFoldsAfter.
func (db *AccountsDb) ReleaseFolds() { db.snapshotHold.foldsAfter.Store(0) }

// FoldInProgress reports whether a fold is being written.
func (db *AccountsDb) FoldInProgress() bool {
	return db.foldPhase.v.Load()>>foldPhaseSinceBits != foldPhaseIdle
}

// SnapshotFile is one account file that belongs in a full snapshot.
type SnapshotFile struct {
	Slot, FileId uint64
	Path         string
	Size         int64
	// CRC is the checksum of the whole file if HasCRC is set.
	CRC    uint32
	HasCRC bool
	// Records is set when only these parts of the file hold accounts: sparse
	// compaction has discarded the rest, headers included.
	Records func() ([]ManifestRecord, error)
}

// Each calls visit for every account in the file, in file order. readAt reads
// the file.
func (f *SnapshotFile) Each(readAt func(p []byte, off int64) error, visit func(key [32]byte, off, size int64)) error {
	var head [hdrLen]byte
	one := func(off int64) (int64, error) {
		if off+hdrLen > f.Size {
			return 0, fmt.Errorf("record at %d is truncated", off)
		}
		if err := readAt(head[:], off); err != nil {
			return 0, err
		}
		length := binary.LittleEndian.Uint64(head[dataLenOffset : dataLenOffset+8])
		if length > uint64(f.Size-off-hdrLen) {
			return 0, fmt.Errorf("record at %d is damaged", off)
		}
		// The last record of a file may lack its padding.
		size := min(hdrLen+int64((length+7)&^7), f.Size-off)
		visit([32]byte(head[pubkeyOffset:pubkeyOffset+32]), off, size)
		return size, nil
	}
	if f.Records == nil {
		for off := int64(0); off < f.Size; {
			size, err := one(off)
			if err != nil {
				return err
			}
			off += size
		}
		return nil
	}
	records, err := f.Records()
	if err != nil {
		return err
	}
	for i := range records {
		if _, err := one(int64(records[i].Offset)); err != nil {
			return err
		}
	}
	return nil
}

// SnapshotFiles returns the files that hold the account state at slot
// through, in slot order, and the sequence number of the fold that ended at
// it. HoldSnapshotFiles(through) must be in effect.
func (db *AccountsDb) SnapshotFiles(through uint64) ([]SnapshotFile, uint64, error) {
	if err := db.snapshotBarrier(); err != nil {
		return nil, 0, err
	}
	if db.snapshotHold.through.Load() != through+1 {
		return nil, 0, fmt.Errorf("accountsdb: files through slot %d are not held", through)
	}
	manifests := make(map[uint64]ManifestHeader)
	var foldSeq uint64
	err := visitDir(db.AcctsDir, func(name string) error {
		if !strings.HasSuffix(name, segManifestSuffix) {
			return nil
		}
		if slot, _, ok := parseDataFileName(strings.TrimSuffix(name, segManifestSuffix)); !ok || slot > through {
			return nil
		}
		h, err := readManifestHeader(filepath.Join(db.AcctsDir, name))
		if err != nil {
			return fmt.Errorf("accountsdb: %s: %w", name, err)
		}
		manifests[h.FileId] = h
		if h.Kind == ManifestKindFold && h.ThroughSlot == through {
			foldSeq = h.BatchSeq
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	if foldSeq == 0 {
		return nil, 0, fmt.Errorf("accountsdb: no fold ends at slot %d", through)
	}

	bootstrapHigh := db.bootstrapHighFileId()
	if bootstrapHigh == ^uint64(0) {
		// Without the marker a file left by a rewound fork looks like any other.
		return nil, 0, errors.New("accountsdb: this store has no bootstrap_high_file_id, so its files cannot be told apart from leftovers")
	}
	var files []SnapshotFile
	for _, dir := range db.AccountsDirs() {
		err := visitDir(dir, func(name string) error {
			slot, fileId, ok := parseDataFileName(name)
			if !ok || slot > through || db.appendVecDir(fileId) != dir {
				return nil
			}
			f := SnapshotFile{Slot: slot, FileId: fileId, Path: filepath.Join(dir, name)}
			h, hasManifest := manifests[fileId]
			if !hasManifest && fileId > bootstrapHigh {
				return nil // a commit that was never decided; recovery removes it
			}
			info, err := os.Stat(f.Path)
			if err != nil {
				return err
			}
			f.Size = info.Size()
			if hasManifest {
				if h.ThroughSlot != slot || h.DataLen != uint64(f.Size) {
					return fmt.Errorf("accountsdb: manifest does not describe %s", name)
				}
				if h.Kind == ManifestKindSparse || h.DataCRC == 0 {
					path := h.Path
					f.Records = func() ([]ManifestRecord, error) {
						m, err := ReadSegmentManifest(path)
						if err != nil {
							return nil, err
						}
						return m.Records, nil
					}
				} else {
					f.CRC, f.HasCRC = h.DataCRC, true
				}
			}
			files = append(files, f)
			return nil
		})
		if err != nil {
			return nil, 0, err
		}
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].Slot != files[j].Slot {
			return files[i].Slot < files[j].Slot
		}
		return files[i].FileId < files[j].FileId
	})
	return files, foldSeq, nil
}

// SnapshotFolds returns the fold segments that lead from base, which fold
// baseSeq ended at, to through, oldest first. HoldFoldsAfter must have been in
// effect at base or a lower slot since base became durable.
func (db *AccountsDb) SnapshotFolds(base, baseSeq, through uint64) ([]ManifestHeader, error) {
	if err := db.snapshotBarrier(); err != nil {
		return nil, err
	}
	if after := db.snapshotHold.foldsAfter.Load(); after == 0 || after > base+1 {
		return nil, fmt.Errorf("accountsdb: folds after slot %d are not held", base)
	}
	all, err := ListFoldManifests(db.AcctsDir)
	if err != nil {
		return nil, err
	}
	var folds []ManifestHeader
	for _, h := range all {
		if h.BatchSeq == 0 {
			return nil, fmt.Errorf("accountsdb: unreadable fold manifest %s", filepath.Base(h.Path))
		}
		if h.BatchSeq > baseSeq && h.ThroughSlot <= through {
			folds = append(folds, h)
		}
	}
	last := base
	for i, h := range folds {
		if h.BatchSeq != baseSeq+1+uint64(i) || h.FromSlot < last || h.ThroughSlot <= last {
			return nil, fmt.Errorf("accountsdb: folds after slot %d are not complete: fold %d covers %d to %d, expected fold %d",
				last, h.BatchSeq, h.FromSlot, h.ThroughSlot, baseSeq+1+uint64(i))
		}
		last = h.ThroughSlot
	}
	if last != through {
		return nil, fmt.Errorf("accountsdb: folds after slot %d end at %d, not %d", base, last, through)
	}
	return folds, nil
}

// snapshotBarrier waits for a compaction that was already changing a file
// when the hold was set.
func (db *AccountsDb) snapshotBarrier() error {
	db.foldMu.LockAs("snapshot")
	defer db.foldMu.Unlock()
	if db.rewindPending {
		return errors.New("accountsdb: a rewind is pending")
	}
	return nil
}

func visitDir(path string, visit func(name string) error) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	for {
		names, readErr := dir.Readdirnames(1024)
		for _, name := range names {
			if err := visit(name); err != nil {
				return err
			}
		}
		if readErr == io.EOF {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

// FoldReader steps through the accounts of one fold segment in key order.
type FoldReader struct {
	header   ManifestHeader
	file     *os.File
	manifest *bufio.Reader
	sum      hash.Hash32
	left     uint64

	data    *directio.Reader
	dataSum uint32
	summed  int64

	record  ManifestRecord
	started bool
	end     uint64 // end of the current record in the data file
}

// OpenFold opens a fold segment and reads its data in pieces of bufferSize.
// onLoad runs before each of those reads.
func OpenFold(h ManifestHeader, dataPath string, bufferSize int, onLoad func(n int) error) (_ *FoldReader, err error) {
	r := &FoldReader{header: h, sum: crc32.NewIEEE()}
	defer func() {
		if err != nil {
			r.Close()
		}
	}()
	if r.file, err = os.Open(h.Path); err != nil {
		return nil, err
	}
	info, err := r.file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() < 4 {
		return nil, ErrTornManifest
	}
	body := &io.LimitedReader{R: r.file, N: info.Size() - 4}
	r.manifest = bufio.NewReaderSize(io.TeeReader(body, r.sum), 16<<10)
	var prefix [4 + 4 + 1 + 5*8 + 4]byte
	if _, err := io.ReadFull(r.manifest, prefix[:]); err != nil {
		return nil, ErrTornManifest
	}
	var m SegmentManifest
	if err := decodeManifestPrefix(&manifestDecoder{data: prefix[:]}, &m); err != nil {
		return nil, err
	}
	if m.Kind != ManifestKindFold || m.BatchSeq != h.BatchSeq || m.ThroughSlot != h.ThroughSlot || m.FileId != h.FileId || m.DataLen != h.DataLen {
		return nil, fmt.Errorf("accountsdb: fold %d changed while it was held", h.BatchSeq)
	}
	var count [8]byte
	for _, size := range []int64{40, 1} { // bank hashes, then the resume context
		if _, err := io.ReadFull(r.manifest, count[:4]); err != nil {
			return nil, ErrTornManifest
		}
		if _, err := io.CopyN(io.Discard, r.manifest, int64(binary.LittleEndian.Uint32(count[:4]))*size); err != nil {
			return nil, ErrTornManifest
		}
	}
	if _, err := io.ReadFull(r.manifest, count[:]); err != nil {
		return nil, ErrTornManifest
	}
	r.left = binary.LittleEndian.Uint64(count[:])
	if rest := body.N + int64(r.manifest.Buffered()); rest%manifestRecordSize != 0 || r.left != uint64(rest/manifestRecordSize) {
		return nil, ErrTornManifest
	}
	if r.data, err = directio.Open(dataPath, bufferSize, nil); err != nil {
		return nil, err
	}
	if r.data.Size() != int64(h.DataLen) {
		return nil, fmt.Errorf("accountsdb: fold %d data is %d bytes, not %d", h.BatchSeq, r.data.Size(), h.DataLen)
	}
	r.data.OnLoad = onLoad
	return r, nil
}

// Next moves to the next account. It returns false after the last one, once
// the manifest and all data have passed their checksums.
func (r *FoldReader) Next() (bool, error) {
	if r.left == 0 {
		return false, r.finish()
	}
	r.left--
	raw, err := r.manifest.Peek(manifestRecordSize)
	if err != nil {
		return false, ErrTornManifest
	}
	var next ManifestRecord
	copy(next.Pubkey[:], raw[:32])
	next.Offset = binary.LittleEndian.Uint64(raw[32:40])
	_, _ = r.manifest.Discard(manifestRecordSize)
	// The merge depends on key order, and the checksum on reading every byte
	// once. Fold writes both, so anything else is damage.
	if next.Offset != r.end || (r.started && string(next.Pubkey[:]) <= string(r.record.Pubkey[:])) {
		return false, fmt.Errorf("accountsdb: fold %d records are out of order", r.header.BatchSeq)
	}
	var head [hdrLen]byte
	if err := r.data.ReadFullAt(head[:], int64(next.Offset)); err != nil {
		return false, err
	}
	length := binary.LittleEndian.Uint64(head[dataLenOffset : dataLenOffset+8])
	if [32]byte(head[pubkeyOffset:pubkeyOffset+32]) != next.Pubkey || length > r.header.DataLen {
		return false, fmt.Errorf("accountsdb: fold %d record at %d does not match its manifest", r.header.BatchSeq, next.Offset)
	}
	r.end = next.Offset + hdrLen + (length+7)&^7
	if r.end > r.header.DataLen {
		return false, fmt.Errorf("accountsdb: fold %d record at %d is truncated", r.header.BatchSeq, next.Offset)
	}
	r.record, r.started = next, true
	return true, nil
}

func (r *FoldReader) Key() *[32]byte { return &r.record.Pubkey }

// Seq orders folds: of two versions of an account, the higher one is newer.
func (r *FoldReader) Seq() uint64 { return r.header.BatchSeq }

// Append appends the current account's record to dst.
func (r *FoldReader) Append(dst []byte) ([]byte, error) { return r.consume(dst, true) }

// Skip passes over the current account's record. Append or Skip must follow
// every successful Next.
func (r *FoldReader) Skip() error {
	_, err := r.consume(nil, false)
	return err
}

func (r *FoldReader) consume(dst []byte, keep bool) ([]byte, error) {
	for r.summed < int64(r.end) {
		w, err := r.data.Window(r.summed)
		if err != nil {
			return dst, err
		}
		w = w[:min(int64(len(w)), int64(r.end)-r.summed)]
		r.dataSum = crc32.Update(r.dataSum, crc32.IEEETable, w)
		if keep {
			dst = append(dst, w...)
		}
		r.summed += int64(len(w))
	}
	return dst, nil
}

func (r *FoldReader) finish() error {
	var tail [4]byte
	if _, err := r.manifest.ReadByte(); err != io.EOF {
		return ErrTornManifest
	}
	if _, err := io.ReadFull(r.file, tail[:]); err != nil || binary.LittleEndian.Uint32(tail[:]) != r.sum.Sum32() {
		return ErrTornManifest
	}
	if r.end != r.header.DataLen || r.dataSum != r.header.DataCRC {
		return fmt.Errorf("accountsdb: fold %d data does not match its checksum", r.header.BatchSeq)
	}
	return nil
}

func (r *FoldReader) Close() {
	if r.file != nil {
		_ = r.file.Close()
	}
	if r.data != nil {
		_ = r.data.Close()
	}
}

// FoldDataPath is where a fold's account records are.
func (db *AccountsDb) FoldDataPath(h ManifestHeader) string {
	return db.appendVecPath(h.ThroughSlot, h.FileId)
}
