package accountsdb

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/cockroachdb/pebble/v2"
)

// metaKeyLastBatch is the Pebble index key holding the fold commit watermark
// {batchSeq, throughSlot, fileId}. Its length (!= 32) cannot collide with an
// account pubkey key. Writing it in the same batch as the index entries is the
// atomic "index epoch flip" that decides batch visibility.
var metaKeyLastBatch = []byte("\x00mithril.meta.last_batch")

type foldMeta struct {
	BatchSeq    uint64
	ThroughSlot uint64
	FileId      uint64
}

func encodeFoldMeta(m foldMeta) []byte {
	var b [24]byte
	binary.LittleEndian.PutUint64(b[0:8], m.BatchSeq)
	binary.LittleEndian.PutUint64(b[8:16], m.ThroughSlot)
	binary.LittleEndian.PutUint64(b[16:24], m.FileId)
	return b[:]
}

func decodeFoldMeta(data []byte) (foldMeta, error) {
	if len(data) < 24 {
		return foldMeta{}, fmt.Errorf("accountsdb: fold meta record has %d < 24 bytes", len(data))
	}
	return foldMeta{
		BatchSeq:    binary.LittleEndian.Uint64(data[0:8]),
		ThroughSlot: binary.LittleEndian.Uint64(data[8:16]),
		FileId:      binary.LittleEndian.Uint64(data[16:24]),
	}, nil
}

// readFoldMeta returns the current fold watermark, or (zero, false) on a fresh
// (never-folded) store.
func (db *AccountsDb) readFoldMeta() (foldMeta, bool, error) {
	return readFoldMetaFrom(db.Index)
}

// readFoldMetaFrom reads the fold commit watermark as reader sees it, a
// snapshot included.
func readFoldMetaFrom(reader pebble.Reader) (foldMeta, bool, error) {
	val, closer, err := reader.Get(metaKeyLastBatch)
	if err != nil {
		if err == pebble.ErrNotFound {
			return foldMeta{}, false, nil
		}
		return foldMeta{}, false, err
	}
	meta, derr := decodeFoldMeta(val)
	closer.Close()
	if derr != nil {
		return foldMeta{}, false, derr
	}
	return meta, true, nil
}

// foldTestHooks fire between CommitBatch stages so tests can inject crashes
// (each hook may panic) at every point of the crash matrix.
type foldTestHooks struct {
	afterSegmentFsync     func()
	afterManifestRename   func()
	beforeIndexCommit     func()
	afterPublicationStart func()
	afterIndexCommit      func()
}

func fire(h func()) {
	if h != nil {
		h()
	}
}

// BatchCommitResult summarizes one durable fold.
type BatchCommitResult struct {
	BatchSeq    uint64
	FileId      uint64
	ThroughSlot uint64
	Keys        int
	Bytes       int64
	Timings     FoldTimings
	Writeback   FoldWriteback
}

type dedupedVersion struct {
	acct      *accounts.Account
	ownerSlot uint64
}

// CommitBatch durably folds a batch of slot deltas as ONE sequential segment +
// ONE manifest + ONE index batch:
//
//  1. union-dedupe newest-wins across the deltas
//  2. allocate a fileId (persisting the high-water mark first — never reused)
//  3. write + fsync the segment data file (appendvec record encoding)
//  4. capture undo pointers (each key's current index entry)
//  5. write + fsync the manifest — once durable, the commit is DECIDED;
//     recovery completes it from here (crash matrix C3)
//  6. record bankhashes (advisory, NoSync — recoverable from the manifest)
//  7. commit index entries + fold meta in one Pebble batch (the epoch flip)
//  8. refresh read caches and advance the in-memory watermark
//
// The fold never overwrites existing data files, so concurrent readers are
// never invalidated and old versions remain for rewind until GC'd past the
// horizon.
func (db *AccountsDb) CommitBatch(
	deltas []accounts.SlotDelta,
	throughSlot uint64,
	bankhashes map[uint64][32]byte,
	resumeCtx []byte,
) (BatchCommitResult, error) {
	var timings FoldTimings
	clock := stepClock{last: time.Now()}
	timings.LockRequestedNS = clock.last.UnixNano()
	db.foldMu.LockAs("fold")
	defer db.foldMu.Unlock()
	// Other candidates need a new view of the inventory and rewind pins.
	db.compactGeneration++
	clock.step(&timings.LockWait)
	timings.LockAcquiredNS = clock.last.UnixNano()
	db.foldPhase.set(foldPhasePrepare)
	defer db.foldPhase.set(foldPhaseIdle)

	if db.rewindPending {
		return BatchCommitResult{}, fmt.Errorf("accountsdb: pending rewind state must be persisted before folding")
	}

	// (1) Union-dedupe, newest wins. Deltas MUST arrive strictly ascending by
	// slot: newest-wins depends on iterating in order so a later slot's version
	// overwrites an earlier one. Validate it so a future fork-aware caller can
	// never silently fold stale state from mis-ordered deltas.
	fromSlot := uint64(0)
	prevSlot := uint64(0)
	havePrev := false
	union := make(map[[32]byte]dedupedVersion)
	for i, sd := range deltas {
		if havePrev && sd.Slot <= prevSlot {
			return BatchCommitResult{}, fmt.Errorf("accountsdb: CommitBatch deltas must be strictly ascending by slot; slot %d does not follow %d", sd.Slot, prevSlot)
		}
		prevSlot, havePrev = sd.Slot, true
		if i == 0 && sd.Slot > 0 {
			fromSlot = sd.Slot - 1
		}
		if sd.Slot > throughSlot {
			return BatchCommitResult{}, fmt.Errorf("accountsdb: CommitBatch delta slot %d exceeds throughSlot %d", sd.Slot, throughSlot)
		}
		for _, a := range sd.Delta {
			if a == nil {
				continue
			}
			union[[32]byte(a.Key)] = dedupedVersion{acct: a, ownerSlot: sd.Slot}
		}
	}
	// An all-empty batch (empty blocks) still folds: the manifest records the
	// batch's bankhashes + resume context and advances the watermark; the data
	// file is empty and no index entries are written.
	if db.MinFreeBytes > 0 {
		// Account for the deduplicated segment, manifest and index writes before
		// allocating a file ID or writing any data. The reserve covers concurrent
		// writers and shutdown; this is admission control, not a space reservation.
		required := uint64(1<<20) + uint64(len(resumeCtx)) + uint64(len(bankhashes))*40
		for _, v := range union {
			required += hdrLen + ((uint64(len(v.acct.Data)) + 7) &^ uint64(7)) + manifestRecordSize + 128
		}
		available, err := AvailableDiskBytes(db.AcctsDir)
		if err != nil {
			return BatchCommitResult{}, err
		}
		if err := checkDiskBudget(available, required, db.MinFreeBytes); err != nil {
			return BatchCommitResult{}, err
		}
	}
	db.recordHistory(deltas, throughSlot)

	// Deterministic segment layout (test reproducibility + stable offsets).
	keys := make([][32]byte, 0, len(union))
	for k := range union {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i][:], keys[j][:]) < 0 })

	var finish func([]*accounts.Account, uint64, bool, bool)
	var committedAccounts []*accounts.Account
	committed := false
	defer func() {
		if finish == nil {
			// A failed staging write still invalidates derived state.
			finish = db.beginAccountChange()
		}
		if !committed {
			db.accountForwardFold.Store(nil)
		}
		finish(committedAccounts, throughSlot, committed, false)
	}()

	clock.step(&timings.Dedupe)
	// (4a) Undo pointers need only the sorted keys, and the index does not
	// change until step 7, so capture them while the segment is written.
	var undo []undoEntry
	var undoErr error
	undoDone := make(chan struct{})
	go func() {
		defer close(undoDone)
		start := time.Now()
		undo, undoErr = db.captureUndoEntries(keys)
		timings.UndoLookup = time.Since(start)
	}()
	// Every return waits, so the capture never outlives this call (or the index).
	defer func() { <-undoDone }()
	// (2) fileId allocation; persist high-water BEFORE the first data byte (I7).
	fileId := db.nextFileId(0)
	if err := db.persistLargestFileId(); err != nil {
		return BatchCommitResult{}, err
	}

	// (3) Stream each deduped record straight to the segment file (buffered),
	// updating a running CRC and byte count as we go, so the fully serialized
	// segment is never materialized in RAM — only the bufio buffer is. Record
	// offsets are the byte position before each record.
	clock.step(&timings.FileID)
	dataName := filepath.Join(db.AcctsDir, SegmentDataName(throughSlot, fileId))
	// Until the commit succeeds, a failure may leave a data file or manifest
	// that compaction's inventory does not know about: rebuild it then.
	defer func() {
		if !committed {
			db.invalidateCompactionInventoryLocked()
		}
	}()
	f, err := os.OpenFile(dataName, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return BatchCommitResult{}, err
	}
	db.foldPhase.set(foldPhaseSegmentWrite)
	crc := crc32.NewIEEE()
	segFile := &segmentFileWriter{f: f, step: foldWritebackBytes}
	bw := bufio.NewWriterSize(segFile, 1<<20)
	segWriter := io.MultiWriter(bw, crc)
	records := make([]ManifestRecord, 0, len(keys))
	sidecar := db.keySidecars.Load().builder()
	var dataLen uint64
	segErr := func() error {
		for _, k := range keys {
			v := union[k]
			records = append(records, ManifestRecord{
				Pubkey: k, Offset: dataLen, OwnerSlot: v.ownerSlot,
				Vote: v.acct.Lamports > 0 && v.acct.Owner == addresses.VoteProgramAddr,
			})
			sidecar.add(dataLen, v.acct.Owner, v.acct.Data)
			ava := AppendVecAccount{
				DataLen:    uint64(len(v.acct.Data)),
				Pubkey:     v.acct.Key,
				Lamports:   v.acct.Lamports,
				RentEpoch:  v.acct.RentEpoch,
				Owner:      v.acct.Owner,
				Executable: v.acct.Executable,
				Data:       v.acct.Data,
			}
			n, err := ava.MarshalReturningLength(segWriter)
			if err != nil {
				return fmt.Errorf("accountsdb: encode segment record: %w", err)
			}
			dataLen += uint64(n)
		}
		return bw.Flush()
	}()
	if segErr != nil {
		f.Close()
		return BatchCommitResult{}, segErr
	}
	db.foldPhase.set(foldPhaseSegmentSync)
	syncStart := time.Now()
	if err := f.Sync(); err != nil {
		f.Close()
		return BatchCommitResult{}, err
	}
	if err := f.Close(); err != nil {
		return BatchCommitResult{}, err
	}
	if err := fsyncDir(db.AcctsDir); err != nil {
		return BatchCommitResult{}, err
	}
	timings.SegmentSync = time.Since(syncStart)
	db.foldPhase.set(foldPhaseManifest)
	db.trackDataFileLocked(filepath.Base(dataName))
	sidecar.write(throughSlot, fileId, dataLen)
	fire(db.foldHooks.afterSegmentFsync)
	dataCRC := crc.Sum32()

	// (4b) Undo pointers: the index entry each key had before this batch,
	// captured concurrently with the segment write above.
	clock.step(&timings.SegmentWrite)
	<-undoDone
	if undoErr != nil {
		return BatchCommitResult{}, fmt.Errorf("accountsdb: capture undo pointers: %w", undoErr)
	}
	prevs := make([]ManifestRecord, len(records))
	copy(prevs, records)
	for i := range prevs {
		if undo[i].valid {
			// A forward fold only changes references to existing files through
			// these overwrites. An undo pointer into the candidate can also
			// keep a record that the old compaction plan would have moved.
			if scan := db.compactScan; scan != nil && undo[i].entry.FileId == scan.fileID {
				scan.stale = true
			}
			prevs[i].PrevValid = true
			prevs[i].Prev = undo[i].entry
		}
	}

	clock.step(&timings.UndoCapture)
	// (5) Manifest: once this rename is durable the commit is decided.
	batchSeq := db.lastBatchSeq + 1
	manifest := &SegmentManifest{
		Version:     segManifestVersion,
		Kind:        ManifestKindFold,
		BatchSeq:    batchSeq,
		FromSlot:    fromSlot,
		ThroughSlot: throughSlot,
		FileId:      fileId,
		DataLen:     dataLen,
		DataCRC:     dataCRC,
		Bankhashes:  sortedBankhashes(bankhashes),
		Records:     prevs,
		ResumeCtx:   resumeCtx,
	}
	// foldMu serializes writers. Staging an unreferenced segment leaves the
	// old view intact; fence readers before the manifest can decide the fold.
	finish = db.beginAccountChange()
	firstSlot := throughSlot
	if len(deltas) > 0 {
		firstSlot = deltas[0].Slot
	}
	db.accountForwardFold.Store(&accountFoldRange{db.accountStateVersion.Load(), firstSlot})
	if err := WriteSegmentManifest(db.AcctsDir, manifest); err != nil {
		return BatchCommitResult{}, err
	}
	db.trackManifestLocked(segmentManifestPath(db.AcctsDir, manifest.ThroughSlot, manifest.FileId))
	// Before the index commit: a reader that sees this batch as the head must
	// be able to find its manifest. An entry for a batch that then fails to
	// commit is never consulted, and the retry overwrites it.
	db.foldManifests.note(ManifestHeader{
		Kind: ManifestKindFold, BatchSeq: batchSeq, FromSlot: fromSlot, ThroughSlot: throughSlot, FileId: fileId,
		DataLen: dataLen, DataCRC: dataCRC, Path: segmentManifestPath(db.AcctsDir, throughSlot, fileId),
	})
	fire(db.foldHooks.afterManifestRename)

	clock.step(&timings.Manifest)
	// (6) Advisory bankhash rows; recoverable from the manifest, so NoSync.
	for slot, bh := range bankhashes {
		var slotBytes [8]byte
		binary.LittleEndian.PutUint64(slotBytes[:], slot)
		if err := db.BankHashStore.Set(slotBytes[:], bh[:], pebble.NoSync); err != nil {
			return BatchCommitResult{}, err
		}
	}

	// Prepare the cache refresh before entering the short publication section.
	live := make([]*accounts.Account, 0, len(union))
	for _, k := range keys {
		live = append(live, union[k].acct)
	}

	clock.step(&timings.BankhashRows)
	// (7) Publish the immutable changed-key view and advance the cache epoch
	// under a short lock. While pendingFold is installed, readers resolve every
	// changed key from the new union; unchanged keys are identical on both sides
	// of the atomic Pebble commit. This lets the expensive index fsync and cache
	// refresh proceed without blocking account loaders.
	fire(db.foldHooks.beforeIndexCommit)
	db.foldPhase.set(foldPhaseIndexCommit)
	db.readCacheEpochMu.LockAs("fold_publication")
	previousThrough := db.publishedThrough
	db.pendingFold = union
	db.readCacheEpoch++
	db.carryBatchAbsencesLocked(union)
	db.publishedThrough = throughSlot
	db.readCacheEpochMu.Unlock()
	fire(db.foldHooks.afterPublicationStart)

	if err := db.applyManifestToIndex(manifest); err != nil {
		db.readCacheEpochMu.LockAs("fold_publication")
		db.pendingFold = nil
		db.readCacheEpoch++
		db.publishedThrough = previousThrough
		db.readCacheEpochMu.Unlock()
		return BatchCommitResult{}, err
	}

	// Old readers captured the preceding epoch and therefore cannot publish
	// stale values. New readers use pendingFold for changed keys until these
	// ordinary concurrent-safe cache operations finish.
	clock.step(&timings.IndexCommit)
	db.foldPhase.set(foldPhaseCacheRefresh)
	db.refreshReadCacheEntries(live)

	// Advance the watermark before removing pendingFold so rooted readers keep
	// waiting until the matching bank state is published.
	db.durableThrough.Store(throughSlot)
	db.readCacheEpochMu.LockAs("fold_publication")
	db.pendingFold = nil
	db.readCacheEpochMu.Unlock()
	fire(db.foldHooks.afterIndexCommit)

	// (8) Publish.
	db.lastBatchSeq = batchSeq
	committedAccounts, committed = live, true
	clock.step(&timings.CacheRefresh)

	return BatchCommitResult{
		BatchSeq:    batchSeq,
		FileId:      fileId,
		ThroughSlot: throughSlot,
		Keys:        len(records),
		Bytes:       int64(dataLen),
		Timings:     timings,
		Writeback:   segFile.report(),
	}, nil
}

// applyManifestToIndex installs a manifest's index entries + the fold meta in
// one Pebble batch. Idempotent: re-applying an already-applied manifest writes
// identical values. Sync honors the WAL mode (a WAL-less index recovers its
// tail by replaying manifests instead).
func (db *AccountsDb) applyManifestToIndex(m *SegmentManifest) error {
	batch := db.Index.NewBatch()
	defer batch.Close()
	var idxBuf [24]byte
	for i := range m.Records {
		r := &m.Records[i]
		entry := AccountIndexEntry{Slot: m.ThroughSlot, FileId: m.FileId, Offset: r.Offset}
		entry.Marshal(&idxBuf)
		if err := batch.Set(r.Pubkey[:], idxBuf[:], nil); err != nil {
			return err
		}
		if r.Vote {
			if err := batch.Set(voteIndexKey(r.Pubkey), nil, nil); err != nil {
				return err
			}
		}
	}
	if err := batch.Set(metaKeyLastBatch, encodeFoldMeta(foldMeta{
		BatchSeq:    m.BatchSeq,
		ThroughSlot: m.ThroughSlot,
		FileId:      m.FileId,
	}), nil); err != nil {
		return err
	}
	opts := pebble.Sync
	if db.IndexWALDisabled {
		opts = pebble.NoSync
	}
	return batch.Commit(opts)
}

func sortedBankhashes(bankhashes map[uint64][32]byte) []SlotBankhash {
	out := make([]SlotBankhash, 0, len(bankhashes))
	for slot, bh := range bankhashes {
		out = append(out, SlotBankhash{Slot: slot, Bankhash: bh})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Slot < out[j].Slot })
	return out
}
