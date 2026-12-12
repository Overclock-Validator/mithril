package accountsdb

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// AppendVecSourceFile describes one AppendVec file included in a consistent
// point-in-time full-snapshot boundary. Non-sparse files can be streamed directly;
// Sparse files have punched-out zero holes and must be repacked via ManifestPath.
type AppendVecSourceFile struct {
	Slot         uint64
	FileId       uint64
	Path         string
	Size         int64
	ExpectedSize int64
	DataCRC      uint32
	IsSparse     bool
	ManifestPath string
}

// SnapshotBoundary pins the exact immutable file set needed to export a
// point-in-time snapshot without holding foldMu during archiving/compression.
type SnapshotBoundary struct {
	ThroughSlot uint64
	BaseSlot    uint64 // non-zero for incremental boundaries
	StartFileID uint64 // monotonic floor for synthesized incremental FileIds (> all base/fold IDs)
	Files       []AppendVecSourceFile

	mu            sync.Mutex
	db            *AccountsDb
	pinnedIDs     []uint64
	fullPinSlot   uint64
	fullPinHeld   bool
	released      bool
	bootstrapHigh uint64
}

// Release decrements all snapshot file pins held by this boundary so future
// compaction cycles may reclaim them. Safe to call multiple times.
func (b *SnapshotBoundary) Release() {
	if b == nil {
		return
	}
	b.mu.Lock()
	if b.released {
		b.mu.Unlock()
		return
	}
	b.released = true
	db := b.db
	pinned := b.pinnedIDs
	fullHeld := b.fullPinHeld
	fullSlot := b.fullPinSlot
	b.pinnedIDs = nil
	b.fullPinHeld = false
	b.mu.Unlock()

	if db != nil && (len(pinned) > 0 || fullHeld) {
		db.releaseSnapshotPin(pinned, fullHeld, fullSlot)
	}
}

// IsFoldDiskBusy reports lock-free whether CommitBatch is currently performing
// heavy disk I/O or index commit (segment write/sync/manifest/index commit), so
// background snapshot workers can yield during fold bursts.
func (db *AccountsDb) IsFoldDiskBusy() bool {
	if db == nil {
		return false
	}
	phase := db.foldPhase.v.Load() >> foldPhaseSinceBits
	switch phase {
	case foldPhaseSegmentWrite, foldPhaseSegmentSync, foldPhaseManifest, foldPhaseIndexCommit:
		return true
	default:
		return false
	}
}

func (db *AccountsDb) invalidateSnapshotCompactionLocked() {
	db.compactGeneration++
	if db.compactScan != nil {
		db.compactScan.stale = true
	}
}

func (db *AccountsDb) pinSnapshotFilesLocked(ids []uint64) {
	if len(ids) == 0 {
		return
	}
	if db.snapshotPinnedFiles == nil {
		db.snapshotPinnedFiles = make(map[uint64]int, len(ids))
	}
	for _, id := range ids {
		db.snapshotPinnedFiles[id]++
	}
	db.invalidateSnapshotCompactionLocked()
}

func (db *AccountsDb) isSlotFullSnapshotPinnedLocked(slot uint64) bool {
	for pinSlot, count := range db.snapshotPinnedFullSlots {
		if count > 0 && slot <= pinSlot {
			return true
		}
	}
	return false
}

func (db *AccountsDb) isFoldNeededForIncrBaseLocked(throughSlot uint64) bool {
	for baseSlot, count := range db.snapshotPinnedIncrBases {
		// Retain both folds > baseSlot and the anchor fold at ThroughSlot == baseSlot
		// so PinFoldSegmentsSince can verify contiguous BatchSeq continuity.
		if count > 0 && throughSlot >= baseSlot {
			return true
		}
	}
	return false
}

// AddSnapshotIncrBase registers an active incremental export base slot so
// CompactOnce will not sparsify or delete fold segments >= baseSlot
// until ReleaseSnapshotIncrBase is called.
func (db *AccountsDb) AddSnapshotIncrBase(baseSlot uint64) {
	if db == nil {
		return
	}
	db.foldMu.LockAs("snapshot_incr_base_pin")
	defer db.foldMu.Unlock()
	if db.snapshotPinnedIncrBases == nil {
		db.snapshotPinnedIncrBases = make(map[uint64]int)
	}
	db.snapshotPinnedIncrBases[baseSlot]++
	db.invalidateSnapshotCompactionLocked()
}

// ReleaseSnapshotIncrBase releases a base slot hold registered via AddSnapshotIncrBase.
func (db *AccountsDb) ReleaseSnapshotIncrBase(baseSlot uint64) {
	if db == nil {
		return
	}
	db.foldMu.LockAs("snapshot_incr_base_unpin")
	defer db.foldMu.Unlock()
	if n := db.snapshotPinnedIncrBases[baseSlot]; n <= 1 {
		delete(db.snapshotPinnedIncrBases, baseSlot)
	} else {
		db.snapshotPinnedIncrBases[baseSlot] = n - 1
	}
}

func (db *AccountsDb) releaseSnapshotPin(ids []uint64, fullHeld bool, fullSlot uint64) {
	if db == nil {
		return
	}
	db.foldMu.LockAs("snapshot_unpin")
	defer db.foldMu.Unlock()
	for _, id := range ids {
		if n := db.snapshotPinnedFiles[id]; n <= 1 {
			delete(db.snapshotPinnedFiles, id)
		} else {
			db.snapshotPinnedFiles[id] = n - 1
		}
	}
	if fullHeld {
		if n := db.snapshotPinnedFullSlots[fullSlot]; n <= 1 {
			delete(db.snapshotPinnedFullSlots, fullSlot)
		} else {
			db.snapshotPinnedFullSlots[fullSlot] = n - 1
		}
	}
}

// BeginFullSnapshotPin registers an O(1) slot-barrier pin under foldMu without
// scanning or stat'ing AppendVec files on the replay/fold critical path. Call
// Resolve(ctx) on a background worker before reading b.Files, and always call
// Release() when finished.
func (db *AccountsDb) BeginFullSnapshotPin(throughSlot uint64) (*SnapshotBoundary, error) {
	if db == nil {
		return nil, fmt.Errorf("accountsdb is nil")
	}
	db.foldMu.LockAs("snapshot_pin_full")
	defer db.foldMu.Unlock()

	if db.rewindPending {
		return nil, fmt.Errorf("accountsdb: rewind pending; cannot pin full snapshot at slot %d", throughSlot)
	}
	meta, haveFold, err := db.readFoldMeta()
	if err != nil {
		return nil, fmt.Errorf("accountsdb: read fold meta for full snapshot: %w", err)
	}
	if !haveFold {
		return nil, fmt.Errorf("accountsdb: no durable fold exists; cannot pin full snapshot at slot %d", throughSlot)
	}
	if meta.ThroughSlot < throughSlot {
		return nil, fmt.Errorf("accountsdb: requested full snapshot slot %d exceeds durable fold %d", throughSlot, meta.ThroughSlot)
	}
	if db.snapshotPinnedFullSlots == nil {
		db.snapshotPinnedFullSlots = make(map[uint64]int)
	}
	db.snapshotPinnedFullSlots[throughSlot]++
	db.invalidateSnapshotCompactionLocked()
	return &SnapshotBoundary{
		ThroughSlot:   throughSlot,
		db:            db,
		fullPinSlot:   throughSlot,
		fullPinHeld:   true,
		bootstrapHigh: db.bootstrapHighFileId(),
	}, nil
}

// Resolve populates b.Files for a deferred full-snapshot pin by enumerating the
// frozen <= ThroughSlot files outside foldMu so CommitBatch/replay never stall.
func (b *SnapshotBoundary) Resolve(ctx context.Context) error {
	if b == nil || b.db == nil {
		return nil
	}
	b.mu.Lock()
	if b.released || b.Files != nil {
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	db := b.db
	manifests := make(map[string]struct{})
	var data []inventoryDataFile

	for _, dir := range db.AccountsDirs() {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, err := os.Open(dir)
		if err != nil {
			return fmt.Errorf("accountsdb: open %s for full snapshot: %w", dir, err)
		}
		var rerr error
		for {
			if err := ctx.Err(); err != nil {
				f.Close()
				return err
			}
			if db.IsFoldDiskBusy() {
				select {
				case <-ctx.Done():
					f.Close()
					return ctx.Err()
				case <-time.After(2 * time.Millisecond):
				}
			}
			entries, err := f.ReadDir(4096)
			if err != nil && err != io.EOF {
				rerr = err
				break
			}
			for _, e := range entries {
				if e.IsDir() {
					continue
				}
				name := e.Name()
				if isTrackedManifestName(name) {
					if dir == db.AcctsDir && strings.HasSuffix(name, segManifestSuffix) {
						mslot, _, mok := parseDataFileName(strings.TrimSuffix(name, segManifestSuffix))
						if !mok || mslot <= b.ThroughSlot {
							manifests[name] = struct{}{}
						}
					}
					continue
				}
				slot, fileId, ok := parseDataFileName(name)
				if !ok || slot > b.ThroughSlot || db.appendVecDir(fileId) != dir {
					continue
				}
				// Defer os.Stat for manifestless bootstrap files to writeFullAccounts
				// so Resolve avoids ~500k lstat syscalls during active replay.
				data = append(data, inventoryDataFile{
					slot:   slot,
					fileId: fileId,
					size:   -1,
				})
			}
			if err == io.EOF || len(entries) == 0 {
				break
			}
		}
		f.Close()
		if rerr != nil {
			return fmt.Errorf("accountsdb: readdir %s for full snapshot: %w", dir, rerr)
		}
	}

	manifestHeaders, err := db.manifestHeadersFromNames(manifests)
	if err != nil {
		return fmt.Errorf("accountsdb: read manifests for full snapshot: %w", err)
	}
	// Sort in-place by fileId so duplicate checks and manifest reconciliation
	// avoid allocating a 500k-entry map during concurrent replay.
	sort.Slice(data, func(i, j int) bool {
		if data[i].fileId != data[j].fileId {
			return data[i].fileId < data[j].fileId
		}
		return data[i].slot < data[j].slot
	})
	for i := 1; i < len(data); i++ {
		if data[i].fileId == data[i-1].fileId {
			return fmt.Errorf("accountsdb: duplicate appendvec fileId %d (slots %d and %d)", data[i].fileId, data[i-1].slot, data[i].slot)
		}
	}

	byFileID := make(map[uint64]ManifestHeader, len(manifestHeaders))
	for _, h := range manifestHeaders {
		if h.ThroughSlot > b.ThroughSlot {
			continue
		}
		if h.FileId == 0 {
			return fmt.Errorf("accountsdb: active manifest %s has zero fileId", h.Path)
		}
		if _, dup := byFileID[h.FileId]; dup {
			return fmt.Errorf("accountsdb: duplicate active manifest for fileId %d", h.FileId)
		}
		byFileID[h.FileId] = h
		if h.DataLen > 0 {
			idx := sort.Search(len(data), func(i int) bool { return data[i].fileId >= h.FileId })
			if idx >= len(data) || data[idx].fileId != h.FileId {
				return fmt.Errorf("accountsdb: missing data file for active manifest %s (slot=%d fileId=%d expected_dir=%s)",
					h.Path, h.ThroughSlot, h.FileId, db.appendVecDir(h.FileId))
			}
			df := &data[idx]
			if df.slot != h.ThroughSlot {
				return fmt.Errorf("accountsdb: data file slot mismatch for manifest %s (manifest=%d data=%d)",
					h.Path, h.ThroughSlot, df.slot)
			}
			dataPath := db.appendVecPath(df.slot, df.fileId)
			info, serr := os.Stat(dataPath)
			if serr != nil {
				return fmt.Errorf("accountsdb: stat active manifest data file %s: %w", dataPath, serr)
			}
			df.size = info.Size()
			if df.size != int64(h.DataLen) {
				return fmt.Errorf("accountsdb: data file size mismatch for %s (manifest=%d actual=%d)",
					dataPath, h.DataLen, df.size)
			}
		}
	}

	files := make([]AppendVecSourceFile, 0, len(data))
	for _, df := range data {
		h, hasMan := byFileID[df.fileId]
		if !hasMan && df.fileId > b.bootstrapHigh {
			continue // undecided orphan
		}
		if hasMan && h.ThroughSlot > b.ThroughSlot {
			continue
		}
		isSparse := hasMan && (h.Kind == ManifestKindSparse || (h.Kind == ManifestKindCompact && h.DataCRC == 0))
		expectedSize := int64(0)
		if df.size > 0 {
			expectedSize = df.size
		}
		if hasMan {
			expectedSize = int64(h.DataLen)
		}
		files = append(files, AppendVecSourceFile{
			Slot:         df.slot,
			FileId:       df.fileId,
			Path:         db.appendVecPath(df.slot, df.fileId),
			Size:         df.size,
			ExpectedSize: expectedSize,
			DataCRC:      h.DataCRC,
			IsSparse:     isSparse,
			ManifestPath: h.Path,
		})
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].Slot != files[j].Slot {
			return files[i].Slot < files[j].Slot
		}
		return files[i].FileId < files[j].FileId
	})
	// Keep the O(1) slot barrier (snapshotPinnedFullSlots[b.fullPinSlot]) held
	// until Release() instead of promoting 500k per-file entries under foldMu.
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released || b.Files != nil {
		return nil
	}
	b.Files = files
	return nil
}

// PinFullSnapshotFiles captures and pins every committed/bootstrap AppendVec file
// belonging to slots <= throughSlot. Call Release() when finished.
func (db *AccountsDb) PinFullSnapshotFiles(throughSlot uint64) (*SnapshotBoundary, error) {
	b, err := db.BeginFullSnapshotPin(throughSlot)
	if err != nil {
		return nil, err
	}
	if err := b.Resolve(context.Background()); err != nil {
		b.Release()
		return nil, err
	}
	return b, nil
}

// PinFoldSegmentsSince captures and pins the contiguous chain of fold segments
// covering (baseSlot .. throughSlot], enabling zero-scan incremental snapshot export.
func (db *AccountsDb) PinFoldSegmentsSince(baseSlot uint64, throughSlot uint64) (*SnapshotBoundary, error) {
	if db == nil {
		return nil, fmt.Errorf("accountsdb is nil")
	}
	if throughSlot <= baseSlot {
		return nil, fmt.Errorf("accountsdb: incremental throughSlot %d must exceed baseSlot %d", throughSlot, baseSlot)
	}
	var headers []ManifestHeader
	db.foldMu.LockAs("snapshot_pin_incr")
	unlocked := false
	defer func() {
		if !unlocked {
			db.foldMu.Unlock()
		}
	}()

	const maxScanAttempts = 3
	for attempt := 0; attempt < maxScanAttempts; attempt++ {
		if db.rewindPending {
			return nil, fmt.Errorf("accountsdb: rewind pending; cannot pin incremental snapshot (%d..%d]", baseSlot, throughSlot)
		}
		inv, err := db.manifestInventoryLocked()
		if err != nil {
			return nil, fmt.Errorf("accountsdb: manifest inventory for incremental snapshot: %w", err)
		}
		if attempt == maxScanAttempts-1 {
			headers, err = db.manifestHeadersFromNames(inv.manifests)
			if err != nil {
				return nil, fmt.Errorf("accountsdb: list manifests for incremental snapshot: %w", err)
			}
			break
		}
		gen := db.compactGeneration
		namesCopy := make(map[string]struct{}, len(inv.manifests))
		for k := range inv.manifests {
			namesCopy[k] = struct{}{}
		}
		db.foldMu.Unlock()
		unlocked = true
		hdrs, herr := db.manifestHeadersFromNames(namesCopy)
		db.foldMu.LockAs("snapshot_pin_incr_recheck")
		unlocked = false
		if db.compactGeneration != gen {
			// Concurrent compaction/fold altered active manifests during unlocked read; retry cleanly.
			continue
		}
		if herr != nil {
			return nil, fmt.Errorf("accountsdb: list manifests for incremental snapshot: %w", herr)
		}
		headers = hdrs
		break
	}
	if db.rewindPending {
		return nil, fmt.Errorf("accountsdb: rewind pending; cannot pin incremental snapshot (%d..%d]", baseSlot, throughSlot)
	}

	var folds []ManifestHeader
	for _, h := range headers {
		if h.Kind != ManifestKindFold || h.BatchSeq == 0 {
			continue
		}
		if h.ThroughSlot > baseSlot && h.ThroughSlot <= throughSlot {
			folds = append(folds, h)
		}
	}
	if len(folds) == 0 {
		return nil, fmt.Errorf("accountsdb: no fold segments cover (%d..%d]", baseSlot, throughSlot)
	}
	sort.Slice(folds, func(i, j int) bool {
		if folds[i].BatchSeq != folds[j].BatchSeq {
			return folds[i].BatchSeq < folds[j].BatchSeq
		}
		return folds[i].ThroughSlot < folds[j].ThroughSlot
	})
	first := folds[0]
	if first.FromSlot > baseSlot {
		// Slots (baseSlot .. first.FromSlot] had no deltas; this is still
		// contiguous iff there is no unrepresented fold between baseSlot and first:
		// either first is BatchSeq==1 or BatchSeq-1 ended at/before baseSlot.
		if first.BatchSeq > 1 {
			prevSeqFound := false
			for _, h := range headers {
				if h.Kind == ManifestKindFold && h.BatchSeq == first.BatchSeq-1 && h.ThroughSlot <= baseSlot {
					prevSeqFound = true
					break
				}
			}
			if !prevSeqFound {
				return nil, fmt.Errorf("accountsdb: fold sequence gap before batch %d (fromSlot=%d > baseSlot=%d); cannot build contiguous incremental", first.BatchSeq, first.FromSlot, baseSlot)
			}
		}
	}
	for i := 1; i < len(folds); i++ {
		if folds[i].BatchSeq != folds[i-1].BatchSeq+1 {
			return nil, fmt.Errorf("accountsdb: fold sequence gap %d -> %d in incremental (%d..%d]", folds[i-1].BatchSeq, folds[i].BatchSeq, baseSlot, throughSlot)
		}
	}
	if folds[len(folds)-1].ThroughSlot != throughSlot {
		return nil, fmt.Errorf("accountsdb: latest retained fold ends at %d, want throughSlot %d", folds[len(folds)-1].ThroughSlot, throughSlot)
	}

	files := make([]AppendVecSourceFile, 0, len(folds))
	pinnedIDs := make([]uint64, 0, len(folds))
	startID := db.LargestFileId.Load()
	if bh := db.bootstrapHighFileId(); bh != ^uint64(0) && bh > startID {
		startID = bh
	}
	for _, h := range folds {
		path := db.appendVecPath(h.ThroughSlot, h.FileId)
		files = append(files, AppendVecSourceFile{
			Slot:         h.ThroughSlot,
			FileId:       h.FileId,
			Path:         path,
			Size:         int64(h.DataLen),
			ExpectedSize: int64(h.DataLen),
			DataCRC:      h.DataCRC,
			ManifestPath: h.Path,
		})
		pinnedIDs = append(pinnedIDs, h.FileId)
		if h.FileId > startID {
			startID = h.FileId
		}
	}
	if startID == ^uint64(0) {
		return nil, fmt.Errorf("accountsdb: file ID space exhausted")
	}
	db.pinSnapshotFilesLocked(pinnedIDs)
	db.foldMu.Unlock()
	unlocked = true

	// Verify fold segment presence/size outside foldMu while files are pinned.
	for _, sf := range files {
		info, statErr := os.Stat(sf.Path)
		if statErr != nil {
			if !(sf.ExpectedSize == 0 && os.IsNotExist(statErr)) {
				db.releaseSnapshotPin(pinnedIDs, false, 0)
				return nil, fmt.Errorf("accountsdb: stat fold segment %s: %w", sf.Path, statErr)
			}
		} else if info.Size() != sf.ExpectedSize {
			db.releaseSnapshotPin(pinnedIDs, false, 0)
			return nil, fmt.Errorf("accountsdb: fold segment %s size mismatch (manifest=%d actual=%d)", sf.Path, sf.ExpectedSize, info.Size())
		}
	}
	return &SnapshotBoundary{
		ThroughSlot: throughSlot,
		BaseSlot:    baseSlot,
		StartFileID: startID + 1,
		Files:       files,
		db:          db,
		pinnedIDs:   pinnedIDs,
	}, nil
}

// SnapshotPinCount returns the active pin refcount for fileId (intended for tests/diagnostics).
func (db *AccountsDb) SnapshotPinCount(fileId uint64) int {
	if db == nil {
		return 0
	}
	db.foldMu.LockAs("snapshot_pin_inspect")
	defer db.foldMu.Unlock()
	return db.snapshotPinnedFiles[fileId]
}

// FullSnapshotPinCount returns the active O(1) slot-barrier pin refcount for throughSlot.
func (db *AccountsDb) FullSnapshotPinCount(throughSlot uint64) int {
	if db == nil {
		return 0
	}
	db.foldMu.LockAs("snapshot_pin_inspect")
	defer db.foldMu.Unlock()
	return db.snapshotPinnedFullSlots[throughSlot]
}

// manifestHeadersFromNames parses fixed headers for manifest filenames in AcctsDir.
func (db *AccountsDb) manifestHeadersFromNames(names map[string]struct{}) ([]ManifestHeader, error) {
	headers := make([]ManifestHeader, 0, len(names))
	for name := range names {
		if filepath.Ext(name) != ".manifest" {
			continue
		}
		p := filepath.Join(db.AcctsDir, name)
		h, err := readManifestHeader(p)
		if err != nil {
			return nil, fmt.Errorf("accountsdb: read manifest %s: %w", p, err)
		}
		headers = append(headers, h)
	}
	return headers, nil
}
