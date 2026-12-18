package accountsdb

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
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

// compactAppendVecFile is a pointer-free representation of AppendVecSourceFile
// allocated in a Go GC noscan span so holding ~500k full-snapshot entries across
// a multi-minute export adds zero GC mark overhead to concurrent replay.
type compactAppendVecFile struct {
	slot         uint64
	fileId       uint64
	size         int64
	expectedSize int64
	dataCRC      uint32
	dirIdx       uint16
	isSparse     bool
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
	compactFiles  []compactAppendVecFile
	dirPaths      []string
	manifestPaths map[uint64]string
}

// FileCount returns the number of AppendVec files in this boundary, transparently
// supporting both the pointer-free compact table (used for large full exports)
// and the materialized Files slice (used by incremental and small boundaries).
func (b *SnapshotBoundary) FileCount() int {
	if b == nil {
		return 0
	}
	if len(b.compactFiles) > 0 {
		return len(b.compactFiles)
	}
	return len(b.Files)
}

// FileAt materializes the i-th AppendVecSourceFile on demand.
func (b *SnapshotBoundary) FileAt(i int) AppendVecSourceFile {
	if len(b.compactFiles) == 0 {
		return b.Files[i]
	}
	cf := b.compactFiles[i]
	dir := ""
	if int(cf.dirIdx) < len(b.dirPaths) {
		dir = b.dirPaths[cf.dirIdx]
	}
	var pathBuf [256]byte
	p := append(pathBuf[:0], dir...)
	if len(p) > 0 && p[len(p)-1] != os.PathSeparator {
		p = append(p, os.PathSeparator)
	}
	p = strconv.AppendUint(p, cf.slot, 10)
	p = append(p, '.')
	p = strconv.AppendUint(p, cf.fileId, 10)
	var mpath string
	if len(b.manifestPaths) > 0 {
		mpath = b.manifestPaths[cf.fileId]
	}
	return AppendVecSourceFile{
		Slot:         cf.slot,
		FileId:       cf.fileId,
		Path:         string(p),
		Size:         cf.size,
		ExpectedSize: cf.expectedSize,
		DataCRC:      cf.dataCRC,
		IsSparse:     cf.isSparse,
		ManifestPath: mpath,
	}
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
	b.compactFiles = nil
	b.dirPaths = nil
	b.manifestPaths = nil
	b.Files = nil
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

func (db *AccountsDb) ensureSnapshotPinCondLocked() *sync.Cond {
	if db.snapshotPinCond == nil {
		db.snapshotPinCond = sync.NewCond(&db.snapshotPinMu)
	}
	return db.snapshotPinCond
}

func (db *AccountsDb) setSnapshotRewindActive(active bool) {
	if db == nil {
		return
	}
	db.snapshotPinMu.Lock()
	db.snapshotRewindActive = active
	if !active {
		db.snapshotRewindEpoch++
	}
	db.snapshotPinMu.Unlock()
}

func (db *AccountsDb) snapshotCompactionPins() (pinGen uint64, incrBases []uint64) {
	db.snapshotPinMu.Lock()
	pinGen = db.snapshotPinGen
	if len(db.snapshotPinnedIncrBases) > 0 {
		incrBases = make([]uint64, 0, len(db.snapshotPinnedIncrBases))
		for baseSlot, count := range db.snapshotPinnedIncrBases {
			if count > 0 {
				incrBases = append(incrBases, baseSlot)
			}
		}
	}
	db.snapshotPinMu.Unlock()
	return pinGen, incrBases
}

func (db *AccountsDb) isFileOrSlotSnapshotPinned(fileId, slot uint64) bool {
	db.snapshotPinMu.Lock()
	pinned := db.snapshotPinnedFiles[fileId] > 0 || db.isSlotFullSnapshotPinnedLocked(slot)
	db.snapshotPinMu.Unlock()
	return pinned
}

// tryBeginCompactMutation atomically verifies under the leaf snapshotPinMu lock
// that candidate c has not been pinned since startPinGen and marks compaction
// mutation active for c so concurrent replay-thread BeginFullSnapshotPin /
// AddSnapshotIncrBase calls wait until the mutation finishes.
func (db *AccountsDb) tryBeginCompactMutation(c compactCandidate, startPinGen uint64) bool {
	db.snapshotPinMu.Lock()
	defer db.snapshotPinMu.Unlock()
	if db.snapshotPinnedFiles[c.fileId] > 0 || db.isSlotFullSnapshotPinnedLocked(c.slot) {
		return false
	}
	if c.isFold && db.snapshotPinGen != startPinGen {
		// Re-evaluate fold anchor eligibility on the next cycle if any pin changed.
		return false
	}
	db.compactMutating = true
	db.compactMutatingSlot = c.slot
	db.compactMutatingIsFold = c.isFold
	return true
}

func (db *AccountsDb) endCompactMutation() {
	db.snapshotPinMu.Lock()
	db.compactMutating = false
	db.compactMutatingSlot = 0
	db.compactMutatingIsFold = false
	if db.snapshotPinCond != nil {
		db.snapshotPinCond.Broadcast()
	}
	db.snapshotPinMu.Unlock()
}

func (db *AccountsDb) pinSnapshotFiles(ids []uint64) {
	if len(ids) == 0 {
		return
	}
	db.snapshotPinMu.Lock()
	if db.snapshotPinnedFiles == nil {
		db.snapshotPinnedFiles = make(map[uint64]int, len(ids))
	}
	for _, id := range ids {
		db.snapshotPinnedFiles[id]++
	}
	db.snapshotPinGen++
	db.snapshotPinMu.Unlock()
}

func (db *AccountsDb) isSlotFullSnapshotPinnedLocked(slot uint64) bool {
	for pinSlot, count := range db.snapshotPinnedFullSlots {
		if count > 0 && slot <= pinSlot {
			return true
		}
	}
	return false
}

// AddSnapshotIncrBase registers an active incremental export base slot so
// CompactOnce will not sparsify or delete fold segments >= baseSlot (or the
// preceding anchor fold <= baseSlot) until ReleaseSnapshotIncrBase is called.
// Uses leaf snapshotPinMu only so replay-thread callers never stall on foldMu.
func (db *AccountsDb) AddSnapshotIncrBase(baseSlot uint64) {
	if db == nil {
		return
	}
	db.snapshotPinMu.Lock()
	for db.compactMutating && db.compactMutatingIsFold {
		db.ensureSnapshotPinCondLocked().Wait()
	}
	if db.snapshotPinnedIncrBases == nil {
		db.snapshotPinnedIncrBases = make(map[uint64]int)
	}
	db.snapshotPinnedIncrBases[baseSlot]++
	db.snapshotPinGen++
	db.snapshotPinMu.Unlock()
}

// ReleaseSnapshotIncrBase releases a base slot hold registered via AddSnapshotIncrBase.
func (db *AccountsDb) ReleaseSnapshotIncrBase(baseSlot uint64) {
	if db == nil {
		return
	}
	db.snapshotPinMu.Lock()
	if n := db.snapshotPinnedIncrBases[baseSlot]; n <= 1 {
		delete(db.snapshotPinnedIncrBases, baseSlot)
	} else {
		db.snapshotPinnedIncrBases[baseSlot] = n - 1
	}
	db.snapshotPinMu.Unlock()
}

func (db *AccountsDb) releaseSnapshotPin(ids []uint64, fullHeld bool, fullSlot uint64) {
	if db == nil {
		return
	}
	db.snapshotPinMu.Lock()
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
	db.snapshotPinMu.Unlock()
}

// BeginFullSnapshotPin registers an O(1) slot-barrier pin under leaf snapshotPinMu
// without acquiring foldMu or scanning AppendVec files on the replay critical path.
// Call Resolve(ctx) on a background worker before reading b.Files, and always call
// Release() when finished.
func (db *AccountsDb) BeginFullSnapshotPin(throughSlot uint64) (*SnapshotBoundary, error) {
	if db == nil {
		return nil, fmt.Errorf("accountsdb is nil")
	}
	for {
		db.snapshotPinMu.Lock()
		for db.compactMutating && db.compactMutatingSlot <= throughSlot {
			db.ensureSnapshotPinCondLocked().Wait()
		}
		if db.snapshotRewindActive {
			db.snapshotPinMu.Unlock()
			return nil, fmt.Errorf("accountsdb: rewind pending; cannot pin full snapshot at slot %d", throughSlot)
		}
		if durable := db.durableThrough.Load(); durable > 0 && durable >= throughSlot {
			if db.snapshotPinnedFullSlots == nil {
				db.snapshotPinnedFullSlots = make(map[uint64]int)
			}
			db.snapshotPinnedFullSlots[throughSlot]++
			db.snapshotPinGen++
			db.snapshotPinMu.Unlock()
			return &SnapshotBoundary{
				ThroughSlot:   throughSlot,
				db:            db,
				fullPinSlot:   throughSlot,
				fullPinHeld:   true,
				bootstrapHigh: db.bootstrapHighFileId(),
			}, nil
		}
		epoch := db.snapshotRewindEpoch
		db.snapshotPinMu.Unlock()

		// Slow path (startup before RecoverFoldState or slot > durableThrough):
		// verify durable fold meta outside snapshotPinMu, then re-check epoch.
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
		db.snapshotPinMu.Lock()
		for db.compactMutating && db.compactMutatingSlot <= throughSlot {
			db.ensureSnapshotPinCondLocked().Wait()
		}
		if db.snapshotRewindActive {
			db.snapshotPinMu.Unlock()
			return nil, fmt.Errorf("accountsdb: rewind pending; cannot pin full snapshot at slot %d", throughSlot)
		}
		if db.snapshotRewindEpoch != epoch {
			db.snapshotPinMu.Unlock()
			continue
		}
		if db.snapshotPinnedFullSlots == nil {
			db.snapshotPinnedFullSlots = make(map[uint64]int)
		}
		db.snapshotPinnedFullSlots[throughSlot]++
		db.snapshotPinGen++
		db.snapshotPinMu.Unlock()
		return &SnapshotBoundary{
			ThroughSlot:   throughSlot,
			db:            db,
			fullPinSlot:   throughSlot,
			fullPinHeld:   true,
			bootstrapHigh: db.bootstrapHighFileId(),
		}, nil
	}
}

// WarmSnapshotInventory scans accounts directories once (typically at node
// startup before replay begins) to cache the immutable bootstrap file table in
// a pointer-free noscan slice and seed the names-only manifest inventory.
// Subsequent full-snapshot Resolve() calls then avoid 500k-entry getdents64
// scans and O(N log N) sorts during active block replay.
func (db *AccountsDb) WarmSnapshotInventory(ctx context.Context) error {
	if db == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	db.foldMu.LockAs("snapshot_warm_inventory_begin")
	if db.snapshotBootstrapFiles != nil {
		db.foldMu.Unlock()
		return nil
	}
	gen := db.manifestMutationGen
	bootHigh := db.bootstrapHighFileId()
	dirs := db.AccountsDirs()
	db.foldMu.Unlock()

	manifests := make(map[string]struct{})
	var data []inventoryDataFile
	for _, dir := range dirs {
		var err error
		data, err = db.scanAccountsDir(ctx, dir, ^uint64(0), true, manifests, data)
		if err != nil {
			return err
		}
	}
	dirIndex := make(map[string]uint16, len(dirs))
	for i, d := range dirs {
		dirIndex[d] = uint16(i)
	}
	compact := make([]compactAppendVecFile, 0, len(data))
	for _, df := range data {
		if df.fileId > bootHigh {
			continue
		}
		var dIdx uint16
		if len(dirs) > 1 {
			dIdx = dirIndex[db.appendVecDir(df.fileId)]
		}
		compact = append(compact, compactAppendVecFile{
			slot:   df.slot,
			fileId: df.fileId,
			size:   -1,
			dirIdx: dIdx,
		})
	}
	slices.SortFunc(compact, func(a, b compactAppendVecFile) int {
		if c := cmp.Compare(a.slot, b.slot); c != 0 {
			return c
		}
		return cmp.Compare(a.fileId, b.fileId)
	})

	db.foldMu.LockAs("snapshot_warm_inventory_install")
	defer db.foldMu.Unlock()
	if db.manifestMutationGen != gen {
		return nil
	}
	db.snapshotBootstrapFiles = compact
	db.snapshotBootstrapDirs = dirs
	db.snapshotBootstrapRemoved = nil
	db.snapshotBootstrapHigh = bootHigh
	if db.compactInventory == nil {
		db.compactInventory = &compactionInventory{manifests: manifests}
	}
	return nil
}

// resolveFromPrewarmed resolves a full-snapshot boundary in O(N + M log M)
// without scanning 500k directory entries during replay. Returns (true, nil)
// when served from the pre-warmed bootstrap table + in-memory manifest set.
func (b *SnapshotBoundary) resolveFromPrewarmed(ctx context.Context) (bool, error) {
	db := b.db
	db.foldMu.LockAs("snapshot_resolve_prewarmed")
	if db.snapshotBootstrapFiles == nil || db.compactInventory == nil || b.bootstrapHigh != db.snapshotBootstrapHigh {
		db.foldMu.Unlock()
		return false, nil
	}
	bootFiles := db.snapshotBootstrapFiles
	bootDirs := db.snapshotBootstrapDirs
	var removed map[uint64]struct{}
	if len(db.snapshotBootstrapRemoved) > 0 {
		removed = make(map[uint64]struct{}, len(db.snapshotBootstrapRemoved))
		for fid := range db.snapshotBootstrapRemoved {
			removed[fid] = struct{}{}
		}
	}
	manifests := make(map[string]struct{}, len(db.compactInventory.manifests))
	for name := range db.compactInventory.manifests {
		if !strings.HasSuffix(name, segManifestSuffix) {
			continue
		}
		mslot, _, mok := parseDataFileName(strings.TrimSuffix(name, segManifestSuffix))
		if !mok || mslot <= b.ThroughSlot {
			manifests[name] = struct{}{}
		}
	}
	db.foldMu.Unlock()

	if err := ctx.Err(); err != nil {
		return true, err
	}
	manifestHeaders, err := db.manifestHeadersFromNames(manifests)
	if err != nil {
		return true, fmt.Errorf("accountsdb: read manifests for full snapshot: %w", err)
	}
	dirIndex := make(map[string]uint16, len(bootDirs))
	for i, d := range bootDirs {
		dirIndex[d] = uint16(i)
	}
	byFileID := make(map[uint64]ManifestHeader, len(manifestHeaders))
	var activeEntries []compactAppendVecFile
	var mpaths map[uint64]string
	for _, h := range manifestHeaders {
		if h.ThroughSlot > b.ThroughSlot {
			continue
		}
		if h.FileId == 0 {
			return true, fmt.Errorf("accountsdb: active manifest %s has zero fileId", h.Path)
		}
		if _, dup := byFileID[h.FileId]; dup {
			return true, fmt.Errorf("accountsdb: duplicate active manifest for fileId %d", h.FileId)
		}
		byFileID[h.FileId] = h
		if h.DataLen == 0 {
			continue
		}
		dataPath := db.appendVecPath(h.ThroughSlot, h.FileId)
		info, serr := os.Stat(dataPath)
		if serr != nil {
			return true, fmt.Errorf("accountsdb: stat active manifest data file %s: %w", dataPath, serr)
		}
		actualSize := info.Size()
		if actualSize != int64(h.DataLen) {
			return true, fmt.Errorf("accountsdb: data file size mismatch for %s (manifest=%d actual=%d)",
				dataPath, h.DataLen, actualSize)
		}
		isSparse := h.Kind == ManifestKindSparse || (h.Kind == ManifestKindCompact && h.DataCRC == 0)
		var dIdx uint16
		if len(bootDirs) > 1 {
			dIdx = dirIndex[db.appendVecDir(h.FileId)]
		}
		if h.Path != "" {
			if mpaths == nil {
				mpaths = make(map[uint64]string, len(manifestHeaders))
			}
			mpaths[h.FileId] = h.Path
		}
		activeEntries = append(activeEntries, compactAppendVecFile{
			slot:         h.ThroughSlot,
			fileId:       h.FileId,
			size:         actualSize,
			expectedSize: int64(h.DataLen),
			dataCRC:      h.DataCRC,
			dirIdx:       dIdx,
			isSparse:     isSparse,
		})
	}
	slices.SortFunc(activeEntries, func(a, b compactAppendVecFile) int {
		if c := cmp.Compare(a.slot, b.slot); c != 0 {
			return c
		}
		return cmp.Compare(a.fileId, b.fileId)
	})

	// Merge sorted bootFiles (excluding removed/superseded/out-of-range) with
	// sorted activeEntries in linear O(N + M) time — zero 500k sort.
	hasBootManifest := false
	for fid := range byFileID {
		if fid <= b.bootstrapHigh {
			hasBootManifest = true
			break
		}
	}
	// Fast path: no bootstrap deletions and no manifests overriding bootstrap fileIds.
	// Binary-search ThroughSlot cutoff and bulk-copy without 500k map lookups.
	var compact []compactAppendVecFile
	if len(removed) == 0 && !hasBootManifest {
		cut := len(bootFiles)
		if cut > 0 && bootFiles[cut-1].slot > b.ThroughSlot {
			cut = sort.Search(cut, func(i int) bool { return bootFiles[i].slot > b.ThroughSlot })
		}
		if len(activeEntries) == 0 || cut == 0 || bootFiles[cut-1].slot < activeEntries[0].slot ||
			(bootFiles[cut-1].slot == activeEntries[0].slot && bootFiles[cut-1].fileId < activeEntries[0].fileId) {
			compact = make([]compactAppendVecFile, cut+len(activeEntries))
			copy(compact, bootFiles[:cut])
			copy(compact[cut:], activeEntries)
		} else {
			compact = make([]compactAppendVecFile, 0, cut+len(activeEntries))
			bi, ai := 0, 0
			for bi < cut && ai < len(activeEntries) {
				bf, af := bootFiles[bi], activeEntries[ai]
				if bf.slot < af.slot || (bf.slot == af.slot && bf.fileId < af.fileId) {
					compact = append(compact, bf)
					bi++
				} else {
					compact = append(compact, af)
					ai++
				}
			}
			compact = append(compact, bootFiles[bi:cut]...)
			compact = append(compact, activeEntries[ai:]...)
		}
	} else {
		compact = make([]compactAppendVecFile, 0, len(bootFiles)+len(activeEntries))
		bi, ai := 0, 0
		for bi < len(bootFiles) || ai < len(activeEntries) {
			for bi < len(bootFiles) {
				bf := bootFiles[bi]
				if bf.slot > b.ThroughSlot {
					bi = len(bootFiles)
					break
				}
				if _, del := removed[bf.fileId]; del {
					bi++
					continue
				}
				if hasBootManifest {
					if _, man := byFileID[bf.fileId]; man {
						bi++
						continue
					}
				}
				break
			}
			if bi >= len(bootFiles) {
				compact = append(compact, activeEntries[ai:]...)
				break
			}
			if ai >= len(activeEntries) {
				compact = append(compact, bootFiles[bi])
				bi++
				continue
			}
			bf, af := bootFiles[bi], activeEntries[ai]
			if bf.slot < af.slot || (bf.slot == af.slot && bf.fileId < af.fileId) {
				compact = append(compact, bf)
				bi++
			} else {
				compact = append(compact, af)
				ai++
			}
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.released || b.Files != nil || b.compactFiles != nil {
		return true, nil
	}
	b.compactFiles = compact
	b.dirPaths = bootDirs
	b.manifestPaths = mpaths
	return true, nil
}

// Resolve populates b.Files for a deferred full-snapshot pin by enumerating the
// frozen <= ThroughSlot files outside foldMu so CommitBatch/replay never stall.
func (b *SnapshotBoundary) Resolve(ctx context.Context) error {
	if b == nil || b.db == nil {
		return nil
	}
	b.mu.Lock()
	if b.released || b.Files != nil || b.compactFiles != nil {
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
	if ok, err := b.resolveFromPrewarmed(ctx); ok {
		return err
	}
	db := b.db
	manifests := make(map[string]struct{})
	var data []inventoryDataFile

	for _, dir := range db.AccountsDirs() {
		var err error
		data, err = db.scanAccountsDir(ctx, dir, b.ThroughSlot, false, manifests, data)
		if err != nil {
			return err
		}
	}

	manifestHeaders, err := db.manifestHeadersFromNames(manifests)
	if err != nil {
		return fmt.Errorf("accountsdb: read manifests for full snapshot: %w", err)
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
	}

	// Check duplicate fileIds and match active manifests in O(N) using a compact
	// bitset when fileIds are dense (typical Mainnet: ~500k -> 64 KiB noscan),
	// avoiding an O(N log N) sort by fileId before the final (slot, fileId) sort.
	const maxBitsetFileID = 16_000_000
	var maxFileID uint64
	for i := range data {
		if data[i].fileId > maxFileID {
			maxFileID = data[i].fileId
		}
	}
	manifestDataIdx := make(map[uint64]int, len(byFileID))
	if maxFileID <= maxBitsetFileID {
		seen := make([]uint64, maxFileID/64+1)
		for i := range data {
			fid := data[i].fileId
			word := fid >> 6
			bit := uint64(1) << (fid & 63)
			if seen[word]&bit != 0 {
				var prevSlot uint64
				for j := 0; j < i; j++ {
					if data[j].fileId == fid {
						prevSlot = data[j].slot
						break
					}
				}
				return fmt.Errorf("accountsdb: duplicate appendvec fileId %d (slots %d and %d)", fid, prevSlot, data[i].slot)
			}
			seen[word] |= bit
			if _, ok := byFileID[fid]; ok {
				manifestDataIdx[fid] = i
			}
		}
	} else {
		slices.SortFunc(data, func(a, b inventoryDataFile) int {
			if c := cmp.Compare(a.fileId, b.fileId); c != 0 {
				return c
			}
			return cmp.Compare(a.slot, b.slot)
		})
		for i := 1; i < len(data); i++ {
			if data[i].fileId == data[i-1].fileId {
				return fmt.Errorf("accountsdb: duplicate appendvec fileId %d (slots %d and %d)", data[i].fileId, data[i-1].slot, data[i].slot)
			}
		}
		for i := range data {
			if _, ok := byFileID[data[i].fileId]; ok {
				manifestDataIdx[data[i].fileId] = i
			}
		}
	}

	for _, h := range manifestHeaders {
		if h.ThroughSlot > b.ThroughSlot || h.DataLen == 0 {
			continue
		}
		idx, ok := manifestDataIdx[h.FileId]
		if !ok {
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

	const compactThreshold = 1024
	if len(data) > compactThreshold {
		dirs := db.AccountsDirs()
		dirIndex := make(map[string]uint16, len(dirs))
		for i, d := range dirs {
			dirIndex[d] = uint16(i)
		}
		compact := make([]compactAppendVecFile, 0, len(data))
		var mpaths map[uint64]string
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
				if h.Path != "" {
					if mpaths == nil {
						mpaths = make(map[uint64]string, len(byFileID))
					}
					mpaths[df.fileId] = h.Path
				}
			}
			compact = append(compact, compactAppendVecFile{
				slot:         df.slot,
				fileId:       df.fileId,
				size:         df.size,
				expectedSize: expectedSize,
				dataCRC:      h.DataCRC,
				dirIdx:       dirIndex[db.appendVecDir(df.fileId)],
				isSparse:     isSparse,
			})
		}
		slices.SortFunc(compact, func(a, b compactAppendVecFile) int {
			if c := cmp.Compare(a.slot, b.slot); c != 0 {
				return c
			}
			return cmp.Compare(a.fileId, b.fileId)
		})
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.released || b.Files != nil || b.compactFiles != nil {
			return nil
		}
		b.compactFiles = compact
		b.dirPaths = dirs
		b.manifestPaths = mpaths
		return nil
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
	if b.released || b.Files != nil || b.compactFiles != nil {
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
			filtered := make(map[string]struct{}, len(inv.manifests))
			for name := range inv.manifests {
				if !strings.HasSuffix(name, segManifestSuffix) {
					continue
				}
				mslot, _, mok := parseDataFileName(strings.TrimSuffix(name, segManifestSuffix))
				if !mok || mslot <= throughSlot {
					filtered[name] = struct{}{}
				}
			}
			headers, err = db.manifestHeadersFromNames(filtered)
			if err != nil {
				return nil, fmt.Errorf("accountsdb: list manifests for incremental snapshot: %w", err)
			}
			break
		}
		gen := db.manifestMutationGen
		namesCopy := make(map[string]struct{}, len(inv.manifests))
		for name := range inv.manifests {
			if !strings.HasSuffix(name, segManifestSuffix) {
				continue
			}
			mslot, _, mok := parseDataFileName(strings.TrimSuffix(name, segManifestSuffix))
			if !mok || mslot <= throughSlot {
				namesCopy[name] = struct{}{}
			}
		}
		db.foldMu.Unlock()
		unlocked = true
		hdrs, herr := db.manifestHeadersFromNames(namesCopy)
		db.foldMu.LockAs("snapshot_pin_incr_recheck")
		unlocked = false
		if db.manifestMutationGen != gen {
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
	if first.FromSlot > baseSlot || (first.FromSlot == 0 && baseSlot > 0) {
		// Slots (baseSlot .. first.FromSlot] had no deltas (or first was an
		// empty-deltas batch with FromSlot == 0); this is still contiguous iff
		// there is no unrepresented fold between baseSlot and first: either
		// first is BatchSeq==1 or BatchSeq-1 ended at/before baseSlot.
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
	db.pinSnapshotFiles(pinnedIDs)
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
	db.snapshotPinMu.Lock()
	defer db.snapshotPinMu.Unlock()
	return db.snapshotPinnedFiles[fileId]
}

// FullSnapshotPinCount returns the active O(1) slot-barrier pin refcount for throughSlot.
func (db *AccountsDb) FullSnapshotPinCount(throughSlot uint64) int {
	if db == nil {
		return 0
	}
	db.snapshotPinMu.Lock()
	defer db.snapshotPinMu.Unlock()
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
