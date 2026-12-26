package accountsdb

import (
	"bytes"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/util"
	"github.com/cockroachdb/pebble/v2"
)

// Compaction reclaims dead bytes from the append-only store. Folds never
// overwrite: every re-written account leaves its previous version behind as
// dead bytes in an older segment or bootstrap appendvec. CompactOnce scans
// mostly-dead files and moves the still-live records into a fresh output file
// (1 source -> 1 output), then deletes the source. Large manifest-backed files
// instead release obsolete record pages in place; see sparsifyFile.
//
// The pin rule (invariant I5) is what keeps rewind sound: a file is untouchable
// while it is inside the rewind horizon, including the target boundary itself.
// Older sparse sources keep undo records at their exact locations. Current
// records may move to a packed output before obsolete source pages are freed;
// source records referenced by undo remain intact even if also copied.
// Bootstrap/small ordinary files retain the conservative whole-file undo pin.
//
// Liveness is exact, not heuristic: a record is live iff the index still maps
// its pubkey to this exact (fileId, offset). FileIds are never reused (I7), so
// the check cannot alias across files.
//
// Concurrency: candidate scans use an index snapshot without foldMu. Before
// applying a plan, compaction reacquires foldMu and checks that no writer
// invalidated the candidate's view. Concurrent readers are safe because the
// source file is unlinked only
// after the moved index entries are durable, and a reader that loses the race
// (fetched the old entry, then the file vanished) retries once with a fresh
// index entry (getStoredAccount).
//
// Crash safety (matrix C5): the output file + compact-kind manifest are written
// and fsynced BEFORE the index moves, and the source is unlinked only after the
// index move is durable (WAL fsync, or explicit Flush when the WAL is off —
// recovery does NOT replay compact manifests, their only job is marking the
// output as non-orphan). A crash anywhere leaves either duplicate bytes (source
// still authoritative) or a fully-dead source; both converge on the next cycle.

// CompactionConfig bounds one CompactOnce cycle.
type CompactionConfig struct {
	// RewindHorizonBatches pins the newest N fold batches, their target boundary
	// and every record their undo pointers name. Must match the operational rewind
	// horizon. Clamped to >= 1 so the committed head fold is always pinned.
	RewindHorizonBatches uint64
	// MinDeadFraction is the dead-byte fraction a file must reach before its
	// live records are moved. Defaults to 0.7.
	MinDeadFraction float64
	// MaxMoveBytesPerCycle caps live bytes rewritten per call (wear/latency
	// bound). Deleting fully-dead files is free and not counted. Default 256MB.
	MaxMoveBytesPerCycle int64
	// MaxScanBytesPerCycle caps bytes read for liveness scans per call (read
	// churn bound; mostly-live files cost a scan but yield no move). Progress
	// across cycles is kept by a directory cursor. Default 1GB.
	MaxScanBytesPerCycle int64
	// MaxFilesPerCycle and MaxDuration bound metadata-only reclamation work.
	// A single candidate can exceed the duration; it is never interrupted in
	// the middle of publishing its durable reclamation marker.
	MaxFilesPerCycle int
	MaxDuration      time.Duration
}

// CompactStats reports one CompactOnce cycle.
type CompactStats struct {
	RewindScan        RewindScanStats
	CandidatesScanned int
	StalePlans        int // candidate scans discarded after the index or rewind view changed
	FilesCompacted    int
	FilesDeleted      int // fully-dead fast path (no bytes moved)
	FilesSparsified   int // dead payload pages released without moving live/undo records
	LiveBytesMoved    int64
	BytesReclaimed    int64 // source bytes freed (compacted + deleted)
}

const (
	defaultMinDeadFraction      = 0.7
	defaultMaxMoveBytesPerCycle = int64(256 << 20)
	defaultMaxScanBytesPerCycle = int64(1 << 30)
)

type compactCandidate struct {
	name          string
	path          string
	slot          uint64
	fileId        uint64
	size          int64
	allocated     int64
	manifestPath  string // the source's own manifest; "" for bootstrap appendvecs
	alreadySparse bool
	sparseRecords bool // sparse-kind manifests enumerate retained records without scanning gaps
	isFold        bool // ManifestKindFold segment (subject to incremental base pin protection)
	scanOrder     uint64
}

// RewindScanStats records the work performed during one compaction cycle.
type RewindScanStats struct {
	HeadSlot, HeadSeq                uint64
	Path                             string
	DecodedManifests, DecodedRecords int64
	PinsNS, LockNS, AcquiredNS       int64
	CandidateScanNS                  int64
}

var errCompactionPlanStale = errors.New("compaction view changed during candidate scan")

type compactionView struct {
	fileID uint64
	stale  bool
}

type compactionCycle struct {
	db       *AccountsDb
	stats    *RewindScanStats
	lockedAt time.Time
}

func (c *compactionCycle) lock() {
	c.db.foldMu.LockAs("compaction")
	c.lockedAt = time.Now()
}

func (c *compactionCycle) unlock() {
	c.stats.LockNS += time.Since(c.lockedAt).Nanoseconds()
	c.db.foldMu.Unlock()
}

// readCompactionPlan returns with foldMu held, including on panic. Only
// the serialized compactor owns the selected pin map and scan cache. Forward
// folds append new files. A fold can only affect this candidate's liveness or
// add an undo pin to it if an overwritten index entry points into it. Rewind,
// recovery, and a failed fold invalidate the view through the inventory.
func readCompactionPlan[T any](c *compactionCycle, fileID uint64, prepare func(pebble.Reader) (T, error)) (T, error) {
	snapshot := c.db.Index.NewSnapshot()
	view := compactionView{fileID: fileID}
	c.db.compactScan = &view
	c.unlock()
	var plan T
	var scanErr error
	func() {
		defer func() {
			c.lock()
			c.db.compactScan = nil
		}()
		started := time.Now()
		defer func() { c.stats.CandidateScanNS += time.Since(started).Nanoseconds() }()
		defer func() { scanErr = errors.Join(scanErr, snapshot.Close()) }()
		fire(c.db.compactHooks.beforeCandidateScan)
		plan, scanErr = prepare(snapshot)
	}()
	if view.stale {
		var zero T
		return zero, errCompactionPlanStale
	}
	return plan, scanErr
}

// CompactOnce runs one bounded compaction cycle and returns what it did.
func (db *AccountsDb) CompactOnce(cfg CompactionConfig) (stats CompactStats, err error) {
	db.compactMu.Lock()
	defer db.compactMu.Unlock()
	if cfg.RewindHorizonBatches == 0 {
		cfg.RewindHorizonBatches = 1
	}
	if cfg.MinDeadFraction <= 0 {
		cfg.MinDeadFraction = defaultMinDeadFraction
	}
	if cfg.MaxMoveBytesPerCycle <= 0 {
		cfg.MaxMoveBytesPerCycle = defaultMaxMoveBytesPerCycle
	}
	if cfg.MaxScanBytesPerCycle <= 0 {
		cfg.MaxScanBytesPerCycle = defaultMaxScanBytesPerCycle
	}
	if cfg.MaxFilesPerCycle <= 0 {
		cfg.MaxFilesPerCycle = 16
	}

	cycle := compactionCycle{db: db, stats: &stats.RewindScan}
	cycle.lock()
	stats.RewindScan.AcquiredNS = cycle.lockedAt.UnixNano()
	defer cycle.unlock()
	// A cycle that stops early (error or panic) after it started reclaiming
	// files may have changed some the inventory has not recorded yet; the next
	// cycle rescans the directory. Failures before that point (pin setup, the
	// history floor, which lives in the index) change no files, so a store
	// whose pin setup keeps failing does not rescan on every cycle.
	touchedFiles, completed := false, false
	defer func() {
		if touchedFiles && !completed {
			db.invalidateCompactionInventoryLocked()
		}
	}()

	if db.rewindPending {
		return stats, fmt.Errorf("accountsdb: pending rewind state must be persisted before compaction")
	}

	meta, _, err := db.readFoldMeta()
	if err != nil {
		return stats, err
	}
	if db.compactScanned == nil || db.compactScanSeq != meta.BatchSeq {
		db.compactScanSeq = meta.BatchSeq
		db.compactScanned = make(map[uint64]struct{})
	}
	if db.compactLastScan == nil {
		db.compactLastScan = make(map[uint64]uint64)
	}

	inv, err := db.compactionInventoryLocked()
	if err != nil {
		return stats, err
	}
	pinsStart := time.Now()
	pinned, manifestByFileId, err := db.compactionPinSet(meta, cfg.RewindHorizonBatches, inv, &stats.RewindScan)
	stats.RewindScan.PinsNS = time.Since(pinsStart).Nanoseconds()
	if err != nil {
		return stats, err
	}

	floor, err := db.compactionHistoryFloor(meta.BatchSeq, cfg.RewindHorizonBatches)
	if err != nil {
		return stats, err
	}
	if floor > 0 {
		var boundary foldMeta
		for _, h := range manifestByFileId {
			if h.Kind == ManifestKindFold && h.BatchSeq == floor {
				if boundary.BatchSeq != 0 {
					return stats, fmt.Errorf("ambiguous compaction history boundary %d", floor)
				}
				boundary = foldMeta{BatchSeq: h.BatchSeq, ThroughSlot: h.ThroughSlot, FileId: h.FileId}
			}
		}
		if boundary.BatchSeq == 0 {
			return stats, fmt.Errorf("missing compaction history boundary %d", floor)
		}
		if err := db.persistCompactionHistoryFloor(boundary); err != nil {
			return stats, err
		}
	}

	fire(db.compactHooks.afterHistoryFloor)

	// Retiring a fold manifest (even a fully-dead file) requires its index
	// frontier to survive a crash. WAL-off folds otherwise rely on that redo log.
	if db.IndexWALDisabled {
		if err := db.Index.Flush(); err != nil {
			return stats, err
		}
	}

	bootstrapHigh := db.bootstrapHighFileId()
	startPinGen, activeIncrBases := db.snapshotCompactionPins()
	// Protect both folds >= baseSlot AND the single highest-ThroughSlot anchor
	// fold <= baseSlot for each active incremental base so PinFoldSegmentsSince
	// can prove BatchSeq continuity across empty-slot gaps.
	var incrProtectedFolds map[uint64]struct{}
	if len(activeIncrBases) > 0 {
		incrProtectedFolds = make(map[uint64]struct{})
		for _, baseSlot := range activeIncrBases {
			var bestAnchorFileID uint64
			var bestAnchorSlot uint64
			hasAnchor := false
			for fid, h := range manifestByFileId {
				if h.Kind != ManifestKindFold {
					continue
				}
				if h.ThroughSlot >= baseSlot {
					incrProtectedFolds[fid] = struct{}{}
				} else if !hasAnchor || h.ThroughSlot > bestAnchorSlot {
					bestAnchorFileID = fid
					bestAnchorSlot = h.ThroughSlot
					hasAnchor = true
				}
			}
			if hasAnchor {
				incrProtectedFolds[bestAnchorFileID] = struct{}{}
			}
		}
	}
	candidates := make([]compactCandidate, 0, len(inv.data))
	for name, file := range inv.data {
		slot, fileId := file.slot, file.fileId
		if _, isPinned := pinned.whole[fileId]; isPinned {
			continue
		}
		if db.isFileOrSlotSnapshotPinned(fileId, slot) {
			continue
		}
		if _, scanned := db.compactScanned[fileId]; scanned {
			continue // no liveness or rewind-pin change since the successful scan
		}
		manifest, hasManifest := manifestByFileId[fileId]
		if !hasManifest && fileId > bootstrapHigh {
			continue // undecided orphan — recovery's to delete, not ours
		}
		if hasManifest && manifest.Kind == ManifestKindFold {
			if _, protected := incrProtectedFolds[fileId]; protected {
				continue // retained fold or anchor fold needed for active incremental export chain
			}
		}
		allocated := file.allocated
		if allocated < sparseCompactionMinSize && manifest.Kind != ManifestKindSparse {
			delete(db.compactLastScan, fileId)
		}
		// Bootstrap and small ordinary files retain whole-file undo pins.
		// Sparse manifests describe retained records even in small files, so
		// their obsolete pages can be reclaimed without moving undo records.
		if len(pinned.records[fileId]) > 0 && (!hasManifest || (file.size < sparseCompactionMinSize && manifest.Kind != ManifestKindSparse) || !sparseCompactionSupported) {
			continue
		}
		candidates = append(candidates, compactCandidate{
			name: name, slot: slot, fileId: fileId, size: file.size, allocated: allocated, manifestPath: manifest.Path,
			alreadySparse: manifest.Kind == ManifestKindSparse || (manifest.Kind == ManifestKindCompact && manifest.DataCRC == 0) || db.compactLastScan[fileId] != 0,
			sparseRecords: manifest.Kind == ManifestKindSparse,
			isFold:        hasManifest && manifest.Kind == ManifestKindFold,
			scanOrder:     db.compactLastScan[fileId],
		})
	}
	db.compactCycles++
	queue := newCompactCandidateQueue(candidates, db.sparseCursor, db.compactCursor, db.resparseNext, db.compactCycles%8 == 0)

	// Do not pick a second candidate from an older inventory/pin view. Within
	// the same candidate, any intervening fold that leaves the plan valid also
	// leaves that source's liveness unchanged.
	generation := db.compactGeneration
	var indexCache sparseIndexCache
	var scannedBytes int64
	started := time.Now()
	touchedFiles = true
	for {
		if db.compactGeneration != generation || stats.LiveBytesMoved >= cfg.MaxMoveBytesPerCycle || scannedBytes >= cfg.MaxScanBytesPerCycle || stats.CandidatesScanned >= cfg.MaxFilesPerCycle ||
			(cfg.MaxDuration > 0 && stats.CandidatesScanned > 0 && time.Since(started) >= cfg.MaxDuration) {
			break
		}
		c, ok := queue.next()
		if !ok {
			break
		}
		// Paths are not part of candidate ordering. Construct one only for a
		// selected file, rather than for every entry in the inventory.
		c.path = filepath.Join(db.appendVecDir(c.fileId), c.name)
		switch compactCandidateClass(c) {
		case '0':
			db.sparseCursor = compactCandidateKey(c)
			db.resparseNext = true
		case '1':
			db.resparseNext = false
		default:
			db.compactCursor = compactCandidateKey(c)
		}
		stats.CandidatesScanned++
		sparseRecords := manifestByFileId[c.fileId].Kind == ManifestKindSparse
		if sparseRecords && !sparseCompactionSupported {
			return stats, fmt.Errorf("accountsdb: sparse record segment %s requires sparse compaction support", c.name)
		}
		if sparseRecords || (c.manifestPath != "" && c.size >= sparseCompactionMinSize && sparseCompactionSupported) {
			var relocated sparseRelocation
			if sparseRecords {
				relocated, err = cycle.compactSparseLive(c, startPinGen, pinned.records[c.fileId], &indexCache, cfg.MinDeadFraction, cfg.MaxMoveBytesPerCycle-stats.LiveBytesMoved)
				scannedBytes += relocated.scanned
				if err == errCompactionPlanStale {
					stats.StalePlans++
					break
				}
				if err != nil {
					return stats, fmt.Errorf("accountsdb: pack sparse %s: %w", c.name, err)
				}
				stats.LiveBytesMoved += relocated.moved
				if relocated.moved > 0 {
					stats.FilesCompacted++
					indexCache = sparseIndexCache{}
				}
			}
			reclaimed, scanned, deleted, err := cycle.sparsifyFile(c, startPinGen, pinned.records[c.fileId], &indexCache)
			scannedBytes += scanned
			if err == errCompactionPlanStale {
				stats.StalePlans++
				break
			}
			if err != nil {
				return stats, fmt.Errorf("accountsdb: sparsify %s: %w", c.name, err)
			}
			db.compactScanned[c.fileId] = struct{}{}
			db.compactScanClock++
			db.compactLastScan[c.fileId] = db.compactScanClock
			if deleted {
				delete(db.compactLastScan, c.fileId)
			}
			stats.BytesReclaimed += max(int64(0), reclaimed-relocated.allocated)
			if deleted {
				stats.FilesDeleted++
			} else if reclaimed > 0 {
				stats.FilesSparsified++
			}
			continue
		}
		scannedBytes += c.size

		// compactFile may publish new index locations. Never reuse values across it.
		indexCache = sparseIndexCache{}
		acted, moved, err := cycle.compactFile(c, startPinGen, cfg.MinDeadFraction)
		if err == errCompactionPlanStale {
			stats.StalePlans++
			break
		}
		if err != nil {
			return stats, fmt.Errorf("accountsdb: compact %s: %w", c.name, err)
		}
		switch {
		case !acted:
			// mostly live — leave it to decay further
		case moved == 0:
			stats.FilesDeleted++
			stats.BytesReclaimed += c.size
		default:
			stats.FilesCompacted++
			stats.LiveBytesMoved += moved
			stats.BytesReclaimed += c.size - moved
		}
	}
	completed = true
	if stats.FilesCompacted > 0 || stats.FilesDeleted > 0 || stats.FilesSparsified > 0 {
		mlog.Log.Infof("accountsdb: compaction cycle — %d scanned, %d compacted, %d sparsified, %d deleted, %s live moved, %s reclaimed",
			stats.CandidatesScanned, stats.FilesCompacted, stats.FilesSparsified, stats.FilesDeleted,
			humanBytes(stats.LiveBytesMoved), humanBytes(stats.BytesReclaimed))
	}
	return stats, nil
}

// All keys have the same two-byte prefix shape (class + ':'). Compare the
// class and existing name separately instead of building two strings for every
// sort comparison. Retry scan order still takes precedence within class '1'.
func compactCandidateLess(a, b compactCandidate) bool {
	ac, bc := compactCandidateClass(a), compactCandidateClass(b)
	if ac != bc {
		return ac < bc
	}
	if ac == '1' && a.scanOrder != b.scanOrder {
		return a.scanOrder < b.scanOrder
	}
	return a.name < b.name
}

func compactCandidateClass(c compactCandidate) byte {
	if c.sparseRecords {
		// Sparse manifests enumerate only retained records, so retries do not
		// scan their logical holes. Keep even small survivors in the retry
		// queue: their undo pins can expire on the next fold, and a bootstrap
		// directory with hundreds of thousands of files would delay that work.
		return '1'
	}
	if c.manifestPath != "" && c.allocated >= sparseCompactionMinSize {
		if c.alreadySparse {
			// Hole punching retains record headers and edge pages. Repeatedly
			// walking a multi-GB logical file with only a few percent allocated
			// is expensive and seldom releases much. Keep it in the periodic
			// slow queue; reserve fast retries for substantial payload remains.
			if c.allocated >= c.size/10 {
				return '1'
			}
			return '2'
		}
		return '0'
	}
	return '2'
}

// Cursor encoding is unchanged; only the hot sort/classification paths avoid
// constructing it. Cursors are still compared using the original string key.
func compactCandidateKey(c compactCandidate) string {
	switch compactCandidateClass(c) {
	case '0':
		return "0:" + c.name
	case '1':
		return "1:" + c.name
	default:
		return "2:" + c.name
	}
}

func rotateCompactCandidates(candidates []compactCandidate, cursor string) []compactCandidate {
	i := sort.Search(len(candidates), func(i int) bool { return compactCandidateKey(candidates[i]) > cursor })
	rotated := make([]compactCandidate, 0, len(candidates))
	rotated = append(rotated, candidates[i:]...)
	return append(rotated, candidates[:i]...)
}

type compactionPins struct {
	whole map[uint64]struct{}
	// fileId -> offset -> expected account key. Undo references retain exact
	// records, not every obsolete account that happens to share their file.
	records map[uint64]map[uint64][32]byte
}

// compactionPinSet returns whole-file and exact undo-record pins (I5) plus a
// fileId -> header map for every current (non-parked) manifest.
//
// Whole-file pins: in-horizon segments including the target (BatchSeq >=
// head-horizon), and parked ".rewound" segments and undo targets. Other undo
// targets pin individual records, allowing sparse reclamation without relocation.
//
// Integrity is checked exactly as when every cycle re-read the full manifests:
// every header is read and validated, and every retained manifest's whole body
// is checked against its CRC trailer each cycle (streamed through a reusable
// buffer). A matching signature reuses the full pin set. The optional
// incremental path permits a single verified successor to extend it with all
// earlier identities and both floors unchanged. Returned maps are used only
// while holding foldMu. Callers must not retain them across cycles.
func (db *AccountsDb) compactionPinSet(head foldMeta, horizon uint64, inv *compactionInventory, scan *RewindScanStats) (*compactionPins, map[uint64]ManifestHeader, error) {
	headSeq := head.BatchSeq
	scan.HeadSeq, scan.HeadSlot = headSeq, head.ThroughSlot
	horizonFloor, err := db.compactionHistoryFloor(headSeq, horizon)
	if err != nil {
		return nil, nil, err
	}
	retained, err := db.readCompactionHistoryFloor()
	if err != nil {
		return nil, nil, err
	}
	validationFloor := horizonFloor
	if retained.BatchSeq != 0 {
		validationFloor = retained.BatchSeq
	}
	manifestByFileId := make(map[uint64]ManifestHeader)
	retainedSeqs := make(map[uint64]bool)

	names := make([]string, 0, len(inv.manifests))
	for name := range inv.manifests {
		names = append(names, name)
	}
	sort.Strings(names)
	identities := make(map[string]pinManifestIdentity)
	var keep []retainedManifest
	var sig strings.Builder
	var headEntryStart, headEntryEnd, headIndex, headEntries int
	fmt.Fprintf(&sig, "%d/%d", horizonFloor, validationFloor)
	for _, name := range names {
		parked := strings.HasSuffix(name, segManifestRewoundSuffix)
		path := filepath.Join(db.AcctsDir, name)
		hdr, herr := readManifestHeader(path)
		if herr != nil {
			return nil, nil, fmt.Errorf("cannot establish rewind pins from %s: %w", name, herr)
		}
		dataName := strings.TrimSuffix(strings.TrimSuffix(name, ".rewound"), segManifestSuffix)
		slot, fileID, validName := parseDataFileName(dataName)
		if !validName || hdr.FileId != fileID || hdr.ThroughSlot != slot ||
			(hdr.Kind != ManifestKindFold && hdr.Kind != ManifestKindCompact && hdr.Kind != ManifestKindSparse) ||
			(hdr.Kind != ManifestKindFold && hdr.BatchSeq != 0) ||
			(hdr.Kind == ManifestKindFold && hdr.BatchSeq == 0) {
			return nil, nil, fmt.Errorf("cannot establish rewind pins: invalid manifest header %s", name)
		}
		if hdr.Kind == ManifestKindSparse {
			db.warnSparseCompatibilityLocked(hdr.FileId)
		}
		if !parked {
			manifestByFileId[hdr.FileId] = hdr
		}
		if hdr.Kind != ManifestKindFold {
			continue
		}
		// Keep the target boundary itself as well as all undoable batches.
		if parked || hdr.BatchSeq >= validationFloor {
			info, serr := os.Lstat(path)
			if serr != nil {
				return nil, nil, fmt.Errorf("cannot establish rewind pins from %s: %w", name, serr)
			}
			crc, cerr := db.verifyManifestCRC(path)
			if cerr != nil {
				db.compactPinCache = nil
				return nil, nil, fmt.Errorf("cannot establish rewind pins from %s: %w", name, cerr)
			}
			identities[name] = pinManifestIdentity{hdr, info.Size(), info.ModTime().UnixNano(), crc, parked}
			entryStart := sig.Len()
			fmt.Fprintf(&sig, "|%s:%d:%d:%d:%d:%d:%d:%d:%d:%d:%08x", name, hdr.Kind, hdr.BatchSeq, hdr.FromSlot, hdr.ThroughSlot,
				hdr.FileId, hdr.DataLen, hdr.DataCRC, info.Size(), info.ModTime().UnixNano(), crc)
			if hdr.BatchSeq == headSeq {
				headEntries++
				if !parked && hdr.FileId == head.FileId && hdr.ThroughSlot == head.ThroughSlot {
					headEntryStart, headEntryEnd, headIndex = entryStart, sig.Len(), len(keep)
				}
			}
			keep = append(keep, retainedManifest{name: name, path: path, hdr: hdr, parked: parked})
			retainedSeqs[hdr.BatchSeq] = true
		}
	}

	// Never interpret a missing/corrupted in-horizon fold as an empty undo log.
	// In particular a damaged header must not silently age itself out of pins.
	for seq := max(uint64(1), validationFloor); seq <= headSeq && seq != 0; seq++ {
		if !retainedSeqs[seq] {
			db.compactPinCache = nil
			return nil, nil, fmt.Errorf("cannot establish rewind pins: missing fold manifest seq %d", seq)
		}
	}
	pinned, err := db.rollingPinSet(head, horizon, horizonFloor, validationFloor, identities, keep,
		headEntries == 1 && headEntryEnd > headEntryStart, headIndex, sig.String(), scan)
	if err != nil {
		db.compactPinCache = nil
		return nil, nil, err
	}
	return pinned, manifestByFileId, nil
}

// compactionPinCache holds the last computed pins and the retained-manifest
// signature they were computed from. Guarded by foldMu.
type compactionPinCache struct {
	head    foldMeta
	sig     string
	pinned  *compactionPins
	rolling *rollingPinState
}

// compactFile scans one candidate and, if dead enough, moves its live records
// to a fresh output file and unlinks the source. Returns (acted, liveBytesMoved).
// acted=false means the file was left alone (too live). liveBytesMoved==0 with
// acted=true means the fully-dead fast path (source deleted, nothing written).
func (cycle *compactionCycle) compactFile(c compactCandidate, startPinGen uint64, minDeadFraction float64) (bool, int64, error) {
	db := cycle.db
	plan, err := readCompactionPlan(cycle, c.fileId, func(index pebble.Reader) (packedCompaction, error) {
		return scanCompactFile(index, c, minDeadFraction)
	})
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			db.invalidateCompactionInventoryLocked()
			return false, 0, nil // raced an external cleanup; nothing to do
		}
		return false, 0, err
	}
	if !plan.removeSource && len(plan.records) == 0 {
		return false, 0, nil
	}
	if !db.tryBeginCompactMutation(c, startPinGen) {
		return false, 0, errCompactionPlanStale
	}
	defer db.endCompactMutation()
	if plan.removeSource {
		// Fully dead (or an empty segment past the horizon).
		db.appendVecReadMu.LockAs("compaction")
		err := removeSourceFiles(c.path, c.manifestPath)
		db.appendVecReadMu.Unlock()
		if err != nil {
			return false, 0, err
		}
		db.trackRemovedLocked(c.path, c.manifestPath)
		delete(db.compactLastScan, c.fileId)
		return true, 0, nil
	}
	_, err = db.publishCompactOutput(c, plan.data, plan.records, false)
	return err == nil, int64(len(plan.data)), err
}

type packedCompaction struct {
	data         []byte
	records      []ManifestRecord
	removeSource bool
}

func scanCompactFile(index pebble.Reader, c compactCandidate, minDeadFraction float64) (packedCompaction, error) {
	data, err := os.ReadFile(c.path)
	if err != nil {
		return packedCompaction{}, err
	}

	pubkeys, idxEntries, _, err := BuildIndexEntriesFromAppendVecs(data, uint64(len(data)), c.slot, c.fileId)
	if err != nil {
		return packedCompaction{}, err
	}

	// Exact liveness: the index still names this (fileId, offset). The entry's
	// slot must also equal the filename slot — the read path builds the file
	// name from the entry's slot, so a mismatched entry could not be served
	// from the output file and is safest left untouched.
	liveIdx, err := compactionLiveRecords(index, c, pubkeys, idxEntries)
	if err != nil {
		return packedCompaction{}, err
	}
	var liveBytes int64
	for _, i := range liveIdx {
		liveBytes += recordLenAt(data, idxEntries[i].Offset)
	}

	if len(data) == 0 || len(liveIdx) == 0 {
		return packedCompaction{removeSource: true}, nil
	}

	deadFraction := 1.0 - float64(liveBytes)/float64(len(data))
	if deadFraction < minDeadFraction {
		return packedCompaction{}, nil
	}

	// Raw-copy each live record span (header + data + alignment padding) so the
	// output is byte-identical per record; offsets are freshly assigned.
	var buf bytes.Buffer
	buf.Grow(int(liveBytes))
	records := make([]ManifestRecord, 0, len(liveIdx))
	for _, i := range liveIdx {
		off := idxEntries[i].Offset
		recLen := recordLenAt(data, off)
		records = append(records, ManifestRecord{
			Pubkey:    pubkeys[i],
			Offset:    uint64(buf.Len()),
			OwnerSlot: c.slot,
		})
		buf.Write(data[off : int64(off)+recLen])
	}

	return packedCompaction{data: buf.Bytes(), records: records}, nil
}

// publishCompactOutput durably installs packed records before retiring their
// source. Sparse relocation keeps the source for exact retained undo offsets;
// its following sparse pass removes only records no longer referenced anywhere.
func (db *AccountsDb) publishCompactOutput(c compactCandidate, data []byte, records []ManifestRecord, keepSource bool) (int64, error) {
	// Allocate the output fileId, persisting the high-water mark before the
	// first data byte (I7 — a crash must never lead to fileId reuse).
	// The output stays on the source's disk; its manifest lives in the primary.
	newFileId := db.nextFileId(int(c.fileId % db.dirCount()))
	if err := db.persistLargestFileId(); err != nil {
		return 0, err
	}

	outName := SegmentDataName(c.slot, newFileId)
	outPath := db.appendVecPath(c.slot, newFileId)
	f, err := os.OpenFile(outPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return 0, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return 0, err
	}
	if err := f.Close(); err != nil {
		return 0, err
	}
	if err := fsyncDir(filepath.Dir(outPath)); err != nil {
		return 0, err
	}
	db.trackDataFileLocked(outName)

	// The compact manifest's only durable job is marking the output non-orphan;
	// recovery never replays it (a crash before the index move leaves the
	// source authoritative and the output as harmless duplicates).
	manifest := &SegmentManifest{
		Version:     segManifestVersion,
		Kind:        ManifestKindCompact,
		BatchSeq:    0,
		FromSlot:    c.slot,
		ThroughSlot: c.slot,
		FileId:      newFileId,
		DataLen:     uint64(len(data)),
		DataCRC:     crc32.ChecksumIEEE(data),
		Records:     records,
	}
	if err := WriteSegmentManifest(db.AcctsDir, manifest); err != nil {
		return 0, err
	}
	db.trackManifestLocked(segmentManifestPath(db.AcctsDir, manifest.ThroughSlot, manifest.FileId))

	fire(db.compactHooks.afterCompactManifest)

	// Move the index entries in one batch, then make the move durable BEFORE
	// unlinking the source — with the WAL off that means an explicit Flush,
	// because compact manifests are not replayed at recovery. Exclude snapshot
	// readers from this short move-to-unlink window, so each sees either the old
	// path or the new path and never needs a cross-epoch per-key fallback.
	db.appendVecReadMu.LockAs("compaction")
	defer db.appendVecReadMu.Unlock()
	batch := db.Index.NewBatch()
	defer batch.Close()
	var idxBuf [24]byte
	for _, rec := range records {
		entry := AccountIndexEntry{Slot: c.slot, FileId: newFileId, Offset: rec.Offset}
		entry.Marshal(&idxBuf)
		if err := batch.Set(rec.Pubkey[:], idxBuf[:], nil); err != nil {
			return 0, err
		}
	}
	opts := pebble.Sync
	if db.IndexWALDisabled {
		opts = pebble.NoSync
	}
	if err := batch.Commit(opts); err != nil {
		return 0, err
	}
	if db.IndexWALDisabled {
		if err := db.Index.Flush(); err != nil {
			return 0, err
		}
	}

	fire(db.compactHooks.afterCompactIndex)
	if !keepSource {
		if err := removeSourceFiles(c.path, c.manifestPath); err != nil {
			return 0, err
		}
		db.trackRemovedLocked(c.path, c.manifestPath)
	}
	info, err := os.Stat(outPath)
	if err != nil {
		return 0, err
	}
	return allocatedBytesFromInfo(info), nil
}

// recordLenAt returns the byte length of the appendvec record starting at off
// (header + data + 8-byte alignment padding), clamped to the file end.
func recordLenAt(data []byte, off uint64) int64 {
	if int64(off)+hdrLen > int64(len(data)) {
		return int64(len(data)) - int64(off)
	}
	dataLen := uint64(0)
	for i := 0; i < 8; i++ {
		dataLen |= uint64(data[off+dataLenOffset+uint64(i)]) << (8 * i)
	}
	if dataLen > 128<<20 {
		return int64(len(data)) - int64(off)
	}
	alignedLen := util.AlignUp(dataLen, 8)
	if alignedLen < dataLen {
		return int64(len(data)) - int64(off)
	}
	recLen := int64(hdrLen) + int64(alignedLen)
	if int64(off)+recLen > int64(len(data)) {
		return int64(len(data)) - int64(off)
	}
	return recLen
}

func removeSourceFiles(srcPath, manifestPath string) error {
	if err := os.Remove(srcPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	if manifestPath != "" {
		if err := os.Remove(manifestPath); err != nil && !os.IsNotExist(err) {
			return err
		}
		// A secondary-directory data file's manifest lives in the primary.
		if filepath.Dir(manifestPath) != filepath.Dir(srcPath) {
			if err := fsyncDir(filepath.Dir(manifestPath)); err != nil {
				return err
			}
		}
	}
	return fsyncDir(filepath.Dir(srcPath))
}

func humanBytes(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1fGiB", float64(n)/float64(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.1fMiB", float64(n)/float64(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1fKiB", float64(n)/float64(1<<10))
	default:
		return fmt.Sprintf("%dB", n)
	}
}
