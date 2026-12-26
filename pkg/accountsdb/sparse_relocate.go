package accountsdb

import (
	"encoding/binary"
	"fmt"
	"os"

	"github.com/cockroachdb/pebble/v2"
)

type sparseRelocation struct {
	moved, allocated, scanned int64
}

// compactSparseLive packs current records when their sparse source wastes
// physical pages. A few tiny undo records must not pin one page per live account
// indefinitely. The source remains intact until the index move is durable;
// sparsifyFile then keeps every undo record at its original offset.
//
// Only a sparse manifest can describe these files: discarded headers make the
// sequential appendvec parser unsafe. The caller discards its index cache
// after a successful move, before sparsifying the source.
func (cycle *compactionCycle) compactSparseLive(c compactCandidate, startPinGen uint64, undo map[uint64][32]byte, cache *sparseIndexCache, minDeadFraction float64, moveBudget int64) (result sparseRelocation, err error) {
	db := cycle.db
	plan, err := readCompactionPlan(cycle, c.fileId, func(index pebble.Reader) (packedCompaction, error) {
		plan, scanned, err := scanSparseRelocation(index, c, undo, cache, minDeadFraction, moveBudget)
		result.scanned = scanned
		return plan, err
	})
	if err != nil || len(plan.records) == 0 {
		return result, err
	}
	if db.MinFreeBytes > 0 {
		// Check admission after the scan so space consumed by concurrent folds
		// counts. Low space skips relocation but still allows in-place punching.
		required := uint64(len(plan.data)) + uint64(len(plan.records))*(manifestRecordSize+128) + 1<<20
		dataDir := db.appendVecDir(c.fileId)
		for _, dir := range []string{dataDir, db.AcctsDir} {
			available, err := AvailableDiskBytes(dir)
			if err != nil {
				return result, err
			}
			if checkDiskBudget(available, required, db.MinFreeBytes) != nil {
				return result, nil
			}
			if dataDir == db.AcctsDir {
				break
			}
		}
	}
	if !db.tryBeginCompactMutation(c, startPinGen) {
		return result, errCompactionPlanStale
	}
	defer db.endCompactMutation()
	result.allocated, err = db.publishCompactOutput(c, plan.data, plan.records, true)
	if err != nil {
		return result, err
	}
	result.moved = int64(len(plan.data))
	return result, nil
}

// scanSparseRelocation reads the sparse source and prepares the packed bytes
// against the captured index view. Publication is deferred until the view has
// been revalidated with foldMu held.
func scanSparseRelocation(index pebble.Reader, c compactCandidate, undo map[uint64][32]byte, cache *sparseIndexCache, minDeadFraction float64, moveBudget int64) (plan packedCompaction, scanned int64, err error) {
	m, err := ReadSegmentManifest(c.manifestPath)
	if err != nil {
		return plan, scanned, err
	}
	info, err := os.Stat(c.manifestPath)
	if err != nil {
		return plan, scanned, err
	}
	scanned = info.Size()
	if m.Kind != ManifestKindSparse || m.FileId != c.fileId || m.ThroughSlot != c.slot || m.DataLen != uint64(c.size) {
		return plan, scanned, fmt.Errorf("sparse manifest does not describe source %s", c.name)
	}
	f, err := os.Open(c.path)
	if err != nil {
		return plan, scanned, err
	}
	defer f.Close()
	allocated, err := allocatedFileBytes(f)
	if err != nil {
		return plan, scanned, err
	}
	type span struct{ offset, length uint64 }
	var spans []span
	var records []ManifestRecord
	var next, liveBytes, undoPages, undoPageEnd uint64
	foundUndo := 0
	for _, r := range m.Records {
		if r.Offset < next || r.Offset > m.DataLen || m.DataLen-r.Offset < hdrLen {
			return plan, scanned, fmt.Errorf("invalid sparse record offset %d", r.Offset)
		}
		var h [hdrLen]byte
		if _, err := f.ReadAt(h[:], int64(r.Offset)); err != nil {
			return plan, scanned, err
		}
		scanned += hdrLen
		if [32]byte(h[16:48]) != r.Pubkey {
			return plan, scanned, fmt.Errorf("sparse record key mismatch at offset %d", r.Offset)
		}
		length := binary.LittleEndian.Uint64(h[dataLenOffset : dataLenOffset+8])
		if length > m.DataLen-r.Offset-hdrLen {
			return plan, scanned, fmt.Errorf("sparse record payload exceeds source at offset %d", r.Offset)
		}
		next = r.Offset + hdrLen + ((length + 7) &^ uint64(7))
		if next > m.DataLen {
			return plan, scanned, fmt.Errorf("sparse record padding exceeds source at offset %d", r.Offset)
		}
		if key, pinned := undo[r.Offset]; pinned {
			if key != r.Pubkey {
				return plan, scanned, fmt.Errorf("sparse undo key mismatch at offset %d", r.Offset)
			}
			foundUndo++
			start, end := r.Offset&^uint64(4095), (next+4095)&^uint64(4095)
			if end > undoPageEnd {
				undoPages += end - max(start, undoPageEnd)
				undoPageEnd = end
			}
		}
		current, found, err := cache.lookup(index, r.Pubkey)
		if err != nil {
			return plan, scanned, err
		}
		if !found || current.FileId != c.fileId {
			continue
		}
		if current.Offset != r.Offset || current.Slot != c.slot {
			return plan, scanned, fmt.Errorf("index location disagrees with sparse source for %x", r.Pubkey)
		}
		spans = append(spans, span{r.Offset, next - r.Offset})
		records = append(records, ManifestRecord{Pubkey: r.Pubkey, Offset: liveBytes, OwnerSlot: r.OwnerSlot})
		liveBytes += next - r.Offset
	}
	if foundUndo != len(undo) {
		return plan, scanned, fmt.Errorf("sparse manifest does not cover all undo records")
	}
	// Judge the saving against allocated pages, not the much larger logical
	// file. Include the undo pages that cannot be reclaimed after relocation.
	projected := undoPages + ((liveBytes + 4095) &^ uint64(4095))
	if liveBytes == 0 || moveBudget <= 0 || liveBytes > uint64(moveBudget) || allocated <= 0 ||
		1-float64(projected)/float64(allocated) < minDeadFraction {
		return plan, scanned, nil
	}
	data := make([]byte, int(liveBytes))
	for i, span := range spans {
		out := records[i].Offset
		if _, err := f.ReadAt(data[out:out+span.length], int64(span.offset)); err != nil {
			return plan, scanned, err
		}
		scanned += int64(span.length)
	}
	return packedCompaction{data: data, records: records}, scanned, nil
}
