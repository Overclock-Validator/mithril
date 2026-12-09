package turbine

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"sort"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/block"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

const (
	dataShredsPerFECBlock = 32

	blockComponentMarkerVersionV1  = 1
	blockMarkerVariantFooter       = 0
	blockMarkerVariantHeader       = 1
	blockMarkerVariantUpdateParent = 2
	versionedParentInfoV1          = 1
	// A minimally encoded transaction still has compact counts, the message
	// header, and a recent blockhash.
	minimumTransactionWireSize = 1 + 3 + 1 + 32 + 1
	legacyTransactionWireLimit = 1232
)

type Entry struct {
	NumHashes uint64
	Hash      solana.Hash
	Txns      []solana.Transaction
}

type AlpenglowParentInfo struct {
	ParentSlot        uint64
	ParentBlockID     solana.Hash
	ReplayFECSetIndex uint32
	FromUpdateParent  bool
}

type entryDecodeTimings struct {
	transactionParse time.Duration
	ctx              context.Context
	prefetched       map[uint32]*prefetchedShredBatch
	retained         []*prefetchedShredBatch
	all              []*prefetchedShredBatch
	prefetchWait     time.Duration
	traceFallback    *transactionVerification
}

func (e *Entry) UnmarshalWithDecoder(decoder *bin.Decoder) error {
	var err error
	if e.NumHashes, err = decoder.ReadUint64(bin.LE); err != nil {
		return fmt.Errorf("read num_hashes: %w", err)
	}
	if _, err = decoder.Read(e.Hash[:]); err != nil {
		return fmt.Errorf("read hash: %w", err)
	}
	numTxns, err := decoder.ReadUint64(bin.LE)
	if err != nil {
		return fmt.Errorf("read transaction count: %w", err)
	}
	if numTxns > uint64(decoder.Remaining()/minimumTransactionWireSize) {
		return fmt.Errorf("transaction count %d exceeds remaining bytes %d", numTxns, decoder.Remaining())
	}
	e.Txns = make([]solana.Transaction, numTxns)
	for i := uint64(0); i < numTxns; i++ {
		transactionStart := decoder.Position()
		if err = e.Txns[i].UnmarshalWithDecoder(decoder); err != nil {
			return fmt.Errorf("read transaction %d: %w", i, err)
		}
		transactionSize := decoder.Position() - transactionStart
		var transactionLimit uint
		switch version := e.Txns[i].Message.GetVersion(); version {
		case solana.MessageVersionLegacy, solana.MessageVersionV0:
			transactionLimit = legacyTransactionWireLimit
		case solana.MessageVersionV1:
			transactionLimit = solana.MaxTransactionSizeV1
		default:
			return fmt.Errorf("read transaction %d: unsupported message version %d", i, version)
		}
		if transactionSize > transactionLimit {
			return fmt.Errorf("read transaction %d: wire size %d exceeds version %d limit %d", i, transactionSize, e.Txns[i].Message.GetVersion(), transactionLimit)
		}
	}
	return nil
}

type entryBatch struct {
	Entries []Entry
}

func (b *entryBatch) UnmarshalWithDecoder(decoder *bin.Decoder) error {
	numEntries, err := decoder.ReadUint64(bin.LE)
	if err != nil {
		return fmt.Errorf("read entry count: %w", err)
	}
	if numEntries > uint64(decoder.Remaining()/minimumEntryWireSize) {
		return fmt.Errorf("entry count %d exceeds remaining bytes %d", numEntries, decoder.Remaining())
	}
	b.Entries = make([]Entry, numEntries)
	for i := uint64(0); i < numEntries; i++ {
		if err = b.Entries[i].UnmarshalWithDecoder(decoder); err != nil {
			return fmt.Errorf("read entry %d: %w", i, err)
		}
	}
	return nil
}

func DecodeEntriesFromDataShreds(shreds []*Shred) ([]Entry, error) {
	entries, _, _, err := DecodeEntriesAndAlpenglowMarkersFromDataShreds(shreds)
	return entries, err
}

func DecodeEntriesAndAlpenglowParentInfoFromDataShreds(shreds []*Shred) ([]Entry, *AlpenglowParentInfo, error) {
	entries, parentInfo, _, err := DecodeEntriesAndAlpenglowMarkersFromDataShreds(shreds)
	return entries, parentInfo, err
}

// DecodeEntriesAndAlpenglowMarkersFromDataShreds decodes both transaction
// entry batches and Alpenglow header/update/footer marker batches.
func DecodeEntriesAndAlpenglowMarkersFromDataShreds(shreds []*Shred) ([]Entry, *AlpenglowParentInfo, *BlockFooter, error) {
	return decodeEntriesAndAlpenglowMarkersFromDataShreds(shreds, nil)
}

func decodeEntriesAndAlpenglowMarkersFromDataShreds(shreds []*Shred, timings *entryDecodeTimings) ([]Entry, *AlpenglowParentInfo, *BlockFooter, error) {
	if len(shreds) == 0 {
		return nil, nil, nil, nil
	}
	sort.Slice(shreds, func(i, j int) bool {
		return shreds[i].Index < shreds[j].Index
	})
	return decodeEntriesFromOrderedDataShreds(shreds, timings)
}

// decodeEntriesFromOrderedDataShreds requires increasing shred indexes. The
// assembler supplies that order directly; public decoding still sorts input.
func decodeEntriesFromOrderedDataShreds(shreds []*Shred, timings *entryDecodeTimings) ([]Entry, *AlpenglowParentInfo, *BlockFooter, error) {
	var entryBatches []*prefetchedShredBatch
	var parentInfo *AlpenglowParentInfo
	var blockFooter *BlockFooter
	var batchStart uint32
	var batchStartPos, batchSize int
	var haveBatch bool
	for shredPos, shred := range shreds {
		if shred == nil || shred.Type != ShredTypeData {
			continue
		}
		if !haveBatch {
			batchStart = shred.Index
			batchStartPos = shredPos
			haveBatch = true
		}
		batchSize += len(shred.Data)
		if !shred.DataComplete() {
			continue
		}
		batchShreds := shreds[batchStartPos : shredPos+1]
		var batch *prefetchedShredBatch
		if timings != nil {
			if cached := timings.prefetched[batchStart]; cached != nil && cached.start == batchStart && cached.end == shred.Index {
				ctx := timings.ctx
				if ctx == nil {
					ctx = context.Background()
				}
				if cached.ready != nil {
					waitStarted := time.Now()
					select {
					case <-cached.ready:
					case <-ctx.Done():
						timings.prefetchWait += time.Since(waitStarted)
						return nil, nil, nil, ctx.Err()
					}
					timings.prefetchWait += time.Since(waitStarted)
				}
				if err := ctx.Err(); err != nil {
					return nil, nil, nil, err
				}
				// Bounds alone cannot prove identity after repair or replacement.
				// Read decoded fields only after the preparation channel closes.
				// Compare the original slices directly: a cache hit needs no
				// second component buffer or copies of already decoded bytes.
				if len(cached.raw) == batchSize && dataShredBatchMatches(batchShreds, cached.raw) {
					batch = cached
				}
			}
		}
		if batch == nil {
			// A miss owns a fresh, exactly sized backing array. Transactions
			// retain instruction-data slices into it after this call returns.
			var traceStart int64
			if timings != nil && entryTraceContext(timings.ctx) {
				traceStart = entryTraceNow()
			}
			batchBytes := make([]byte, 0, batchSize)
			for _, part := range batchShreds {
				if part != nil && part.Type == ShredTypeData {
					batchBytes = append(batchBytes, part.Data...)
				}
			}
			batch = decodeClosedShredBatch(batchBytes, batchStart, shred.Index)
			if traceStart != 0 {
				batch.traceDecodeStart, batch.traceDecodeEnd = traceStart, entryTraceNow()
			}
			if timings != nil {
				timings.transactionParse += batch.parseDuration
			}
		}
		if timings != nil {
			timings.all = append(timings.all, batch)
		}
		if batch.err != nil {
			return nil, nil, nil, batch.err
		}
		if batch.marker {
			if batch.parent != nil {
				var err error
				parentInfo, err = mergeAlpenglowParentInfo(parentInfo, batch.parent)
				if err != nil {
					return nil, nil, nil, fmt.Errorf("merge alpenglow parent marker ending at shred %d: %w", shred.Index, err)
				}
			}
			if batch.footer != nil {
				blockFooter = batch.footer
			}
			batchSize = 0
			haveBatch = false
			continue
		}
		entryBatches = append(entryBatches, batch)
		batchSize = 0
		haveBatch = false
	}
	if batchSize != 0 {
		return nil, nil, nil, fmt.Errorf("slot ended with %d undecoded entry bytes", batchSize)
	}
	totalEntries := 0
	for _, batch := range entryBatches {
		if parentInfo != nil && parentInfo.FromUpdateParent && batch.start < parentInfo.ReplayFECSetIndex {
			continue
		}
		totalEntries += len(batch.entries)
	}
	entries := make([]Entry, 0, totalEntries)
	for _, batch := range entryBatches {
		// An Alpenglow UpdateParent abandons the optimistic prefix. The producer
		// re-injects that prefix after the marker against the selected parent, so
		// replaying both sides would manufacture same-bank AlreadyProcessed
		// duplicates. Keep all shreds for block-id verification, but expose only
		// entry batches at or after the selected replay boundary.
		if parentInfo != nil && parentInfo.FromUpdateParent && batch.start < parentInfo.ReplayFECSetIndex {
			continue
		}
		entries = append(entries, batch.entries...)
		if timings != nil {
			timings.retained = append(timings.retained, batch)
		}
	}
	return entries, parentInfo, blockFooter, nil
}

// dataShredBatchMatches is equivalent to comparing raw with the concatenated
// data bytes, including all padding. Neither equal prefixes nor changed lengths
// can reuse a cached signature verdict. It does not retain or allocate buffers.
func dataShredBatchMatches(shreds []*Shred, raw []byte) bool {
	offset := 0
	for _, shred := range shreds {
		if shred == nil || shred.Type != ShredTypeData {
			continue
		}
		if len(shred.Data) > len(raw)-offset || !bytes.Equal(shred.Data, raw[offset:offset+len(shred.Data)]) {
			return false
		}
		offset += len(shred.Data)
	}
	return offset == len(raw)
}

// decodeClosedShredBatch owns raw through the returned decoded transactions.
// It decodes the same padded component envelope for early and full assembly;
// marker merging and UpdateParent selection still require the full slot.
func decodeClosedShredBatch(raw []byte, start, end uint32) *prefetchedShredBatch {
	batch := &prefetchedShredBatch{start: start, end: end, raw: raw}
	parent, footer, marker, err := decodeAlpenglowMarkerFromShredBatch(raw, start)
	if err != nil {
		batch.err = fmt.Errorf("decode alpenglow block marker ending at shred %d: %w", end, err)
		return batch
	}
	if marker {
		batch.parent, batch.footer, batch.marker = parent, footer, true
		return batch
	}
	parseStarted := time.Now()
	entries, consumed, err := decodeEntryBatchPrefix(raw)
	batch.parseDuration = time.Since(parseStarted)
	// A zero entry count with more bytes denotes a marker. Preserve rejection
	// of unknown or misplaced markers instead of treating them as an empty batch.
	if err == nil && len(entries) == 0 && consumed != len(raw) {
		err = fmt.Errorf("entry batch has %d trailing bytes", len(raw)-consumed)
	}
	if err != nil {
		batch.err = fmt.Errorf("decode entry batch ending at shred %d: %w", end, err)
		return batch
	}
	batch.entries = entries
	return batch
}

func decodeEntryBatch(data []byte) ([]Entry, error) {
	entries, consumed, err := decodeEntryBatchPrefix(data)
	if err != nil {
		return nil, err
	}
	if consumed != len(data) {
		return nil, fmt.Errorf("entry batch has %d trailing bytes", len(data)-consumed)
	}
	return entries, nil
}

// decodeEntryBatchPrefix reads one entry batch and reports its encoded size.
// Agave's entry/src/block_component_parser.rs ignores trailing bytes after one
// component in a DATA_COMPLETE batch. Standalone decoding still requires an
// exact envelope.
func decodeEntryBatchPrefix(data []byte) ([]Entry, int, error) {
	var decoder bin.Decoder
	decoder.SetEncoding(bin.EncodingBin)
	decoder.Reset(data)
	var batch entryBatch
	if err := batch.UnmarshalWithDecoder(&decoder); err != nil {
		return nil, 0, err
	}
	return batch.Entries, len(data) - decoder.Remaining(), nil
}

func decodeAlpenglowParentMarker(data []byte, batchStart uint32) (*AlpenglowParentInfo, bool, error) {
	parent, _, ok, err := decodeAlpenglowMarker(data, batchStart)
	return parent, ok && parent != nil, err
}

func decodeAlpenglowMarkerFromShredBatch(data []byte, batchStart uint32) (*AlpenglowParentInfo, *BlockFooter, bool, error) {
	if len(data) >= 13 && binary.LittleEndian.Uint64(data[:8]) == 0 && binary.LittleEndian.Uint16(data[8:10]) == blockComponentMarkerVersionV1 {
		markerSize, err := blockMarkerPrefixSize(data)
		if err != nil {
			return nil, nil, false, err
		}
		data = data[:markerSize]
	}
	return decodeAlpenglowMarker(data, batchStart)
}

func decodeAlpenglowMarker(data []byte, batchStart uint32) (*AlpenglowParentInfo, *BlockFooter, bool, error) {
	if len(data) < 8 {
		return nil, nil, false, nil
	}
	if binary.LittleEndian.Uint64(data[:8]) != 0 {
		return nil, nil, false, nil
	}
	if len(data) < 13 {
		return nil, nil, false, nil
	}
	markerVersion := binary.LittleEndian.Uint16(data[8:10])
	if markerVersion != blockComponentMarkerVersionV1 {
		return nil, nil, false, nil
	}
	variant := data[10]
	innerLen := int(binary.LittleEndian.Uint16(data[11:13]))
	if len(data) != 13+innerLen {
		return nil, nil, false, fmt.Errorf("marker payload length %d does not match remaining %d", innerLen, len(data)-13)
	}
	inner := data[13 : 13+innerLen]
	if len(inner) < 1 {
		return nil, nil, false, fmt.Errorf("empty marker payload")
	}

	switch variant {
	case blockMarkerVariantHeader:
		if batchStart != 0 {
			return nil, nil, false, nil
		}
		parentSlot, parentBlockID, err := decodeVersionedParentInfo(inner)
		if err != nil {
			return nil, nil, false, fmt.Errorf("block header: %w", err)
		}
		return &AlpenglowParentInfo{
			ParentSlot:        parentSlot,
			ParentBlockID:     parentBlockID,
			ReplayFECSetIndex: 0,
		}, nil, true, nil
	case blockMarkerVariantUpdateParent:
		if batchStart == 0 || batchStart%dataShredsPerFECBlock != 0 {
			return nil, nil, false, nil
		}
		parentSlot, parentBlockID, err := decodeVersionedParentInfo(inner)
		if err != nil {
			return nil, nil, false, fmt.Errorf("update parent: %w", err)
		}
		return &AlpenglowParentInfo{
			ParentSlot:        parentSlot,
			ParentBlockID:     parentBlockID,
			ReplayFECSetIndex: batchStart,
			FromUpdateParent:  true,
		}, nil, true, nil
	case blockMarkerVariantFooter:
		footer, err := unmarshalVersionedBlockFooter(inner)
		if err != nil {
			return nil, nil, false, fmt.Errorf("block footer: %w", err)
		}
		return nil, footer, true, nil
	default:
		return nil, nil, false, nil
	}
}

func decodeVersionedParentInfo(data []byte) (uint64, solana.Hash, error) {
	if len(data) != 41 {
		return 0, solana.Hash{}, fmt.Errorf("payload length %d, want 41", len(data))
	}
	if data[0] != versionedParentInfoV1 {
		return 0, solana.Hash{}, fmt.Errorf("unsupported version tag %d", data[0])
	}
	parentSlot := binary.LittleEndian.Uint64(data[1:9])
	var parentBlockID solana.Hash
	copy(parentBlockID[:], data[9:41])
	return parentSlot, parentBlockID, nil
}

func mergeAlpenglowParentInfo(current *AlpenglowParentInfo, next *AlpenglowParentInfo) (*AlpenglowParentInfo, error) {
	if next == nil {
		return current, nil
	}
	if current == nil {
		copied := *next
		return &copied, nil
	}
	if current.ParentSlot == next.ParentSlot && current.ParentBlockID == next.ParentBlockID && current.ReplayFECSetIndex == next.ReplayFECSetIndex && current.FromUpdateParent == next.FromUpdateParent {
		return current, nil
	}
	switch {
	case current.FromUpdateParent && next.FromUpdateParent:
		return current, fmt.Errorf("multiple update-parent markers disagree: %d:%s and %d:%s",
			current.ParentSlot, current.ParentBlockID, next.ParentSlot, next.ParentBlockID)
	case current.FromUpdateParent && !next.FromUpdateParent:
		if current.ParentSlot == next.ParentSlot && current.ParentBlockID == next.ParentBlockID {
			return current, fmt.Errorf("update-parent marker matches block header: %d:%s", current.ParentSlot, current.ParentBlockID)
		}
		if current.ParentSlot > next.ParentSlot {
			return current, fmt.Errorf("update-parent slot %d is newer than block-header parent slot %d", current.ParentSlot, next.ParentSlot)
		}
		return current, nil
	case !current.FromUpdateParent && next.FromUpdateParent:
		if current.ParentSlot == next.ParentSlot && current.ParentBlockID == next.ParentBlockID {
			return current, fmt.Errorf("update-parent marker matches block header: %d:%s", current.ParentSlot, current.ParentBlockID)
		}
		if next.ParentSlot > current.ParentSlot {
			return current, fmt.Errorf("update-parent slot %d is newer than block-header parent slot %d", next.ParentSlot, current.ParentSlot)
		}
		copied := *next
		return &copied, nil
	default:
		return current, fmt.Errorf("multiple block headers disagree: %d:%s and %d:%s",
			current.ParentSlot, current.ParentBlockID, next.ParentSlot, next.ParentBlockID)
	}
}

func BlockFromEntries(slot uint64, parentSlot uint64, entries []Entry) *block.Block {
	totalTx := 0
	for i := range entries {
		totalTx += len(entries[i].Txns)
	}
	blk := &block.Block{
		Slot:             slot,
		SourceParentSlot: parentSlot,
		Transactions:     make([]*solana.Transaction, 0, totalTx),
		Versions:         make([]uint8, 0, totalTx),
		Entries:          make([]*block.TxEntry, len(entries)),
		FromLiveStream:   true,
	}
	entrySlab := make([]block.TxEntry, len(entries))
	hashSlab := make([]byte, len(entries)*len(solana.Hash{}))
	indexSlab := make([]uint64, totalTx)

	var txOffset uint64
	for entryIdx := range entries {
		entry := &entries[entryIdx]
		txCount := len(entry.Txns)
		hashStart := entryIdx * len(solana.Hash{})
		hashSlice := hashSlab[hashStart : hashStart+len(solana.Hash{}) : hashStart+len(solana.Hash{})]
		copy(hashSlice, entry.Hash[:])
		var indices []uint64
		if txCount > 0 {
			indices = indexSlab[txOffset : txOffset+uint64(txCount) : txOffset+uint64(txCount)]
		}
		txEntry := &entrySlab[entryIdx]
		txEntry.NumHashes = entry.NumHashes
		txEntry.Hash = hashSlice
		txEntry.Indices = indices
		for txIdx := range entry.Txns {
			tx := &entry.Txns[txIdx]
			blk.Transactions = append(blk.Transactions, tx)
			blk.NumSignatures += uint64(tx.Message.Header.NumRequiredSignatures)
			blk.Versions = append(blk.Versions, uint8(tx.Message.GetVersion()))
			indices[txIdx] = txOffset + uint64(txIdx)
		}
		blk.Entries[entryIdx] = txEntry
		txOffset += uint64(txCount)
	}
	if len(entries) > 0 {
		blk.Blockhash = entries[len(entries)-1].Hash
	}
	return blk
}
