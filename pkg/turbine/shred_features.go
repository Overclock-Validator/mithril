package turbine

import (
	"errors"
	"fmt"
	"math"
)

var (
	ErrInvalidFixedFECSet     = errors.New("invalid fixed FEC set")
	ErrInvalidShredProof      = errors.New("invalid shred Merkle proof")
	ErrUnexpectedDataComplete = errors.New("unexpected data-complete shred")
)

// ShredFeatures contains the Turbine wire rules effective for a shred's slot.
type ShredFeatures struct {
	EnforceFixedFECSet            bool
	EnforceCorrectProofSize       bool
	DiscardUnexpectedDataComplete bool
}

func (a *SlotAssembler) shredFeaturesForSlot(slot uint64) ShredFeatures {
	if features := a.shredFeatures.Load(); features != nil {
		return (*features)(slot)
	}
	return ShredFeatures{}
}

func (features ShredFeatures) validate(shred *Shred) error {
	// SIMD-0337: only the last data shred of an FEC set may end an entry batch.
	// Like Agave's checked addition, a set whose exclusive end does not fit in
	// 32 bits has no such shred.
	if features.DiscardUnexpectedDataComplete && shred.Type == ShredTypeData && shred.DataComplete() {
		end := uint64(shred.FECSetIndex) + dataShredsPerFECBlock
		if end > math.MaxUint32 || uint64(shred.Index) != end-1 {
			return fmt.Errorf("%w: slot %d index %d set %d flags 0x%02x", ErrUnexpectedDataComplete,
				shred.Slot, shred.Index, shred.FECSetIndex, shred.Flags)
		}
	}
	if features.EnforceFixedFECSet {
		start, index := shred.FECSetIndex, shred.Index
		if start%dataShredsPerFECBlock != 0 || start > math.MaxUint32-dataShredsPerFECBlock ||
			index < start || index-start >= dataShredsPerFECBlock {
			return fmt.Errorf("%w: slot %d index %d set %d", ErrInvalidFixedFECSet, shred.Slot, index, start)
		}
		if shred.Type == ShredTypeCode && (shred.NumDataShreds != dataShredsPerFECBlock ||
			shred.NumCodingShreds != codingShredsPerFECBlock || shred.Position >= codingShredsPerFECBlock) {
			return fmt.Errorf("%w: slot %d index %d declares %d data, %d coding, position %d", ErrInvalidFixedFECSet,
				shred.Slot, index, shred.NumDataShreds, shred.NumCodingShreds, shred.Position)
		}
		if shred.Type == ShredTypeData && (shred.LastInSlot() && index-start != dataShredsPerFECBlock-1 ||
			shred.Flags&shredFlagLastShredInSlot != 0 && !shred.DataComplete()) {
			return fmt.Errorf("%w: slot %d shred %d has invalid last-shred flags 0x%02x", ErrInvalidFixedFECSet,
				shred.Slot, index, shred.Flags)
		}
	}
	if features.EnforceCorrectProofSize {
		proofSize, chained, resigned, ok := merkleVariantInfo(shred.Variant)
		if !ok || !chained || proofSize != proofEntriesFor32x32 {
			return fmt.Errorf("%w: slot %d shred %d variant 0x%02x", ErrInvalidShredProof, shred.Slot, shred.Index, shred.Variant)
		}
		if shred.Type == ShredTypeData {
			capacity := dataCapacity(proofSize, resigned)
			if len(shred.Payload) != dataPayloadSize || len(shred.Data) > capacity {
				return fmt.Errorf("%w: slot %d shred %d has %d payload bytes and %d data bytes, want %d payload bytes and at most %d data bytes",
					ErrInvalidDataShred, shred.Slot, shred.Index, len(shred.Payload), len(shred.Data), dataPayloadSize, capacity)
			}
		}
	}
	return nil
}
