package transactionhistory

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"

	"github.com/cockroachdb/pebble/v2"
)

// ReadBudget is a request-owned sequential work allowance, not an engine-memory,
// physical-I/O or wall-time bound. A failure never refunds admitted work.
// It must not be shared concurrently. Cleanup is never refused by this budget.
type ReadBudget struct {
	ops, bytes uint64
	exhausted  bool
}

// NewReadBudget creates the fixed historical-batch application work policy.
func NewReadBudget() *ReadBudget {
	return &ReadBudget{ops: 4096, bytes: 16 << 20}
}

// Charge checks cancellation and reserves work before its associated operation.
// Bytes are charged after Pebble returns them but before application validation,
// hashing or copying. Pebble's own reads, decompression and cache are not bounded.
// Nil preserves the existing unbudgeted store behavior.
func (b *ReadBudget) Charge(ctx context.Context, operations, bytes uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b == nil {
		return nil
	}
	if b.exhausted || operations > b.ops || bytes > b.bytes {
		b.exhausted = true
		return ErrLimit
	}
	b.ops -= operations
	b.bytes -= bytes
	return nil
}

// Candidate contains validated receipt identity and its existing completion.
// It does not select a canonical branch or claim unrelated body coverage.
type Candidate struct {
	Ref    Ref
	Header BlockHeader
}

// SignatureTransactionCandidates validates all candidates for signature and
// retains the owned record for the first candidate so single-candidate lookups
// avoid reading and hashing the completion, receipt and reference twice.
func (r *ReadSnapshot) SignatureTransactionCandidates(ctx context.Context, signature [64]byte, budget *ReadBudget) ([]Candidate, Record, bool, error) {
	var candidates []Candidate
	var first Record
	var hasFirst bool
	err := r.signatureCandidates(ctx, signature, budget, keepFirstRecord, func(candidate Candidate, record Record) {
		if len(candidates) == 0 {
			first = record
			hasFirst = true
		} else {
			first = Record{}
			hasFirst = false
		}
		candidates = append(candidates, candidate)
	})
	if err != nil {
		return nil, Record{}, false, err
	}
	return candidates, first, hasFirst, nil
}

// StatusErrorCandidate holds one validated receipt candidate and its validated
// execution error (nil for JSON null), avoiding cloning or decoding full metadata.
type StatusErrorCandidate struct {
	Candidate
	Error         json.RawMessage
	MetadataBytes uint64
}

// StatusErrorBatch resolves missing signatures using one sorted Pebble iterator
// over signature references and zero-alloc metadata validation, invoking visit
// incrementally per input signature while preserving exact ReadBudget accounting.
func (r *ReadSnapshot) StatusErrorBatch(ctx context.Context, signatures [][64]byte, skip []bool, budget *ReadBudget, visit func(index int, candidates []StatusErrorCandidate) error) error {
	if budget == nil {
		budget = NewReadBudget()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.db == nil {
		return ErrClosed
	}
	type sigGroup struct {
		sig   [64]byte
		first int
		dups  []int
	}
	groups := make([]sigGroup, 0, len(signatures))
	indexBySig := make(map[[64]byte]int, len(signatures))
	for i, sig := range signatures {
		if i < len(skip) && skip[i] {
			continue
		}
		if pos, ok := indexBySig[sig]; ok {
			groups[pos].dups = append(groups[pos].dups, i)
		} else {
			indexBySig[sig] = len(groups)
			groups = append(groups, sigGroup{sig: sig, first: i})
		}
	}
	if len(groups) == 0 {
		return nil
	}
	slices.SortFunc(groups, func(a, b sigGroup) int {
		return bytes.Compare(a.sig[:], b.sig[:])
	})
	iter, err := r.db.NewIter(&pebble.IterOptions{
		LowerBound:   []byte{'s'},
		UpperBound:   []byte{'t'},
		UseL6Filters: true,
	})
	if err != nil {
		return err
	}
	closeError := func(err error) error { return errors.Join(err, iter.Close()) }
	type cachedCompletion struct {
		c            completion
		headerDigest [32]byte
		header       BlockHeader
	}
	completions := make(map[BlockID]cachedCompletion, 16)
	var seekKey [65]byte
	seekKey[0] = 's'
	var candidates []StatusErrorCandidate
	for g := range groups {
		sig := groups[g].sig
		// Charge the exact iterator open + initial seek for the first copy.
		if err := budget.Charge(ctx, 2, 0); err != nil {
			return closeError(err)
		}
		sigOps, sigBytes := uint64(2), uint64(0)
		copy(seekKey[1:], sig[:])
		candidates = candidates[:0]
		var count uint32
		for valid := iter.SeekGE(seekKey[:]); valid; valid = iter.Next() {
			key := iter.Key()
			if len(key) < 65 || key[0] != 's' || !bytes.Equal(key[1:65], sig[:]) {
				break
			}
			if count == r.store.limits.MaxSignatureRefs {
				return closeError(ErrLimit)
			}
			if len(key) != 109 {
				return closeError(ErrUnavailable)
			}
			reference := iter.Value()
			if err := budget.Charge(ctx, 0, uint64(len(reference))); err != nil {
				return closeError(err)
			}
			sigBytes += uint64(len(reference))
			if len(reference) != 64 {
				return closeError(ErrUnavailable)
			}
			ref := Ref{FirstSignature: sig, Position: binary.BigEndian.Uint32(key[105:109])}
			ref.Block.Slot = binary.BigEndian.Uint64(key[65:73])
			copy(ref.Block.Blockhash[:], key[73:105])
			// Charge completion read (1 op + completionSize bytes).
			if err := budget.Charge(ctx, 1, completionSize); err != nil {
				return closeError(err)
			}
			sigOps++
			sigBytes += completionSize
			cc, cached := completions[ref.Block]
			if !cached {
				c, err := readCompletionWithBudget(ctx, r.db, ref.Block, r.store.limits, nil)
				if err != nil {
					return closeError(err)
				}
				var headerBuf [completionSize]byte
				cc = cachedCompletion{
					c:            c,
					headerDigest: sha256.Sum256(encodeCompletionInto(&headerBuf, c)),
					header:       completionHeader(c),
				}
				completions[ref.Block] = cc
			}
			if ref.Position >= cc.c.count {
				return closeError(ErrUnavailable)
			}
			if err := budget.Charge(ctx, 1, 0); err != nil {
				return closeError(err)
			}
			sigOps++
			var txKeyBuf [45]byte
			value, closer, err := r.db.Get(writeTransactionKey(&txKeyBuf, ref.Block, ref.Position))
			if err != nil {
				return closeError(errors.Join(ErrUnavailable, err))
			}
			if err := budget.Charge(ctx, 0, uint64(len(value))); err != nil {
				return closeError(errors.Join(err, closer.Close()))
			}
			sigBytes += uint64(len(value))
			record, readErr := viewRecord(value, r.store.limits)
			if readErr == nil && (record.FirstSignature != ref.FirstSignature || uint64(len(value)) > cc.c.bytes) {
				readErr = ErrUnavailable
			}
			if readErr == nil {
				if readErr = budget.Charge(ctx, 1, uint64(len(reference))); readErr == nil {
					sigOps++
					sigBytes += uint64(len(reference))
					readErr = checkReferenceValue(reference, value, cc.headerDigest)
				}
			}
			var metaErr json.RawMessage
			var metaLen uint64
			if readErr == nil {
				metaLen = uint64(len(record.Metadata))
				if readErr = budget.Charge(ctx, 0, metaLen); readErr == nil {
					sigBytes += metaLen
					metaErr, readErr = ValidateAndExtractMetadataError(record.Metadata)
				}
			}
			if err := errors.Join(readErr, closer.Close()); err != nil {
				return closeError(err)
			}
			candidates = append(candidates, StatusErrorCandidate{
				Candidate:     Candidate{Ref: ref, Header: cc.header},
				Error:         metaErr,
				MetadataBytes: metaLen,
			})
			count++
			if err := budget.Charge(ctx, 1, 0); err != nil {
				return closeError(err)
			}
			sigOps++
		}
		if err := iter.Error(); err != nil {
			return closeError(err)
		}
		if err := visit(groups[g].first, candidates); err != nil {
			return closeError(err)
		}
		for _, dupIdx := range groups[g].dups {
			if err := budget.Charge(ctx, sigOps, sigBytes); err != nil {
				return closeError(err)
			}
			if err := visit(dupIdx, candidates); err != nil {
				return closeError(err)
			}
		}
	}
	return closeError(iter.Error())
}

// SignatureCandidates validates candidates without copying transaction bodies.
func (r *ReadSnapshot) SignatureCandidates(ctx context.Context, signature [64]byte, budget *ReadBudget) ([]Candidate, error) {
	var candidates []Candidate
	err := r.signatureCandidates(ctx, signature, budget, validateOnly, func(candidate Candidate, _ Record) {
		candidates = append(candidates, candidate)
	})
	if err != nil {
		return nil, err
	}
	return candidates, nil
}

// StatusCandidate owns the metadata of one validated receipt.
type StatusCandidate struct {
	Candidate
	Metadata []byte
}

// StatusCandidates copies metadata during validation so a status lookup need
// not read the selected receipt twice. A nil budget uses the default limit.
func (r *ReadSnapshot) StatusCandidates(ctx context.Context, signature [64]byte, budget *ReadBudget) ([]StatusCandidate, error) {
	if budget == nil {
		budget = NewReadBudget()
	}
	var candidates []StatusCandidate
	err := r.signatureCandidates(ctx, signature, budget, keepMetadata, func(candidate Candidate, record Record) {
		candidates = append(candidates, StatusCandidate{Candidate: candidate, Metadata: record.Metadata})
	})
	if err != nil {
		return nil, err
	}
	return candidates, nil
}

// TransactionWithBudget validates and copies one selected receipt, charging the
// same request budget used for candidate discovery. It does not select a fork.
func (r *ReadSnapshot) TransactionWithBudget(ctx context.Context, ref Ref, budget *ReadBudget) (Record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.db == nil {
		return Record{}, ErrClosed
	}
	record, _, err := readTransactionWithBudget(ctx, r.db, ref, r.store.limits, keepRecord, budget, nil)
	return record, err
}

func (r *ReadSnapshot) signatureCandidates(ctx context.Context, signature [64]byte, budget *ReadBudget, keep receiptProjection, visit func(Candidate, Record)) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.db == nil {
		return ErrClosed
	}
	if err := budget.Charge(ctx, 1, 0); err != nil {
		return err
	}
	var prefixBuf [65]byte
	prefixBuf[0] = 's'
	copy(prefixBuf[1:], signature[:])
	iter, err := r.db.NewIter(&pebble.IterOptions{LowerBound: prefixBuf[:], UpperBound: prefixEnd(prefixBuf[:])})
	if err != nil {
		return err
	}
	closeError := func(err error) error { return errors.Join(err, iter.Close()) }
	if err := budget.Charge(ctx, 1, 0); err != nil {
		return closeError(err)
	}
	valid := iter.First()
	var count uint32
	for valid {
		if count == r.store.limits.MaxSignatureRefs {
			return closeError(ErrLimit)
		}
		key := iter.Key()
		if len(key) != 109 {
			return closeError(ErrUnavailable)
		}
		// The reference belongs to this snapshot and is valid until iter.Next.
		reference := iter.Value()
		if err := budget.Charge(ctx, 0, uint64(len(reference))); err != nil {
			return closeError(err)
		}
		if len(reference) != 64 {
			return closeError(ErrUnavailable)
		}
		ref := Ref{FirstSignature: signature, Position: binary.BigEndian.Uint32(key[105:109])}
		ref.Block.Slot = binary.BigEndian.Uint64(key[65:73])
		copy(ref.Block.Blockhash[:], key[73:105])
		proj := keep
		if keep == keepFirstRecord {
			if count == 0 {
				proj = keepRecord
			} else {
				proj = validateOnly
			}
		}
		record, header, err := readTransactionWithBudget(ctx, r.db, ref, r.store.limits, proj, budget, reference)
		if err != nil {
			return closeError(err)
		}
		visit(Candidate{Ref: ref, Header: header}, record)
		count++
		if err := budget.Charge(ctx, 1, 0); err != nil {
			return closeError(err)
		}
		valid = iter.Next()
	}
	return closeError(iter.Error())
}

func completionHeader(c completion) BlockHeader {
	return BlockHeader{ID: c.block.ID, ParentSlot: c.block.ParentSlot,
		PreviousBlockhash: c.block.PreviousBlockhash, Bankhash: c.block.Bankhash,
		ParentBankhash: c.block.ParentBankhash, CaptureVersion: c.block.CaptureVersion,
		TransactionCount: c.count}
}

func readCompletionWithBudget(ctx context.Context, snapshot *pebble.Snapshot, id BlockID, limits Limits, budget *ReadBudget) (completion, error) {
	if err := budget.Charge(ctx, 1, 0); err != nil {
		return completion{}, err
	}
	var keyBuf [41]byte
	value, closer, err := snapshot.Get(writeBlockKey(&keyBuf, 'c', id))
	if err != nil {
		return completion{}, errors.Join(ErrUnavailable, err)
	}
	if err := budget.Charge(ctx, 0, uint64(len(value))); err != nil {
		return completion{}, errors.Join(err, closer.Close())
	}
	c, decodeErr := decodeCompletion(value, id, limits)
	return c, errors.Join(decodeErr, closer.Close())
}

func checkReferenceWithBudget(ctx context.Context, snapshot *pebble.Snapshot, ref Ref, value []byte, headerDigest [32]byte, budget *ReadBudget) error {
	if err := budget.Charge(ctx, 1, 0); err != nil {
		return err
	}
	var keyBuf [109]byte
	want, closer, err := snapshot.Get(writeSignatureKey(&keyBuf, ref))
	if err != nil {
		return errors.Join(ErrUnavailable, err)
	}
	if err := budget.Charge(ctx, 0, uint64(len(want))); err != nil {
		return errors.Join(err, closer.Close())
	}
	return errors.Join(checkReferenceValue(want, value, headerDigest), closer.Close())
}

type receiptProjection uint8

const (
	validateOnly receiptProjection = iota
	keepMetadata
	keepRecord
	keepFirstRecord
)

func readTransactionWithBudget(ctx context.Context, snapshot *pebble.Snapshot, ref Ref, limits Limits, keep receiptProjection, budget *ReadBudget, reference []byte) (Record, BlockHeader, error) {
	c, err := readCompletionWithBudget(ctx, snapshot, ref.Block, limits, budget)
	if err != nil {
		return Record{}, BlockHeader{}, err
	}
	if ref.Position >= c.count {
		return Record{}, BlockHeader{}, ErrUnavailable
	}
	if err := budget.Charge(ctx, 1, 0); err != nil {
		return Record{}, BlockHeader{}, err
	}
	var txKeyBuf [45]byte
	value, closer, err := snapshot.Get(writeTransactionKey(&txKeyBuf, ref.Block, ref.Position))
	if err != nil {
		return Record{}, BlockHeader{}, errors.Join(ErrUnavailable, err)
	}
	if err := budget.Charge(ctx, 0, uint64(len(value))); err != nil {
		return Record{}, BlockHeader{}, errors.Join(err, closer.Close())
	}
	record, readErr := viewRecord(value, limits)
	if readErr == nil && (record.FirstSignature != ref.FirstSignature || uint64(len(value)) > c.bytes) {
		readErr = ErrUnavailable
	}
	if readErr == nil {
		var headerBuf [completionSize]byte
		header := sha256.Sum256(encodeCompletionInto(&headerBuf, c))
		if reference == nil {
			readErr = checkReferenceWithBudget(ctx, snapshot, ref, value, header, budget)
		} else if readErr = budget.Charge(ctx, 1, uint64(len(reference))); readErr == nil {
			// Keep the same validation charge without fetching the key twice.
			readErr = checkReferenceValue(reference, value, header)
		}
	}
	var result Record
	if readErr == nil {
		switch keep {
		case keepRecord:
			result = ownedRecord(record)
		case keepMetadata:
			if readErr = budget.Charge(ctx, 0, uint64(len(record.Metadata))); readErr == nil {
				result.Metadata = bytes.Clone(record.Metadata)
			}
		}
	}
	err = errors.Join(readErr, closer.Close())
	if err != nil {
		return Record{}, BlockHeader{}, err
	}
	return result, completionHeader(c), nil
}
