package transactionhistory

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/vfs"
)

var (
	// ErrUnavailable means no complete, internally consistent result is available.
	ErrUnavailable = errors.New("transaction history unavailable")
	// ErrLimit means an application storage or query ceiling was exceeded.
	ErrLimit = errors.New("transaction history limit exceeded")
	// ErrConflict rejects a different immutable block under an existing identity.
	ErrConflict = errors.New("transaction history block identity conflict")
	// ErrClosed reports an already closed store or snapshot.
	ErrClosed = errors.New("transaction history closed")
	// ErrSnapshotsOpen prevents closing the engine beneath an active reader.
	ErrSnapshotsOpen = errors.New("transaction history snapshots are open")
)

var namespaceKey = []byte("namespace")

// Store owns a separate WAL-enabled Pebble database. Its fatal storage failure
// policy is Pebble's default: it can terminate the hosting process. The caller
// must not enable this optional store on a voting node under this contract.
type Store struct {
	// Writers hold mu through commit. publish protects the transition
	// between acknowledged views, not the WAL sync itself.
	mu        sync.Mutex
	publish   chan struct{} // a cancelable, exclusive publication gate
	pending   *pendingWrite
	current   *sharedSnapshot
	db        *pebble.DB
	lock      *pebble.Lock
	limits    Limits
	poison    error
	closed    bool
	snapshots atomic.Int64
	commit    func(*pebble.Batch) error
	fs        vfs.FS
	dir       string
	retention *Retention
	blocks    uint64
	bytes     uint64
}

// Open admits only an empty directory or this exact format and genesis.
// Recovered complete records are candidates; canonical eligibility must be
// reconciled by the caller before serving them after a restart.
func Open(dir string, genesis [32]byte, limits Limits) (*Store, error) {
	return openStore(dir, genesis, limits, vfs.Default)
}

func openStore(dir string, genesis [32]byte, limits Limits, fs vfs.FS) (*Store, error) {
	return openStoreWithRetention(dir, genesis, limits, fs, nil)
}

func openStoreWithRetention(dir string, genesis [32]byte, limits Limits, fs vfs.FS, retention *Retention) (*Store, error) {
	if err := limits.validate(); err != nil {
		return nil, err
	}
	if retention != nil {
		if err := retention.validate(limits); err != nil {
			return nil, err
		}
		if err := checkHistoryDiskSpace(fs, dir, retention.MinFreeBytes, limits.MaxBatchBytes); err != nil {
			return nil, err
		}
	}
	if err := fs.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	lock, err := pebble.LockDirectory(dir, fs)
	if err != nil {
		return nil, err
	}
	db, err := openLocked(dir, genesis, fs, lock)
	if err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	s := &Store{db: db, lock: lock, limits: limits, fs: fs, dir: dir, retention: retention,
		publish: make(chan struct{}, 1),
		commit:  func(batch *pebble.Batch) error { return batch.Commit(pebble.Sync) }}
	if err := s.rebuildStats(); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	return s, nil
}

func openLocked(dir string, genesis [32]byte, fs vfs.FS, lock *pebble.Lock) (*pebble.DB, error) {
	entries, err := fs.List(dir)
	if err != nil {
		return nil, err
	}
	empty := len(entries) == 0 || (len(entries) == 1 && entries[0] == "LOCK")
	namespace := binary.BigEndian.AppendUint32([]byte("mithril-transaction-history\x00"), formatVersion)
	namespace = append(namespace, genesis[:]...)
	cache := pebble.NewCache(32 << 20)
	defer cache.Unref()
	opts := &pebble.Options{
		FS:                          fs,
		Lock:                        lock,
		Cache:                       cache,
		MemTableSize:                16 << 20,
		MemTableStopWritesThreshold: 2,
		CompactionConcurrencyRange:  func() (int, int) { return 1, 1 },
		DisableWAL:                  false,
		Levels:                      [7]pebble.LevelOptions{{FilterPolicy: bloom.FilterPolicy(10)}},
	}
	if !empty {
		// A read-only probe rejects foreign or uninitialized nonempty stores
		// without adding our namespace to them.
		opts.ReadOnly, opts.ErrorIfNotExists = true, true
		probe, err := pebble.Open(dir, opts)
		if err != nil {
			return nil, fmt.Errorf("inspect transaction history namespace: %w", err)
		}
		value, closer, readErr := probe.Get(namespaceKey)
		if readErr == nil {
			if !bytes.Equal(value, namespace) {
				readErr = errors.New("transaction history genesis or format mismatch")
			}
			readErr = errors.Join(readErr, closer.Close())
		}
		if err := errors.Join(readErr, probe.Close()); err != nil {
			return nil, err
		}
	}
	opts.ReadOnly, opts.ErrorIfNotExists, opts.ErrorIfExists = false, !empty, empty
	db, err := pebble.Open(dir, opts)
	if err != nil {
		return nil, err
	}
	if empty {
		if err := db.Set(namespaceKey, namespace, pebble.Sync); err != nil {
			return nil, errors.Join(err, db.Close())
		}
	}
	return db, nil
}

func (s *Store) ready() error {
	if s.closed {
		return ErrClosed
	}
	if s.poison != nil {
		return errors.Join(ErrUnavailable, s.poison)
	}
	return nil
}

// A replay may attach trace fields to a v1 block record. Require an exact match
// of the original completion (including ordered transaction and metadata
// digests) after projecting the incoming receipts back to the v1 schema.
func legacyCompletion(block Block, limits Limits) (completion, error) {
	block.Records = slices.Clone(block.Records)
	for i := range block.Records {
		record := &block.Records[i]
		m, err := UnmarshalMetadata(record.Metadata)
		if err != nil || m.CostUnits == nil {
			return completion{}, ErrConflict
		}
		m.LogMessages, m.CostUnits = nil, nil
		record.Metadata, err = m.MarshalBinary()
		if err != nil {
			return completion{}, ErrConflict
		}
	}
	c, _, err := prepareBlock(block, limits)
	return c, err
}

// WriteBlock atomically writes ordered bodies, first-signature references and
// completion, returning only after synchronous acknowledgement. Callers must
// not mutate input slices until it returns. Identical retries are idempotent.
func (s *Store) WriteBlock(block Block) error {
	c, setBytes, err := prepareBlock(block, s.limits)
	if err != nil {
		return err
	}
	header := encodeCompletion(c)
	headerDigest := sha256.Sum256(header)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.ready(); err != nil {
		return err
	}
	var replaced uint64
	old, closer, err := s.db.Get(blockKey('c', block.ID))
	if err == nil {
		same := bytes.Equal(old, header)
		if !same {
			legacy, projectErr := legacyCompletion(block, s.limits)
			if projectErr == nil && bytes.Equal(old, encodeCompletion(legacy)) {
				replaced = completionBytes(legacy)
			}
		}
		if err := closer.Close(); err != nil {
			return err
		}
		if !same && replaced == 0 {
			return ErrConflict
		}
		snapshot := s.db.NewSnapshot()
		_, scanErr := scanBlock(context.Background(), snapshot, block.ID, s.limits, false, nil)
		if err := errors.Join(scanErr, snapshot.Close()); same || err != nil {
			return err
		}
	} else if !errors.Is(err, pebble.ErrNotFound) {
		return err
	}
	// Pre-size the receipt writes including the batch header and final varint scratch.
	batch := s.db.NewBatchWithSize(int(setBytes) + 32)
	defer batch.Close()
	freed, err := s.makeRoomLocked(c, batch, setBytes, replaced)
	if err != nil {
		return err
	}
	for i, record := range block.Records {
		key := transactionKey(block.ID, uint32(i))
		op := batch.SetDeferred(len(key), int(recordSize(record)))
		copy(op.Key, key)
		value := appendRecord(op.Value[:0], record)
		digest := sha256.Sum256(value)
		var reference [64]byte
		copy(reference[:32], digest[:])
		copy(reference[32:], headerDigest[:])
		ref := Ref{Block: block.ID, Position: uint32(i), FirstSignature: record.FirstSignature}
		if err := op.Finish(); err != nil {
			return err
		}
		if err := batch.Set(signatureKey(ref), reference[:], nil); err != nil {
			return err
		}
	}
	if err := batch.Set(blockKey('c', block.ID), header, nil); err != nil {
		return err
	}
	if uint64(batch.Len()) > s.limits.MaxBatchBytes {
		return ErrLimit
	}
	blocks := s.blocks
	if replaced == 0 {
		blocks++
	}
	if freed != 0 {
		blocks--
	}
	return s.commitLocked(batch, blocks, s.bytes-freed-replaced+completionBytes(c))
}

// sharedSnapshot refcounts an immutable Pebble snapshot across concurrent
// readers between commits and across a pending WAL sync.
type sharedSnapshot struct {
	snap *pebble.Snapshot
	refs atomic.Int64
}

func (v *sharedSnapshot) acquire() {
	v.refs.Add(1)
}

func (v *sharedSnapshot) release() error {
	if v.refs.Add(-1) == 0 {
		return v.snap.Close()
	}
	return nil
}

// Pebble can expose a batch before Sync returns. Pin the previous view
// until the writer and every reader that borrowed it have finished.
type pendingWrite struct {
	before *sharedSnapshot
	done   chan struct{}
}

func (s *Store) commitLocked(batch *pebble.Batch, blocks, size uint64) error {
	if err := s.checkDiskSpace(); err != nil {
		return err
	}
	s.publish <- struct{}{}
	before := s.current
	s.current = nil
	if before == nil {
		before = &sharedSnapshot{snap: s.db.NewSnapshot()}
		before.refs.Store(1)
	}
	w := &pendingWrite{before: before, done: make(chan struct{})}
	s.pending = w
	<-s.publish

	err := s.commit(batch)

	s.publish <- struct{}{}
	defer func() { <-s.publish }()
	s.pending = nil
	close(w.done)
	if err := errors.Join(err, w.before.release()); err != nil {
		// Visibility can precede acknowledgement, including an ambiguous error.
		// Existing snapshots remain valid; no new reads or writes are admitted.
		s.poison = err
		return errors.Join(ErrUnavailable, err)
	}
	s.blocks, s.bytes = blocks, size
	return nil
}

// ReadSnapshot is a single consistent engine view. It does not freeze the
// caller's canonical chain view and must be closed before slow network writes.
// Callers bound concurrent views; per-operation limits do not bound pinned disk.
type ReadSnapshot struct {
	mu            sync.Mutex
	store         *Store
	db            *pebble.Snapshot
	shared        *sharedSnapshot
	blocks, bytes uint64
}

// BlockHeader is an owned completion declaration without transaction payloads.
// Its count does not establish that the declared records are present or valid.
type BlockHeader struct {
	ID                BlockID
	ParentSlot        uint64
	PreviousBlockhash [32]byte
	Bankhash          [32]byte
	ParentBankhash    [32]byte
	CaptureVersion    uint32
	TransactionCount  uint32
}

// Snapshot waits for any in-flight synchronous write acknowledgement before
// creating its view. The caller separately coordinates canonical selection.
func (s *Store) Snapshot() (*ReadSnapshot, error) {
	return s.SnapshotContext(context.Background())
}

// SnapshotContext lets a disconnected reader stop waiting for WAL sync.
func (s *Store) SnapshotContext(ctx context.Context) (*ReadSnapshot, error) {
	return s.snapshot(ctx, true)
}

// PublishedSnapshot reads the latest acknowledged state without waiting
// for a concurrent write. Use SnapshotContext to wait for that write.
func (s *Store) PublishedSnapshot(ctx context.Context) (*ReadSnapshot, error) {
	return s.snapshot(ctx, false)
}

func (s *Store) snapshot(ctx context.Context, wait bool) (*ReadSnapshot, error) {
	done := ctx.Done()
	for {
		select {
		case s.publish <- struct{}{}:
		case <-done:
			return nil, ctx.Err()
		}
		if !wait || s.pending == nil {
			break
		}
		finished := s.pending.done
		<-s.publish
		select {
		case <-finished:
		case <-done:
			return nil, ctx.Err()
		}
	}
	// Never call context methods with the publication gate held.
	select {
	case <-done:
		<-s.publish
		return nil, ctx.Err()
	default:
	}
	defer func() { <-s.publish }()
	if err := s.ready(); err != nil {
		return nil, err
	}
	r := &ReadSnapshot{store: s, blocks: s.blocks, bytes: s.bytes}
	if s.pending != nil {
		r.shared = s.pending.before
	} else {
		if s.current == nil {
			s.current = &sharedSnapshot{snap: s.db.NewSnapshot()}
			s.current.refs.Store(1)
		}
		r.shared = s.current
	}
	r.shared.acquire()
	r.db = r.shared.snap
	s.snapshots.Add(1)
	return r, nil
}

// Close releases the snapshot. Repeated calls are harmless.
func (r *ReadSnapshot) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.db == nil {
		return nil
	}
	err := r.shared.release()
	r.shared = nil
	r.db = nil
	// Acquiring a snapshot is serialized with Store.Close. Releasing one
	// after Pebble is done with it need not wait for a writer's WAL sync.
	r.store.snapshots.Add(-1)
	return err
}

// BlockHeader validates the completion's format, identity and configured bounds.
// It reads no bodies or indexes and makes no payload-integrity or canonicality
// claim. Transaction, Block and BlockSignatures perform stronger checks.
func (r *ReadSnapshot) BlockHeader(id BlockID) (BlockHeader, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.db == nil {
		return BlockHeader{}, ErrClosed
	}
	c, err := readCompletion(r.db, id, r.store.limits)
	if err != nil {
		return BlockHeader{}, err
	}
	return BlockHeader{
		ID: c.block.ID, ParentSlot: c.block.ParentSlot,
		PreviousBlockhash: c.block.PreviousBlockhash, Bankhash: c.block.Bankhash,
		ParentBankhash: c.block.ParentBankhash, CaptureVersion: c.block.CaptureVersion,
		TransactionCount: c.count,
	}, nil
}

// HasBlock reports whether this view holds a completed record of the block. A
// record of another block at the same slot does not count.
func (r *ReadSnapshot) HasBlock(id BlockID) (bool, error) {
	_, err := r.BlockHeader(id)
	if errors.Is(err, pebble.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// Block returns owned records only after validating the complete ordered block.
func (r *ReadSnapshot) Block(id BlockID) (Block, error) {
	return r.BlockContext(context.Background(), id)
}

// BlockContext checks cancellation before scanning and between receipts.
func (r *ReadSnapshot) BlockContext(ctx context.Context, id BlockID) (Block, error) {
	block, _, err := r.BlockWithDigest(ctx, id)
	return block, err
}

// BlockWithDigest returns the content digest only after checking the entire
// ordered block and every signature reference in this snapshot.
func (r *ReadSnapshot) BlockWithDigest(ctx context.Context, id BlockID) (Block, [32]byte, error) {
	block, digest, _, err := r.VerifyBlockDigestOrRead(ctx, id, [32]byte{}, false)
	return block, digest, err
}

// VerifyBlockDigestOrRead validates the entire ordered block and every signature
// reference in this snapshot. When hasExpected is true and the verified content
// digest matches expectedDigest, it skips allocating owned copies of records and
// reports matched=true. Otherwise it returns owned records packed in one slab.
func (r *ReadSnapshot) VerifyBlockDigestOrRead(ctx context.Context, id BlockID, expectedDigest [32]byte, hasExpected bool) (Block, [32]byte, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.db == nil {
		return Block{}, [32]byte{}, false, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return Block{}, [32]byte{}, false, err
	}
	c, err := readCompletion(r.db, id, r.store.limits)
	if err != nil {
		return Block{}, [32]byte{}, false, err
	}
	matched := hasExpected && c.digest == expectedDigest
	c, err = scanBlockCompletion(ctx, r.db, c, r.store.limits, !matched, nil)
	if err != nil {
		return Block{}, [32]byte{}, false, err
	}
	return c.block, c.digest, matched, nil
}

// BlockSignatures validates the same complete block as Block without retaining
// transaction bodies. Signature references alone do not prove block order.
func (r *ReadSnapshot) BlockSignatures(ctx context.Context, id BlockID) ([][64]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.db == nil {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var signatures [][64]byte
	_, err := scanBlock(ctx, r.db, id, r.store.limits, false, func(ref Ref, _ Record, total uint32) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if signatures == nil {
			signatures = make([][64]byte, total)
		}
		signatures[ref.Position] = ref.FirstSignature
		return nil
	})
	if err != nil {
		return nil, err
	}
	return signatures, nil
}

// SignatureRefs returns all bounded candidates, never an arbitrary fork.
// Every candidate must resolve to a matching completion and body in this view.
func (r *ReadSnapshot) SignatureRefs(signature [64]byte) ([]Ref, error) {
	return r.SignatureRefsContext(context.Background(), signature)
}

// SignatureRefsContext checks cancellation during candidate validation.
func (r *ReadSnapshot) SignatureRefsContext(ctx context.Context, signature [64]byte) ([]Ref, error) {
	var refs []Ref
	err := r.signatureCandidates(ctx, signature, nil, validateOnly, func(candidate Candidate, _ Record) {
		refs = append(refs, candidate.Ref)
	})
	if err != nil {
		return nil, err
	}
	return refs, nil
}

// Transaction validates the requested receipt and completion declaration, not
// the presence of unrelated bodies. Block validates the whole block. Both use
// the same immutable payload when successful; neither chooses a canonical fork.
func (r *ReadSnapshot) Transaction(ref Ref) (Record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.db == nil {
		return Record{}, ErrClosed
	}
	record, _, err := readTransactionWithBudget(context.Background(), r.db, ref, r.store.limits, keepRecord, nil, nil)
	return record, err
}

func readCompletion(snapshot *pebble.Snapshot, id BlockID, limits Limits) (completion, error) {
	return readCompletionWithBudget(context.Background(), snapshot, id, limits, nil)
}

func checkReferenceValue(want, value []byte, headerDigest [32]byte) error {
	digest := sha256.Sum256(value)
	if len(want) != 64 || !bytes.Equal(want[:32], digest[:]) || !bytes.Equal(want[32:], headerDigest[:]) {
		return ErrUnavailable
	}
	return nil
}

type refCheck struct {
	sig    [64]byte
	pos    uint32
	digest [32]byte
}

func scanBlock(ctx context.Context, snapshot *pebble.Snapshot, id BlockID, limits Limits, collectRecords bool, visit func(Ref, Record, uint32) error) (completion, error) {
	c, err := readCompletion(snapshot, id, limits)
	if err != nil {
		return c, err
	}
	return scanBlockCompletion(ctx, snapshot, c, limits, collectRecords, visit)
}

func scanBlockCompletion(ctx context.Context, snapshot *pebble.Snapshot, c completion, limits Limits, collectRecords bool, visit func(Ref, Record, uint32) error) (completion, error) {
	id := c.block.ID
	headerTotal := uint64(c.count) * recordHeaderSize
	if c.bytes < headerTotal {
		return c, ErrUnavailable
	}
	var prefixBuf [41]byte
	prefix := writeBlockKey(&prefixBuf, 't', id)
	iter, err := snapshot.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: prefixEnd(prefix)})
	if err != nil {
		return c, err
	}
	h := sha256.New()
	txHash := sha256.New()
	var headerBuf [completionSize]byte
	header := encodeCompletionInto(&headerBuf, c)
	headerDigest := sha256.Sum256(header)
	h.Write(header[:164])
	var refs []refCheck
	if c.count > 0 {
		refs = make([]refCheck, 0, c.count)
	}
	var records []Record
	var slab []byte
	var slabOff int
	if collectRecords && c.count > 0 {
		records = make([]Record, c.count)
		payloadBytes := c.bytes - headerTotal
		if payloadBytes > 0 {
			slab = make([]byte, payloadBytes)
		}
	}
	var count uint32
	var size uint64
	var txDigest [sha256.Size]byte
	for valid := iter.First(); valid; valid = iter.Next() {
		if err := ctx.Err(); err != nil {
			return c, errors.Join(err, iter.Close())
		}
		key, value := iter.Key(), iter.Value()
		if count >= c.count || len(key) != 45 || binary.BigEndian.Uint32(key[41:]) != count || uint64(len(value)) > c.bytes-size {
			return c, errors.Join(ErrUnavailable, iter.Close())
		}
		record, err := viewRecord(value, limits)
		if err != nil {
			return c, errors.Join(err, iter.Close())
		}
		txHash.Reset()
		txHash.Write(value)
		txHash.Sum(txDigest[:0])
		h.Write(value)
		refs = append(refs, refCheck{sig: record.FirstSignature, pos: count, digest: txDigest})
		if collectRecords {
			txLen, metaLen := len(record.Transaction), len(record.Metadata)
			if slabOff+txLen+metaLen > len(slab) {
				return c, errors.Join(ErrUnavailable, iter.Close())
			}
			txCopy := slab[slabOff : slabOff+txLen : slabOff+txLen]
			copy(txCopy, record.Transaction)
			slabOff += txLen
			metaCopy := slab[slabOff : slabOff+metaLen : slabOff+metaLen]
			copy(metaCopy, record.Metadata)
			slabOff += metaLen
			records[count] = Record{FirstSignature: record.FirstSignature, Transaction: txCopy, Metadata: metaCopy}
		} else if visit != nil {
			ref := Ref{Block: id, Position: count, FirstSignature: record.FirstSignature}
			if err := visit(ref, record, c.count); err != nil {
				return c, errors.Join(err, iter.Close())
			}
		}
		count++
		size += uint64(len(value))
	}
	if err := errors.Join(iter.Error(), iter.Close()); err != nil {
		return c, err
	}
	var gotDigest [sha256.Size]byte
	h.Sum(gotDigest[:0])
	if count != c.count || size != c.bytes || gotDigest != c.digest {
		return c, ErrUnavailable
	}
	if len(refs) > 0 {
		slices.SortFunc(refs, func(a, b refCheck) int {
			if d := bytes.Compare(a.sig[:], b.sig[:]); d != 0 {
				return d
			}
			return cmp.Compare(a.pos, b.pos)
		})
		// refs are sorted ascending and every key must exist in a healthy block.
		// SeekGE avoids per-key bloom filter block reads and lets Pebble advance
		// linearly across sorted signature keys via trySeekUsingNext.
		sIter, err := snapshot.NewIter(&pebble.IterOptions{
			LowerBound: []byte{'s'},
			UpperBound: []byte{'t'},
		})
		if err != nil {
			return c, err
		}
		var keyBuf [109]byte
		keyBuf[0] = 's'
		binary.BigEndian.PutUint64(keyBuf[65:73], id.Slot)
		copy(keyBuf[73:105], id.Blockhash[:])
		for i := range refs {
			if err := ctx.Err(); err != nil {
				return c, errors.Join(err, sIter.Close())
			}
			copy(keyBuf[1:65], refs[i].sig[:])
			binary.BigEndian.PutUint32(keyBuf[105:109], refs[i].pos)
			if !sIter.SeekGE(keyBuf[:]) || !bytes.Equal(sIter.Key(), keyBuf[:]) {
				return c, errors.Join(ErrUnavailable, sIter.Error(), sIter.Close())
			}
			want := sIter.Value()
			if len(want) != 64 || !bytes.Equal(want[:32], refs[i].digest[:]) || !bytes.Equal(want[32:], headerDigest[:]) {
				return c, errors.Join(ErrUnavailable, sIter.Error(), sIter.Close())
			}
		}
		if err := errors.Join(sIter.Error(), sIter.Close()); err != nil {
			return c, err
		}
	}
	if collectRecords {
		c.block.Records = records
	}
	return c, nil
}

// PruneBefore removes at most maxBlocks complete blocks below slot. maxBlocks
// must be 1..64; callers repeat bounded calls. Each block is deleted atomically,
// with the writer gate and internal snapshot released between blocks. External
// snapshots may retain older complete blocks and delay physical reclamation.
func (s *Store) PruneBefore(slot uint64, maxBlocks uint32) (uint32, error) {
	if maxBlocks == 0 || maxBlocks > 64 {
		return 0, ErrLimit
	}
	var removed uint32
	for removed < maxBlocks {
		s.mu.Lock()
		done, err := s.pruneOneLocked(slot)
		s.mu.Unlock()
		if err != nil {
			return removed, err
		}
		if !done {
			break
		}
		removed++
	}
	return removed, nil
}

func (s *Store) pruneOneLocked(slot uint64) (bool, error) {
	if err := s.ready(); err != nil {
		return false, err
	}
	// The exclusive upper bound avoids slot+1 overflow, including MaxUint64.
	upper := binary.BigEndian.AppendUint64([]byte{'c'}, slot)
	batch := s.db.NewBatch()
	defer batch.Close()
	freed, _, err := s.stageFirstLocked(batch, upper)
	if err != nil || freed == 0 {
		return false, err
	}
	err = s.commitLocked(batch, s.blocks-1, s.bytes-freed)
	return err == nil, err
}

// stageFirstLocked stages one complete deletion. Retention (nil upper) also
// needs the next oldest slot: two fork candidates can share the same slot.
func (s *Store) stageFirstLocked(batch *pebble.Batch, upper []byte) (freed, next uint64, err error) {
	retaining := upper == nil
	if retaining {
		upper = []byte{'d'}
	}
	snapshot := s.db.NewSnapshot()
	defer func() { err = errors.Join(err, snapshot.Close()) }()
	iter, err := snapshot.NewIter(&pebble.IterOptions{LowerBound: []byte{'c'}, UpperBound: upper})
	if err != nil {
		return 0, 0, err
	}
	if !iter.First() {
		return 0, 0, errors.Join(iter.Error(), iter.Close())
	}
	c, err := completionAt(iter, s.limits)
	if err == nil && retaining && s.blocks > 1 {
		if !iter.Next() {
			return 0, 0, errors.Join(ErrUnavailable, iter.Error(), iter.Close())
		}
		var successor completion
		successor, err = completionAt(iter, s.limits)
		next = successor.block.ID.Slot
	}
	if err = errors.Join(err, iter.Close()); err != nil {
		return 0, 0, err
	}
	freed = completionBytes(c)
	if s.blocks == 0 || freed > s.bytes {
		return 0, 0, ErrUnavailable
	}
	deleteBytes := 12 + uint64(c.count)*(deleteSize(45)+deleteSize(109)) + deleteSize(41)
	if deleteBytes > s.limits.MaxBatchBytes {
		return 0, 0, ErrLimit
	}
	if err := s.checkDiskSpace(); err != nil {
		return 0, 0, err
	}
	_, err = scanBlock(context.Background(), snapshot, c.block.ID, s.limits, false, func(ref Ref, _ Record, _ uint32) error {
		if err := batch.Delete(transactionKey(ref.Block, ref.Position), nil); err != nil {
			return err
		}
		return batch.Delete(signatureKey(ref), nil)
	})
	if err == nil {
		err = batch.Delete(blockKey('c', c.block.ID), nil)
	}
	if err == nil && uint64(batch.Len()) > s.limits.MaxBatchBytes {
		err = ErrLimit
	}
	return freed, next, err
}

// Close refuses to close the engine while snapshots are outstanding. It never
// waits for their owners, and repeated successful closes are harmless.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.publish <- struct{}{}
	defer func() { <-s.publish }()
	if s.closed {
		return nil
	}
	if s.snapshots.Load() != 0 {
		return ErrSnapshotsOpen
	}
	s.closed = true
	var snapErr error
	if s.current != nil {
		snapErr = s.current.release()
		s.current = nil
	}
	return errors.Join(snapErr, s.db.Close(), s.lock.Close())
}
