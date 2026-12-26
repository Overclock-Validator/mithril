package snapshot

import (
	"archive/tar"
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/base58"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/Overclock-Validator/mithril/pkg/util"
	"github.com/gagliardetto/solana-go"
	"github.com/klauspost/compress/zstd"
)

const (
	snapshotVersionContent   = "1.2.0"
	defaultIncrChunkBytes    = int64(8 << 20)
	defaultFullReadWorkers   = 2
	maxPooledTarFileBytes    = 16 << 20
	appendVecRecordHeaderLen = 136
)

// SnapshotWriteOptions controls CPU, concurrency, I/O pacing, and fold-yielding
// for background snapshot archive generation.
type SnapshotWriteOptions struct {
	ZstdConcurrency       int
	ZstdLevel             zstd.EncoderLevel
	ReadWorkers           int
	IncrementalChunkBytes int64
	// MaxWriteBytesPerSec limits raw tar stream throughput (bytes/sec) when > 0
	// so snapshot I/O leaves NVMe headroom for replay & folds.
	MaxWriteBytesPerSec int64
	// IsFoldBusy, when set, pauses background snapshot reads/writes briefly while
	// CommitBatch is actively writing/syncing a fold segment or committing Pebble.
	IsFoldBusy func() bool
}

// SnapshotBuildSpec describes all inputs required to write one self-consistent
// full or incremental snapshot archive at Manifest.Bank.Slot.
type SnapshotBuildSpec struct {
	Manifest            *SnapshotManifest
	StatusCache         []txstatus.SnapshotSlotDelta
	Boundary            *accountsdb.SnapshotBoundary
	OutputDir           string
	IncrementalBaseSlot uint64
	IsIncremental       bool
	Options             SnapshotWriteOptions
}

var (
	snapshotWriterBeforeAccountsHookForTest func()
	snapshotWriterBetweenFilesHookForTest   func(filesWritten int)
)

// SnapshotWriteStats summarizes timing, size, and content counts for a written archive.
type SnapshotWriteStats struct {
	Path            string
	Hash            string
	Slot            uint64
	BaseSlot        uint64
	IsIncremental   bool
	RawPayloadBytes int64
	ArchiveBytes    int64
	AccountFiles    int
	AccountsWritten int64
	SparseRepacked  int
	FoldYields      int64
	Duration        time.Duration
}

// WriteSnapshotArchive publishes a .tar.zst snapshot via a temporary file and rename.
func WriteSnapshotArchive(ctx context.Context, spec SnapshotBuildSpec) (*SnapshotWriteStats, error) {
	started := time.Now()
	if ctx == nil {
		ctx = context.Background()
	}
	if spec.Manifest == nil || spec.Manifest.Bank == nil {
		return nil, fmt.Errorf("snapshot writer: manifest or bank is nil")
	}
	if spec.Boundary == nil {
		return nil, fmt.Errorf("snapshot writer: boundary is nil")
	}
	if spec.OutputDir == "" {
		return nil, fmt.Errorf("snapshot writer: OutputDir is empty")
	}
	slot := spec.Manifest.Bank.Slot
	isIncr := spec.IsIncremental || spec.IncrementalBaseSlot > 0
	if spec.Boundary.ThroughSlot != slot || spec.Boundary.BaseSlot != spec.IncrementalBaseSlot {
		return nil, fmt.Errorf("snapshot writer: pinned range (%d,%d] does not match requested range (%d,%d]", spec.Boundary.BaseSlot, spec.Boundary.ThroughSlot, spec.IncrementalBaseSlot, slot)
	}
	if p := spec.Manifest.BankIncrementalSnapshotPersistence; p != nil {
		if !isIncr || p.FullSlot != spec.IncrementalBaseSlot {
			return nil, fmt.Errorf("snapshot writer: manifest base slot %d does not match requested snapshot", p.FullSlot)
		}
		if p.IncrementalCapitalization != spec.Manifest.Bank.Capitalization {
			return nil, fmt.Errorf("snapshot writer: incremental capitalization %d does not match bank capitalization %d", p.IncrementalCapitalization, spec.Manifest.Bank.Capitalization)
		}
	} else if spec.IsIncremental && spec.IncrementalBaseSlot == 0 {
		return nil, fmt.Errorf("snapshot writer: incremental snapshot requires non-zero IncrementalBaseSlot or BankIncrementalSnapshotPersistence")
	}
	if isIncr && slot <= spec.IncrementalBaseSlot {
		return nil, fmt.Errorf("snapshot writer: slot %d must exceed IncrementalBaseSlot %d", slot, spec.IncrementalBaseSlot)
	}
	if err := os.MkdirAll(spec.OutputDir, 0o755); err != nil {
		return nil, fmt.Errorf("snapshot writer: mkdir %s: %w", spec.OutputDir, err)
	}

	manifestBytes, err := spec.Manifest.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("snapshot writer: encode manifest: %w", err)
	}

	opts := normalizeWriteOptions(spec.Options, isIncr)

	prefix := "snapshot"
	if isIncr {
		prefix = "incremental-snapshot"
	}
	tmpFile, err := os.CreateTemp(spec.OutputDir, fmt.Sprintf(".%s-%d-*.tar.zst.partial", prefix, slot))
	if err != nil {
		return nil, fmt.Errorf("snapshot writer: create temp archive: %w", err)
	}
	tmpPath := tmpFile.Name()
	keepTmp := false
	defer func() {
		if !keepTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	sinkOut := newArchiveSinkWriter(tmpFile)
	bw := bufio.NewWriterSize(sinkOut, 1<<20)
	var archiveCount countingWriter
	sink := io.MultiWriter(bw, &archiveCount)
	// The compressed digest is a filename fallback, not a state commitment.
	var archiveHash hash.Hash
	var hashStr string
	var stateHash [32]byte
	if isIncr && spec.Manifest.BankIncrementalSnapshotPersistence != nil && spec.Manifest.BankIncrementalSnapshotPersistence.IncrementalHash != ([32]byte{}) {
		stateHash = [32]byte(spec.Manifest.BankIncrementalSnapshotPersistence.IncrementalHash)
	} else {
		stateHash = ManifestSnapshotHash(spec.Manifest)
	}
	if stateHash != ([32]byte{}) {
		hashStr = base58.Encode(stateHash[:])
	} else {
		archiveHash = sha256.New()
		sink = io.MultiWriter(sink, archiveHash)
	}

	zw, err := newMultiFrameZstdWriter(sink, opts.ZstdLevel, opts.ZstdConcurrency)
	if err != nil {
		tmpFile.Close()
		return nil, fmt.Errorf("snapshot writer: create zstd encoder: %w", err)
	}
	tw := tar.NewWriter(zw)

	pacer := newWritePacer(opts.MaxWriteBytesPerSec, opts.IsFoldBusy)
	var rawBytes int64

	const pacedHeaderChunk = 256 << 10
	pw := &pacedChunkWriter{ctx: ctx, dst: tw, pacer: pacer, chunk: pacedHeaderChunk}

	writeHeader := func(name string, size int64) error {
		if err := pacer.waitFold(ctx); err != nil {
			return err
		}
		if err := tw.WriteHeader(&tar.Header{
			Name:   name,
			Mode:   0o644,
			Size:   size,
			Format: tar.FormatGNU,
		}); err != nil {
			return fmt.Errorf("snapshot writer: tar header %s: %w", name, err)
		}
		rawBytes += size
		return nil
	}
	writeRawMember := func(name string, payload []byte) error {
		if err := writeHeader(name, int64(len(payload))); err != nil {
			return err
		}
		if _, err := pw.Write(payload); err != nil {
			return fmt.Errorf("snapshot writer: tar body %s: %w", name, err)
		}
		return nil
	}

	if err := writeRawMember("version", []byte(snapshotVersionContent)); err != nil {
		_ = tw.Close()
		_ = zw.Close()
		_ = tmpFile.Close()
		return nil, err
	}
	if err = writeHeader(agaveStatusCacheArchiveMember, txstatus.AgaveSnapshotSize(spec.StatusCache)); err == nil {
		err = txstatus.WriteAgaveSnapshot(pw, spec.StatusCache)
	}
	if err != nil {
		_ = tw.Close()
		_ = zw.Close()
		_ = tmpFile.Close()
		return nil, fmt.Errorf("snapshot writer: status_cache: %w", err)
	}
	manifestMember := fmt.Sprintf("snapshots/%d/%d", slot, slot)
	if err := writeRawMember(manifestMember, manifestBytes); err != nil {
		_ = tw.Close()
		_ = zw.Close()
		_ = tmpFile.Close()
		return nil, err
	}
	// Release large metadata structures before streaming hundreds of GiB of accounts
	// so concurrent replay GC cycles do not repeatedly scan them.
	manifestBytes = nil
	spec.Manifest = nil
	spec.StatusCache = nil

	var filesWritten int
	var acctsWritten int64
	var sparseRepacked int
	if snapshotWriterBeforeAccountsHookForTest != nil {
		snapshotWriterBeforeAccountsHookForTest()
	}

	if isIncr {
		filesWritten, acctsWritten, err = writeIncrementalAccounts(ctx, tw, slot, spec.IncrementalBaseSlot, spec.Boundary, opts, pacer, &rawBytes)
	} else {
		filesWritten, sparseRepacked, err = writeFullAccounts(ctx, tw, spec.Boundary, opts, pacer, &rawBytes)
	}
	if err != nil {
		_ = tw.Close()
		_ = zw.Close()
		_ = tmpFile.Close()
		return nil, err
	}

	if err := ctx.Err(); err != nil {
		_ = tw.Close()
		_ = zw.Close()
		_ = tmpFile.Close()
		return nil, err
	}
	if err := tw.Close(); err != nil {
		_ = zw.Close()
		_ = tmpFile.Close()
		return nil, fmt.Errorf("snapshot writer: close tar: %w", err)
	}
	if err := zw.Close(); err != nil {
		_ = tmpFile.Close()
		return nil, fmt.Errorf("snapshot writer: close zstd: %w", err)
	}
	if err := bw.Flush(); err != nil {
		_ = tmpFile.Close()
		return nil, fmt.Errorf("snapshot writer: flush file: %w", err)
	}
	if err := tmpFile.Chmod(0o644); err != nil {
		_ = tmpFile.Close()
		return nil, fmt.Errorf("snapshot writer: chmod archive: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return nil, fmt.Errorf("snapshot writer: sync archive: %w", err)
	}
	sinkOut.FlushAndEvict()
	if err := tmpFile.Close(); err != nil {
		return nil, fmt.Errorf("snapshot writer: close archive: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if archiveHash != nil {
		hashStr = base58.Encode(archiveHash.Sum(nil))
	}
	var finalName string
	if isIncr {
		finalName = fmt.Sprintf("incremental-snapshot-%d-%d-%s.tar.zst", spec.IncrementalBaseSlot, slot, hashStr)
	} else {
		finalName = fmt.Sprintf("snapshot-%d-%s.tar.zst", slot, hashStr)
	}
	finalPath := filepath.Join(spec.OutputDir, finalName)
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return nil, fmt.Errorf("snapshot writer: rename %s -> %s: %w", tmpPath, finalPath, err)
	}
	keepTmp = true
	if err := syncDir(spec.OutputDir); err != nil {
		return nil, fmt.Errorf("snapshot writer: sync output dir %s: %w", spec.OutputDir, err)
	}

	return &SnapshotWriteStats{
		Path:            finalPath,
		Hash:            hashStr,
		Slot:            slot,
		BaseSlot:        spec.IncrementalBaseSlot,
		IsIncremental:   isIncr,
		RawPayloadBytes: rawBytes,
		ArchiveBytes:    archiveCount.n,
		AccountFiles:    filesWritten,
		AccountsWritten: acctsWritten,
		SparseRepacked:  sparseRepacked,
		FoldYields:      pacer.yields.Load(),
		Duration:        time.Since(started),
	}, nil
}

func normalizeWriteOptions(opts SnapshotWriteOptions, isIncr bool) SnapshotWriteOptions {
	if opts.ZstdConcurrency <= 0 {
		if isIncr {
			opts.ZstdConcurrency = 1
		} else {
			opts.ZstdConcurrency = 2
		}
	}
	if opts.ZstdLevel == 0 {
		opts.ZstdLevel = zstd.SpeedFastest
	}
	if opts.ReadWorkers <= 0 {
		opts.ReadWorkers = defaultFullReadWorkers
	}
	if opts.IncrementalChunkBytes <= 0 {
		opts.IncrementalChunkBytes = defaultIncrChunkBytes
	}
	return opts
}

// Fold records are requested in offset order. Read through skipped records and
// alignment gaps so the checksum covers the same bytes as the original commit.
type foldReader struct {
	*bufio.Reader
	pos int64
}

func (r *foldReader) readAt(p []byte, off int64) (int, error) {
	if off < r.pos || int64(int(off-r.pos)) != off-r.pos {
		return 0, fmt.Errorf("invalid fold offset %d after %d", off, r.pos)
	}
	if _, err := r.Discard(int(off - r.pos)); err != nil {
		return 0, err
	}
	n, err := io.ReadFull(r.Reader, p)
	r.pos = off + int64(n)
	return n, err
}

func writeIncrementalAccounts(
	ctx context.Context,
	tw *tar.Writer,
	throughSlot uint64,
	baseSlot uint64,
	boundary *accountsdb.SnapshotBoundary,
	opts SnapshotWriteOptions,
	pacer *writePacer,
	rawBytes *int64,
) (int, int64, error) {
	type fileOffsetPubkey struct {
		offset uint64
		pubkey solana.PublicKey
	}
	// CommitBatch writes one record per key in offset order. Walk the pinned
	// sequence newest first so winners are already ordered within each file.
	// Estimate initial dedup map capacity from manifest file sizes (~80B/record)
	// to avoid repeated 32-byte key map rehashes during live incremental export.
	var estRecords int
	for _, f := range boundary.Files {
		if f.ManifestPath != "" {
			if fi, serr := os.Stat(f.ManifestPath); serr == nil && fi.Size() > 128 {
				estRecords += int(fi.Size() / 80)
			}
		}
	}
	if boundary.StartFileID == 0 && len(boundary.Files) > 0 {
		return 0, 0, fmt.Errorf("snapshot writer: incremental boundary requires non-zero StartFileID")
	}
	seen := make(map[[32]byte]struct{}, estRecords)
	byFile := make([][]fileOffsetPubkey, len(boundary.Files))
	paths := make([]int, 0, len(boundary.Files))
	var newerSeq uint64
	for fi := len(boundary.Files) - 1; fi >= 0; fi-- {
		f := boundary.Files[fi]
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		if f.ManifestPath == "" {
			return 0, 0, fmt.Errorf("snapshot writer: incremental source %s lacks manifest", f.Path)
		}
		var recIdx int
		var fileEntries []fileOffsetPubkey
		var headerSeq uint64
		err := accountsdb.VisitSegmentManifestWithHeader(f.ManifestPath, func(man accountsdb.ManifestHeader) error {
			if man.Kind != accountsdb.ManifestKindFold || man.BatchSeq == 0 || (newerSeq != 0 && man.BatchSeq != newerSeq-1) ||
				man.FileId != f.FileId || man.ThroughSlot != f.Slot || man.DataCRC != f.DataCRC || int64(man.DataLen) != f.ExpectedSize {
				return fmt.Errorf("snapshot writer: inconsistent fold manifest %s", f.ManifestPath)
			}
			headerSeq = man.BatchSeq
			return nil
		}, func(r accountsdb.ManifestRecord) error {
			if recIdx&4095 == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			recIdx++
			if r.OwnerSlot > 0 && r.OwnerSlot <= baseSlot {
				return nil
			}
			if _, ok := seen[r.Pubkey]; ok {
				return nil
			}
			fileEntries = append(fileEntries, fileOffsetPubkey{offset: r.Offset, pubkey: r.Pubkey})
			return nil
		})
		if err != nil {
			return 0, 0, fmt.Errorf("snapshot writer: read manifest %s: %w", f.ManifestPath, err)
		}
		newerSeq = headerSeq
		if len(fileEntries) > 0 {
			for i := range fileEntries {
				seen[fileEntries[i].pubkey] = struct{}{}
			}
			byFile[fi] = fileEntries
			paths = append(paths, fi)
		}
	}
	if len(paths) == 0 {
		return 0, 0, ctx.Err()
	}
	sort.Slice(paths, func(i, j int) bool { return boundary.Files[paths[i]].Path < boundary.Files[paths[j]].Path })

	chunkLimit := int(min(opts.IncrementalChunkBytes, maxAppendVecTarBytes))
	if chunkLimit <= 0 {
		chunkLimit = int(defaultIncrChunkBytes)
	}
	chunkBuf := make([]byte, 0, min(chunkLimit, int(defaultIncrChunkBytes)))
	var hdr [appendVecRecordHeaderLen]byte
	synthID := boundary.StartFileID
	if synthID == 0 && len(paths) > 0 {
		return 0, 0, fmt.Errorf("snapshot writer: incremental boundary requires non-zero StartFileID")
	}
	var acctsWritten int64
	filesWritten := 0

	flushChunk := func() error {
		if len(chunkBuf) == 0 {
			return nil
		}
		if int64(len(chunkBuf)) > maxAppendVecTarBytes {
			return fmt.Errorf("snapshot writer: incremental chunk size %d exceeds max member size %d", len(chunkBuf), maxAppendVecTarBytes)
		}
		if err := pacer.wait(ctx, int64(len(chunkBuf))); err != nil {
			return err
		}
		if synthID == math.MaxUint64 {
			return fmt.Errorf("snapshot writer: incremental file ID space exhausted")
		}
		name := fmt.Sprintf("accounts/%d.%d", throughSlot, synthID)
		synthID++
		if err := tw.WriteHeader(&tar.Header{
			Name:   name,
			Mode:   0o644,
			Size:   int64(len(chunkBuf)),
			Format: tar.FormatGNU,
		}); err != nil {
			return fmt.Errorf("snapshot writer: tar header %s: %w", name, err)
		}
		if _, err := tw.Write(chunkBuf); err != nil {
			return fmt.Errorf("snapshot writer: tar body %s: %w", name, err)
		}
		*rawBytes += int64(len(chunkBuf))
		filesWritten++
		chunkBuf = chunkBuf[:0]
		return nil
	}

	var recScratch []byte
	stream := &foldReader{Reader: bufio.NewReaderSize(nil, 256<<10)}
	checksum := crc32.NewIEEE()
	for _, fi := range paths {
		src := boundary.Files[fi]
		p := src.Path
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		if err := pacer.waitFold(ctx); err != nil {
			return 0, 0, err
		}
		f, err := os.Open(p)
		if err != nil {
			return 0, 0, fmt.Errorf("snapshot writer: open %s: %w", p, err)
		}
		hintSequentialRead(f)
		checksum.Reset()
		stream.Reset(io.TeeReader(f, checksum))
		stream.pos = 0
		items := byFile[fi]
		for i, item := range items {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					f.Close()
					return 0, 0, err
				}
			}
			rec, rerr := readAlignedAppendVecRecordInto(stream.readAt, item.offset, item.pubkey, &hdr, &recScratch)
			if rerr != nil {
				f.Close()
				return 0, 0, fmt.Errorf("snapshot writer: read %s@%d: %w", p, item.offset, rerr)
			}
			if int64(len(rec)) > maxAppendVecTarBytes {
				f.Close()
				return 0, 0, fmt.Errorf("snapshot writer: record size %d exceeds max member size %d", len(rec), maxAppendVecTarBytes)
			}
			if len(chunkBuf) > 0 && len(chunkBuf)+len(rec) > chunkLimit {
				if err := flushChunk(); err != nil {
					f.Close()
					return 0, 0, err
				}
			}
			chunkBuf = append(chunkBuf, rec...)
			acctsWritten++
		}
		tail, err := io.Copy(io.Discard, stream.Reader)
		if src.Slot+125 < throughSlot {
			dropCleanReadPages(f, 0, src.ExpectedSize)
		}
		f.Close()
		if err != nil {
			return 0, 0, fmt.Errorf("snapshot writer: finish fold %s: %w", p, err)
		}
		if stream.pos+tail != src.ExpectedSize || checksum.Sum32() != src.DataCRC {
			return 0, 0, fmt.Errorf("snapshot writer: fold size or CRC32 mismatch: %s", p)
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	if err := flushChunk(); err != nil {
		return 0, 0, err
	}
	return filesWritten, acctsWritten, nil
}

func writeFullAccounts(
	ctx context.Context,
	tw *tar.Writer,
	boundary *accountsdb.SnapshotBoundary,
	opts SnapshotWriteOptions,
	pacer *writePacer,
	rawBytes *int64,
) (filesWritten int, sparseRepacked int, err error) {
	type readResult struct {
		data        []byte
		pool        *[]byte
		streamLarge bool
		err         error
	}
	type pipeEntry struct {
		src           accountsdb.AppendVecSourceFile
		streamedLarge bool
		done          chan readResult
	}

	// Power-of-2 size-class pools prevent mixed AppendVec sizes from repeatedly
	// discarding undersized buffers and churning large allocations during replay.
	sizeClasses := [...]int{64 << 10, 256 << 10, 1 << 20, 4 << 20, maxPooledTarFileBytes}
	var classPools [len(sizeClasses)]sync.Pool
	classIndex := func(n int) int {
		for i, c := range sizeClasses {
			if n <= c {
				return i
			}
		}
		return -1
	}
	getBuf := func(need int) *[]byte {
		if idx := classIndex(need); idx >= 0 {
			if v := classPools[idx].Get(); v != nil {
				bp := v.(*[]byte)
				if cap(*bp) >= need {
					*bp = (*bp)[:need]
					return bp
				}
			}
			b := make([]byte, need, sizeClasses[idx])
			return &b
		}
		b := make([]byte, need)
		return &b
	}
	putBuf := func(bp *[]byte) {
		if bp == nil || cap(*bp) > maxPooledTarFileBytes {
			return
		}
		if idx := classIndex(cap(*bp)); idx >= 0 && cap(*bp) == sizeClasses[idx] {
			*bp = (*bp)[:0]
			classPools[idx].Put(bp)
		}
	}

	dropColdAfterRead := func(f *os.File, src accountsdb.AppendVecSourceFile, off, n int64) {
		// Only drop clean pages for older cold/bootstrap files so active recent
		// fold segments stay hot in page cache for concurrent replay.
		if src.Slot+125 < boundary.ThroughSlot {
			dropCleanReadPages(f, off, n)
		}
	}

	readFilePayload := func(pCtx context.Context, src accountsdb.AppendVecSourceFile) readResult {
		if err := pacer.waitFold(pCtx); err != nil {
			return readResult{err: err}
		}
		if !src.IsSparse {
			f, oerr := os.Open(src.Path)
			if oerr != nil {
				return readResult{err: oerr}
			}
			defer f.Close()
			hintSequentialRead(f)
			fi, serr := f.Stat()
			if serr != nil {
				return readResult{err: serr}
			}
			if fi.Size() > maxAppendVecTarBytes {
				return readResult{err: fmt.Errorf("file size %d exceeds max member size %d", fi.Size(), maxAppendVecTarBytes)}
			}
			if src.ExpectedSize > 0 && fi.Size() != src.ExpectedSize {
				return readResult{err: fmt.Errorf("size mismatch: expected %d, actual %d", src.ExpectedSize, fi.Size())}
			}
			if fi.Size() > maxPooledTarFileBytes {
				return readResult{streamLarge: true}
			}
			sz := int(fi.Size())
			if sz == 0 {
				if src.DataCRC != 0 {
					return readResult{err: fmt.Errorf("file is empty but expected CRC32 0x%08x", src.DataCRC)}
				}
				return readResult{}
			}
			bp := getBuf(sz)
			if _, rerr := io.ReadFull(f, (*bp)[:sz]); rerr != nil {
				putBuf(bp)
				return readResult{err: rerr}
			}
			if src.DataCRC != 0 {
				if gotCRC := crc32.ChecksumIEEE((*bp)[:sz]); gotCRC != src.DataCRC {
					putBuf(bp)
					return readResult{err: fmt.Errorf("CRC32 mismatch: expected 0x%08x, got 0x%08x", src.DataCRC, gotCRC)}
				}
			}
			dropColdAfterRead(f, src, 0, int64(sz))
			return readResult{data: (*bp)[:sz], pool: bp}
		}

		recs, manDataLen, merr := readValidatedSparseRecords(src)
		if merr != nil {
			return readResult{err: merr}
		}
		f, oerr := os.Open(src.Path)
		if oerr != nil {
			return readResult{err: oerr}
		}
		defer f.Close()
		fi, serr := f.Stat()
		if serr != nil {
			return readResult{err: serr}
		}
		if fi.Size() != int64(manDataLen) {
			return readResult{err: fmt.Errorf("sparse data size mismatch for %s (manifest=%d actual=%d)", src.Path, manDataLen, fi.Size())}
		}
		hintSequentialRead(f)
		var hdr [appendVecRecordHeaderLen]byte
		var scratch []byte
		bp := getBuf(min(maxPooledTarFileBytes, max(4096, len(recs)*256)))
		out := (*bp)[:0]
		for i, r := range recs {
			if i&255 == 0 {
				if err := pCtx.Err(); err != nil {
					putBuf(bp)
					return readResult{err: err}
				}
			}
			rec, rerr := readAlignedAppendVecRecordInto(f.ReadAt, r.offset, r.pubkey, &hdr, &scratch)
			if rerr != nil {
				putBuf(bp)
				return readResult{err: rerr}
			}
			if int64(len(out))+int64(len(rec)) > maxAppendVecTarBytes {
				putBuf(bp)
				return readResult{err: fmt.Errorf("repacked sparse size exceeds max member size %d", maxAppendVecTarBytes)}
			}
			out = append(out, rec...)
		}
		dropColdAfterRead(f, src, 0, fi.Size())
		*bp = out
		return readResult{data: out, pool: bp}
	}

	dirCache := newAppendVecDirCache()
	defer dirCache.Close()

	var copyBuf [256 << 10]byte
	var tarHdr tar.Header
	var nameBuf [64]byte
	const fadviseBatchBytes = 4 << 20
	const minFadviseFileBytes = 64 << 10
	streamLargeNonSparse := func(src accountsdb.AppendVecSourceFile) error {
		st, oerr := dirCache.OpenAndStat(src.Path)
		if oerr != nil {
			return fmt.Errorf("snapshot writer: open %s: %w", src.Path, oerr)
		}
		size := st.size
		if src.ExpectedSize > 0 && size != src.ExpectedSize {
			st.Close()
			return fmt.Errorf("snapshot writer: %s size mismatch: expected %d, actual %d", src.Path, src.ExpectedSize, size)
		}
		if size == 0 {
			st.Close()
			if src.DataCRC != 0 {
				return fmt.Errorf("snapshot writer: %s is empty but expected CRC32 0x%08x", src.Path, src.DataCRC)
			}
			return nil
		}
		if size > maxAppendVecTarBytes {
			st.Close()
			return fmt.Errorf("snapshot writer: %s size %d exceeds max member size %d", src.Path, size, maxAppendVecTarBytes)
		}
		if size > int64(len(copyBuf)) {
			st.HintSequential()
		}
		nb := append(nameBuf[:0], "accounts/"...)
		nb = strconv.AppendUint(nb, src.Slot, 10)
		nb = append(nb, '.')
		nb = strconv.AppendUint(nb, src.FileId, 10)
		tarHdr = tar.Header{
			Name:   string(nb),
			Mode:   0o644,
			Size:   size,
			Format: tar.FormatGNU,
		}
		if herr := tw.WriteHeader(&tarHdr); herr != nil {
			st.Close()
			return herr
		}
		var crcHash io.Writer
		var ieee interface{ Sum32() uint32 }
		if src.DataCRC != 0 {
			h := crc32.NewIEEE()
			crcHash = h
			ieee = h
		}
		var written int64
		var droppedUpTo int64
		for written < size {
			toRead := int(min(int64(len(copyBuf)), size-written))
			if err := pacer.wait(ctx, int64(toRead)); err != nil {
				st.Close()
				return err
			}
			n, rerr := st.ReadFull(copyBuf[:toRead])
			if rerr != nil {
				st.Close()
				return fmt.Errorf("snapshot writer: stream %s: %w", src.Path, rerr)
			}
			if crcHash != nil {
				_, _ = crcHash.Write(copyBuf[:n])
			}
			if _, werr := tw.Write(copyBuf[:n]); werr != nil {
				st.Close()
				return werr
			}
			written += int64(n)
			if src.Slot+125 < boundary.ThroughSlot && size >= minFadviseFileBytes && written-droppedUpTo >= fadviseBatchBytes {
				st.DropPages(droppedUpTo, written-droppedUpTo)
				droppedUpTo = written
			}
		}
		if src.Slot+125 < boundary.ThroughSlot && size >= minFadviseFileBytes && written > droppedUpTo {
			st.DropPages(droppedUpTo, written-droppedUpTo)
		}
		st.Close()
		if ieee != nil && ieee.Sum32() != src.DataCRC {
			return fmt.Errorf("snapshot writer: %s CRC32 mismatch: expected 0x%08x, got 0x%08x", src.Path, src.DataCRC, ieee.Sum32())
		}
		*rawBytes += size
		filesWritten++
		return nil
	}

	// Single-worker fused path: avoids spawning producer + reader goroutines,
	// extra locked OS threads, buffer pools, and per-file channel handoffs.
	if opts.ReadWorkers <= 1 {
		for i, n := 0, boundary.FileCount(); i < n; i++ {
			if err := ctx.Err(); err != nil {
				return 0, 0, err
			}
			src := boundary.FileAt(i)
			if src.Size == 0 && !src.IsSparse && src.ExpectedSize == 0 && src.DataCRC == 0 {
				continue
			}
			if src.IsSparse {
				sparseRepacked++
				nBytes, serr := streamLargeSparseFile(ctx, tw, src, boundary.ThroughSlot, pacer)
				if serr != nil {
					return 0, 0, serr
				}
				if nBytes > 0 {
					*rawBytes += nBytes
					filesWritten++
				}
			} else {
				if serr := streamLargeNonSparse(src); serr != nil {
					return 0, 0, serr
				}
			}
			if snapshotWriterBetweenFilesHookForTest != nil {
				snapshotWriterBetweenFilesHookForTest(filesWritten)
			}
		}
		return filesWritten, sparseRepacked, nil
	}

	pipeCtx, cancelPipe := context.WithCancel(ctx)
	defer cancelPipe()

	depth := max(2, opts.ReadWorkers*2)
	pipeCh := make(chan pipeEntry, depth)
	prodErrCh := make(chan error, 1)
	donePool := make(chan chan readResult, depth+opts.ReadWorkers+2)
	type readerJob struct {
		src  accountsdb.AppendVecSourceFile
		done chan readResult
	}
	readJobs := make(chan readerJob, depth)

	var readerWG sync.WaitGroup
	for w := 0; w < opts.ReadWorkers; w++ {
		readerWG.Add(1)
		go func() {
			lowerBackgroundThreadPriority()
			defer readerWG.Done()
			for job := range readJobs {
				if err := pacer.waitFold(pipeCtx); err != nil {
					job.done <- readResult{err: err}
					continue
				}
				job.done <- readFilePayload(pipeCtx, job.src)
			}
		}()
	}

	var prodWG sync.WaitGroup
	prodWG.Add(1)
	go func() {
		defer prodWG.Done()
		defer close(pipeCh)
		defer close(readJobs)
		for i, n := 0, boundary.FileCount(); i < n; i++ {
			if err := pipeCtx.Err(); err != nil {
				prodErrCh <- err
				return
			}
			src := boundary.FileAt(i)
			if src.Size == 0 && !src.IsSparse && src.ExpectedSize == 0 && src.DataCRC == 0 {
				continue
			}
			if src.Size > maxPooledTarFileBytes {
				select {
				case pipeCh <- pipeEntry{src: src, streamedLarge: true}:
				case <-pipeCtx.Done():
					prodErrCh <- pipeCtx.Err()
					return
				}
				continue
			}
			var done chan readResult
			select {
			case done = <-donePool:
			default:
				done = make(chan readResult, 1)
			}
			select {
			case readJobs <- readerJob{src: src, done: done}:
			case <-pipeCtx.Done():
				prodErrCh <- pipeCtx.Err()
				return
			}
			select {
			case pipeCh <- pipeEntry{src: src, done: done}:
			case <-pipeCtx.Done():
				prodErrCh <- pipeCtx.Err()
				return
			}
		}
	}()
	defer func() {
		cancelPipe()
		prodWG.Wait()
		readerWG.Wait()
	}()
	for entry := range pipeCh {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		src := entry.src
		if src.IsSparse {
			sparseRepacked++
		}
		if entry.streamedLarge {
			if src.IsSparse {
				nBytes, serr := streamLargeSparseFile(ctx, tw, src, boundary.ThroughSlot, pacer)
				if serr != nil {
					return 0, 0, serr
				}
				if nBytes > 0 {
					*rawBytes += nBytes
					filesWritten++
				}
			} else {
				if serr := streamLargeNonSparse(src); serr != nil {
					return 0, 0, serr
				}
			}
			if snapshotWriterBetweenFilesHookForTest != nil {
				snapshotWriterBetweenFilesHookForTest(filesWritten)
			}
			continue
		}

		res := <-entry.done
		select {
		case donePool <- entry.done:
		default:
		}
		if res.err != nil {
			if res.pool != nil {
				putBuf(res.pool)
			}
			return 0, 0, fmt.Errorf("snapshot writer: read %s: %w", src.Path, res.err)
		}
		if res.streamLarge {
			if serr := streamLargeNonSparse(src); serr != nil {
				return 0, 0, serr
			}
			if snapshotWriterBetweenFilesHookForTest != nil {
				snapshotWriterBetweenFilesHookForTest(filesWritten)
			}
			continue
		}
		if len(res.data) == 0 {
			if res.pool != nil {
				putBuf(res.pool)
			}
			continue
		}
		if err := pacer.wait(ctx, int64(len(res.data))); err != nil {
			putBuf(res.pool)
			return 0, 0, err
		}
		name := fmt.Sprintf("accounts/%d.%d", src.Slot, src.FileId)
		if err := tw.WriteHeader(&tar.Header{
			Name:   name,
			Mode:   0o644,
			Size:   int64(len(res.data)),
			Format: tar.FormatGNU,
		}); err != nil {
			putBuf(res.pool)
			return 0, 0, err
		}
		_, werr := tw.Write(res.data)
		putBuf(res.pool)
		if werr != nil {
			return 0, 0, werr
		}
		*rawBytes += int64(len(res.data))
		filesWritten++
		if snapshotWriterBetweenFilesHookForTest != nil {
			snapshotWriterBetweenFilesHookForTest(filesWritten)
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	select {
	case perr := <-prodErrCh:
		if perr != nil {
			return 0, 0, perr
		}
	default:
	}
	return filesWritten, sparseRepacked, nil
}

type sparseRec struct {
	offset uint64
	pubkey solana.PublicKey
}

func readValidatedSparseRecords(src accountsdb.AppendVecSourceFile) ([]sparseRec, uint64, error) {
	if src.ManifestPath == "" {
		return nil, 0, fmt.Errorf("snapshot writer: sparse source %s missing manifest path", src.Path)
	}
	if src.DataCRC != 0 {
		return nil, 0, fmt.Errorf("snapshot writer: sparse source %s has unexpected non-zero DataCRC 0x%08x", src.Path, src.DataCRC)
	}
	var hdr accountsdb.ManifestHeader
	var recs []sparseRec
	err := accountsdb.VisitSegmentManifestWithHeader(src.ManifestPath, func(h accountsdb.ManifestHeader) error {
		if h.FileId != src.FileId || h.ThroughSlot != src.Slot {
			return fmt.Errorf("snapshot writer: sparse manifest %s metadata mismatch (slot=%d fileId=%d != want slot=%d fileId=%d)",
				src.ManifestPath, h.ThroughSlot, h.FileId, src.Slot, src.FileId)
		}
		if h.Kind != accountsdb.ManifestKindSparse && !(h.Kind == accountsdb.ManifestKindCompact && h.DataCRC == 0) {
			return fmt.Errorf("snapshot writer: sparse manifest %s has unexpected kind %d (crc=0x%08x)", src.ManifestPath, h.Kind, h.DataCRC)
		}
		if h.DataCRC != 0 {
			return fmt.Errorf("snapshot writer: sparse manifest %s has unexpected non-zero DataCRC 0x%08x", src.ManifestPath, h.DataCRC)
		}
		if src.ExpectedSize > 0 && int64(h.DataLen) != src.ExpectedSize {
			return fmt.Errorf("snapshot writer: sparse manifest %s DataLen %d != expected %d", src.ManifestPath, h.DataLen, src.ExpectedSize)
		}
		hdr = h
		return nil
	}, func(rec accountsdb.ManifestRecord) error {
		recs = append(recs, sparseRec{offset: rec.Offset, pubkey: solana.PublicKey(rec.Pubkey)})
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	sort.Slice(recs, func(i, j int) bool { return recs[i].offset < recs[j].offset })
	return recs, hdr.DataLen, nil
}

func streamLargeSparseFile(ctx context.Context, tw *tar.Writer, src accountsdb.AppendVecSourceFile, throughSlot uint64, pacer *writePacer) (int64, error) {
	recs, manDataLen, err := readValidatedSparseRecords(src)
	if err != nil {
		return 0, err
	}
	f, err := os.Open(src.Path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	fi, serr := f.Stat()
	if serr != nil {
		return 0, serr
	}
	if fi.Size() != int64(manDataLen) {
		return 0, fmt.Errorf("snapshot writer: sparse data size mismatch for %s (manifest=%d actual=%d)", src.Path, manDataLen, fi.Size())
	}
	if len(recs) == 0 {
		return 0, nil
	}
	hintSequentialRead(f)

	var hdr [appendVecRecordHeaderLen]byte
	var packedSize int64
	for i, r := range recs {
		if i&255 == 0 {
			if err := pacer.waitFold(ctx); err != nil {
				return 0, err
			}
		}
		if _, err := f.ReadAt(hdr[:], int64(r.offset)); err != nil {
			return 0, fmt.Errorf("snapshot writer: sparse header %s@%d: %w", src.Path, r.offset, err)
		}
		var gotPK solana.PublicKey
		copy(gotPK[:], hdr[16:48])
		if gotPK != r.pubkey {
			return 0, fmt.Errorf("snapshot writer: sparse header pubkey mismatch %s@%d (manifest=%s disk=%s)", src.Path, r.offset, r.pubkey, gotPK)
		}
		dataLen := binary.LittleEndian.Uint64(hdr[8:16])
		alignedLen := util.AlignUp(dataLen, 8)
		if alignedLen < dataLen || alignedLen > 128<<20 {
			return 0, fmt.Errorf("invalid record dataLen=%d at offset %d", dataLen, r.offset)
		}
		packedSize += int64(appendVecRecordHeaderLen) + int64(alignedLen)
		if packedSize > maxAppendVecTarBytes {
			return 0, fmt.Errorf("snapshot writer: sparse repacked size %d exceeds max member size %d", packedSize, maxAppendVecTarBytes)
		}
	}
	if packedSize == 0 {
		return 0, nil
	}
	name := fmt.Sprintf("accounts/%d.%d", src.Slot, src.FileId)
	if err := tw.WriteHeader(&tar.Header{
		Name:   name,
		Mode:   0o644,
		Size:   packedSize,
		Format: tar.FormatGNU,
	}); err != nil {
		return 0, err
	}

	var scratch []byte
	for _, r := range recs {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		rec, rerr := readAlignedAppendVecRecordInto(f.ReadAt, r.offset, r.pubkey, &hdr, &scratch)
		if rerr != nil {
			return 0, rerr
		}
		if err := pacer.wait(ctx, int64(len(rec))); err != nil {
			return 0, err
		}
		if _, werr := tw.Write(rec); werr != nil {
			return 0, werr
		}
	}
	if src.Slot+125 < throughSlot {
		dropCleanReadPages(f, 0, fi.Size())
	}
	return packedSize, nil
}

func readAlignedAppendVecRecordInto(readAt func([]byte, int64) (int, error), off uint64, expectedPubkey solana.PublicKey, hdr *[appendVecRecordHeaderLen]byte, scratch *[]byte) ([]byte, error) {
	if _, err := readAt(hdr[:], int64(off)); err != nil {
		return nil, err
	}
	if gotPK := solana.PublicKey(hdr[16:48]); gotPK != expectedPubkey {
		return nil, fmt.Errorf("appendvec record pubkey mismatch at offset %d (manifest=%s disk=%s)", off, expectedPubkey, gotPK)
	}
	dataLen := binary.LittleEndian.Uint64(hdr[8:16])
	alignedLen := util.AlignUp(dataLen, 8)
	if alignedLen < dataLen || alignedLen > 128<<20 {
		return nil, fmt.Errorf("invalid record dataLen=%d at offset %d", dataLen, off)
	}
	totalLen := appendVecRecordHeaderLen + int(alignedLen)
	if cap(*scratch) < totalLen {
		*scratch = make([]byte, totalLen)
	}
	buf := (*scratch)[:totalLen]
	copy(buf[:appendVecRecordHeaderLen], hdr[:])
	if dataLen > 0 {
		if _, err := readAt(buf[appendVecRecordHeaderLen:appendVecRecordHeaderLen+int(dataLen)], int64(off+appendVecRecordHeaderLen)); err != nil {
			return nil, err
		}
	}
	clear(buf[appendVecRecordHeaderLen+int(dataLen) : totalLen])
	return buf, nil
}

type writePacer struct {
	maxBytesPerSec int64
	isFoldBusy     func() bool
	mu             sync.Mutex
	lastRefill     time.Time
	tokens         float64
	maxBurst       float64
	yields         atomic.Int64
}

func newWritePacer(maxBytesPerSec int64, isFoldBusy func() bool) *writePacer {
	// Cap burst at 2 MiB so pauses (waitFold / slow scans) cannot accumulate
	// unbounded credit that blasts NVMe/CPU immediately after a fold finishes.
	const defaultMaxBurst = 2 << 20
	burst := float64(defaultMaxBurst)
	if maxBytesPerSec > 0 && float64(maxBytesPerSec) < burst {
		burst = float64(maxBytesPerSec)
	}
	return &writePacer{
		maxBytesPerSec: maxBytesPerSec,
		isFoldBusy:     isFoldBusy,
		lastRefill:     time.Now(),
		tokens:         burst,
		maxBurst:       burst,
	}
}

func (p *writePacer) waitFold(ctx context.Context) error {
	if p == nil || p.isFoldBusy == nil {
		return ctx.Err()
	}
	// Yield cooperatively while CommitBatch is in a disk/index commit burst,
	// capped per wait so an external stall can never deadlock background export.
	const maxYieldWindow = 2 * time.Second
	if !p.isFoldBusy() {
		return ctx.Err()
	}
	deadline := time.Now().Add(maxYieldWindow)
	timer := time.NewTimer(2 * time.Millisecond)
	defer timer.Stop()
	for p.isFoldBusy() && time.Now().Before(deadline) {
		p.yields.Add(1)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			timer.Reset(2 * time.Millisecond)
		}
	}
	return ctx.Err()
}

func (p *writePacer) wait(ctx context.Context, nextBytes int64) error {
	if err := p.waitFold(ctx); err != nil {
		return err
	}
	if p == nil || p.maxBytesPerSec <= 0 || nextBytes <= 0 {
		return nil
	}
	for {
		now := time.Now()
		p.mu.Lock()
		elapsed := now.Sub(p.lastRefill).Seconds()
		if elapsed > 0 {
			p.tokens += elapsed * float64(p.maxBytesPerSec)
			if p.tokens > p.maxBurst {
				p.tokens = p.maxBurst
			}
			p.lastRefill = now
		}
		if p.tokens >= float64(nextBytes) {
			p.tokens -= float64(nextBytes)
			p.mu.Unlock()
			return nil
		}
		deficit := float64(nextBytes) - p.tokens
		delaySec := deficit / float64(p.maxBytesPerSec)
		var delay time.Duration
		if delaySec >= float64(math.MaxInt64/int64(time.Second)) {
			delay = time.Duration(math.MaxInt64)
		} else {
			delay = time.Duration(delaySec * float64(time.Second))
		}
		p.tokens = 0
		// Advance lastRefill to the wake time so the sleep spent paying off
		// this write's deficit is not credited again on the next call.
		if delay > 0 {
			p.lastRefill = now.Add(delay)
		} else {
			p.lastRefill = now
		}
		p.mu.Unlock()

		if delay <= 0 {
			return nil
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
			return p.waitFold(ctx)
		}
	}
}

type pacedChunkWriter struct {
	ctx   context.Context
	dst   io.Writer
	pacer *writePacer
	chunk int
}

func (w *pacedChunkWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	chunk := w.chunk
	if chunk <= 0 {
		chunk = 256 << 10
	}
	var total int
	for len(p) > 0 {
		n := min(len(p), chunk)
		if err := w.pacer.wait(w.ctx, int64(n)); err != nil {
			return total, err
		}
		nw, err := w.dst.Write(p[:n])
		total += nw
		if err != nil {
			return total, err
		}
		p = p[n:]
	}
	return total, nil
}

type countingWriter struct {
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	c.n += int64(len(p))
	return len(p), nil
}
