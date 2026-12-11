package snapshot

import (
	"archive/tar"
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/base58"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/Overclock-Validator/mithril/pkg/util"
	"github.com/klauspost/compress/zstd"
)

const (
	agaveSnapshotVersionContent = "1.2.0\n"
	defaultIncrChunkBytes       = int64(8 << 20)
	defaultFullReadWorkers      = 2
	maxPooledTarFileBytes       = 16 << 20
	appendVecRecordHeaderLen    = 136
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
// Agave-compatible full or incremental snapshot archive at Manifest.Bank.Slot.
type SnapshotBuildSpec struct {
	Manifest            *SnapshotManifest
	StatusCache         []txstatus.SnapshotSlotDelta
	Boundary            *accountsdb.SnapshotBoundary
	OutputDir           string
	IncrementalBaseSlot uint64
	Options             SnapshotWriteOptions
}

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

// WriteSnapshotArchive streams an Agave-compatible .tar.zst snapshot (full when
// spec.IncrementalBaseSlot == 0, incremental otherwise) to spec.OutputDir atomically
// via a .partial file and rename.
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
	isIncr := spec.IncrementalBaseSlot > 0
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
	statusBytes, err := txstatus.EncodeAgaveSnapshot(spec.StatusCache)
	if err != nil {
		return nil, fmt.Errorf("snapshot writer: encode status_cache: %w", err)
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

	var sinkOut io.Writer = tmpFile
	if !isIncr {
		sinkOut = newArchiveSinkWriter(tmpFile)
	}
	bw := bufio.NewWriterSize(sinkOut, 1<<20)
	archiveHash := sha256.New()
	var archiveCount countingWriter
	sink := io.MultiWriter(bw, archiveHash, &archiveCount)

	zw, err := newMultiFrameZstdWriter(sink, opts.ZstdLevel, opts.ZstdConcurrency)
	if err != nil {
		tmpFile.Close()
		return nil, fmt.Errorf("snapshot writer: create zstd encoder: %w", err)
	}
	tw := tar.NewWriter(zw)

	pacer := newWritePacer(opts.MaxWriteBytesPerSec, opts.IsFoldBusy)
	var rawBytes int64

	writeRawMember := func(name string, payload []byte) error {
		if err := pacer.wait(ctx, int64(len(payload))); err != nil {
			return err
		}
		if err := tw.WriteHeader(&tar.Header{
			Name:   name,
			Mode:   0o644,
			Size:   int64(len(payload)),
			Format: tar.FormatGNU,
		}); err != nil {
			return fmt.Errorf("snapshot writer: tar header %s: %w", name, err)
		}
		if len(payload) > 0 {
			if _, err := tw.Write(payload); err != nil {
				return fmt.Errorf("snapshot writer: tar body %s: %w", name, err)
			}
		}
		rawBytes += int64(len(payload))
		return nil
	}

	if err := writeRawMember("version", []byte(agaveSnapshotVersionContent)); err != nil {
		_ = tw.Close()
		_ = zw.Close()
		_ = tmpFile.Close()
		return nil, err
	}
	if err := writeRawMember(agaveStatusCacheArchiveMember, statusBytes); err != nil {
		_ = tw.Close()
		_ = zw.Close()
		_ = tmpFile.Close()
		return nil, err
	}
	manifestMember := fmt.Sprintf("snapshots/%d/%d", slot, slot)
	if err := writeRawMember(manifestMember, manifestBytes); err != nil {
		_ = tw.Close()
		_ = zw.Close()
		_ = tmpFile.Close()
		return nil, err
	}

	var filesWritten int
	var acctsWritten int64
	var sparseRepacked int

	if isIncr {
		filesWritten, acctsWritten, err = writeIncrementalAccounts(ctx, tw, slot, spec.Boundary, opts, pacer, &rawBytes)
	} else {
		filesWritten, sparseRepacked, err = writeFullAccounts(ctx, tw, spec.Boundary, opts, pacer, &rawBytes)
	}
	if err != nil {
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
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return nil, fmt.Errorf("snapshot writer: sync archive: %w", err)
	}
	if err := tmpFile.Chmod(0o644); err != nil {
		_ = tmpFile.Close()
		return nil, fmt.Errorf("snapshot writer: chmod archive: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return nil, fmt.Errorf("snapshot writer: close archive: %w", err)
	}

	var hashStr string
	if spec.Manifest.AccountsDb != nil && spec.Manifest.AccountsDb.BankHashInfo.SnapshotHash != ([32]byte{}) {
		hashStr = base58.Encode(spec.Manifest.AccountsDb.BankHashInfo.SnapshotHash[:])
	} else {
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

func writeIncrementalAccounts(
	ctx context.Context,
	tw *tar.Writer,
	throughSlot uint64,
	boundary *accountsdb.SnapshotBoundary,
	opts SnapshotWriteOptions,
	pacer *writePacer,
	rawBytes *int64,
) (int, int64, error) {
	type latestLoc struct {
		path   string
		offset uint64
		slot   uint64
	}
	dedup := make(map[[32]byte]latestLoc)
	for _, f := range boundary.Files {
		if f.ManifestPath == "" {
			return 0, 0, fmt.Errorf("snapshot writer: incremental source %s lacks manifest", f.Path)
		}
		man, err := accountsdb.ReadSegmentManifest(f.ManifestPath)
		if err != nil {
			return 0, 0, fmt.Errorf("snapshot writer: read manifest %s: %w", f.ManifestPath, err)
		}
		for i := range man.Records {
			r := &man.Records[i]
			// If baseSlot falls inside an existing fold span, skip writes recorded
			// at or below baseSlot unless test/synthetic callers omitted OwnerSlot.
			if boundary.BaseSlot > 0 && r.OwnerSlot > 0 && r.OwnerSlot <= boundary.BaseSlot {
				continue
			}
			dedup[r.Pubkey] = latestLoc{path: f.Path, offset: r.Offset, slot: f.Slot}
		}
	}
	if len(dedup) == 0 {
		return 0, 0, nil
	}

	byFile := make(map[string][]uint64)
	for _, loc := range dedup {
		byFile[loc.path] = append(byFile[loc.path], loc.offset)
	}
	paths := make([]string, 0, len(byFile))
	for p := range byFile {
		paths = append(paths, p)
		sort.Slice(byFile[p], func(i, j int) bool { return byFile[p][i] < byFile[p][j] })
	}
	sort.Strings(paths)

	chunkLimit := int(opts.IncrementalChunkBytes)
	chunkBuf := make([]byte, 0, min(chunkLimit, int(defaultIncrChunkBytes)))
	var hdr [appendVecRecordHeaderLen]byte
	synthID := boundary.StartFileID
	if synthID == 0 {
		for _, f := range boundary.Files {
			if f.FileId > synthID {
				synthID = f.FileId
			}
		}
		synthID++
	}
	var acctsWritten int64
	filesWritten := 0

	flushChunk := func() error {
		if len(chunkBuf) == 0 {
			return nil
		}
		if err := pacer.wait(ctx, int64(len(chunkBuf))); err != nil {
			return err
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
	for _, p := range paths {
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
		offsets := byFile[p]
		for _, off := range offsets {
			rec, rerr := readAlignedAppendVecRecordInto(f, off, &hdr, &recScratch)
			if rerr != nil {
				f.Close()
				return 0, 0, fmt.Errorf("snapshot writer: read %s@%d: %w", p, off, rerr)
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
		f.Close()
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
		data []byte
		pool *[]byte
		err  error
	}
	type pipeEntry struct {
		src           accountsdb.AppendVecSourceFile
		streamedLarge bool
		done          chan readResult
	}

	var bufPool sync.Pool
	getBuf := func(need int) *[]byte {
		if v := bufPool.Get(); v != nil {
			bp := v.(*[]byte)
			if cap(*bp) >= need {
				*bp = (*bp)[:need]
				return bp
			}
			// Discard undersized buffer instead of reallocating and pinning old arrays.
		}
		b := make([]byte, need)
		return &b
	}
	putBuf := func(bp *[]byte) {
		if bp != nil && cap(*bp) <= maxPooledTarFileBytes {
			*bp = (*bp)[:0]
			bufPool.Put(bp)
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
			sz := int(fi.Size())
			if sz == 0 {
				return readResult{}
			}
			bp := getBuf(sz)
			if _, rerr := io.ReadFull(f, (*bp)[:sz]); rerr != nil {
				putBuf(bp)
				return readResult{err: rerr}
			}
			dropColdAfterRead(f, src, 0, int64(sz))
			return readResult{data: (*bp)[:sz], pool: bp}
		}

		man, merr := accountsdb.ReadSegmentManifest(src.ManifestPath)
		if merr != nil {
			return readResult{err: merr}
		}
		offs := make([]uint64, len(man.Records))
		for i := range man.Records {
			offs[i] = man.Records[i].Offset
		}
		sort.Slice(offs, func(i, j int) bool { return offs[i] < offs[j] })
		f, oerr := os.Open(src.Path)
		if oerr != nil {
			return readResult{err: oerr}
		}
		defer f.Close()
		var hdr [appendVecRecordHeaderLen]byte
		var scratch []byte
		bp := getBuf(min(maxPooledTarFileBytes, max(4096, len(offs)*256)))
		out := (*bp)[:0]
		for _, off := range offs {
			rec, rerr := readAlignedAppendVecRecordInto(f, off, &hdr, &scratch)
			if rerr != nil {
				putBuf(bp)
				return readResult{err: rerr}
			}
			out = append(out, rec...)
		}
		*bp = out
		return readResult{data: out, pool: bp}
	}

	pipeCtx, cancelPipe := context.WithCancel(ctx)
	defer cancelPipe()

	depth := max(8, opts.ReadWorkers*4)
	pipeCh := make(chan pipeEntry, depth)
	type readerJob struct {
		src  accountsdb.AppendVecSourceFile
		done chan readResult
	}
	readJobs := make(chan readerJob, depth)

	var readerWG sync.WaitGroup
	for w := 0; w < opts.ReadWorkers; w++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for job := range readJobs {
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
		for _, src := range boundary.Files {
			if pipeCtx.Err() != nil {
				return
			}
			if src.Size == 0 && !src.IsSparse {
				continue
			}
			if src.Size > maxPooledTarFileBytes {
				select {
				case pipeCh <- pipeEntry{src: src, streamedLarge: true}:
				case <-pipeCtx.Done():
					return
				}
				continue
			}
			done := make(chan readResult, 1)
			select {
			case readJobs <- readerJob{src: src, done: done}:
			case <-pipeCtx.Done():
				return
			}
			select {
			case pipeCh <- pipeEntry{src: src, done: done}:
			case <-pipeCtx.Done():
				return
			}
		}
	}()
	defer func() {
		cancelPipe()
		prodWG.Wait()
		readerWG.Wait()
	}()

	var copyBuf [1 << 20]byte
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
				nBytes, serr := streamLargeSparseFile(ctx, tw, src, pacer)
				if serr != nil {
					return 0, 0, serr
				}
				if nBytes > 0 {
					*rawBytes += nBytes
					filesWritten++
				}
				continue
			}
			if err := pacer.wait(ctx, src.Size); err != nil {
				return 0, 0, err
			}
			f, oerr := os.Open(src.Path)
			if oerr != nil {
				return 0, 0, fmt.Errorf("snapshot writer: open %s: %w", src.Path, oerr)
			}
			hintSequentialRead(f)
			fi, serr := f.Stat()
			if serr != nil {
				f.Close()
				return 0, 0, fmt.Errorf("snapshot writer: stat %s: %w", src.Path, serr)
			}
			size := fi.Size()
			name := fmt.Sprintf("accounts/%d.%d", src.Slot, src.FileId)
			if herr := tw.WriteHeader(&tar.Header{
				Name:   name,
				Mode:   0o644,
				Size:   size,
				Format: tar.FormatGNU,
			}); herr != nil {
				f.Close()
				return 0, 0, herr
			}
			var written int64
			for written < size {
				if err := pacer.waitFold(ctx); err != nil {
					f.Close()
					return 0, 0, err
				}
				toRead := int(min(int64(len(copyBuf)), size-written))
				n, rerr := io.ReadFull(f, copyBuf[:toRead])
				if rerr != nil {
					f.Close()
					return 0, 0, fmt.Errorf("snapshot writer: stream %s: %w", src.Path, rerr)
				}
				if _, werr := tw.Write(copyBuf[:n]); werr != nil {
					f.Close()
					return 0, 0, werr
				}
				dropColdAfterRead(f, src, written, int64(n))
				written += int64(n)
			}
			f.Close()
			*rawBytes += size
			filesWritten++
			continue
		}

		res := <-entry.done
		if res.err != nil {
			if res.pool != nil {
				putBuf(res.pool)
			}
			return 0, 0, fmt.Errorf("snapshot writer: read %s: %w", src.Path, res.err)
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
	}
	return filesWritten, sparseRepacked, nil
}

func streamLargeSparseFile(ctx context.Context, tw *tar.Writer, src accountsdb.AppendVecSourceFile, pacer *writePacer) (int64, error) {
	man, err := accountsdb.ReadSegmentManifest(src.ManifestPath)
	if err != nil {
		return 0, err
	}
	if len(man.Records) == 0 {
		return 0, nil
	}
	offs := make([]uint64, len(man.Records))
	for i := range man.Records {
		offs[i] = man.Records[i].Offset
	}
	sort.Slice(offs, func(i, j int) bool { return offs[i] < offs[j] })

	f, err := os.Open(src.Path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	var hdr [appendVecRecordHeaderLen]byte
	var packedSize int64
	for _, off := range offs {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if _, err := f.ReadAt(hdr[:], int64(off)); err != nil {
			return 0, fmt.Errorf("snapshot writer: sparse header %s@%d: %w", src.Path, off, err)
		}
		dataLen := binary.LittleEndian.Uint64(hdr[8:16])
		alignedLen := util.AlignUp(dataLen, 8)
		if alignedLen < dataLen || alignedLen > 128<<20 {
			return 0, fmt.Errorf("invalid record dataLen=%d at offset %d", dataLen, off)
		}
		packedSize += int64(appendVecRecordHeaderLen) + int64(alignedLen)
	}
	if packedSize == 0 {
		return 0, nil
	}
	if err := pacer.wait(ctx, packedSize); err != nil {
		return 0, err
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
	for _, off := range offs {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if err := pacer.waitFold(ctx); err != nil {
			return 0, err
		}
		rec, rerr := readAlignedAppendVecRecordInto(f, off, &hdr, &scratch)
		if rerr != nil {
			return 0, rerr
		}
		if _, werr := tw.Write(rec); werr != nil {
			return 0, werr
		}
	}
	return packedSize, nil
}

func readAlignedAppendVecRecordInto(f *os.File, off uint64, hdr *[appendVecRecordHeaderLen]byte, scratch *[]byte) ([]byte, error) {
	if _, err := f.ReadAt(hdr[:], int64(off)); err != nil {
		return nil, err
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
		if _, err := f.ReadAt(buf[appendVecRecordHeaderLen:appendVecRecordHeaderLen+int(dataLen)], int64(off+appendVecRecordHeaderLen)); err != nil {
			return nil, err
		}
	}
	clear(buf[appendVecRecordHeaderLen+int(dataLen) : totalLen])
	return buf, nil
}

type writePacer struct {
	maxBytesPerSec int64
	isFoldBusy     func() bool
	start          time.Time
	bytesSent      int64
	yields         atomic.Int64
}

func newWritePacer(maxBytesPerSec int64, isFoldBusy func() bool) *writePacer {
	return &writePacer{
		maxBytesPerSec: maxBytesPerSec,
		isFoldBusy:     isFoldBusy,
		start:          time.Now(),
	}
}

func (p *writePacer) waitFold(ctx context.Context) error {
	if p == nil || p.isFoldBusy == nil {
		return ctx.Err()
	}
	// Yield cooperatively while CommitBatch is in a disk/index commit burst,
	// capped per wait so an external stall can never deadlock background export.
	const maxYieldWindow = 500 * time.Millisecond
	deadline := time.Now().Add(maxYieldWindow)
	for p.isFoldBusy() && time.Now().Before(deadline) {
		p.yields.Add(1)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
	return ctx.Err()
}

func (p *writePacer) wait(ctx context.Context, nextBytes int64) error {
	if err := p.waitFold(ctx); err != nil {
		return err
	}
	if p == nil || p.maxBytesPerSec <= 0 {
		return nil
	}
	p.bytesSent += nextBytes
	targetElapsed := time.Duration(float64(p.bytesSent) / float64(p.maxBytesPerSec) * float64(time.Second))
	actualElapsed := time.Since(p.start)
	if targetElapsed > actualElapsed {
		delay := targetElapsed - actualElapsed
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return nil
}

type countingWriter struct {
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	c.n += int64(len(p))
	return len(p), nil
}
