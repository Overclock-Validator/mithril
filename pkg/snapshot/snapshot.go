package snapshot

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

func UnmarshalManifestFromSnapshot(ctx context.Context, filename string, accountsDbDir string) (*SnapshotManifest, error) {
	manifest := new(SnapshotManifest)

	if err := os.MkdirAll(accountsDbDir, 0775); err != nil {
		return nil, err
	}

	tarReader, bmr, closer, err := newSnapshotReaderWithProgress(withSingleStreamHTTP(ctx), filename, "")
	if err != nil {
		return nil, err
	}
	defer closer.Close()

	// Cap manifest copy at 1 GiB so a malformed tar/zstd bomb cannot OOM the node.
	const maxManifestBytes = int64(1 << 30)
	writer := new(bytes.Buffer)
	var manifestSlotStr string

	for {
		header, err := tarReader.Next()
		if err != nil {
			return nil, err
		}
		if header.Typeflag != tar.TypeReg && header.Typeflag != tar.TypeRegA && header.Typeflag != 0 {
			continue
		}

		// identify manifest file, whose path is of the form "snapshots/SLOT/SLOT"
		cleanName := strings.TrimPrefix(path.Clean(header.Name), "./")
		if strings.HasPrefix(cleanName, "snapshots/") && strings.Count(cleanName, "/") == 2 && path.Base(cleanName) == path.Base(path.Dir(cleanName)) {
			if header.Size > maxManifestBytes {
				return nil, fmt.Errorf("snapshot manifest %s exceeds max size (%d > %d)", cleanName, header.Size, maxManifestBytes)
			}
			_, err := io.Copy(writer, io.LimitReader(tarReader, maxManifestBytes+1))
			if err != nil {
				return nil, err
			}
			if int64(writer.Len()) > maxManifestBytes {
				return nil, fmt.Errorf("snapshot manifest %s exceeded max size (%d bytes)", cleanName, maxManifestBytes)
			}
			manifestSlotStr = path.Base(cleanName)
			break
		}
	}

	rawBytes := writer.Bytes()
	decoder := bin.NewBinDecoder(rawBytes)
	err = manifest.UnmarshalWithDecoder(decoder)
	if err != nil {
		return nil, err
	}
	manifest.RawManifestSHA256 = sha256.Sum256(rawBytes)
	manifest.HasRawManifestSHA256 = true
	if bmr != nil && bmr.strongValidator != "" {
		manifest.SourceValidator = bmr.strongValidator
	}
	if manifestSlotStr != "" && manifest.Bank != nil {
		pathSlot, perr := strconv.ParseUint(manifestSlotStr, 10, 64)
		if perr != nil {
			return nil, fmt.Errorf("invalid manifest slot path snapshots/%s/%s: %w", manifestSlotStr, manifestSlotStr, perr)
		}
		if manifest.Bank.Slot != pathSlot {
			return nil, fmt.Errorf("snapshot manifest path slot %d does not match manifest Bank.Slot %d", pathSlot, manifest.Bank.Slot)
		}
	}
	if accountsDbDir != "" {
		if err = os.WriteFile(filepath.Join(accountsDbDir, "manifest"), rawBytes, 0644); err != nil {
			mlog.Log.Errorf("err copying manifest file out: %s\n", err)
			return nil, err
		}
	}

	return manifest, nil
}

type appendVecCopyingTask struct {
	Filename                string
	Buf                     []byte
	BufRef                  *tarBufRef // pooled buffer backing Buf; returned after indexing
	FromIncrementalSnapshot bool
}

type indexEntryBuilderTask struct {
	Data     []byte
	FileSize uint64
	Slot     uint64
	FileId   uint64
	BufRef   *tarBufRef // pooled buffer backing Data; returned once parsed
}

type indexEntryCommitterTask struct {
	IndexEntries []accountsdb.AccountIndexEntry
	Pubkeys      []solana.PublicKey
}

const (
	snapshotTypeZst = iota
	snapshotTypeLz4
)

var (
	ZstdDecoderConcurrency = runtime.NumCPU()
)

func readerForCompressionType(snapshotType int, src io.Reader) (r io.ReadCloser, err error) {
	if snapshotType == snapshotTypeZst {
		zstdReader, err := zstd.NewReader(src, zstd.WithDecoderConcurrency(ZstdDecoderConcurrency))
		if err != nil {
			return nil, err
		}
		return zstdReader.IOReadCloser(), nil
	} else if snapshotType == snapshotTypeLz4 {
		return io.NopCloser(lz4.NewReader(src)), nil
	}
	return nil, fmt.Errorf("unsupported snapshot compression type (%d)", snapshotType)
}

var errExtensionlessSnapshotType = errors.New("snapshot path has no compression extension")

func parseSnapshotType(snapshotFileName string) (int, error) {
	extTarget := snapshotFileName
	if strings.HasPrefix(snapshotFileName, "http://") || strings.HasPrefix(snapshotFileName, "https://") {
		if u, err := url.Parse(snapshotFileName); err == nil && u.Path != "" {
			extTarget = u.Path
		}
	}
	fileExt := filepath.Ext(extTarget)

	switch fileExt {
	case ".zst":
		return snapshotTypeZst, nil
	case ".lz4":
		return snapshotTypeLz4, nil
	case "":
		return 0, errExtensionlessSnapshotType
	default:
		return 0, fmt.Errorf("unsupported snapshot compression type %q", fileExt)
	}
}

func detectSnapshotTypeFromMagic(peek []byte) (int, error) {
	if len(peek) >= 4 {
		if peek[0] == 0x28 && peek[1] == 0xb5 && peek[2] == 0x2f && peek[3] == 0xfd {
			return snapshotTypeZst, nil
		}
		if peek[0] == 0x04 && peek[1] == 0x22 && peek[2] == 0x4d && peek[3] == 0x18 {
			return snapshotTypeLz4, nil
		}
	}
	return 0, fmt.Errorf("unknown snapshot compression magic bytes (%x)", peek)
}

func newSnapshotReader(ctx context.Context, filename string) (*tar.Reader, io.Closer, error) {
	return newSnapshotReaderWithSave(ctx, filename, "")
}

// snapshotStreamCloser aborts the underlying transport before closing the
// decompressor (Wait() on background decoder goroutines) and finally closes
// the buffered output / file reader so stalled HTTP reads never block teardown
// and TeeReader never races flushedFileCloser.
type snapshotStreamCloser struct {
	bmr    *bufmonreader
	decomp io.Closer
}

func (sc *snapshotStreamCloser) Close() error {
	var firstErr error
	if sc.bmr != nil {
		sc.bmr.AbortStream()
	}
	if sc.decomp != nil {
		if err := sc.decomp.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if sc.bmr != nil {
		if err := sc.bmr.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// tarStreamTracker tracks bytes pulled from the decompressor stream and records
// a sliding window of the final 1024 bytes so readTar can verify positive
// tar end-of-archive zero trailer blocks even when Reader.Next sees EOF.
type tarStreamTracker struct {
	r       io.Reader
	n       int64
	last1K  [1024]byte
	lastLen int
}

func (t *tarStreamTracker) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if n > 0 {
		t.n += int64(n)
		chunk := p[:n]
		if len(chunk) >= len(t.last1K) {
			copy(t.last1K[:], chunk[len(chunk)-len(t.last1K):])
			t.lastLen = len(t.last1K)
		} else if t.lastLen+len(chunk) <= len(t.last1K) {
			copy(t.last1K[t.lastLen:], chunk)
			t.lastLen += len(chunk)
		} else {
			keep := len(t.last1K) - len(chunk)
			copy(t.last1K[:keep], t.last1K[t.lastLen-keep:t.lastLen])
			copy(t.last1K[keep:], chunk)
			t.lastLen = len(t.last1K)
		}
	}
	return n, err
}

func (t *tarStreamTracker) trailingAllZero1K() bool {
	if t.lastLen < len(t.last1K) {
		return false
	}
	for _, b := range t.last1K {
		if b != 0 {
			return false
		}
	}
	return true
}

// newSnapshotReaderWithSave creates a tar reader for a snapshot file or HTTP URL.
// If filename is an HTTP URL and savePath is non-empty, the data will be saved
// to disk while streaming (using io.TeeReader for parallel download+processing+saving).
func newSnapshotReaderWithSave(ctx context.Context, filename string, savePath string) (*tar.Reader, io.Closer, error) {
	tarReader, bmr, closer, err := newSnapshotReaderWithProgress(ctx, filename, savePath)
	if err != nil {
		return nil, nil, err
	}
	// Return closer, bmr is not exposed in this version
	_ = bmr
	return tarReader, closer, nil
}

// newSnapshotReaderWithProgress creates a tar reader and also returns the bufmonreader
// for progress tracking. Use bufmonreader.SetProgressCallback() to receive progress updates.
func newSnapshotReaderWithProgress(ctx context.Context, filename string, savePath string) (*tar.Reader, *bufmonreader, io.Closer, error) {
	tarReader, bmr, _, closer, err := newSnapshotReaderTracked(ctx, filename, savePath)
	return tarReader, bmr, closer, err
}

func newSnapshotReaderTracked(ctx context.Context, filename string, savePath string) (*tar.Reader, *bufmonreader, *tarStreamTracker, io.Closer, error) {
	snapshotType, typeErr := parseSnapshotType(filename)
	if typeErr != nil && !errors.Is(typeErr, errExtensionlessSnapshotType) {
		return nil, nil, nil, nil, typeErr
	}
	var bmr *bufmonreader
	var err error
	if strings.HasPrefix(filename, "https://") || strings.HasPrefix(filename, "http://") {
		bmr, err = NewBufMonReaderHTTPWithSave(ctx, filename, savePath)
	} else {
		var snapshotFile *os.File
		snapshotFile, err = os.Open(filename)
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("open %s: %w", filename, err)
		}
		bmr, err = NewBufMonReaderFromFile(snapshotFile)
		if err != nil {
			_ = snapshotFile.Close()
		}
	}
	if err != nil {
		return nil, nil, nil, nil, err
	}

	var src io.Reader = bmr
	cleanupPartialOnErr := func() {
		bmr.AbortStream()
		_ = bmr.Close()
		if savePath != "" {
			CleanupPartialDownload(savePath)
		}
	}
	if typeErr != nil {
		br := bufio.NewReaderSize(bmr, 64*1024)
		peek, perr := br.Peek(4)
		if perr != nil && len(peek) < 4 {
			cleanupPartialOnErr()
			return nil, nil, nil, nil, fmt.Errorf("sniff snapshot compression for %s: %w", filename, perr)
		}
		snapshotType, typeErr = detectSnapshotTypeFromMagic(peek)
		if typeErr != nil {
			cleanupPartialOnErr()
			return nil, nil, nil, nil, fmt.Errorf("%s: %w", filename, typeErr)
		}
		src = br
	}

	reader, err := readerForCompressionType(snapshotType, src)
	if err != nil {
		cleanupPartialOnErr()
		return nil, nil, nil, nil, fmt.Errorf("opening compression reader: %v", err)
	}

	tracker := &tarStreamTracker{r: reader}
	closer := &snapshotStreamCloser{bmr: bmr, decomp: reader}
	return tar.NewReader(tracker), bmr, tracker, closer, nil
}

func LoadManifestFromFile(filename string) (*SnapshotManifest, error) {
	manifestBytes, err := os.ReadFile(filename)
	if err != nil {
		return nil, fmt.Errorf("reading manifest from file=%s: %w", filename, err)
	}

	manifest := new(SnapshotManifest)
	decoder := bin.NewBinDecoder(manifestBytes)
	err = manifest.UnmarshalWithDecoder(decoder)
	if err != nil {
		return nil, err
	}

	return manifest, nil
}
