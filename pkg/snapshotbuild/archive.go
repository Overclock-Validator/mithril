package snapshotbuild

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"time"

	"github.com/klauspost/compress/zstd"
	"golang.org/x/time/rate"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/directio"
)

const (
	// memberBytes is when a packed account file is closed and the next one
	// started. Its size has to be known before it is written, so this much is
	// held in memory. A restore handles files of this size in parallel.
	memberBytes = 16 << 20
	// spaceCheckBytes is how much is written between checks of free disk space.
	spaceCheckBytes = 64 << 20
	// pieceBytes is how much is compressed between looks at replay. A piece that
	// has begun is finished, so this is what can run into the next block: a few
	// milliseconds of one thread.
	pieceBytes = 1 << 20
	// minIdle is how long replay must have been idle before a piece begins. At
	// the tip a node is idle for most of a slot. While it catches up, one block
	// follows another within a millisecond, and a piece begun there would run
	// into the next block every time.
	minIdle = 5 * time.Millisecond
	// maxReplayWait bounds how long one piece waits for replay, so that a node
	// that is always executing still finishes its snapshots.
	maxReplayWait = 250 * time.Millisecond
	// rateBurst lets the idle time between blocks be used in full while the
	// average stays at the configured rate.
	rateBurst = 64 << 20
)

// pacer keeps a build out of replay's way. Every read of at most one buffer
// goes through wait first, and larger writes through yield.
type pacer struct {
	ctx  context.Context
	busy func() time.Duration // when to ask again; 0 if replay is idle
	rate *rate.Limiter

	read   int64
	waited time.Duration
}

func newLimiter(bytesPerSecond, burst int64) *rate.Limiter {
	if bytesPerSecond <= 0 {
		return rate.NewLimiter(rate.Inf, 0)
	}
	return rate.NewLimiter(rate.Limit(bytesPerSecond), int(burst))
}

// wait returns when the next n bytes may be read.
func (p *pacer) wait(n int) error {
	p.read += int64(n)
	if err := p.yield(); err != nil {
		return err
	}
	start := time.Now()
	err := p.rate.WaitN(p.ctx, n)
	p.waited += time.Since(start)
	return err
}

// yield returns when replay is idle, or has kept this piece waiting for long
// enough.
func (p *pacer) yield() error {
	again := p.busy()
	if again == 0 {
		return p.ctx.Err()
	}
	start := time.Now()
	for again > 0 && time.Since(start) < maxReplayWait && p.ctx.Err() == nil {
		time.Sleep(again)
		again = p.busy()
	}
	p.waited += time.Since(start)
	return p.ctx.Err()
}

// pacedWriter yields before every piece, for writers that produce more than
// one piece at a time.
type pacedWriter struct {
	w     io.Writer
	pacer *pacer
	left  int // of the current piece
}

func (w *pacedWriter) Write(data []byte) (written int, err error) {
	for len(data) > 0 {
		if w.left == 0 {
			if err := w.pacer.yield(); err != nil {
				return written, err
			}
			w.left = pieceBytes
		}
		n, err := w.w.Write(data[:min(len(data), w.left)])
		written += n
		if err != nil {
			return written, err
		}
		data, w.left = data[n:], w.left-n
	}
	return written, nil
}

// archive writes a .tar.zst file. Everything runs on the caller's thread.
type archive struct {
	file  *directio.Writer
	zstd  *zstd.Encoder
	tar   *tar.Writer
	paced *pacedWriter // writes to tar

	space     func() error // returns an error when the disk is too full to go on
	unchecked int64
	accounts  int64 // bytes of account files, before compression
}

func createArchive(path string, p *pacer, space func() error) (*archive, error) {
	if err := space(); err != nil {
		return nil, err
	}
	file, err := directio.Create(path, directio.DefaultBuffer)
	if err != nil {
		return nil, err
	}
	// One encoder thread: with more, the package starts its own goroutines,
	// which would run at normal priority.
	enc, err := zstd.NewWriter(file, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		file.Abort()
		return nil, err
	}
	w := tar.NewWriter(enc)
	return &archive{file: file, zstd: enc, tar: w, paced: &pacedWriter{w: w, pacer: p}, space: space}, nil
}

func (a *archive) header(name string, size int64) error {
	if a.unchecked += size; a.unchecked >= spaceCheckBytes {
		a.unchecked = 0
		if err := a.space(); err != nil {
			return err
		}
	}
	return a.tar.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: size, Typeflag: tar.TypeReg})
}

func (a *archive) bytes(name string, data []byte) error {
	if err := a.header(name, int64(len(data))); err != nil {
		return err
	}
	_, err := a.paced.Write(data)
	return err
}

func (a *archive) finish() (int64, error) {
	err := a.tar.Close()
	err = errors.Join(err, a.zstd.Close())
	if err != nil {
		a.file.Abort()
		return 0, err
	}
	size := a.file.Written()
	return size, a.file.Finish()
}

func (a *archive) abort() { a.file.Abort() }

func accountFileName(slot, fileId uint64) string {
	return "accounts/" + accountsdb.SegmentDataName(slot, fileId)
}

// packer writes account records into new account files of one slot each.
type packer struct {
	archive *archive
	slot    uint64
	nextId  *uint64
	buf     []byte
	count   int64
}

func (p *packer) added() error {
	p.count++
	if len(p.buf) >= memberBytes {
		return p.flush()
	}
	return nil
}

func (p *packer) flush() error {
	if len(p.buf) == 0 {
		return nil
	}
	err := p.archive.bytes(accountFileName(p.slot, *p.nextId), p.buf)
	p.archive.accounts += int64(len(p.buf))
	*p.nextId++
	p.buf = p.buf[:0]
	return err
}

// writeFull copies every account file into the archive. Files are copied as
// they are, which costs no index lookups; a restore keeps the newest version
// of each account, exactly as it does for the snapshot this node started from.
func writeFull(a *archive, p *pacer, files []accountsdb.SnapshotFile, nextId *uint64) error {
	buf := directio.NewBuffer(directio.DefaultBuffer)
	pack := &packer{archive: a, nextId: nextId}
	for i := range files {
		f := &files[i]
		if f.Size == 0 {
			continue
		}
		r, err := directio.Open(f.Path, directio.DefaultBuffer, buf)
		if err != nil {
			return err
		}
		r.OnLoad = p.wait
		if f.Records != nil {
			err = packRecords(pack, r, f)
		} else {
			err = copyFile(a, r, f)
		}
		if err = errors.Join(err, r.Close()); err != nil {
			return fmt.Errorf("%s: %w", accountsdb.SegmentDataName(f.Slot, f.FileId), err)
		}
	}
	return nil
}

func copyFile(a *archive, r *directio.Reader, f *accountsdb.SnapshotFile) error {
	if r.Size() != f.Size {
		return fmt.Errorf("size changed from %d to %d", f.Size, r.Size())
	}
	if err := a.header(accountFileName(f.Slot, f.FileId), f.Size); err != nil {
		return err
	}
	var sum uint32
	for off := int64(0); off < f.Size; {
		w, err := r.Window(off)
		if err != nil {
			return err
		}
		if f.HasCRC {
			sum = crc32.Update(sum, crc32.IEEETable, w)
		}
		// Not paced: reading this piece already waited for replay.
		if _, err := a.tar.Write(w); err != nil {
			return err
		}
		off += int64(len(w))
	}
	if f.HasCRC && sum != f.CRC {
		return errors.New("data does not match its checksum")
	}
	a.accounts += f.Size
	return nil
}

func packRecords(pack *packer, r *directio.Reader, f *accountsdb.SnapshotFile) error {
	records, err := f.Records()
	if err != nil {
		return err
	}
	pack.slot = f.Slot
	for i := range records {
		off := int64(records[i].Offset)
		start := len(pack.buf)
		pack.buf = append(pack.buf, make([]byte, accountsdb.AccountHeaderSize)...)
		if err := r.ReadFullAt(pack.buf[start:], off); err != nil {
			return err
		}
		size := accountsdb.RecordLength(pack.buf[start:])
		if size < accountsdb.AccountHeaderSize || off+size > f.Size {
			return fmt.Errorf("record at %d is damaged", off)
		}
		pack.buf = append(pack.buf, make([]byte, size-accountsdb.AccountHeaderSize)...)
		if err := r.ReadFullAt(pack.buf[start:], off); err != nil {
			return err
		}
		if err := pack.added(); err != nil {
			return err
		}
	}
	return pack.flush() // the next file has another slot
}

const (
	// maxFolds bounds the open files of one merge.
	maxFolds = 4096
	// mergeBytes is shared by the read buffers of all folds in one merge.
	mergeBytes = 256 << 20
)

// writeIncremental writes the newest version of every account the folds
// changed. Each fold is sorted by account, so a merge finds it in one ordered
// pass over the fold files, without a table of accounts in memory.
func writeIncremental(a *archive, p *pacer, db *accountsdb.AccountsDb, folds []accountsdb.ManifestHeader, slot uint64, nextId *uint64) (int64, error) {
	if len(folds) > maxFolds {
		return 0, fmt.Errorf("%d folds since the last full snapshot is more than %d; use a shorter full_interval_slots", len(folds), maxFolds)
	}
	buffer := min(mergeBytes/max(len(folds), 1), 256<<10)
	merge := make(foldHeap, 0, len(folds))
	defer func() {
		for _, r := range merge {
			r.Close()
		}
	}()
	advance := func(r *accountsdb.FoldReader) (bool, error) {
		ok, err := r.Next()
		if !ok || err != nil {
			r.Close()
		}
		return ok, err
	}
	for _, h := range folds {
		r, err := accountsdb.OpenFold(h, db.FoldDataPath(h), buffer, p.wait)
		if err != nil {
			return 0, err
		}
		if ok, err := advance(r); err != nil {
			return 0, err
		} else if ok {
			merge = append(merge, r)
		}
	}
	merge.init()

	pack := &packer{archive: a, slot: slot, nextId: nextId}
	var last [32]byte
	for len(merge) > 0 {
		r := merge[0]
		var err error
		if pack.count == 0 || *r.Key() != last {
			last = *r.Key()
			if pack.buf, err = r.Append(pack.buf); err == nil {
				err = pack.added()
			}
		} else {
			err = r.Skip()
		}
		if err != nil {
			return 0, err
		}
		ok, err := r.Next()
		if err != nil {
			return 0, err
		}
		if !ok {
			r.Close()
			end := len(merge) - 1
			merge[0], merge[end] = merge[end], nil
			merge = merge[:end]
		}
		merge.down(0)
	}
	return pack.count, pack.flush()
}

// foldHeap orders readers by account, and the newest fold first for the same
// account.
type foldHeap []*accountsdb.FoldReader

func (h foldHeap) less(i, j int) bool {
	a, b := h[i].Key(), h[j].Key()
	if *a != *b {
		return string(a[:]) < string(b[:])
	}
	return h[i].Seq() > h[j].Seq()
}

func (h foldHeap) init() {
	for i := len(h)/2 - 1; i >= 0; i-- {
		h.down(i)
	}
}

func (h foldHeap) down(i int) {
	for {
		child := 2*i + 1
		if child >= len(h) {
			return
		}
		if child+1 < len(h) && h.less(child+1, child) {
			child++
		}
		if !h.less(child, i) {
			return
		}
		h[i], h[child] = h[child], h[i]
		i = child
	}
}

// countingWriter lets a member that is written in pieces be checked against
// the size its header promised.
type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}
