// Package directio reads and writes large files in order without going
// through the page cache where the platform allows it. Background work that
// moves many gigabytes would otherwise push out the pages replay reads and
// leave dirty pages for the next fold's fsync to wait on.
package directio

import (
	"errors"
	"fmt"
	"io"
	"os"
	"unsafe"
)

// blockSize is the alignment direct I/O needs for offsets, lengths and memory.
const blockSize = 4096

// DefaultBuffer is the transfer size for one large sequential file.
const DefaultBuffer = 1 << 20

func alignedBuffer(size int) []byte {
	size = max((size+blockSize-1)&^(blockSize-1), blockSize)
	raw := make([]byte, size+blockSize)
	skip := int(-uintptr(unsafe.Pointer(&raw[0])) & (blockSize - 1))
	return raw[skip : skip+size : skip+size]
}

// Reader reads a file through one aligned buffer. It is meant for forward
// access: a read outside the buffered window loads a new window.
type Reader struct {
	f      *os.File
	size   int64
	buf    []byte
	start  int64 // file offset of buf[0]
	filled int
	pos    int64
	direct bool
	// OnLoad, when set, runs before each window is read, with its size.
	OnLoad func(n int) error
}

// NewBuffer returns a buffer that several Readers can use one after another.
func NewBuffer(size int) []byte { return alignedBuffer(size) }

// Open opens path for reading. It reads through buf, from NewBuffer, or if buf
// is nil through a new buffer of at most bufferSize bytes.
func Open(path string, bufferSize int, buf []byte) (*Reader, error) {
	f, direct, err := openRead(path)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if buf == nil {
		buf = alignedBuffer(int(min(int64(bufferSize), info.Size())))
	}
	return &Reader{f: f, size: info.Size(), buf: buf, direct: direct}, nil
}

func (r *Reader) Size() int64  { return r.size }
func (r *Reader) Close() error { return r.f.Close() }

// Window returns the buffered bytes from off on, at least one of them. The
// slice is valid until the next call.
func (r *Reader) Window(off int64) ([]byte, error) {
	if off < 0 {
		return nil, fmt.Errorf("directio: negative offset %d", off)
	}
	if off >= r.size {
		return nil, io.EOF
	}
	if off < r.start || off >= r.start+int64(r.filled) {
		if err := r.load(off &^ (blockSize - 1)); err != nil {
			return nil, err
		}
		if off >= r.start+int64(r.filled) {
			return nil, io.ErrUnexpectedEOF
		}
	}
	return r.buf[off-r.start : r.filled], nil
}

func (r *Reader) load(start int64) error {
	want := int(min(int64(len(r.buf)), r.size-start))
	if r.OnLoad != nil {
		if err := r.OnLoad(want); err != nil {
			return err
		}
	}
	r.start, r.filled = start, 0
	for r.filled < want {
		// Always ask for whole blocks: a direct read of the tail returns short.
		n, err := r.f.ReadAt(r.buf[r.filled:], start+int64(r.filled))
		r.filled += n
		if r.filled >= want {
			break
		}
		if err == io.EOF || n == 0 && err == nil {
			return io.ErrUnexpectedEOF
		}
		if err != nil {
			if r.direct && directUnsupported(err) {
				if r.direct, err = false, clearDirect(r.f); err == nil {
					continue
				}
			}
			return err
		}
		if r.direct && r.filled%blockSize != 0 {
			return io.ErrUnexpectedEOF
		}
	}
	r.filled = min(r.filled, want) // ignore bytes appended after Open
	return nil
}

// ReadFullAt fills p from off.
func (r *Reader) ReadFullAt(p []byte, off int64) error {
	for len(p) > 0 {
		w, err := r.Window(off)
		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return err
		}
		n := copy(p, w)
		p, off = p[n:], off+int64(n)
	}
	return nil
}

// Read and Seek make a Reader an io.ReadSeeker.
func (r *Reader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	w, err := r.Window(r.pos)
	if err != nil {
		return 0, err
	}
	n := copy(p, w)
	r.pos += int64(n)
	return n, nil
}

func (r *Reader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekCurrent:
		offset += r.pos
	case io.SeekEnd:
		offset += r.size
	}
	if offset < 0 {
		return 0, fmt.Errorf("directio: seek before start")
	}
	r.pos = offset
	return offset, nil
}

// Writer writes a new file in order. Finish makes it durable.
type Writer struct {
	f       *os.File
	buf     []byte
	used    int
	written int64
	direct  bool
	err     error
}

// Create creates path, which must not exist.
func Create(path string, bufferSize int) (*Writer, error) {
	f, direct, err := createWrite(path)
	if err != nil {
		return nil, err
	}
	return &Writer{f: f, buf: alignedBuffer(bufferSize), direct: direct}, nil
}

func (w *Writer) Write(p []byte) (int, error) {
	total := len(p)
	for len(p) > 0 {
		if w.err != nil {
			return total - len(p), w.err
		}
		n := copy(w.buf[w.used:], p)
		w.used += n
		p = p[n:]
		if w.used == len(w.buf) {
			w.flush(w.used)
		}
	}
	return total, w.err
}

// Written is the number of bytes accepted so far.
func (w *Writer) Written() int64 { return w.written + int64(w.used) }

func (w *Writer) flush(n int) {
	_, err := w.f.WriteAt(w.buf[:n], w.written)
	if err != nil && w.direct && directUnsupported(err) {
		if w.direct, err = false, clearDirect(w.f); err == nil {
			_, err = w.f.WriteAt(w.buf[:n], w.written)
		}
	}
	w.written += int64(w.used)
	w.used, w.err = 0, err
}

// Finish writes the tail, syncs the file and closes it.
func (w *Writer) Finish() error {
	size := w.Written()
	if w.err == nil && w.used > 0 {
		n := w.used
		if w.direct { // whole blocks only; the padding is cut off below
			n = (w.used + blockSize - 1) &^ (blockSize - 1)
			clear(w.buf[w.used:n])
		}
		w.flush(n)
	}
	err := w.err
	if err == nil {
		err = w.f.Truncate(size)
	}
	if err == nil {
		err = w.f.Sync()
	}
	return errors.Join(err, w.f.Close())
}

// Abort closes the file without finishing it. The caller removes it.
func (w *Writer) Abort() { _ = w.f.Close() }
