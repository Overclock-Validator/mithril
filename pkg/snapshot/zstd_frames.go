package snapshot

import (
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"
)

const parallelZstdFrameBytes = 8 << 20

var fastestSingleEncoderPool sync.Pool

type pooledSingleZstdWriter struct {
	enc    *zstd.Encoder
	closed bool
}

func (p *pooledSingleZstdWriter) Write(b []byte) (int, error) {
	if p.closed {
		return 0, io.ErrClosedPipe
	}
	return p.enc.Write(b)
}

func (p *pooledSingleZstdWriter) Close() error {
	if p.closed {
		return nil
	}
	p.closed = true
	err := p.enc.Close()
	p.enc.Reset(nil)
	fastestSingleEncoderPool.Put(p.enc)
	p.enc = nil
	return err
}

// multiFrameZstdWriter encodes independent 8 MiB zstd frames across N worker
// goroutines when workers > 1, scaling linearly across CPU cores and emitting
// multi-frame .tar.zst archives compatible with Agave PR #17024 & zstd -T0.
type multiFrameZstdWriter struct {
	dst       io.Writer
	chunkSize int
	buf       []byte
	seq       int

	jobs    chan zstdFrameJob
	orderCh chan chan zstdFrameResult
	errPtr  atomic.Pointer[error]
	errOnce sync.Once

	workerWG sync.WaitGroup
	seqWG    sync.WaitGroup
	inPool   sync.Pool
	outPool  sync.Pool
	closed   bool
}

type zstdFrameJob struct {
	seq  int
	data []byte
	done chan zstdFrameResult
}

type zstdFrameResult struct {
	seq     int
	encoded []byte
}

func newMultiFrameZstdWriter(dst io.Writer, level zstd.EncoderLevel, workers int) (io.WriteCloser, error) {
	if workers <= 1 {
		if level == zstd.SpeedFastest {
			if cached := fastestSingleEncoderPool.Get(); cached != nil {
				enc := cached.(*zstd.Encoder)
				enc.Reset(dst)
				return &pooledSingleZstdWriter{enc: enc}, nil
			}
			enc, err := zstd.NewWriter(
				dst,
				zstd.WithEncoderLevel(level),
				zstd.WithEncoderConcurrency(1),
			)
			if err != nil {
				return nil, err
			}
			return &pooledSingleZstdWriter{enc: enc}, nil
		}
		return zstd.NewWriter(
			dst,
			zstd.WithEncoderLevel(level),
			zstd.WithEncoderConcurrency(1),
		)
	}

	encoders := make([]*zstd.Encoder, workers)
	for i := range encoders {
		enc, err := zstd.NewWriter(
			nil,
			zstd.WithEncoderLevel(level),
			zstd.WithEncoderConcurrency(1),
			zstd.WithLowerEncoderMem(true),
			zstd.WithWindowSize(2<<20),
		)
		if err != nil {
			for j := 0; j < i; j++ {
				encoders[j].Close()
			}
			return nil, fmt.Errorf("snapshot zstd worker init: %w", err)
		}
		encoders[i] = enc
	}

	w := &multiFrameZstdWriter{
		dst:       dst,
		chunkSize: parallelZstdFrameBytes,
		jobs:      make(chan zstdFrameJob, workers),
		orderCh:   make(chan chan zstdFrameResult, workers),
	}
	w.inPool.New = func() any {
		b := make([]byte, w.chunkSize)
		return &b
	}
	w.outPool.New = func() any {
		b := make([]byte, 0, w.chunkSize/2)
		return &b
	}
	bp := w.inPool.Get().(*[]byte)
	w.buf = (*bp)[:0]

	w.seqWG.Add(1)
	go func() {
		defer w.seqWG.Done()
		for ch := range w.orderCh {
			res := <-ch
			if w.getErr() == nil && len(res.encoded) > 0 {
				if _, err := w.dst.Write(res.encoded); err != nil {
					w.setErr(err)
				}
			}
			if res.encoded != nil {
				b := res.encoded[:0]
				w.outPool.Put(&b)
			}
		}
	}()

	for i := 0; i < workers; i++ {
		w.workerWG.Add(1)
		enc := encoders[i]
		go func() {
			defer w.workerWG.Done()
			defer enc.Close()
			for job := range w.jobs {
				obp := w.outPool.Get().(*[]byte)
				encoded := enc.EncodeAll(job.data, (*obp)[:0])
				ib := job.data[:0]
				w.inPool.Put(&ib)
				job.done <- zstdFrameResult{seq: job.seq, encoded: encoded}
			}
		}()
	}

	return w, nil
}

func (w *multiFrameZstdWriter) setErr(err error) {
	if err == nil {
		return
	}
	w.errOnce.Do(func() {
		w.errPtr.Store(&err)
	})
}

func (w *multiFrameZstdWriter) getErr() error {
	if p := w.errPtr.Load(); p != nil {
		return *p
	}
	return nil
}

func (w *multiFrameZstdWriter) submitCurrentChunk() {
	if len(w.buf) == 0 {
		return
	}
	done := make(chan zstdFrameResult, 1)
	chunk := w.buf
	seq := w.seq
	w.seq++

	bp := w.inPool.Get().(*[]byte)
	w.buf = (*bp)[:0]

	w.orderCh <- done
	w.jobs <- zstdFrameJob{seq: seq, data: chunk, done: done}
}

func (w *multiFrameZstdWriter) Write(p []byte) (int, error) {
	if w.closed {
		return 0, io.ErrClosedPipe
	}
	if err := w.getErr(); err != nil {
		return 0, err
	}
	total := len(p)
	for len(p) > 0 {
		if err := w.getErr(); err != nil {
			return total - len(p), err
		}
		avail := w.chunkSize - len(w.buf)
		n := len(p)
		if n > avail {
			n = avail
		}
		w.buf = append(w.buf, p[:n]...)
		p = p[n:]
		if len(w.buf) == w.chunkSize {
			w.submitCurrentChunk()
		}
	}
	return total, nil
}

func (w *multiFrameZstdWriter) Close() error {
	if w.closed {
		return w.getErr()
	}
	w.closed = true
	if len(w.buf) > 0 && w.getErr() == nil {
		w.submitCurrentChunk()
	}
	close(w.jobs)
	w.workerWG.Wait()
	close(w.orderCh)
	w.seqWG.Wait()
	return w.getErr()
}
