package snapshot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

const (
	multiRangeMinBytes      = 16 << 20
	multiRangeChunkBytes    = 16 << 20
	multiRangeWorkers       = 6
	multiRangeReadahead     = 8 // 8 * 16 MiB = 128 MiB bounded readahead
	multiRangeChunkAttempts = 3
)

type rangeChunkJob struct {
	start int64
	end   int64
	done  chan rangeChunkRes
}

type rangeChunkRes struct {
	buf []byte
	err error
}

// multiRangeHTTPStream fetches large HTTP snapshot archives over 6 concurrent
// ordered Range requests pinned to If-Range, keeping pipelined throughput high
// even across high-BDP / high-RTT links and retrying dropped chunks seamlessly.
type multiRangeHTTPStream struct {
	ctx              context.Context
	cancel           context.CancelFunc
	url              string
	totalSize        int64
	ifRangeValidator string
	chunkSize        int64
	idleTimeout      time.Duration

	jobs    chan rangeChunkJob
	orderCh chan chan rangeChunkRes
	bufPool sync.Pool
	wg      sync.WaitGroup

	curChunk  []byte
	curOff    int
	stickyErr error

	mu       sync.Mutex
	closed   bool
	firstErr error
}

func (s *multiRangeHTTPStream) recordRootErr(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.firstErr == nil {
		s.firstErr = err
	}
	s.mu.Unlock()
}

func (s *multiRangeHTTPStream) rootErr(fallback error) error {
	s.mu.Lock()
	err := s.firstErr
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return fallback
}

func newMultiRangeHTTPStream(parent context.Context, targetURL string, totalSize int64, ifRangeValidator string) *multiRangeHTTPStream {
	ctx, cancel := context.WithCancel(parent)
	s := &multiRangeHTTPStream{
		ctx:              ctx,
		cancel:           cancel,
		url:              targetURL,
		totalSize:        totalSize,
		ifRangeValidator: ifRangeValidator,
		chunkSize:        multiRangeChunkBytes,
		idleTimeout:      snapshotReadIdleTimeout,
		jobs:             make(chan rangeChunkJob, multiRangeWorkers),
		orderCh:          make(chan chan rangeChunkRes, multiRangeReadahead),
	}
	s.bufPool.New = func() any {
		b := make([]byte, s.chunkSize)
		return &b
	}

	for i := 0; i < multiRangeWorkers; i++ {
		s.wg.Add(1)
		go s.runWorker()
	}

	s.wg.Add(1)
	go s.runDispatcher()

	return s
}

func (s *multiRangeHTTPStream) runDispatcher() {
	defer s.wg.Done()
	defer close(s.jobs)
	defer close(s.orderCh)

	for start := int64(0); start < s.totalSize; start += s.chunkSize {
		end := start + s.chunkSize - 1
		if end >= s.totalSize {
			end = s.totalSize - 1
		}
		done := make(chan rangeChunkRes, 1)
		select {
		case s.orderCh <- done:
		case <-s.ctx.Done():
			return
		}
		select {
		case s.jobs <- rangeChunkJob{start: start, end: end, done: done}:
		case <-s.ctx.Done():
			done <- rangeChunkRes{err: s.ctx.Err()}
			return
		}
	}
}

func (s *multiRangeHTTPStream) runWorker() {
	defer s.wg.Done()
	for job := range s.jobs {
		buf, err := s.fetchChunkWithRetries(job.start, job.end)
		if err != nil {
			s.recordRootErr(err)
			s.cancel()
		}
		job.done <- rangeChunkRes{buf: buf, err: err}
	}
}

func (s *multiRangeHTTPStream) fetchChunkWithRetries(start, end int64) ([]byte, error) {
	expectedLen := int(end - start + 1)
	var lastErr error
	for attempt := 0; attempt < multiRangeChunkAttempts; attempt++ {
		if err := s.ctx.Err(); err != nil {
			return nil, err
		}
		buf, retryable, err := s.fetchChunkOnce(start, end, expectedLen)
		if err == nil {
			return buf, nil
		}
		lastErr = err
		if !retryable {
			return nil, err
		}
		if attempt+1 < multiRangeChunkAttempts {
			t := time.NewTimer(time.Duration(attempt+1) * 200 * time.Millisecond)
			select {
			case <-s.ctx.Done():
				t.Stop()
				return nil, s.ctx.Err()
			case <-t.C:
			}
		}
	}
	return nil, fmt.Errorf("range chunk %d-%d failed after %d attempts: %w", start, end, multiRangeChunkAttempts, lastErr)
}

func (s *multiRangeHTTPStream) fetchChunkOnce(start, end int64, expectedLen int) ([]byte, bool, error) {
	reqCtx, reqCancel := context.WithCancel(s.ctx)
	defer reqCancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, s.url, nil)
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("User-Agent", snapshotHTTPUserAgent)
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
	if s.ifRangeValidator != "" {
		req.Header.Set("If-Range", s.ifRangeValidator)
	}

	resp, err := snapshotHTTPClient.Do(req)
	if err != nil {
		return nil, true, err
	}
	defer resp.Body.Close()

	// Retry transient 429/5xx; fail closed on 200 OK (validator mismatch / ignored Range) or 4xx.
	if resp.StatusCode != http.StatusPartialContent {
		retryable := resp.StatusCode == http.StatusTooManyRequests ||
			resp.StatusCode == http.StatusInternalServerError ||
			resp.StatusCode == http.StatusBadGateway ||
			resp.StatusCode == http.StatusServiceUnavailable ||
			resp.StatusCode == http.StatusGatewayTimeout
		return nil, retryable, fmt.Errorf("expected HTTP 206 Partial Content for range %d-%d, got %s", start, end, resp.Status)
	}
	if s.ifRangeValidator != "" {
		if respETag := pickIfRangeValidator(resp.Header); respETag != s.ifRangeValidator {
			return nil, false, fmt.Errorf("chunk %d-%d missing/weak/mismatched validator (raw=%q, want %q)", start, end, resp.Header.Get("ETag"), s.ifRangeValidator)
		}
	}
	if _, _, err := parseAndValidateContentRange(resp.Header.Get("Content-Range"), start, end, s.totalSize); err != nil {
		return nil, false, fmt.Errorf("chunk %d-%d invalid Content-Range: %w", start, end, err)
	}
	if resp.ContentLength >= 0 && resp.ContentLength != int64(expectedLen) {
		return nil, false, fmt.Errorf("chunk %d-%d Content-Length %d != expected %d", start, end, resp.ContentLength, expectedLen)
	}

	bp := s.bufPool.Get().(*[]byte)
	if cap(*bp) < expectedLen {
		*bp = make([]byte, expectedLen)
	}
	buf := (*bp)[:expectedLen]

	nRead := 0
	sawEOF := false
	var timer *time.Timer
	if s.idleTimeout > 0 {
		timer = time.AfterFunc(s.idleTimeout, reqCancel)
		defer timer.Stop()
	}
	for nRead < expectedLen {
		if timer != nil {
			timer.Reset(s.idleTimeout)
		}
		n, rerr := resp.Body.Read(buf[nRead:])
		nRead += n
		if rerr != nil {
			if errors.Is(rerr, io.EOF) && nRead == expectedLen {
				sawEOF = true
				break
			}
			s.recycleBuf(buf)
			return nil, true, fmt.Errorf("short chunk read (%d/%d bytes): %w", nRead, expectedLen, rerr)
		}
	}
	// On chunked HTTP/1.1 or HTTP/2 streams where the exact-length Read did not
	// also observe EOF, issue a 1-byte probe expecting (0, io.EOF) so net/http
	// reuses the keep-alive connection and oversized 206 bodies are rejected.
	for zeroReads := 0; !sawEOF; {
		if timer != nil {
			timer.Reset(s.idleTimeout)
		}
		var extra [1]byte
		n, rerr := resp.Body.Read(extra[:])
		if n > 0 {
			s.recycleBuf(buf)
			return nil, false, fmt.Errorf("chunk %d-%d body exceeded expected %d bytes", start, end, expectedLen)
		}
		if errors.Is(rerr, io.EOF) {
			sawEOF = true
			break
		}
		if rerr != nil {
			s.recycleBuf(buf)
			return nil, true, fmt.Errorf("chunk %d-%d trailing read error: %w", start, end, rerr)
		}
		zeroReads++
		if zeroReads >= 8 {
			s.recycleBuf(buf)
			return nil, true, fmt.Errorf("chunk %d-%d trailing read made no progress", start, end)
		}
	}
	return buf, true, nil
}

func (s *multiRangeHTTPStream) recycleBuf(buf []byte) {
	if cap(buf) >= int(s.chunkSize) {
		b := buf[:0]
		s.bufPool.Put(&b)
	}
}

func (s *multiRangeHTTPStream) Read(p []byte) (int, error) {
	if s.stickyErr != nil {
		return 0, s.stickyErr
	}
	for s.curOff >= len(s.curChunk) {
		if s.curChunk != nil {
			s.recycleBuf(s.curChunk)
			s.curChunk = nil
			s.curOff = 0
		}
		resCh, ok := <-s.orderCh
		if !ok {
			if err := s.ctx.Err(); err != nil {
				root := s.rootErr(err)
				s.stickyErr = root
				return 0, root
			}
			return 0, io.EOF
		}
		res := <-resCh
		if res.err != nil {
			root := s.rootErr(res.err)
			s.stickyErr = root
			return 0, root
		}
		s.curChunk = res.buf
		s.curOff = 0
	}
	n := copy(p, s.curChunk[s.curOff:])
	s.curOff += n
	return n, nil
}

func (s *multiRangeHTTPStream) Abort() {
	if s != nil && s.cancel != nil {
		s.cancel()
	}
}

func (s *multiRangeHTTPStream) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	s.cancel()
	// Drain orderCh so dispatcher/workers cannot block attempting to enqueue.
	for resCh := range s.orderCh {
		res := <-resCh
		if res.buf != nil {
			s.recycleBuf(res.buf)
		}
	}
	s.wg.Wait()
	if s.curChunk != nil {
		s.recycleBuf(s.curChunk)
		s.curChunk = nil
	}
	return nil
}
