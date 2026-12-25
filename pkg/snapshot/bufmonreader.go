package snapshot

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/snapshotdl"
)

const (
	snapshotHTTPUserAgent   = "mithril/snapshot-dl"
	snapshotReadIdleTimeout = 25 * time.Second
	snapshotMaxAutoResumes  = 5
)

var snapshotHTTPClient = &http.Client{
	CheckRedirect: snapshotdl.SafeRedirectPolicy,
	Transport: &http.Transport{
		DialContext: snapshotdl.SafeSnapshotDialContext(&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}),
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 15 * time.Second,
		IdleConnTimeout:       60 * time.Second,
		MaxIdleConnsPerHost:   16,
	},
}

type singleStreamHTTPKey struct{}

// withSingleStreamHTTP disables multi-range parallel prefetch for short prefix
// reads (such as UnmarshalManifestFromSnapshot) so we don't spawn 6 workers and
// 128 MiB of readahead only to discard the stream after the first tar entry.
func withSingleStreamHTTP(ctx context.Context) context.Context {
	return context.WithValue(ctx, singleStreamHTTPKey{}, true)
}

func isSingleStreamHTTP(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(singleStreamHTTPKey{}).(bool)
	return v
}

// ProgressCallback is called with (bytesRead, totalBytes) to report download progress
type ProgressCallback func(bytesRead, totalBytes int64)

type streamAborter interface {
	Abort()
}

type bufmonreader struct {
	name            string
	b               io.Reader
	c               io.Closer
	abort           streamAborter
	strongValidator string
	bytesRead       int64
	totalSize       int64
	onProgress      atomic.Pointer[ProgressCallback]
}

func NewBufMonReader(name string, r io.ReadCloser, totalSize int64) *bufmonreader {
	return &bufmonreader{
		name:      name,
		b:         r,
		c:         r,
		totalSize: totalSize,
	}
}

type pageDropFileReader struct {
	f       *os.File
	offset  int64
	lastDrp int64
}

func (r *pageDropFileReader) Read(p []byte) (int, error) {
	n, err := r.f.Read(p)
	if n > 0 {
		r.offset += int64(n)
		const window = 16 << 20
		if r.offset-r.lastDrp >= window {
			end := r.offset &^ ((1 << 20) - 1)
			if end > r.lastDrp {
				dropCleanReadPages(r.f, r.lastDrp, end-r.lastDrp)
				r.lastDrp = end
			}
		}
	}
	return n, err
}

func (r *pageDropFileReader) Close() error {
	if r.offset > r.lastDrp {
		dropCleanReadPages(r.f, r.lastDrp, r.offset-r.lastDrp)
	}
	return r.f.Close()
}

func NewBufMonReaderFromFile(file *os.File) (*bufmonreader, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	hintSequentialRead(file)
	pd := &pageDropFileReader{f: file}

	return &bufmonreader{
		name:      file.Name(),
		b:         bufio.NewReaderSize(pd, 1<<20),
		c:         pd,
		totalSize: info.Size(),
	}, nil
}

func NewBufMonReaderHTTP(ctx context.Context, url string) (*bufmonreader, error) {
	return NewBufMonReaderHTTPWithSave(ctx, url, "")
}

// PartialSuffix is appended to snapshot files during download to mark them as incomplete.
// Once download completes successfully, the file is atomically renamed to remove this suffix.
const PartialSuffix = ".partial"

// NewBufMonReaderHTTPWithSave streams from HTTP URL with explicit timeouts,
// explicit User-Agent, mid-stream Range/If-Range resume, and optional buffered
// .partial disk saving.
func NewBufMonReaderHTTPWithSave(ctx context.Context, url string, savePath string) (*bufmonreader, error) {
	ctx = snapshotdl.ContextForSnapshotURL(ctx, url)
	headReq, err := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	if err != nil {
		return nil, fmt.Errorf("HEAD %s: %s", snapshotdl.RedactURL(url), snapshotdl.SanitizeURLError(err))
	}
	headReq.Header.Set("User-Agent", snapshotHTTPUserAgent)
	headResp, err := snapshotHTTPClient.Do(headReq)
	if err != nil {
		return nil, fmt.Errorf("HEAD %s: %s", snapshotdl.RedactURL(url), snapshotdl.SanitizeURLError(err))
	}
	totalSize := headResp.ContentLength
	acceptRanges := strings.Contains(strings.ToLower(headResp.Header.Get("Accept-Ranges")), "bytes")
	ifRangeValidator := pickIfRangeValidator(headResp.Header)
	finalURL := url
	if headResp.Request != nil {
		if snapshotdl.IsPublicDialOnly(headResp.Request.Context()) {
			ctx = snapshotdl.WithPublicDialOnly(ctx)
		}
		if headResp.Request.URL != nil {
			finalURL = headResp.Request.URL.String()
			ctx = snapshotdl.ContextForSnapshotURL(ctx, finalURL)
		}
	}
	headStatus := headResp.StatusCode
	headStatusStr := headResp.Status
	_ = headResp.Body.Close()
	if headStatus == http.StatusMethodNotAllowed || headStatus == http.StatusNotImplemented || headStatus == http.StatusForbidden {
		totalSize = -1
		acceptRanges = false
		ifRangeValidator = ""
	} else if headStatus != http.StatusOK {
		return nil, fmt.Errorf("HEAD %s: had not-ok status: %s", snapshotdl.RedactURL(url), headStatusStr)
	}

	var streamReadCloser io.ReadCloser
	var aborter streamAborter
	if acceptRanges && totalSize >= multiRangeMinBytes && ifRangeValidator != "" && !isSingleStreamHTTP(ctx) {
		mr := newMultiRangeHTTPStream(ctx, finalURL, totalSize, ifRangeValidator)
		streamReadCloser = mr
		aborter = mr
	} else {
		reqCtx, reqCancel := context.WithCancel(ctx)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, finalURL, nil)
		if err != nil {
			reqCancel()
			return nil, fmt.Errorf("creating GET %s request: %s", snapshotdl.RedactURL(finalURL), snapshotdl.SanitizeURLError(err))
		}
		req.Header.Set("User-Agent", snapshotHTTPUserAgent)
		resp, err := snapshotHTTPClient.Do(req)
		if err != nil {
			reqCancel()
			return nil, fmt.Errorf("GET %s: %s", snapshotdl.RedactURL(finalURL), snapshotdl.SanitizeURLError(err))
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			reqCancel()
			return nil, fmt.Errorf("GET %s: had not-ok status: %s", snapshotdl.RedactURL(finalURL), resp.Status)
		}
		if resp.Request != nil {
			if snapshotdl.IsPublicDialOnly(resp.Request.Context()) {
				ctx = snapshotdl.WithPublicDialOnly(ctx)
			}
			if resp.Request.URL != nil {
				finalURL = resp.Request.URL.String()
				ctx = snapshotdl.ContextForSnapshotURL(ctx, finalURL)
			}
		}
		streamCtx, streamCancel := context.WithCancel(ctx)
		// Never retain potentially stale HEAD metadata once a GET stream takes over.
		totalSize = resp.ContentLength
		acceptRanges = strings.Contains(strings.ToLower(resp.Header.Get("Accept-Ranges")), "bytes")
		ifRangeValidator = pickIfRangeValidator(resp.Header)

		rs := &resumableHTTPStream{
			ctx:              streamCtx,
			streamCancel:     streamCancel,
			reqCancel:        reqCancel,
			url:              finalURL,
			body:             resp.Body,
			totalSize:        totalSize,
			acceptRanges:     acceptRanges,
			ifRangeValidator: ifRangeValidator,
			idleTimeout:      snapshotReadIdleTimeout,
		}
		streamReadCloser = rs
		aborter = rs
	}

	var reader io.Reader = streamReadCloser
	var closer io.Closer = streamReadCloser

	if savePath != "" {
		partialPath := savePath + PartialSuffix
		outFile, err := os.Create(partialPath)
		if err != nil {
			_ = streamReadCloser.Close()
			return nil, fmt.Errorf("creating save file %s: %w", partialPath, err)
		}
		sink := newArchiveSinkWriter(outFile)
		bw := bufio.NewWriterSize(sink, 1<<20)
		fc := &flushedFileCloser{bw: bw, sink: sink, f: outFile}
		reader = io.TeeReader(streamReadCloser, bw)
		closer = &multiCloser{closers: []io.Closer{streamReadCloser, fc}}
	}

	return &bufmonreader{
		name:            snapshotdl.RedactURL(finalURL),
		b:               reader,
		c:               closer,
		abort:           aborter,
		strongValidator: ifRangeValidator,
		totalSize:       totalSize,
	}, nil
}

// pickIfRangeValidator returns an HTTP validator suitable for Range/If-Range
// stitching: only a quoted strong ETag (RFC 9110 §8.8.3, excluding weak W/ or w/)
// guarantees byte-identity.
func pickIfRangeValidator(h http.Header) string {
	etag := strings.TrimSpace(h.Get("ETag"))
	if len(etag) >= 2 && etag[0] == '"' && etag[len(etag)-1] == '"' {
		return etag
	}
	return ""
}

func parseAndValidateContentRange(cr string, wantStart, wantEnd, wantTotal int64) (int64, int64, error) {
	cr = strings.TrimSpace(cr)
	if !strings.HasPrefix(strings.ToLower(cr), "bytes ") {
		return 0, 0, fmt.Errorf("missing/invalid Content-Range %q", cr)
	}
	spec := strings.TrimSpace(cr[len("bytes "):])
	slash := strings.IndexByte(spec, '/')
	if slash <= 0 || slash+1 >= len(spec) {
		return 0, 0, fmt.Errorf("malformed Content-Range %q", cr)
	}
	rangePart := spec[:slash]
	totalPart := strings.TrimSpace(spec[slash+1:])
	dash := strings.IndexByte(rangePart, '-')
	if dash <= 0 || dash+1 >= len(rangePart) {
		return 0, 0, fmt.Errorf("malformed Content-Range span %q", cr)
	}
	gotStart, err1 := strconv.ParseInt(rangePart[:dash], 10, 64)
	gotEnd, err2 := strconv.ParseInt(rangePart[dash+1:], 10, 64)
	gotTotal, err3 := strconv.ParseInt(totalPart, 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || gotStart < 0 || gotEnd < gotStart || gotTotal <= gotEnd {
		return 0, 0, fmt.Errorf("invalid Content-Range numbers %q", cr)
	}
	if gotStart != wantStart {
		return 0, 0, fmt.Errorf("Content-Range start %d != requested %d", gotStart, wantStart)
	}
	if wantEnd >= 0 && gotEnd != wantEnd {
		return 0, 0, fmt.Errorf("Content-Range end %d != requested %d", gotEnd, wantEnd)
	}
	if wantTotal > 0 && gotTotal != wantTotal {
		return 0, 0, fmt.Errorf("Content-Range total %d != expected %d", gotTotal, wantTotal)
	}
	return gotEnd, gotTotal, nil
}

// resumableHTTPStream wraps an HTTP response body with an idle-read watchdog
// and seamless Range/If-Range reconnects on mid-stream drops.
type resumableHTTPStream struct {
	ctx              context.Context
	url              string
	body             io.ReadCloser
	readGen          uint64
	offset           int64
	totalSize        int64
	acceptRanges     bool
	ifRangeValidator string
	idleTimeout      time.Duration
	streamCancel     context.CancelFunc
	reqCancel        context.CancelFunc
	resumes          int
	closed           bool
	stickyErr        error
	pendingErr       error
	timedOutGen      uint64
	mu               sync.Mutex
}

var errSnapshotStreamIdleTimeout = errors.New("snapshot HTTP stream read idle timeout")

func (s *resumableHTTPStream) Read(p []byte) (int, error) {
	for {
		if s.stickyErr != nil {
			return 0, s.stickyErr
		}
		if err := s.ctx.Err(); err != nil {
			s.stickyErr = err
			return 0, err
		}
		if s.totalSize > 0 && s.offset >= s.totalSize {
			return 0, io.EOF
		}

		// Handle an error or watchdog timeout observed on the previous (n > 0) read
		// before attempting another read from the invalidated body.
		if s.pendingErr != nil {
			err := s.pendingErr
			s.pendingErr = nil
			if errors.Is(err, io.EOF) && (s.totalSize <= 0 || s.offset >= s.totalSize) {
				return 0, io.EOF
			}
			if !s.canResume() || !s.reconnect() {
				if errors.Is(err, io.EOF) && s.totalSize > 0 && s.offset < s.totalSize {
					err = io.ErrUnexpectedEOF
				}
				s.stickyErr = err
				return 0, err
			}
		}

		readBuf := p
		if s.totalSize > 0 {
			if rem := s.totalSize - s.offset; int64(len(readBuf)) > rem {
				readBuf = readBuf[:int(rem)]
			}
		}

		s.mu.Lock()
		body := s.body
		closed := s.closed
		s.readGen++
		gen := s.readGen
		var timer *time.Timer
		if !closed && body != nil && s.idleTimeout > 0 {
			timer = time.AfterFunc(s.idleTimeout, func() {
				s.mu.Lock()
				match := !s.closed && s.body == body && s.readGen == gen
				if match {
					s.timedOutGen = gen
				}
				rc := s.reqCancel
				s.mu.Unlock()
				if !match {
					return
				}
				if rc != nil {
					// Cancel only this attempt's request context rather than racing
					// body.Close() concurrently with body.Read().
					rc()
				} else {
					_ = body.Close()
				}
			})
		}
		s.mu.Unlock()
		if closed {
			if timer != nil {
				timer.Stop()
			}
			if err := s.ctx.Err(); err != nil {
				s.stickyErr = err
				return 0, err
			}
			s.stickyErr = net.ErrClosed
			return 0, net.ErrClosed
		}
		if body == nil {
			if timer != nil {
				timer.Stop()
			}
			if s.canResume() && s.reconnect() {
				continue
			}
			s.stickyErr = errSnapshotStreamIdleTimeout
			return 0, s.stickyErr
		}

		n, err := body.Read(readBuf)
		if timer != nil {
			timer.Stop()
		}
		s.mu.Lock()
		timedOut := s.timedOutGen == gen
		wasClosed := s.closed
		s.readGen++
		s.mu.Unlock()

		if n > 0 {
			s.offset += int64(n)
			if wasClosed {
				if cErr := s.ctx.Err(); cErr != nil {
					s.stickyErr = cErr
				} else {
					s.stickyErr = net.ErrClosed
				}
			} else if timedOut {
				if err != nil && !errors.Is(err, io.EOF) {
					s.pendingErr = err
				} else {
					s.pendingErr = errSnapshotStreamIdleTimeout
				}
			} else if err != nil {
				s.pendingErr = err
			}
			return n, nil
		}
		if wasClosed {
			if cErr := s.ctx.Err(); cErr != nil {
				s.stickyErr = cErr
				return 0, cErr
			}
			s.stickyErr = net.ErrClosed
			return 0, net.ErrClosed
		}
		if timedOut && (err == nil || errors.Is(err, io.EOF)) {
			err = errSnapshotStreamIdleTimeout
		}
		if err == nil {
			continue
		}
		if errors.Is(err, io.EOF) && (s.totalSize <= 0 || s.offset >= s.totalSize) {
			return 0, io.EOF
		}
		if !s.canResume() || !s.reconnect() {
			if errors.Is(err, io.EOF) && s.totalSize > 0 && s.offset < s.totalSize {
				err = io.ErrUnexpectedEOF
			}
			s.stickyErr = err
			return 0, err
		}
	}
}

func (s *resumableHTTPStream) canResume() bool {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if s.ctx.Err() != nil || closed || !s.acceptRanges || s.ifRangeValidator == "" || s.offset <= 0 {
		return false
	}
	return s.resumes < snapshotMaxAutoResumes
}

func (s *resumableHTTPStream) reconnect() bool {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return false
	}
	s.readGen++
	oldBody := s.body
	oldCancel := s.reqCancel
	s.body = nil
	s.reqCancel = nil
	s.resumes++
	resumes := s.resumes
	s.mu.Unlock()
	if oldCancel != nil {
		oldCancel()
	}
	if oldBody != nil {
		_ = oldBody.Close()
	}

	reqCtx, reqCancel := context.WithCancel(s.ctx)
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, s.url, nil)
	if err != nil {
		reqCancel()
		return false
	}
	req.Header.Set("User-Agent", snapshotHTTPUserAgent)
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-", s.offset))
	if s.ifRangeValidator != "" {
		req.Header.Set("If-Range", s.ifRangeValidator)
	}
	resp, err := snapshotHTTPClient.Do(req)
	if err != nil {
		reqCancel()
		return false
	}
	// Only resume if server honors 206 Partial Content; 200 OK means file rotated or range refused.
	if resp.StatusCode != http.StatusPartialContent {
		_ = resp.Body.Close()
		reqCancel()
		return false
	}
	if s.ifRangeValidator != "" {
		if respETag := pickIfRangeValidator(resp.Header); respETag != s.ifRangeValidator {
			_ = resp.Body.Close()
			reqCancel()
			mlog.Log.Warnf("HTTP snapshot resume rejected missing/weak/mismatched validator (raw=%q != %q): %s",
				resp.Header.Get("ETag"), s.ifRangeValidator, snapshotdl.RedactURL(s.url))
			return false
		}
	}
	wantEnd := int64(-1)
	if s.totalSize > 0 {
		wantEnd = s.totalSize - 1
	}
	gotEnd, gotTotal, err := parseAndValidateContentRange(resp.Header.Get("Content-Range"), s.offset, wantEnd, s.totalSize)
	if err != nil {
		_ = resp.Body.Close()
		reqCancel()
		mlog.Log.Warnf("HTTP snapshot resume rejected invalid Content-Range (%v): %s", err, snapshotdl.RedactURL(s.url))
		return false
	}
	if s.totalSize <= 0 {
		if gotEnd != gotTotal-1 {
			_ = resp.Body.Close()
			reqCancel()
			mlog.Log.Warnf("HTTP snapshot resume rejected truncated Content-Range span (%d != %d): %s", gotEnd, gotTotal-1, snapshotdl.RedactURL(s.url))
			return false
		}
		s.totalSize = gotTotal
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = resp.Body.Close()
		reqCancel()
		return false
	}
	s.body = resp.Body
	s.reqCancel = reqCancel
	s.mu.Unlock()
	mlog.Log.Warnf("HTTP snapshot stream resumed at offset %d (%d/%d): %s", s.offset, resumes, snapshotMaxAutoResumes, snapshotdl.RedactURL(s.url))
	return true
}

func (s *resumableHTTPStream) Abort() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.closed = true
	s.readGen++
	body := s.body
	reqCancel := s.reqCancel
	streamCancel := s.streamCancel
	s.body = nil
	s.reqCancel = nil
	s.mu.Unlock()
	if reqCancel != nil {
		reqCancel()
	}
	if streamCancel != nil {
		streamCancel()
	}
	if body != nil {
		_ = body.Close()
	}
}

func (s *resumableHTTPStream) Close() error {
	s.mu.Lock()
	s.closed = true
	s.readGen++
	body := s.body
	reqCancel := s.reqCancel
	streamCancel := s.streamCancel
	s.body = nil
	s.reqCancel = nil
	s.mu.Unlock()
	if reqCancel != nil {
		reqCancel()
	}
	if streamCancel != nil {
		streamCancel()
	}
	if body != nil {
		return body.Close()
	}
	return nil
}

type flushedFileCloser struct {
	bw   *bufio.Writer
	sink archiveSinkWriter
	f    *os.File
}

func (c *flushedFileCloser) Close() error {
	err1 := c.bw.Flush()
	if c.sink != nil {
		c.sink.FlushAndEvict()
	}
	err2 := c.f.Close()
	if err1 != nil {
		return err1
	}
	return err2
}

// FinalizePartialDownload atomically renames a completed .partial file to its final name.
func FinalizePartialDownload(savePath string) error {
	if savePath == "" {
		return nil
	}
	partialPath := savePath + PartialSuffix
	if _, err := os.Stat(partialPath); os.IsNotExist(err) {
		return nil
	}
	if err := os.Rename(partialPath, savePath); err != nil {
		return fmt.Errorf("failed to finalize snapshot %s: %w", savePath, err)
	}
	mlog.Log.FileOnlyf("Finalized snapshot download: %s", savePath)
	return nil
}

// CleanupPartialDownload removes a .partial file if it exists.
func CleanupPartialDownload(savePath string) {
	if savePath == "" {
		return
	}
	partialPath := savePath + PartialSuffix
	if _, err := os.Stat(partialPath); err == nil {
		mlog.Log.Infof("Cleaning up partial download: %s", partialPath)
		os.Remove(partialPath)
	}
}

type multiCloser struct {
	closers []io.Closer
}

func (mc *multiCloser) Close() error {
	var firstErr error
	for _, c := range mc.closers {
		if err := c.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (x *bufmonreader) SetProgressCallback(cb ProgressCallback) {
	x.onProgress.Store(&cb)
}

func (x *bufmonreader) TotalSize() int64 {
	return x.totalSize
}

func (x *bufmonreader) Read(p []byte) (int, error) {
	n, err := x.b.Read(p)
	x.bytesRead += int64(n)
	if cb := x.onProgress.Load(); cb != nil && *cb != nil {
		(*cb)(x.bytesRead, x.totalSize)
	}
	return n, err
}

func (x *bufmonreader) AbortStream() {
	if x != nil && x.abort != nil {
		x.abort.Abort()
	}
}

func (x *bufmonreader) Close() error {
	if x.c != nil {
		return x.c.Close()
	}
	return nil
}
