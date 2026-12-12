//go:build linux

package snapshot

import (
	"errors"
	"io"
	"os"
	"runtime"
	"sync"

	"golang.org/x/sys/unix"
)

// LowerBackgroundThreadPriority locks the calling goroutine to its OS thread
// and lowers both CPU nice (+10) and Linux I/O priority (best-effort lowest
// tier 7, which works unprivileged) so background snapshot workers yield to
// replay threads on CFS and NVMe queues. Call once at worker goroutine start
// and do NOT unlock — Go discards the locked OS thread cleanly on exit.
func LowerBackgroundThreadPriority() {
	runtime.LockOSThread()
	_ = unix.Setpriority(unix.PRIO_PROCESS, 0, 10)
	// ioprio_set(IOPRIO_WHO_PROCESS=1, 0, IOPRIO_PRIO_VALUE(IOPRIO_CLASS_BE=2, 7))
	const ioprioWhoProcess = 1
	const ioprioBE7 = (2 << 13) | 7
	_, _, _ = unix.Syscall(unix.SYS_IOPRIO_SET, ioprioWhoProcess, 0, uintptr(ioprioBE7))
}

func lowerBackgroundThreadPriority() { LowerBackgroundThreadPriority() }

const (
	writeSyncWindowBytes = 16 << 20
	pageMask             = int64(4096 - 1)
)

func hintSequentialRead(f *os.File) {
	if f != nil {
		_ = unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_SEQUENTIAL)
	}
}

func dropCleanReadPages(f *os.File, off, length int64) {
	if f == nil || length < 4096 {
		return
	}
	alignedOff := (off + pageMask) &^ pageMask
	end := (off + length) &^ pageMask
	if end <= alignedOff {
		return
	}
	_ = unix.Fadvise(int(f.Fd()), alignedOff, end-alignedOff, unix.FADV_DONTNEED)
}

// pageCacheWindowWriter writes sequentially to *os.File and, every 16 MiB window,
// starts asynchronous writeback for the newly dirty window, waits on the previous
// window, and drops its clean pages from the Linux page cache.
type pageCacheWindowWriter struct {
	f          *os.File
	fd         int
	written    int64
	lastSync   int64
	prevStart  int64
	prevLen    int64
	hasPrevWin bool
}

type archiveSinkWriter interface {
	io.Writer
	FlushAndEvict()
}

func newArchiveSinkWriter(f *os.File) archiveSinkWriter {
	return &pageCacheWindowWriter{
		f:  f,
		fd: int(f.Fd()),
	}
}

func (w *pageCacheWindowWriter) FlushAndEvict() {
	if w == nil || w.f == nil || w.written <= 0 {
		return
	}
	_ = unix.Fadvise(w.fd, 0, w.written, unix.FADV_DONTNEED)
}

func (w *pageCacheWindowWriter) Write(p []byte) (int, error) {
	n, err := w.f.Write(p)
	w.written += int64(n)
	if w.written-w.lastSync >= writeSyncWindowBytes {
		if ferr := w.flushWindow(); ferr != nil && err == nil {
			return n, ferr
		}
	}
	return n, err
}

func (w *pageCacheWindowWriter) flushWindow() error {
	curEnd := w.written &^ pageMask
	if curEnd <= w.lastSync {
		return nil
	}
	if w.hasPrevWin && w.prevLen > 0 {
		if err := unix.SyncFileRange(w.fd, w.prevStart, w.prevLen, unix.SYNC_FILE_RANGE_WAIT_BEFORE); !isBenignSyncErr(err) {
			return err
		}
		_ = unix.Fadvise(w.fd, w.prevStart, w.prevLen, unix.FADV_DONTNEED)
	}
	curStart := w.lastSync &^ pageMask
	curLen := curEnd - curStart
	if curLen > 0 {
		if err := unix.SyncFileRange(w.fd, curStart, curLen, unix.SYNC_FILE_RANGE_WRITE); !isBenignSyncErr(err) {
			return err
		}
		w.prevStart = curStart
		w.prevLen = curLen
		w.hasPrevWin = true
	}
	w.lastSync = curEnd
	return nil
}

type pendingAppendVecEvict struct {
	f    *os.File
	size int64
}

// appendVecPageFlusher writes AppendVec files on snapshot extract, starts async
// DMA writeback immediately, and drops clean pages in bounded background workers
// so unpacking 500 GiB does not fill host RAM cache and trigger the 50 MB/s dirty cliff.
type appendVecPageFlusher struct {
	ch        chan pendingAppendVecEvict
	workerWG  sync.WaitGroup
	fileWG    sync.WaitGroup
	mu        sync.RWMutex
	closed    bool
	errOnce   sync.Once
	flushErr  error
	closeOnce sync.Once
}

func (pf *appendVecPageFlusher) recordErr(err error) {
	if err == nil {
		return
	}
	pf.errOnce.Do(func() {
		pf.flushErr = err
	})
}

func isBenignSyncErr(err error) bool {
	return err == nil || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ESPIPE) || errors.Is(err, unix.ENOTSUP)
}

func newAppendVecPageFlusher() *appendVecPageFlusher {
	pf := &appendVecPageFlusher{
		ch: make(chan pendingAppendVecEvict, 128),
	}
	for i := 0; i < 8; i++ {
		pf.workerWG.Add(1)
		go func() {
			defer pf.workerWG.Done()
			for item := range pf.ch {
				fd := int(item.f.Fd())
				if item.size >= (64 << 10) {
					if err := unix.SyncFileRange(fd, 0, item.size, unix.SYNC_FILE_RANGE_WAIT_BEFORE); !isBenignSyncErr(err) {
						pf.recordErr(err)
					}
				}
				if item.size > 0 {
					_ = unix.Fadvise(fd, 0, item.size, unix.FADV_DONTNEED)
				}
				if err := item.f.Close(); err != nil {
					pf.recordErr(err)
				}
				pf.fileWG.Done()
			}
		}()
	}
	return pf
}

func (pf *appendVecPageFlusher) WriteFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	n := int64(len(data))
	written := 0
	for written < len(data) {
		m, werr := f.Write(data[written:])
		written += m
		if werr != nil {
			_ = f.Close()
			return werr
		}
	}
	if n > 0 {
		if err := unix.SyncFileRange(int(f.Fd()), 0, n, unix.SYNC_FILE_RANGE_WRITE); !isBenignSyncErr(err) {
			_ = f.Close()
			return err
		}
	}
	if pf == nil {
		return f.Close()
	}
	pf.mu.RLock()
	if pf.closed {
		pf.mu.RUnlock()
		return f.Close()
	}
	pf.fileWG.Add(1)
	pf.ch <- pendingAppendVecEvict{f: f, size: n}
	pf.mu.RUnlock()
	return nil
}

// Wait blocks until all queued AppendVec files have been flushed, evicted, and closed,
// returning any async sync/close error while keeping the flusher open for subsequent phases.
func (pf *appendVecPageFlusher) Wait() error {
	if pf == nil {
		return nil
	}
	pf.fileWG.Wait()
	return pf.flushErr
}

func (pf *appendVecPageFlusher) Close() {
	if pf == nil {
		return
	}
	pf.closeOnce.Do(func() {
		pf.mu.Lock()
		pf.closed = true
		close(pf.ch)
		pf.mu.Unlock()
		pf.workerWG.Wait()
	})
}
