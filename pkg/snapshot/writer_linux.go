//go:build linux

package snapshot

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

// LowerBackgroundThreadPriority locks the calling goroutine to its OS thread
// and lowers both CPU nice (+10, keeping normal SCHED_OTHER progress so Go GC
// SIGURG pauses are never delayed) and Linux I/O priority (best-effort lowest
// tier 7, unprivileged). When pinSingleCPU is true and at least 4 CPUs are
// available in the process's current affinity mask (cgroup/taskset safe), it
// also pins the worker thread to the highest allowed CPU so single-worker
// snapshot L1/L2 traffic never migrates across replay cores. Call once at
// worker goroutine start and do NOT unlock — Go discards the locked OS thread
// cleanly on exit.
func LowerBackgroundThreadPriority() {
	lowerBackgroundThreadPriorityOpts(false, 0)
}

// LowerAndPinSingleBackgroundThread lowers CPU/I/O priority and pins the
// calling worker thread to one isolated CPU from the process's allowed cpuset.
// workerIdx selects distinct CPUs (0 = highest, 1 = second-highest when >= 8
// CPUs are allowed) so concurrent full and incremental workers do not share a
// single core.
func LowerAndPinSingleBackgroundThread(workerIdx int) {
	lowerBackgroundThreadPriorityOpts(true, workerIdx)
}

func lowerBackgroundThreadPriorityOpts(pinSingleCPU bool, workerIdx int) {
	runtime.LockOSThread()
	if pinSingleCPU {
		var allowed unix.CPUSet
		if err := unix.SchedGetaffinity(0, &allowed); err == nil && allowed.Count() >= 4 {
			rank := 0
			if workerIdx > 0 && allowed.Count() >= 8 {
				rank = workerIdx % 2
			}
			target := -1
			seen := 0
			for cpu := 1023; cpu >= 0; cpu-- {
				if allowed.IsSet(cpu) {
					target = cpu
					if seen == rank {
						break
					}
					seen++
				}
			}
			if target >= 0 {
				var mask unix.CPUSet
				mask.Zero()
				mask.Set(target)
				_ = unix.SchedSetaffinity(0, &mask)
			}
		}
	}
	_ = unix.Setpriority(unix.PRIO_PROCESS, 0, 10)
	// ioprio_set(IOPRIO_WHO_PROCESS=1, 0, IOPRIO_PRIO_VALUE(IOPRIO_CLASS_BE=2, 7))
	const ioprioWhoProcess = 1
	const ioprioBE7 = (2 << 13) | 7
	_, _, _ = unix.Syscall(unix.SYS_IOPRIO_SET, ioprioWhoProcess, 0, uintptr(ioprioBE7))
}

func lowerBackgroundThreadPriority() { lowerBackgroundThreadPriorityOpts(false, 0) }

const (
	writeSyncWindowBytes = 4 << 20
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
	dropCleanReadPagesFD(int(f.Fd()), off, length)
}

func dropCleanReadPagesFD(fd int, off, length int64) {
	if fd < 0 || length < 4096 {
		return
	}
	alignedOff := (off + pageMask) &^ pageMask
	end := (off + length) &^ pageMask
	if end <= alignedOff {
		return
	}
	_ = unix.Fadvise(fd, alignedOff, end-alignedOff, unix.FADV_DONTNEED)
}

// appendVecDirCache holds open O_DIRECTORY file descriptors so streaming ~500k
// AppendVec files via unix.Openat avoids repeated full-path VFS walks, *os.File
// heap allocations, and Go runtime finalizers.
type appendVecDirCache struct {
	dirs          map[string]int
	noatimeDenied map[int]bool
}

func newAppendVecDirCache() *appendVecDirCache {
	return &appendVecDirCache{
		dirs:          make(map[string]int, 8),
		noatimeDenied: make(map[int]bool, 8),
	}
}

func (c *appendVecDirCache) Close() {
	if c == nil {
		return
	}
	for _, fd := range c.dirs {
		_ = unix.Close(fd)
	}
	c.dirs = nil
}

type rawAppendVecStream struct {
	fd   int
	size int64
}

func (s *rawAppendVecStream) ReadFull(buf []byte) (int, error) {
	var total int
	for total < len(buf) {
		n, err := unix.Read(s.fd, buf[total:])
		if n > 0 {
			total += n
		}
		if err != nil {
			if err == syscall.EINTR {
				continue
			}
			return total, err
		}
		if n == 0 {
			if total == 0 {
				return 0, io.EOF
			}
			return total, io.ErrUnexpectedEOF
		}
	}
	return total, nil
}

func (s *rawAppendVecStream) HintSequential() {
	if s.fd >= 0 {
		_ = unix.Fadvise(s.fd, 0, 0, unix.FADV_SEQUENTIAL)
	}
}

func (s *rawAppendVecStream) DropPages(off, length int64) {
	dropCleanReadPagesFD(s.fd, off, length)
}

func (s *rawAppendVecStream) Close() {
	if s.fd >= 0 {
		_ = unix.Close(s.fd)
		s.fd = -1
	}
}

func (c *appendVecDirCache) OpenAndStat(fullPath string) (rawAppendVecStream, error) {
	dir, base := filepath.Split(fullPath)
	if dir == "" {
		dir = "."
	}
	dirfd, ok := c.dirs[dir]
	if !ok {
		fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		if err != nil {
			return rawAppendVecStream{fd: -1}, err
		}
		c.dirs[dir] = fd
		dirfd = fd
	}
	flags := unix.O_RDONLY | unix.O_CLOEXEC
	tryNoAtime := !c.noatimeDenied[dirfd]
	if tryNoAtime {
		flags |= unix.O_NOATIME
	}
	fd, err := unix.Openat(dirfd, base, flags, 0)
	if err != nil && tryNoAtime && errors.Is(err, syscall.EPERM) {
		c.noatimeDenied[dirfd] = true
		fd, err = unix.Openat(dirfd, base, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	}
	if err != nil {
		return rawAppendVecStream{fd: -1}, err
	}
	var st unix.Stat_t
	if serr := unix.Fstat(fd, &st); serr != nil {
		_ = unix.Close(fd)
		return rawAppendVecStream{fd: -1}, serr
	}
	return rawAppendVecStream{fd: fd, size: st.Size}, nil
}

// pageCacheWindowWriter writes sequentially to *os.File and, every 4 MiB window,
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
	pendingStart := w.lastSync &^ pageMask
	if w.hasPrevWin && w.prevStart < pendingStart {
		pendingStart = w.prevStart
	}
	if w.written > pendingStart {
		_ = unix.SyncFileRange(
			w.fd,
			pendingStart,
			w.written-pendingStart,
			unix.SYNC_FILE_RANGE_WAIT_BEFORE|unix.SYNC_FILE_RANGE_WRITE|unix.SYNC_FILE_RANGE_WAIT_AFTER,
		)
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
// so unpacking 500 GiB does not fill host RAM cache and trigger dirty-page
// writeback throttling.
type appendVecPageFlusher struct {
	ch        chan pendingAppendVecEvict
	workerWG  sync.WaitGroup
	fileWG    sync.WaitGroup
	mu        sync.RWMutex
	closed    bool
	onErr     func(error)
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
		if pf.onErr != nil {
			pf.onErr(err)
		}
	})
}

func isBenignSyncErr(err error) bool {
	return err == nil || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ESPIPE) || errors.Is(err, unix.ENOTSUP)
}

func newAppendVecPageFlusher(onErr func(error)) *appendVecPageFlusher {
	pf := &appendVecPageFlusher{
		ch:    make(chan pendingAppendVecEvict, 128),
		onErr: onErr,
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
