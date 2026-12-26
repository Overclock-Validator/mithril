//go:build !linux

package snapshot

import (
	"io"
	"os"
)

func hintSequentialRead(*os.File) {}

func dropCleanReadPages(*os.File, int64, int64) {}

func LowerBackgroundThreadPriority() {}

func LowerAndPinSingleBackgroundThread(int) {}

func lowerBackgroundThreadPriority() {}

type appendVecDirCache struct{}

func newAppendVecDirCache() *appendVecDirCache { return &appendVecDirCache{} }
func (c *appendVecDirCache) Close()            {}

type rawAppendVecStream struct {
	f    *os.File
	size int64
}

func (s *rawAppendVecStream) ReadFull(buf []byte) (int, error) { return io.ReadFull(s.f, buf) }
func (s *rawAppendVecStream) HintSequential()                  {}
func (s *rawAppendVecStream) DropPages(off, length int64)      {}
func (s *rawAppendVecStream) Close() {
	if s.f != nil {
		_ = s.f.Close()
		s.f = nil
	}
}

func (c *appendVecDirCache) OpenAndStat(fullPath string) (rawAppendVecStream, error) {
	f, err := os.Open(fullPath)
	if err != nil {
		return rawAppendVecStream{}, err
	}
	fi, serr := f.Stat()
	if serr != nil {
		_ = f.Close()
		return rawAppendVecStream{}, serr
	}
	return rawAppendVecStream{f: f, size: fi.Size()}, nil
}

type archiveSinkWriter interface {
	io.Writer
	FlushAndEvict()
}

type noopArchiveSinkWriter struct {
	*os.File
}

func (noopArchiveSinkWriter) FlushAndEvict() {}

func newArchiveSinkWriter(f *os.File) archiveSinkWriter {
	return noopArchiveSinkWriter{File: f}
}

type appendVecPageFlusher struct{}

func newAppendVecPageFlusher(func(error)) *appendVecPageFlusher { return &appendVecPageFlusher{} }

func (*appendVecPageFlusher) WriteFile(path string, data []byte) error {
	return os.WriteFile(path, data, 0o644)
}

func (*appendVecPageFlusher) Wait() error { return nil }

func (*appendVecPageFlusher) Close() {}
