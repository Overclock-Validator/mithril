//go:build !linux

package snapshot

import (
	"io"
	"os"
)

func hintSequentialRead(*os.File) {}

func dropCleanReadPages(*os.File, int64, int64) {}

func LowerBackgroundThreadPriority() {}

func lowerBackgroundThreadPriority() {}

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

func newAppendVecPageFlusher() *appendVecPageFlusher { return &appendVecPageFlusher{} }

func (*appendVecPageFlusher) WriteFile(path string, data []byte) error {
	return os.WriteFile(path, data, 0o644)
}

func (*appendVecPageFlusher) Wait() error { return nil }

func (*appendVecPageFlusher) Close() {}
