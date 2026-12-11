//go:build !linux

package snapshot

import (
	"io"
	"os"
)

func hintSequentialRead(*os.File) {}

func dropCleanReadPages(*os.File, int64, int64) {}

func newArchiveSinkWriter(f *os.File) io.Writer {
	return f
}

type appendVecPageFlusher struct{}

func newAppendVecPageFlusher() *appendVecPageFlusher { return &appendVecPageFlusher{} }

func (*appendVecPageFlusher) WriteFile(path string, data []byte) error {
	return os.WriteFile(path, data, 0o644)
}

func (*appendVecPageFlusher) Wait() error { return nil }

func (*appendVecPageFlusher) Close() {}
