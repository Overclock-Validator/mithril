//go:build !linux

package directio

import "os"

func openRead(path string) (*os.File, bool, error) {
	f, err := os.Open(path)
	return f, false, err
}

func createWrite(path string) (*os.File, bool, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	return f, false, err
}

func directUnsupported(error) bool { return false }
func clearDirect(*os.File) error   { return nil }
