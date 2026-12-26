package directio

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func openRead(path string) (*os.File, bool, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_DIRECT, 0)
	if err != nil && directUnsupported(err) {
		f, err = os.Open(path)
		return f, false, err
	}
	return f, true, err
}

func createWrite(path string) (*os.File, bool, error) {
	const flags = os.O_WRONLY | os.O_CREATE | os.O_EXCL
	f, err := os.OpenFile(path, flags|unix.O_DIRECT, 0o644)
	if err != nil && directUnsupported(err) {
		// The file may have been created before the flag was refused.
		f, err = os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
		return f, false, err
	}
	return f, true, err
}

func directUnsupported(err error) bool { return errors.Is(err, unix.EINVAL) }

func clearDirect(f *os.File) error {
	conn, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var opErr error
	err = conn.Control(func(fd uintptr) {
		var flags int
		if flags, opErr = unix.FcntlInt(fd, unix.F_GETFL, 0); opErr == nil {
			_, opErr = unix.FcntlInt(fd, unix.F_SETFL, flags&^unix.O_DIRECT)
		}
	})
	return errors.Join(err, opErr)
}
