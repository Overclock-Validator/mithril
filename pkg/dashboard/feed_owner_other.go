//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris)

package dashboard

import (
	"errors"
	"os"
)

// Ownership cannot be checked here, so the private-directory check fails
// closed and stale sockets are never removed.
func ownedByEffectiveUser(os.FileInfo) bool { return false }

func isConnectionRefused(error) bool { return false }

func lockFeedSocket(string) (*os.File, error) {
	return nil, errors.New("dashboard feed socket locking is unavailable on this platform")
}
