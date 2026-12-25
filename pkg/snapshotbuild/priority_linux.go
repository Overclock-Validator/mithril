package snapshotbuild

import (
	"runtime"

	"golang.org/x/sys/unix"
)

// lowPriority lowers the CPU priority of the calling goroutine's thread for
// good. The goroutine must end without unlocking, which ends the thread too.
func lowPriority() {
	runtime.LockOSThread()
	// 10 rather than 19: a thread that hardly ever runs would delay the short
	// pauses the Go runtime needs from every thread.
	_ = unix.Setpriority(unix.PRIO_PROCESS, unix.Gettid(), 10)
}
