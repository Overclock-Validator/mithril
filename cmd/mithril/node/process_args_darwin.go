package node

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

func mithrilProcessIDs() ([]int, error) {
	procs, err := unix.SysctlKinfoProcSlice("kern.proc.all")
	if err != nil {
		return nil, err
	}
	var pids []int
	for _, proc := range procs {
		if unix.ByteSliceToString(proc.Proc.P_comm[:]) == "mithril" {
			pids = append(pids, int(proc.Proc.P_pid))
		}
	}
	return pids, nil
}

func mithrilProcessArgs(pid int) ([]string, error) {
	raw, err := unix.SysctlRaw("kern.procargs2", pid)
	if err == nil {
		var args []string
		args, err = darwinProcessArgs(raw)
		if err == nil {
			return args, nil
		}
	}
	procs, lookupErr := unix.SysctlKinfoProcSlice("kern.proc.pid", pid)
	return nil, darwinProcessReadError(pid, err, procs, lookupErr)
}

func darwinProcessReadError(pid int, readErr error, procs []unix.KinfoProc, lookupErr error) error {
	// KERN_PROCARGS2 returns EINVAL for both a vanished PID and an
	// unreadable live process. Only trust a successful PID-specific lookup.
	const zombie = 5 // SZOMB in <sys/proc.h>.
	if lookupErr == nil && (len(procs) == 0 ||
		len(procs) == 1 && int(procs[0].Proc.P_pid) == pid && procs[0].Proc.P_stat == zombie) {
		return os.ErrProcessDone
	}
	return readErr
}

// KERN_PROCARGS2 returns argc, the executable path, NUL padding, argv, then
// the environment. Only consume the kernel's argc argument strings.
func darwinProcessArgs(raw []byte) ([]string, error) {
	if len(raw) < 4 {
		return nil, io.ErrUnexpectedEOF
	}
	argc := binary.NativeEndian.Uint32(raw[:4])
	_, rest, ok := bytes.Cut(raw[4:], []byte{0})
	if !ok || argc == 0 {
		return nil, io.ErrUnexpectedEOF
	}
	rest = bytes.TrimLeft(rest, "\x00")
	var args []string
	for range argc {
		arg, tail, ok := bytes.Cut(rest, []byte{0})
		if !ok {
			return nil, io.ErrUnexpectedEOF
		}
		args = append(args, string(arg))
		rest = tail
	}
	return args, nil
}
