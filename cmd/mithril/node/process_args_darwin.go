package node

import (
	"bytes"
	"encoding/binary"
	"io"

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
	if err != nil {
		return nil, err
	}
	return darwinProcessArgs(raw)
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
