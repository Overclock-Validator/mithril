//go:build !darwin

package node

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
)

func mithrilProcessIDs() ([]int, error) {
	if runtime.GOOS != "linux" {
		return nil, errors.New("cannot inspect running processes on this platform")
	}
	return linuxMithrilProcessIDs("/proc")
}

func linuxMithrilProcessIDs(root string) ([]int, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	seenSelf := false
	var pids []int
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 0 || !entry.IsDir() {
			continue
		}
		if pid == os.Getpid() {
			seenSelf = true
			continue
		}
		name, err := os.ReadFile(filepath.Join(root, entry.Name(), "comm"))
		if procEntryGone(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if string(name) == "mithril\n" {
			pids = append(pids, pid)
		}
	}
	if !seenSelf {
		return nil, errors.New("process table does not contain this process")
	}
	return pids, nil
}

func mithrilProcessArgs(pid int) ([]string, error) {
	return linuxProcessArgs(filepath.Join("/proc", strconv.Itoa(pid)))
}

func procEntryGone(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH)
}

func linuxProcessArgs(dir string) ([]string, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "cmdline"))
	if err == nil {
		if len(raw) > 0 && raw[len(raw)-1] == 0 {
			return strings.Split(string(raw[:len(raw)-1]), "\x00"), nil
		}
		err = errors.New("process arguments unavailable")
	}
	// Empty argv alone does not prove exit. Even a zombie thread-group
	// leader can have surviving threads.
	status, statusErr := os.ReadFile(filepath.Join(dir, "status"))
	if statusErr == nil && bytes.Contains(status, []byte("\nState:\tZ (zombie)\n")) &&
		bytes.Contains(status, []byte("\nThreads:\t1\n")) {
		return nil, os.ErrProcessDone
	}
	if procEntryGone(statusErr) {
		if _, dirErr := os.Stat(dir); procEntryGone(dirErr) {
			return nil, os.ErrProcessDone
		}
	}
	return nil, err
}
