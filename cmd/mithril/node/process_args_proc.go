//go:build !darwin

package node

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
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
		if processGone(err) {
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
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || raw[len(raw)-1] != 0 {
		return nil, errors.New("process arguments unavailable")
	}
	return strings.Split(string(raw[:len(raw)-1]), "\x00"), nil
}
