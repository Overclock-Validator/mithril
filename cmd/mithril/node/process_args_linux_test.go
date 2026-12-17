package node

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
)

func TestLinuxProcessArgsSkipOnlyConfirmedExit(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "42")
	if _, err := linuxProcessArgs(dir); !errors.Is(err, os.ErrProcessDone) {
		t.Errorf("absent PID: got %v, want process done", err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := linuxProcessArgs(dir); err == nil || errors.Is(err, os.ErrProcessDone) {
		t.Fatalf("missing proc files for a present PID: got %v, want unreadable", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cmdline"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, status string
		done         bool
	}{
		{"unreaped", "Name:\tmithril\nState:\tZ (zombie)\nThreads:\t1\n", true},
		{"live", "Name:\tmithril\nState:\tS (sleeping)\nThreads:\t1\n", false},
		{"surviving threads", "Name:\tmithril\nState:\tZ (zombie)\nThreads:\t2\n", false},
		{"unknown", "", false},
	} {
		if err := os.WriteFile(filepath.Join(dir, "status"), []byte(tc.status), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := linuxProcessArgs(dir); err == nil || errors.Is(err, os.ErrProcessDone) != tc.done {
			t.Errorf("%s: got %v, want process done: %v", tc.name, err, tc.done)
		}
	}
}

func TestLinuxMithrilProcessDiscovery(t *testing.T) {
	proc := t.TempDir()
	self := os.Getpid()
	for i, name := range []string{"", "mithril\n", "mithril-helper\n", ""} {
		dir := filepath.Join(proc, strconv.Itoa(self+i))
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if name != "" {
			if err := os.WriteFile(filepath.Join(dir, "comm"), []byte(name), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	pids, err := linuxMithrilProcessIDs(proc)
	if err != nil || !slices.Equal(pids, []int{self + 1}) {
		t.Fatalf("candidate PIDs = %v, %v; want only %d", pids, err, self+1)
	}
}
