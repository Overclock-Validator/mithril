package node

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
)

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
