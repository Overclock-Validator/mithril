package node

import (
	"encoding/binary"
	"errors"
	"os"
	"slices"
	"testing"

	"golang.org/x/sys/unix"
)

func TestDarwinProcessArgsSkipOnlyConfirmedExit(t *testing.T) {
	const pid = 42
	live := unix.KinfoProc{Proc: unix.ExternProc{P_pid: pid, P_stat: 2}}
	zombie := unix.KinfoProc{Proc: unix.ExternProc{P_pid: pid, P_stat: 5}}
	other := unix.KinfoProc{Proc: unix.ExternProc{P_pid: pid + 1, P_stat: 5}}
	for _, tc := range []struct {
		name      string
		procs     []unix.KinfoProc
		lookupErr error
		want      error
	}{
		{"absent", nil, nil, os.ErrProcessDone},
		{"zombie", []unix.KinfoProc{zombie}, nil, os.ErrProcessDone},
		{"live", []unix.KinfoProc{live}, nil, unix.EINVAL},
		{"different PID", []unix.KinfoProc{other}, nil, unix.EINVAL},
		{"cannot verify", nil, unix.EPERM, unix.EINVAL},
	} {
		if err := darwinProcessReadError(pid, unix.EINVAL, tc.procs, tc.lookupErr); !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
}

func TestDarwinProcessArgsPreserveBoundaries(t *testing.T) {
	raw := binary.NativeEndian.AppendUint32(nil, 3)
	raw = append(raw, "/path to/mithril\x00\x00/path to/mithril\x00mcp\x00node config\x00EXTRA=run\x00"...)
	args, err := darwinProcessArgs(raw)
	if err != nil || !slices.Equal(args, []string{"/path to/mithril", "mcp", "node config"}) {
		t.Fatalf("process arguments = %q, %v", args, err)
	}
	if _, err := darwinProcessArgs(raw[:10]); err == nil {
		t.Fatal("truncated argument buffer was accepted")
	}
}
