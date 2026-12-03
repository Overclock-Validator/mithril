package node

import (
	"encoding/binary"
	"slices"
	"testing"
)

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
