package history

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// A record missing at either end of a chunk makes the list incomplete, also when
// no chunk next to it is read; with nothing missing every range is complete.
func TestBlockSlotsEdges(t *testing.T) {
	for name, drop := range map[string]map[uint64]bool{
		"nothing":       {},
		"end of newest": {230: true}, "start of newest": {221: true, 222: true}, "start of middle": {211: true},
		"end of middle": {220: true}, "start of oldest": {201: true}, "all of newest": {221: true, 222: true, 230: true}} {
		s, err := Open(t.TempDir(), Options{SegmentChunks: 8})
		require.NoError(t, err)
		h := uint64(50)
		base := &BaseBank{Slot: SlotBank{Slot: 200, BlockHeight: 50}, Chunk: ChunkBank{Slot: 200, AccountsLtHash: make([]byte, 2048)}}
		for _, c := range [][]uint64{{201, 203, 210}, {211, 212, 220}, {221, 222, 230}} {
			b := &BankData{Base: base, Top: &ChunkBank{Slot: c[2], AccountsLtHash: make([]byte, 2048)}}
			for _, sl := range c {
				h++
				if !drop[sl] {
					b.Slots = append(b.Slots, SlotBank{Slot: sl, BlockHeight: h})
				}
			}
			require.NoError(t, s.AppendKeys(c[0], c[2], nil, b))
			base = nil
		}
		for _, r := range [][2]uint64{{201, 230}, {201, 210}, {211, 220}, {221, 230}} {
			got, ok, err := s.BlockSlots(context.Background(), r[0], r[1])
			require.NoError(t, err)
			lost := false
			for d := range drop {
				lost = lost || d >= r[0] && d <= r[1]
			}
			if len(drop) == 0 {
				require.True(t, ok, "range %v", r)
			}
			if lost && ok {
				t.Errorf("%s dropped, range %v: complete with %v", name, r, got)
			}
		}
		s.Close()
	}
}
