package history

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// BlockSlots lists every block of a range, and says so when the records do
// not cover it: a missing record is never taken for a skipped slot.
func TestBlockSlots(t *testing.T) {
	s, err := Open(t.TempDir(), Options{SegmentChunks: 2})
	require.NoError(t, err)
	defer s.Close()
	height := uint64(50)
	fold := func(from, to uint64, slots ...uint64) {
		b := &BankData{}
		for _, slot := range slots {
			height++
			b.Slots = append(b.Slots, SlotBank{Slot: slot, BlockHeight: height})
		}
		b.Top = &ChunkBank{Slot: slots[len(slots)-1], AccountsLtHash: make([]byte, 2048)}
		require.NoError(t, s.AppendKeys(from, to, nil, b))
	}
	list := func(from, to uint64) ([]uint64, bool) {
		got, complete, err := s.BlockSlots(context.Background(), from, to)
		require.NoError(t, err)
		return got, complete
	}
	fold(201, 210, 201, 203, 210)
	fold(211, 220, 212, 219)
	fold(221, 230, 225)

	got, complete := list(202, 225)
	require.True(t, complete)
	require.Equal(t, []uint64{203, 210, 212, 219, 225}, got)
	got, complete = list(204, 209)
	require.True(t, complete, "a range of skipped slots")
	require.Empty(t, got)
	got, complete = list(9, 8)
	require.True(t, complete)
	require.Empty(t, got)
	for _, r := range [][2]uint64{{200, 205}, {229, 231}, {1, 10}} {
		_, complete = list(r[0], r[1])
		require.False(t, complete, "%v", r)
	}

	// A fold kept without bank context, then one with a block unrecorded
	// before it: neither can be listed across.
	require.NoError(t, s.AppendKeys(231, 240, nil, nil))
	page, ok, err := s.BlockSlotsLimit(t.Context(), 219, 240, 2)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []uint64{219, 225}, page)
	_, ok, err = s.BlockSlotsLimit(t.Context(), 219, 240, 3)
	require.NoError(t, err)
	require.False(t, ok)
	_, complete = list(225, 235)
	require.False(t, complete)
	height += 3
	fold(241, 250, 245)
	height += 2
	fold(251, 260, 255)
	_, complete = list(241, 260)
	require.False(t, complete, "heights are not consecutive")
	// The record before 255 is three heights lower: 251 to 254 may hold a block.
	_, complete = list(251, 260)
	require.False(t, complete)
	got, complete = list(255, 260)
	require.True(t, complete)
	require.Equal(t, []uint64{255}, got)
}
