package history

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A slot without a bank record was skipped only when the records on both
// sides of it follow one another. Folds kept without records, before, between
// or after recorded ones, say nothing about their slots.
func TestSkippedNeedsTheBlocksAroundIt(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{SegmentChunks: 64})
	require.NoError(t, err)
	defer func() { s.Close() }()
	fold := func(from, to, height uint64, slots ...uint64) {
		t.Helper()
		var b *BankData
		if len(slots) > 0 {
			b = testBankData(nil, slots...)
			for i := range b.Slots {
				b.Slots[i].BlockHeight = height + uint64(i)
			}
		}
		require.NoError(t, s.AppendKeys(from, to, nil, b))
	}
	fold(101, 110, 0)                 // no records
	fold(111, 120, 70, 111, 113, 118) // 112 skipped
	fold(121, 130, 73, 122, 130)      // 119 to 121 skipped, across chunks
	fold(131, 140, 0)                 // no records
	fold(141, 150, 85, 143, 145, 150) // 144 skipped

	check := func() {
		t.Helper()
		skipped := map[uint64]bool{112: true, 114: true, 115: true, 116: true, 117: true, 119: true, 120: true, 121: true, 144: true}
		for sl := uint64(123); sl < 130; sl++ {
			skipped[sl] = true
		}
		for sl := uint64(146); sl < 150; sl++ {
			skipped[sl] = true
		}
		for sl := uint64(95); sl <= 155; sl++ {
			got, err := s.Skipped(sl)
			require.NoError(t, err)
			require.Equal(t, skipped[sl], got, "slot %d", sl)
		}
		r, err := s.BankAt(143)
		require.NoError(t, err)
		require.Zero(t, r.Parent, "130 is not the parent of the first record after the gap")
	}
	check()
	require.NoError(t, s.Close())
	s, err = Open(dir, Options{SegmentChunks: 64})
	require.NoError(t, err)
	check()

	// Reopened with the newest chunk unrecorded: the fold's base decides.
	fold(151, 160, 0)
	require.NoError(t, s.Close())
	s, err = Open(dir, Options{SegmentChunks: 64})
	require.NoError(t, err)
	b := testBankData(testBase(158), 163)
	require.NoError(t, s.AppendKeys(161, 170, nil, b))
	r, err := s.BankAt(163)
	require.NoError(t, err)
	require.EqualValues(t, 158, r.Parent)
}

// A segment that follows a fold kept without records has the block before it
// in its base record.
func TestBaseOfALaterSegmentAfterAGap(t *testing.T) {
	s, err := Open(t.TempDir(), Options{SegmentChunks: 1})
	require.NoError(t, err)
	defer s.Close()
	require.NoError(t, s.AppendKeys(101, 110, nil, testBankData(nil, 101, 110)))
	require.NoError(t, s.AppendKeys(111, 120, nil, nil))
	b := testBankData(testBase(118), 121, 123)
	b.Slots[0].BlockHeight, b.Slots[1].BlockHeight = 69, 70 // the base's is 68
	require.NoError(t, s.AppendKeys(121, 130, nil, b))
	r, err := s.BankAt(121)
	require.NoError(t, err)
	require.EqualValues(t, 118, r.Parent)
	r, err = s.BankAt(118)
	require.NoError(t, err)
	require.EqualValues(t, 68, r.BlockHeight)
	_, err = s.BankAt(117)
	require.ErrorIs(t, err, ErrNoBank)
	for sl, want := range map[uint64]bool{117: false, 118: false, 119: true, 120: true, 122: true} {
		got, err := s.Skipped(sl)
		require.NoError(t, err)
		require.Equal(t, want, got, "slot %d", sl)
	}
}
