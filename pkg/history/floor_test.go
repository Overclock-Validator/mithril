package history

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// History recorded from slot 1 by the first fold after a snapshot is read
// from its first change on once reopened.
func TestChunkFromSlotOneAnswersFromItsFirstChange(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, Options{})
	require.NoError(t, err)
	prev, next := &Version{Lamports: 1}, &Version{Lamports: 2}
	k := [32]byte{7}
	require.NoError(t, s.AppendKeys(1, 1005, []KeyHistory{{Key: k, Prev: prev, Diffs: []Diff{{Slot: 1003, Bytes: AppendXor(nil, prev, next)}}}}, nil))
	require.NoError(t, s.AppendKeys(1006, 1010, nil, nil))
	require.NoError(t, s.Close())

	s, err = Open(dir, Options{})
	require.NoError(t, err)
	defer s.Close()
	from, through, ok := s.Range()
	require.True(t, ok)
	require.EqualValues(t, 1003, from)
	require.EqualValues(t, 1010, through)
	_, _, err = s.AccountAt(k, 1002)
	require.ErrorIs(t, err, ErrBeforeHistory)
	v, _, err := s.AccountAt(k, 1003)
	require.NoError(t, err)
	require.EqualValues(t, 2, v.Lamports)
}
