package epochstakes

import (
	"io/fs"
	"os"
	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestVoteContentsFiles(t *testing.T) {
	root := t.TempDir()
	require.False(t, HasVoteContents(root))
	_, err := LoadVoteContents(root, 7)
	require.ErrorIs(t, err, fs.ErrNotExist)

	votes := VoteContents{{1}: []byte("first"), {2}: {}, {3}: make([]byte, 3762)}
	for epoch := uint64(0); epoch <= 7; epoch++ {
		require.NoError(t, SaveVoteContents(root, epoch, votes))
	}
	require.True(t, HasVoteContents(root))
	for epoch := uint64(0); epoch <= 7; epoch++ {
		got, err := LoadVoteContents(root, epoch)
		if epoch < 2 {
			require.ErrorIs(t, err, fs.ErrNotExist, "only %d epochs are kept", keepVoteEpochs)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, votes, got)
	}

	// The same epoch again, as after a switch to another fork.
	votes = VoteContents{{4}: []byte("other")}
	require.NoError(t, SaveVoteContents(root, 7, votes))
	got, err := LoadVoteContents(root, 7)
	require.NoError(t, err)
	require.Equal(t, votes, got)

	raw, err := os.ReadFile(voteFile(root, 7))
	require.NoError(t, err)
	for _, bad := range [][]byte{nil, raw[:20], raw[:len(raw)-1], append([]byte{1}, raw[1:]...), append(append([]byte{}, raw...), 0)} {
		require.NoError(t, os.WriteFile(voteFile(root, 7), bad, 0o644))
		_, err := LoadVoteContents(root, 7)
		require.ErrorContains(t, err, "damaged")
	}
	require.NoError(t, os.WriteFile(voteFile(root, 6), raw, 0o644))
	_, err = LoadVoteContents(root, 6)
	require.ErrorContains(t, err, "damaged", "a file of another epoch")

	require.NoError(t, RemoveVoteContents(root))
	require.False(t, HasVoteContents(root))
}

func TestContentsNeedEveryAccount(t *testing.T) {
	a, b := solana.PublicKey{1}, solana.PublicKey{2}
	s := Snapshot{VoteAccounts: map[solana.PublicKey]*VoteAccount{a: {Data: []byte{1}}, b: {Data: []byte{2}}}}
	require.Equal(t, VoteContents{a: {1}, b: {2}}, s.Contents())
	s.VoteAccounts[b] = &VoteAccount{} // read back from the state file
	require.Nil(t, s.Contents())
}
