package turbine

import (
	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestDoubleMerkleBlockIDMatchesAssemblerFixture(t *testing.T) {
	fecRoots := []solana.Hash{{1}, {2}, {3}}
	parentBlockID := solana.Hash{}
	parentBlockID[0] = 11

	got := DoubleMerkleBlockID(990, parentBlockID, fecRoots)
	want := doubleMerkleBlockID(fecRoots, 990, parentBlockID)
	require.Equal(t, want, got)
	require.NotEqual(t, fecRoots[len(fecRoots)-1], got)
}

func TestDoubleMerkleBlockIDEmptyRoots(t *testing.T) {
	require.Equal(t, solana.Hash{}, DoubleMerkleBlockID(1, solana.Hash{1}, nil))
}

func TestDoubleMerkleBlockIDMatchesReferenceAcrossTreeSizes(t *testing.T) {
	parent := solana.Hash{1}
	for _, n := range []int{1, 2, 5, 48, 2048} {
		roots := make([]solana.Hash, n)
		for i := range roots {
			roots[i][0], roots[i][1] = byte(i), byte(i>>8)
		}
		if got, want := DoubleMerkleBlockID(26, parent, roots), doubleMerkleBlockID(roots, 26, parent); got != want {
			t.Fatalf("roots=%d block ID=%v want %v", n, got, want)
		}
	}
}
