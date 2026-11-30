package replay

import (
	"encoding/binary"
	"testing"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// Keys a block leader can choose so that every one has the same first and last
// eight bytes. A hash of those bytes alone puts them all in one chain.
func TestBlockAccountDedupeSpreadsChosenKeys(t *testing.T) {
	const n = 20000
	block := &b.Block{UpdatedAccts: make([]solana.PublicKey, n)}
	seen := make(map[uint64]struct{}, n)
	for i := range block.UpdatedAccts {
		binary.LittleEndian.PutUint64(block.UpdatedAccts[i][8:], uint64(i))
		seen[blockAcctHash(&block.UpdatedAccts[i])] = struct{}{}
	}
	require.Greater(t, len(seen), n-10)
	block.UpdatedAccts = append(block.UpdatedAccts, block.UpdatedAccts...)
	keys, writable := extractAndDedupeBlockAccts(block)
	require.Len(t, keys, n)
	require.Equal(t, n, writable)
}
