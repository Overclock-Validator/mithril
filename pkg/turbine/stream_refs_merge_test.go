package turbine

import (
	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// Summaries of only some of a block's batches are not a summary of the block:
// a batch decoded at completion has entries but no transaction view.
func TestMergeStreamAccountRefsNeedsEveryTransaction(t *testing.T) {
	summarized := func(key byte) *prefetchedShredBatch {
		txs := []*solana.Transaction{{Message: solana.Message{AccountKeys: solana.PublicKeySlice{{key}}}}}
		return &prefetchedShredBatch{transactions: txs, refs: SummarizeAccountRefs(txs), refsDelivered: true}
	}
	late := &prefetchedShredBatch{entries: []Entry{{Txns: make([]solana.Transaction, 1)}}}

	refs, ok := mergeStreamAccountRefs([]*prefetchedShredBatch{summarized(1), summarized(2)}, 2)
	require.True(t, ok)
	require.Equal(t, []solana.PublicKey{{1}, {2}}, refs.Keys)
	_, ok = mergeStreamAccountRefs([]*prefetchedShredBatch{summarized(1), late}, 2)
	require.False(t, ok)
	_, ok = mergeStreamAccountRefs([]*prefetchedShredBatch{summarized(1)}, 1)
	require.True(t, ok)
}
