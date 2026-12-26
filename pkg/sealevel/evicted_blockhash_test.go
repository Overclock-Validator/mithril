package sealevel

import (
	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestYoungNetworkHasNoEvictedBlockhash(t *testing.T) {
	tx := new(solana.Transaction)
	require.False(t, isLatestEvictedBlockhash(tx, &SlotCtx{}), "a zero blockhash must not match the placeholder")
	tx.Message.RecentBlockhash = solana.Hash{7}
	require.False(t, isLatestEvictedBlockhash(tx, &SlotCtx{}))
	require.True(t, isLatestEvictedBlockhash(tx, &SlotCtx{LatestEvictedBlockhash: [32]byte{7}}))
}
