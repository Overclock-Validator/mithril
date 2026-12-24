package node

import (
	"path/filepath"
	"testing"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/rpcserver"
	"github.com/stretchr/testify/require"
)

func TestRPCBlockHistoryRetention(t *testing.T) {
	server := &rpcserver.RpcServer{}
	dir := filepath.Join(t.TempDir(), "rpc-block-history")
	require.NoError(t, server.EnableBlockHistory(dir, 10, 0))
	for slot := uint64(1); slot <= 30; slot++ {
		require.NoError(t, server.RecordBlockHistory(&b.Block{Slot: slot}))
		if slot%10 == 0 {
			require.NoError(t, server.PrepareBlockHistory(slot))
			require.NoError(t, server.SetRootedBlockHistorySlot(slot))
			server.SetRootedBankState(slot, slot, 0)
		}
	}
	first, err := server.GetFirstAvailableBlock(t.Context(), nil)
	require.NoError(t, err)
	require.Equal(t, uint64(21), first)
}
