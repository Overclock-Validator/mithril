package snapshot

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCleanAccountsDbDirRemovesReplaySidecars(t *testing.T) {
	root := t.TempDir()
	checkpointDir := filepath.Join(root, "transaction-status-checkpoints")
	rewardDir := filepath.Join(root, "rpc-epoch-rewards")
	accountHistoryDir := filepath.Join(root, "rpc-account-history")
	walletIndexDir := filepath.Join(root, "rpc-wallet-index")
	for _, dir := range []string{checkpointDir, rewardDir, accountHistoryDir, walletIndexDir} {
		require.NoError(t, os.MkdirAll(dir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "stale.bin"), []byte("stale"), 0o644))
	}

	CleanAccountsDbDir(root)
	assert.NoDirExists(t, checkpointDir)
	assert.NoDirExists(t, rewardDir)
	assert.NoDirExists(t, accountHistoryDir)
	assert.NoDirExists(t, walletIndexDir)
}
