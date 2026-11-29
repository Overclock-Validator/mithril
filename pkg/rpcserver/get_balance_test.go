package rpcserver

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestGetBalanceDoesNotMixNewAccountsWithOldRoot(t *testing.T) {
	db := newRPCAccountsDB(t)
	address := solana.PublicKey{9}
	_, err := db.CommitBatch([]accounts.SlotDelta{{
		Slot: 43,
		Delta: []*accounts.Account{{
			Key:      address,
			Lamports: 43,
		}},
	}}, 43, nil, nil)
	require.NoError(t, err)

	server := &RpcServer{acctsDb: db}
	server.SetRootedBankState(42, 40, 10)
	deadline, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer cancel()
	_, err = server.GetBalance(deadline, mustRawParams(t, []interface{}{address.String()}))
	require.ErrorIs(t, err, context.DeadlineExceeded)

	server.SetRootedBankState(43, 41, 11)
	got, err := server.GetBalance(t.Context(), mustRawParams(t, []interface{}{address.String()}))
	require.NoError(t, err)
	require.Equal(t, uint64(43), got.Context.Slot)
	require.Equal(t, uint64(43), got.Value)
}

func newRPCAccountsDB(t testing.TB) *accountsdb.AccountsDb {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	t.Cleanup(db.CloseDb)
	return db
}
