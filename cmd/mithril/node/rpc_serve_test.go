package node

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/stretchr/testify/require"
)

func TestRPCSnapshotSource(t *testing.T) {
	dir := t.TempDir()
	const suffix = "-11111111111111111111111111111111.tar.zst"
	put := func(root, name string) string {
		path := filepath.Join(root, name)
		require.NoError(t, os.WriteFile(path, []byte{1}, 0600))
		return path
	}
	base := put(dir, "snapshot-10"+suffix)
	full := put(t.TempDir(), "snapshot-20"+suffix)
	put(dir, "snapshot-50"+suffix+".partial")
	put(dir, "snapshot-70-invalid.tar.zst")
	put(dir, "incremental-snapshot-10-99"+suffix)
	put(dir, "incremental-snapshot-20-20"+suffix)
	incr := put(dir, "incremental-snapshot-20-32"+suffix)
	require.NoError(t, os.Symlink(full, filepath.Join(dir, "snapshot-80"+suffix)))
	source := rpcSnapshotSource(dir, full)
	require.Equal(t, uint64(20), source().Full)
	require.Equal(t, uint64(32), *source().Incremental)
	require.NoError(t, os.Truncate(incr, 0))
	require.Nil(t, source().Incremental)
	require.NoError(t, os.Remove(full))
	require.Equal(t, uint64(99), *source().Incremental)
	require.NoError(t, os.Remove(base))
	require.Nil(t, source())
}

func TestAccountHistoryRejectsUnrelatedStorage(t *testing.T) {
	oldEnabled, oldDir := rpcAccountHistory, rpcAccountHistoryDir
	t.Cleanup(func() { rpcAccountHistory, rpcAccountHistoryDir = oldEnabled, oldDir })
	rpcAccountHistory = true
	dir := t.TempDir()
	file := filepath.Join(dir, "seg-backup", "record")
	require.NoError(t, os.Mkdir(filepath.Dir(file), 0700))
	require.NoError(t, os.WriteFile(file, []byte("keep"), 0600))
	for _, path := range []string{file, dir} {
		rpcAccountHistoryDir = path
		db := new(accountsdb.AccountsDb)
		openAccountHistory(db, dir)
		require.Nil(t, db.History())
		got, err := os.ReadFile(file)
		require.NoError(t, err)
		require.Equal(t, "keep", string(got))
	}
}

func TestResolveRPCServe(t *testing.T) {
	type switches struct{ blocks, statuses, history, logs bool }
	for _, test := range []struct {
		name     string
		level    string
		switches switches
		mode     string
		port     int
		want     rpcServePlan
		wantErr  string
	}{
		{name: "unset without a port serves nothing", mode: "validator", want: rpcServePlan{Level: rpcServeNone}},
		{name: "unset with a port serves accounts", mode: "verifying", port: 8899, want: rpcServePlan{Level: rpcServeAccounts}},
		{name: "a validator may serve accounts", level: "accounts", mode: "validator", port: 8899, want: rpcServePlan{Level: rpcServeAccounts}},
		{name: "blocks", level: "blocks", mode: "verifying", port: 8899, want: rpcServePlan{Level: rpcServeBlocks, BlockHistory: true}},
		{name: "wallet brings block history", level: "wallet", mode: "verifying", port: 8899,
			want: rpcServePlan{Level: rpcServeWallet, BlockHistory: true, SignatureStatuses: true}},
		{name: "history brings everything", level: "history", mode: "verifying", port: 8899,
			want: rpcServePlan{Level: rpcServeHistory, BlockHistory: true, SignatureStatuses: true, TransactionHistory: true}},
		{name: "a switch raises an unset level", switches: switches{statuses: true}, mode: "verifying", port: 8899,
			want: rpcServePlan{Level: rpcServeWallet, BlockHistory: true, SignatureStatuses: true}},
		{name: "history switch alone leaves signature outcomes off", switches: switches{history: true}, mode: "verifying", port: 8899,
			want: rpcServePlan{Level: rpcServeHistory, BlockHistory: true, TransactionHistory: true}},
		{name: "a switch adds to a named level", level: "blocks", switches: switches{history: true}, mode: "verifying", port: 8899,
			want: rpcServePlan{Level: rpcServeHistory, BlockHistory: true, TransactionHistory: true}},
		{name: "none closes the listener even with a port", level: "none", mode: "verifying", port: 8899, want: rpcServePlan{Level: rpcServeNone}},
		{name: "none contradicts a switch", level: "none", switches: switches{blocks: true}, mode: "verifying", port: 8899, wantErr: "none"},
		{name: "unknown level", level: "everything", mode: "verifying", port: 8899, wantErr: "unknown rpc.serve"},
		{name: "a level needs a port", level: "wallet", mode: "verifying", wantErr: "port"},
		{name: "port out of range", level: "accounts", mode: "verifying", port: 65536, wantErr: "port"},
		{name: "a voting node serves no history", level: "blocks", mode: "validator", port: 8899, wantErr: "verifying"},
		{name: "logs use verifying results without transaction history", switches: switches{logs: true}, mode: "verifying", port: 8899,
			want: rpcServePlan{Level: rpcServeWallet, BlockHistory: true, SignatureStatuses: true, LogSubscriptions: true}},
		{name: "no subscription port", switches: switches{logs: true}, mode: "verifying", port: 65535, wantErr: "port"},
		{name: "no vote path capture", switches: switches{logs: true}, mode: "validator", port: 8899, wantErr: "verifying"},
		{name: "a voting node refuses a history switch", switches: switches{statuses: true}, mode: "validator", port: 8899, wantErr: "verifying"},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, err := resolveRPCServe(test.level, test.switches.blocks, test.switches.statuses, test.switches.history, test.switches.logs, test.mode, test.port)
			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, test.want, got)
		})
	}
}

func TestRPCServeSummary(t *testing.T) {
	history := transactionHistoryConfig{RetentionSlots: 16384, MaxMiB: 1024, ReserveMiB: 2048}
	require.Equal(t, "RPC: not serving", rpcServePlan{}.summary(history, 0))
	require.Equal(t, "RPC serves accounts", rpcServePlan{Level: rpcServeAccounts}.summary(history, 0))
	full, err := resolveRPCServe("history", false, false, false, false, "verifying", 8899)
	require.NoError(t, err)
	require.Equal(t, "RPC serves history; block history 2 epochs; recent signature outcomes; "+
		"transaction history 16384 slots, budget 1024 MiB, free reserve 2048 MiB; base port HTTP only", full.summary(history, 0))
	require.Contains(t, full.summary(history, 3), "only transactions naming 3 watched address(es)")
	full.BlockSubscriptions = true
	require.NoError(t, full.checkBlockSubscriptions(false, 8899))
	require.Error(t, full.checkBlockSubscriptions(true, 8899))
	require.Error(t, full.checkBlockSubscriptions(false, 65535))
	full.TransactionHistory = false
	require.Error(t, full.checkBlockSubscriptions(false, 8899))
}

func TestWalletIndexDoesNotFilterFullBlocks(t *testing.T) {
	p := rpcServePlan{Level: rpcServeHistory, TransactionHistory: true, BlockSubscriptions: true}
	keys := []string{"11111111111111111111111111111111"}
	for _, filtered := range []bool{false, true} {
		watch, index := keys, []string(nil)
		if !filtered {
			watch, index = nil, keys
		}
		got, filter, err := p.walletSelection(watch, index)
		require.NoError(t, err)
		require.Equal(t, keys, got)
		require.Equal(t, filtered, filter != nil)
		require.Equal(t, filtered, p.checkBlockSubscriptions(filter != nil, 8899) != nil)
	}
	_, _, err := p.walletSelection(keys, keys)
	require.Error(t, err)
	_, _, err = p.walletSelection(nil, []string{"bad"})
	require.ErrorContains(t, err, "rpc.index_wallets")
	_, _, err = rpcServePlan{Level: rpcServeAccounts}.walletSelection(nil, keys)
	require.Error(t, err)
}

func TestWatchedHistoryUsesItsOwnStore(t *testing.T) {
	require.NotEqual(t, transactionHistoryDir(false), transactionHistoryDir(true),
		"a watched subset must never be opened as whole-block history")
}
