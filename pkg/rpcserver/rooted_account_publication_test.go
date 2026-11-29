package rpcserver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// accountRecoveryContext lets a fixture mark recovery at a context check.
type accountRecoveryContext struct {
	context.Context
	begin func()
}

func (c accountRecoveryContext) Err() error {
	c.begin()
	return c.Context.Err()
}

func TestRootedAccountRPCsDuringRecovery(t *testing.T) {
	db := newRPCAccountsDB(t)
	key := solana.PublicKey{203}
	for _, slot := range []uint64{10, 20} {
		recent := sealevel.SysvarRecentBlockhashes{{Blockhash: [32]byte{byte(slot)}}}
		_, err := db.CommitBatch([]accounts.SlotDelta{{Slot: slot, Delta: []*accounts.Account{
			{Key: key, Lamports: slot},
			{Key: sealevel.SysvarRecentBlockHashesAddr, Lamports: 1, Data: recent.MustMarshal()},
		}}}, slot, nil, nil)
		require.NoError(t, err)
	}
	server := NewRpcServer(db, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, solana.Hash{1})
	require.NoError(t, server.listener.Close())
	server.SetRootedBankState(20, 20, 0)
	endpoint := httptest.NewServer(server)
	t.Cleanup(endpoint.Close)
	endpoint.Client().Timeout = 5 * time.Second

	check := func(t *testing.T, slot uint64, recovering bool) {
		t.Helper()
		for _, test := range []struct{ method, args string }{
			{"getBalance", fmt.Sprintf("%q,", key.String())},
			{"getAccountInfo", fmt.Sprintf("%q,", key.String())},
			{"getLatestBlockhash", ""},
			{"getMultipleAccounts", fmt.Sprintf("[%q],", key.String())},
		} {
			t.Run(test.method, func(t *testing.T) {
				for _, floor := range []uint64{0, 21} {
					params := fmt.Sprintf(`[%s{"commitment":"finalized","minContextSlot":%d}]`, test.args, floor)
					reply := getBlockHistoryHTTPCall(t, endpoint, test.method, params)
					if recovering {
						require.NotContains(t, reply, "result")
						require.Contains(t, string(reply["error"]), "rooted accounts unavailable during recovery")
						require.NotContains(t, string(reply["error"]), "contextSlot")
					} else if floor != 0 {
						require.JSONEq(t, fmt.Sprintf(`{"code":-32016,"message":"Minimum context slot has not been reached","data":{"contextSlot":%d}}`, slot), string(reply["error"]))
					} else {
						require.NotContains(t, reply, "error")
						var result struct {
							Context struct{ Slot uint64 }
							Value   json.RawMessage
						}
						require.NoError(t, json.Unmarshal(reply["result"], &result))
						require.Equal(t, slot, result.Context.Slot)
						if test.method == "getBalance" {
							require.JSONEq(t, fmt.Sprint(slot), string(result.Value))
						}
					}
				}
			})
		}
	}
	t.Run("before", func(t *testing.T) { check(t, 20, false) })
	t.Run("read overlaps recovery", func(t *testing.T) {
		ctx := accountRecoveryContext{
			Context: t.Context(),
			begin:   sync.OnceFunc(func() { server.SetHistoryRecoveryPending(true) }),
		}
		defer server.SetHistoryRecoveryPending(false)
		_, account, err := server.readRootedAccount(ctx, key, nil)
		require.ErrorIs(t, err, errRootedAccountsRecovering)
		require.Nil(t, account)
	})
	t.Run("batch limit overlaps recovery", func(t *testing.T) {
		ctx := accountRecoveryContext{
			Context: t.Context(),
			begin:   sync.OnceFunc(func() { server.SetHistoryRecoveryPending(true) }),
		}
		defer server.SetHistoryRecoveryPending(false)
		var remaining uint64
		_, accountSet, err := server.readRootedAccountsWithBudget(ctx, []solana.PublicKey{sealevel.SysvarRecentBlockHashesAddr}, 0, &remaining)
		require.ErrorIs(t, err, errRootedAccountsRecovering)
		require.Nil(t, accountSet)
	})
	server.SetHistoryRecoveryPending(true)
	version, stable := db.CommittedAccountVersion()
	require.True(t, stable)
	require.Equal(t, uint64(20), db.DurableThrough())
	t.Run("pending before database change", func(t *testing.T) { check(t, 20, true) })
	require.Equal(t, uint64(20), db.DurableThrough())
	current, stable := db.CommittedAccountVersion()
	require.True(t, stable)
	require.Equal(t, version, current)

	_, err := db.RewindToBatchBoundary(10)
	require.NoError(t, err)
	server.SetRootedBankState(10, 10, 0)
	t.Run("recovered bank not yet open", func(t *testing.T) { check(t, 10, true) })
	server.SetHistoryRecoveryPending(false)
	t.Run("after", func(t *testing.T) { check(t, 10, false) })
}

func TestGetBalanceHTTPWaitsForFailedRewindRepair(t *testing.T) {
	db := newRPCAccountsDB(t)
	key := solana.PublicKey{204}
	for _, slot := range []uint64{10, 20} {
		_, err := db.CommitBatch([]accounts.SlotDelta{{Slot: slot, Delta: []*accounts.Account{{Key: key, Lamports: slot}}}}, slot, nil, nil)
		require.NoError(t, err)
	}
	server := NewRpcServer(db, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, solana.Hash{1})
	t.Cleanup(func() { _ = server.listener.Close() })
	server.SetRootedBankState(20, 20, 0)
	endpoint := httptest.NewServer(server)
	t.Cleanup(endpoint.Close)
	endpoint.Client().Timeout = 5 * time.Second
	request, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "getBalance", "params": []any{key.String()}})
	require.NoError(t, err)
	call := func() (*GetBalanceResp, *rpcProbeError) {
		t.Helper()
		response, err := endpoint.Client().Post(endpoint.URL, "application/json", bytes.NewReader(request))
		require.NoError(t, err)
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		t.Logf("HTTP status=%d body=%s", response.StatusCode, body)
		var reply struct {
			Result *GetBalanceResp `json:"result"`
			Error  *rpcProbeError  `json:"error"`
		}
		require.NoError(t, json.Unmarshal(body, &reply))
		return reply.Result, reply.Error
	}
	rewoundPath := filepath.Join(db.AcctsDir, "rewound")
	require.NoError(t, os.WriteFile(rewoundPath, nil, 0o644))
	_, err = db.RewindToBatchBoundary(10)
	require.Error(t, err)
	result, rpcError := call()
	require.Nil(t, result, "partial rewind must not publish an account under the previous bank")
	require.NotNil(t, rpcError)
	require.Contains(t, rpcError.Message, context.DeadlineExceeded.Error())

	require.NoError(t, os.Remove(rewoundPath))
	_, err = db.RewindToBatchBoundary(10)
	require.NoError(t, err)
	server.SetRootedBankState(10, 10, 0)
	result, rpcError = call()
	require.Nil(t, rpcError)
	require.NotNil(t, result)
	require.Equal(t, uint64(10), result.Context.Slot)
	require.Equal(t, uint64(10), result.Value)
}

func TestRootedAccountRPCsWaitForFailedRewindRepair(t *testing.T) {
	key := solana.PublicKey{203}
	for _, test := range []struct {
		name string
		read func(context.Context, *RpcServer) error
	}{
		{"balance", func(ctx context.Context, server *RpcServer) error {
			_, err := server.GetBalance(ctx, mustRawParams(t, []any{key.String()}))
			return err
		}},
		{"account info", func(ctx context.Context, server *RpcServer) error {
			_, err := server.GetAccountInfo(ctx, mustRawParams(t, []any{key.String(), map[string]any{"encoding": "base64"}}))
			return err
		}},
		{"block production", func(ctx context.Context, server *RpcServer) error {
			_, err := server.GetBlockProduction(ctx, nil)
			return err
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := newRPCAccountsDB(t)
			for _, slot := range []uint64{10, 20} {
				_, err := db.CommitBatch([]accounts.SlotDelta{{Slot: slot, Delta: []*accounts.Account{{Key: key, Lamports: slot}}}}, slot, nil, nil)
				require.NoError(t, err)
			}
			server := &RpcServer{acctsDb: db, epochSchedule: &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}}
			server.SetRootedBankState(20, 20, 0)
			// Fail forensic-directory creation after rewind's atomic index undo.
			rewoundPath := filepath.Join(db.AcctsDir, "rewound")
			require.NoError(t, os.WriteFile(rewoundPath, nil, 0o644))
			_, err := db.RewindToBatchBoundary(10)
			require.Error(t, err)
			_, stable := db.CommittedAccountVersion()
			require.False(t, stable)
			require.Equal(t, uint64(20), db.DurableThrough())
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			require.ErrorIs(t, test.read(ctx, server), context.DeadlineExceeded,
				"partial rewind must not publish account values under the previous bank")

			require.NoError(t, os.Remove(rewoundPath))
			_, err = db.RewindToBatchBoundary(10)
			require.NoError(t, err)
			server.SetRootedBankState(10, 10, 0)
			rooted, account, err := server.readRootedAccount(t.Context(), key, nil)
			require.NoError(t, err)
			require.Equal(t, uint64(10), rooted.Slot)
			require.Equal(t, uint64(10), account.Lamports)
		})
	}
}
