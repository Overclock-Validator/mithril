package rpcserver

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestPinnedEndpoint(t *testing.T) {
	db := newRPCAccountsDB(t)
	a, b, quiet := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{3}
	_, err := db.CommitBatch([]accounts.SlotDelta{{Slot: 100, Delta: []*accounts.Account{
		{Key: a, Lamports: 10}, {Key: quiet, Lamports: 77, Data: []byte{7}},
	}}}, 100, nil, nil)
	require.NoError(t, err)
	hs, err := history.Open(t.TempDir(), history.Options{})
	require.NoError(t, err)
	require.NoError(t, db.SetHistory(hs))
	db.StageHistoryBank(&history.BankData{Slots: []history.SlotBank{{Slot: 101, BlockHeight: 61, Bankhash: [32]byte{1}}, {Slot: 103, BlockHeight: 62, Bankhash: [32]byte{3}}}})
	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 101, Delta: []*accounts.Account{{Key: a, Lamports: 11}}},
		{Slot: 103, Delta: []*accounts.Account{{Key: a, Lamports: 12}, {Key: b, Lamports: 5}}},
	}, 103, nil, nil)
	require.NoError(t, err)

	server := NewRpcServer(db, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32}, solana.Hash{9})
	require.NoError(t, server.listener.Close())
	server.SetRootedBankState(103, 62, 700)
	endpoint := httptest.NewServer(server)
	t.Cleanup(endpoint.Close)
	post := func(path, body string) (int, string) {
		t.Helper()
		resp, err := endpoint.Client().Post(endpoint.URL+path, "application/json", strings.NewReader(body))
		require.NoError(t, err)
		defer resp.Body.Close()
		out, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.StatusCode, string(out)
	}
	call := func(path, method, params string) string {
		t.Helper()
		_, out := post(path, fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"%s","params":%s}`, method, params))
		return out
	}
	result := func(path, method, params string, into any) {
		t.Helper()
		out := call(path, method, params)
		var r struct{ Result, Error json.RawMessage }
		require.NoError(t, json.Unmarshal([]byte(out), &r), out)
		require.Empty(t, r.Error, out)
		require.NoError(t, json.Unmarshal(r.Result, into))
	}

	for _, tc := range []struct {
		slot, a, b, height uint64
	}{{101, 11, 0, 61}, {103, 12, 5, 62}} {
		path := fmt.Sprintf("/at/%d", tc.slot)
		var balance GetBalanceResp
		result(path, "getBalance", fmt.Sprintf(`["%s",{"commitment":"processed"}]`, a), &balance)
		require.Equal(t, tc.a, balance.Value)
		require.Equal(t, tc.slot, balance.Context.Slot)
		var multi GetMultipleAccountsResp
		result(path+"/", "getMultipleAccounts", fmt.Sprintf(`[["%s","%s","%s"]]`, a, b, quiet), &multi)
		require.Equal(t, tc.a, multi.Value[0].Lamports)
		require.Equal(t, tc.b == 0, multi.Value[1] == nil)
		require.EqualValues(t, 77, multi.Value[2].Lamports)
		var info GetAccountInfoResp
		result(path, "getAccountInfo", fmt.Sprintf(`["%s",{"encoding":"base64+zstd"}]`, a), &info)
		require.Equal(t, tc.a, info.Value.Lamports)
		var slot, height uint64
		result(path, "getSlot", `[]`, &slot)
		result(path, "getBlockHeight", `[]`, &height)
		require.Equal(t, []uint64{tc.slot, tc.height}, []uint64{slot, height})
		var epoch GetEpochInfoResp
		result(path, "getEpochInfo", `[]`, &epoch)
		require.Equal(t, GetEpochInfoResp{AbsoluteSlot: tc.slot, BlockHeight: tc.height, Epoch: 3, SlotIndex: tc.slot - 96, SlotsInEpoch: 32}, epoch)
		var bankHash string
		result(path, "getBankHash", fmt.Sprintf("[%d]", tc.slot), &bankHash)
		require.Equal(t, solana.Hash{byte(tc.slot - 100)}.String(), bankHash)
		var genesis string
		result(path, "getGenesisHash", `[]`, &genesis)
		require.Equal(t, solana.Hash{9}.String(), genesis)
	}
	// The plain endpoint is unchanged.
	var epoch GetEpochInfoResp
	result("/", "getEpochInfo", `[]`, &epoch)
	require.EqualValues(t, 103, epoch.AbsoluteSlot)
	require.EqualValues(t, 700, *epoch.TransactionCount)

	server.SetRootedBankState(101, 61, 600)
	require.Contains(t, call("/at/103", "getSlot", "[]"), "not finalized yet")
	server.SetRootedBankState(103, 62, 700)
	server.SetHistoryRecoveryPending(true)
	require.Contains(t, call("/at/101", "getSlot", "[]"), errHistoryRecovering.Error())
	require.Contains(t, call("/at/101", "getBalance", fmt.Sprintf(`["%s"]`, a)), errHistoryRecovering.Error())
	var published uint64
	result("/", "getSlot", "[]", &published)
	require.EqualValues(t, 103, published)
	server.SetHistoryRecoveryPending(false)

	for _, tc := range []struct{ path, method, params, want string }{
		{"/at/101", "getTokenAccountsByOwner", `[]`, "not served as of a past slot"},
		{"/at/101", "sendTransaction", `[]`, "not served as of a past slot"},
		{"/at/101", "getBalance", fmt.Sprintf(`["%s",{"slot":103}]`, a), "pinned to slot 101"},
		{"/at/101", "getBalance", fmt.Sprintf(`["%s",{"minContextSlot":102}]`, a), "Minimum context slot"},
		{"/", "getBalance", fmt.Sprintf(`["%s",{"slot":101,"minContextSlot":102}]`, a), "-32016"},
		{"/", "getAccountInfo", fmt.Sprintf(`["%s",{"slot":101,"minContextSlot":102}]`, a), "-32016"},
		{"/", "getMultipleAccounts", fmt.Sprintf(`[["%s"],{"slot":101,"minContextSlot":102}]`, a), "-32016"},
		{"/at/101", "getSlot", `[{"minContextSlot":102}]`, "Minimum context slot"},
		{"/at/101", "getBankHash", `[103]`, "pinned to slot 101"},
		{"/at/102", "getBankHash", `[102]`, "no recorded block"},
		{"/at/102", "getEpochInfo", `[]`, "no recorded block"},
		{"/at/104", "getEpochInfo", `[]`, "not folded yet"},
		{"/at/99", "getEpochInfo", `[]`, "outside recorded account history"},
		{"/at/99", "getBalance", fmt.Sprintf(`["%s"]`, a), "outside recorded account history"},
	} {
		require.Contains(t, call(tc.path, tc.method, tc.params), tc.want, "%s %s", tc.path, tc.method)
	}
	// One method that cannot answer refuses the whole batch.
	_, out := post("/at/101", `[{"jsonrpc":"2.0","id":1,"method":"getSlot"},{"jsonrpc":"2.0","id":2,"method":"getVoteAccounts"}]`)
	require.Contains(t, out, "getVoteAccounts")
	require.NotContains(t, out, "result")
	status, _ := post("/at/soon", `{}`)
	require.Equal(t, http.StatusNotFound, status)
	status, _ = post("/at/101", `{"jsonrpc":"2.0","id":1,"method":"getSlot","x":"`+strings.Repeat("x", maxPinnedBody)+`"}`)
	require.Equal(t, http.StatusRequestEntityTooLarge, status)
	resp, err := endpoint.Client().Get(endpoint.URL + "/at/101")
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}
