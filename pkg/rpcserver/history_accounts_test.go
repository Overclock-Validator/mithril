package rpcserver

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestAccountReadsAtPastSlot(t *testing.T) {
	db := newRPCAccountsDB(t)
	a, b, quiet := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{3}
	_, err := db.CommitBatch([]accounts.SlotDelta{{Slot: 100, Delta: []*accounts.Account{
		{Key: a, Lamports: 10, Data: []byte{1}}, {Key: quiet, Lamports: 77, Data: []byte{7, 7}},
	}}}, 100, nil, nil)
	require.NoError(t, err)
	hs, err := history.Open(t.TempDir(), history.Options{SegmentChunks: 2})
	require.NoError(t, err)
	require.NoError(t, db.SetHistory(hs))
	// a changes at 101 and 105; b appears at 103; quiet never changes again.
	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 101, Delta: []*accounts.Account{{Key: a, Lamports: 11, Data: []byte{1}}}},
		{Slot: 103, Delta: []*accounts.Account{{Key: b, Lamports: 5}}},
	}, 103, nil, nil)
	require.NoError(t, err)
	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 105, Delta: []*accounts.Account{{Key: a, Lamports: 12, Data: []byte{1, 2}}}},
	}, 106, nil, nil)
	require.NoError(t, err)

	server := &RpcServer{acctsDb: db}
	server.SetRootedBankState(106, 90, 0)
	balanceAt := func(k solana.PublicKey, slot uint64) (uint64, error) {
		resp, err := server.GetBalance(t.Context(), mustRawParams(t, []any{k.String(), map[string]any{"slot": slot}}))
		if err == nil {
			require.Equal(t, slot, resp.Context.Slot)
		}
		return resp.Value, err
	}
	for _, tc := range []struct {
		key  solana.PublicKey
		slot uint64
		want uint64
	}{
		{a, 101, 11}, {a, 104, 11}, {a, 105, 12}, {a, 106, 12},
		{b, 102, 0}, {b, 103, 5}, {b, 106, 5},
		{quiet, 101, 77}, {quiet, 106, 77}, // unchanged: read from the durable store
	} {
		got, err := balanceAt(tc.key, tc.slot)
		require.NoError(t, err, "%s at %d", tc.key, tc.slot)
		require.Equal(t, tc.want, got, "%s at %d", tc.key, tc.slot)
	}
	_, err = balanceAt(a, 100)
	require.ErrorContains(t, err, "outside recorded account history")
	_, err = balanceAt(a, 107)
	require.ErrorContains(t, err, "not finalized yet")

	info, err := server.GetAccountInfo(t.Context(), mustRawParams(t, []any{a.String(), map[string]any{"slot": 104, "encoding": "base64"}}))
	require.NoError(t, err)
	require.NotNil(t, info.Value)
	require.EqualValues(t, 11, info.Value.Lamports)
	require.EqualValues(t, 1, info.Value.Space)

	// getMultipleAccounts runs over HTTP (it takes a response permit).
	httpServer := NewRpcServer(db, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 512}, solana.Hash{})
	require.NoError(t, httpServer.listener.Close())
	httpServer.SetRootedBankState(106, 90, 0)
	endpoint := httptest.NewServer(httpServer)
	t.Cleanup(endpoint.Close)
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"getMultipleAccounts","params":[["%s","%s","%s"],{"slot":102}]}`, a, b, quiet)
	response, err := endpoint.Client().Post(endpoint.URL, "application/json", strings.NewReader(body))
	require.NoError(t, err)
	defer response.Body.Close()
	var multi struct {
		Result *GetMultipleAccountsResp `json:"result"`
		Error  any                      `json:"error"`
	}
	require.NoError(t, json.NewDecoder(response.Body).Decode(&multi))
	require.Nil(t, multi.Error)
	require.EqualValues(t, 102, multi.Result.Context.Slot)
	require.EqualValues(t, 11, multi.Result.Value[0].Lamports)
	require.Nil(t, multi.Result.Value[1])
	require.EqualValues(t, 77, multi.Result.Value[2].Lamports)

	// Without history, folded slots are refused.
	plainDB := newRPCAccountsDB(t)
	_, err = plainDB.CommitBatch([]accounts.SlotDelta{{Slot: 5, Delta: []*accounts.Account{{Key: a, Lamports: 1}}}}, 5, nil, nil)
	require.NoError(t, err)
	plain := &RpcServer{acctsDb: plainDB}
	plain.SetRootedBankState(5, 5, 0)
	_, err = plain.GetBalance(t.Context(), mustRawParams(t, []any{a.String(), map[string]any{"slot": 3}}))
	require.ErrorContains(t, err, "account history is not enabled")
}

func TestAccountReadsAtPastSlotBeforeFirstFold(t *testing.T) {
	// Snapshot baseline at slot 1000 with DurableThrough() == 0 (no fold committed yet).
	db := newRPCAccountsDB(t)
	a := solana.PublicKey{9}
	require.EqualValues(t, 0, db.DurableThrough())

	// 1. Startup fallback view at S=1000 with account history disabled must refuse
	// past slots <= 1000 instead of fabricating slot 1000 state as slot 500.
	server := &RpcServer{acctsDb: db}
	server.SetRootedBankState(1000, 900, 0)
	_, err := server.GetBalance(t.Context(), mustRawParams(t, []any{a.String(), map[string]any{"slot": 500}}))
	require.ErrorContains(t, err, "account history is not enabled")

	// With empty account history enabled, past slots <= 1000 must still be refused.
	hs, err := history.Open(t.TempDir(), history.Options{SegmentChunks: 2})
	require.NoError(t, err)
	require.NoError(t, db.SetHistory(hs))
	_, err = server.GetBalance(t.Context(), mustRawParams(t, []any{a.String(), map[string]any{"slot": 500}}))
	require.ErrorContains(t, err, "account history is empty")

	// 2. Live replay before first fold (StartParent=1000, finalized=1002, DurableThrough=0):
	// slots <= 1000 go to history (refused while empty), while unfolded finalized slots
	// 1001..1002 are served accurately from the working set atop snapshot baseline 1000.
	ws := accounts.NewWorkingSet()
	ws.Add(1001, []*accounts.Account{{Key: a, Lamports: 1001, Data: []byte{1}}})
	ws.Add(1002, []*accounts.Account{{Key: a, Lamports: 1002, Data: []byte{1}}})
	views := server.BankViews()
	views.Reset(bankview.StoreAccounts{WorkingSet: ws, DB: db})
	v1001 := &bankview.View{Slot: 1001, ParentSlot: 1000, Replayable: true}
	v1002 := &bankview.View{Slot: 1002, ParentSlot: 1001, Replayable: true}
	views.PublishProcessed(v1001)
	views.PublishProcessed(v1002)
	views.MarkFinalized(1002)

	_, err = server.GetBalance(t.Context(), mustRawParams(t, []any{a.String(), map[string]any{"slot": 500}}))
	require.ErrorContains(t, err, "account history is empty")
	_, err = server.GetBalance(t.Context(), mustRawParams(t, []any{a.String(), map[string]any{"slot": 1000}}))
	require.ErrorContains(t, err, "account history is empty")

	got1001, err := server.GetBalance(t.Context(), mustRawParams(t, []any{a.String(), map[string]any{"slot": 1001}}))
	require.NoError(t, err)
	require.EqualValues(t, 1001, got1001.Context.Slot)
	require.EqualValues(t, 1001, got1001.Value)

	got1002, err := server.GetBalance(t.Context(), mustRawParams(t, []any{a.String(), map[string]any{"slot": 1002}}))
	require.NoError(t, err)
	require.EqualValues(t, 1002, got1002.Context.Slot)
	require.EqualValues(t, 1002, got1002.Value)

	// 3. Fallback root mismatch (DurableThrough() != View.Slot) must return
	// NodeUnhealthyError (-32005) rather than serving mismatched history or raw errors.
	_, err = db.CommitBatch([]accounts.SlotDelta{{Slot: 1001, Delta: []*accounts.Account{{Key: a, Lamports: 1001}}}}, 1003, nil, nil)
	require.NoError(t, err)
	fbServer := &RpcServer{acctsDb: db}
	fbServer.SetRootedBankState(1001, 901, 0)
	_, err = fbServer.GetBalance(t.Context(), mustRawParams(t, []any{a.String(), map[string]any{"slot": 1001}}))
	var unhealthy *NodeUnhealthyError
	require.ErrorAs(t, err, &unhealthy)

	// 4. Live view with trailing skipped slots (DurableThrough()=1003 > View.Slot=1001)
	// must read unchanged keys cleanly via min(durable, View.Slot).
	quiet := solana.PublicKey{10}
	liveServer := &RpcServer{acctsDb: db}
	liveViews := liveServer.BankViews()
	liveViews.Reset(bankview.StoreAccounts{WorkingSet: accounts.NewWorkingSet(), DB: db})
	liveViews.PublishProcessed(&bankview.View{Slot: 1001, ParentSlot: 1000, Replayable: true})
	liveViews.MarkFinalized(1001)
	liveViews.MarkDurable(1001)
	gotQuiet, err := liveServer.GetBalance(t.Context(), mustRawParams(t, []any{quiet.String(), map[string]any{"slot": 1001}}))
	require.NoError(t, err)
	require.EqualValues(t, 1001, gotQuiet.Context.Slot)
	require.EqualValues(t, 0, gotQuiet.Value)
}
