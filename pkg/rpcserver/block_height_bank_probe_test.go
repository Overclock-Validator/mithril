package rpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func getBlockHistoryHTTPCall(t *testing.T, endpoint *httptest.Server, method, params string, status ...int) map[string]json.RawMessage {
	t.Helper()
	request := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":%q,"params":%s}`, method, params)
	response, err := endpoint.Client().Post(endpoint.URL, "application/json", strings.NewReader(request))
	require.NoError(t, err)
	defer response.Body.Close()
	wantStatus := 200
	if len(status) != 0 {
		wantStatus = status[0]
	}
	require.Equal(t, wantStatus, response.StatusCode)
	var body map[string]json.RawMessage
	require.NoError(t, json.NewDecoder(response.Body).Decode(&body))
	require.JSONEq(t, `"2.0"`, string(body["jsonrpc"]))
	require.JSONEq(t, `1`, string(body["id"]))
	return body
}

func TestBlockHeightBankContract(t *testing.T) {
	oldSlot, oldHeight := global.Slot(), global.BlockHeight()
	t.Cleanup(func() {
		global.SetSlot(oldSlot)
		global.SetBlockHeight(oldHeight)
		replay.ResetChainTip()
	})
	global.SetSlot(900)
	global.SetBlockHeight(800)
	server := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 512}, solana.Hash{})
	require.NoError(t, server.listener.Close())
	server.SetRootedBankState(100, 70, 0)
	publish := func(slot, height uint64) {
		sysvars, err := sealevel.NewBankSysvars(slot)
		require.NoError(t, err)
		bank := &sealevel.SlotCtx{Slot: slot, Blockhash: [32]byte{2}}
		require.NoError(t, bank.PublishBankSysvars(sysvars))
		replay.UpdateChainTipFromSlotCtxWithBankMetadata(bank, nil, nil, replay.ChainTipIdentity{}, replay.ChainTipBankMetadata{BlockHeight: height})
		server.SetSlotCtx(bank)
	}
	publish(150, 90)
	t.Run("HTTP contract", func(t *testing.T) {
		endpoint := httptest.NewServer(server)
		t.Cleanup(endpoint.Close)
		body := getBlockHistoryHTTPCall(t, endpoint, "getBlockHeight", `[]`)
		require.NotContains(t, body, "error")
		require.JSONEq(t, `70`, string(body["result"]))
		for _, tc := range []struct {
			params, wire string
		}{
			{`[{"minContextSlot":101}]`, `{"code":-32016,"message":"Minimum context slot has not been reached","data":{"contextSlot":100}}`},
			{`[{"commitment":"processed","minContextSlot":151}]`, `{"code":-32016,"message":"Minimum context slot has not been reached","data":{"contextSlot":150}}`},
		} {
			body := getBlockHistoryHTTPCall(t, endpoint, "getBlockHeight", tc.params)
			require.NotContains(t, body, "result")
			require.JSONEq(t, tc.wire, string(body["error"]))
		}
		body = getBlockHistoryHTTPCall(t, endpoint, "getBlockHeight", `[{"commitment":"unknown"}]`)
		var rpcErr jsonrpc.JSONRPCError
		require.NoError(t, json.Unmarshal(body["error"], &rpcErr))
		require.Equal(t, jsonrpc.ErrorCode(-32602), rpcErr.Code)
	})
	for _, tc := range []struct {
		name, params     string
		want             uint64
		invalid, minimum bool
	}{
		{name: "omitted", want: 70},
		{name: "empty", params: `[]`, want: 70},
		{name: "null params", params: `null`, want: 70},
		{name: "null config", params: `[null]`, want: 70},
		{name: "null fields", params: `[{"commitment":null,"minContextSlot":null}]`, want: 70},
		{name: "confirmed", params: `[{"commitment":"confirmed"}]`, want: 70},
		{name: "finalized boundary", params: `[{"commitment":"finalized","minContextSlot":100}]`, want: 70},
		{name: "processed", params: `[{"commitment":"processed","minContextSlot":150}]`, want: 90},
		{name: "root too old", params: `[{"minContextSlot":101}]`, want: 100, minimum: true},
		{name: "processed too old", params: `[{"commitment":"processed","minContextSlot":151}]`, want: 150, minimum: true},
		{name: "extra config", params: `[{},{}]`, invalid: true},
		{name: "scalar", params: `[true]`, invalid: true},
		{name: "array", params: `[[]]`, invalid: true},
		{name: "unknown commitment", params: `[{"commitment":"invalid"}]`, invalid: true},
		{name: "fractional minimum", params: `[{"minContextSlot":1.5}]`, invalid: true},
		{name: "negative minimum", params: `[{"minContextSlot":-1}]`, invalid: true},
		{name: "overflow minimum", params: `[{"minContextSlot":18446744073709551616}]`, invalid: true},
		{name: "trailing JSON", params: `[] []`, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			height, err := server.GetBlockHeight(t.Context(), jsonrpc.RawParams(tc.params))
			if tc.invalid {
				var invalid *InvalidParamsError
				require.True(t, errors.As(err, &invalid), "error: %v", err)
			} else if tc.minimum {
				var minimum *MinContextSlotNotReachedError
				require.True(t, errors.As(err, &minimum), "error: %v", err)
				require.Equal(t, tc.want, minimum.ContextSlot)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, height)
			}
		})
	}
	t.Run("exact uint64", func(t *testing.T) {
		server.SetRootedBankState(1<<53, 70, 0)
		defer server.SetRootedBankState(100, 70, 0)
		_, err := server.GetBlockHeight(t.Context(), jsonrpc.RawParams(`[{"minContextSlot":9007199254740993}]`))
		var minimum *MinContextSlotNotReachedError
		require.True(t, errors.As(err, &minimum))
		require.Equal(t, uint64(1<<53), minimum.ContextSlot)
	})
	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := server.GetBlockHeight(ctx, nil)
		require.ErrorIs(t, err, context.Canceled)
	})
	t.Run("no root", func(t *testing.T) {
		server.rootedBank.Store(nil)
		defer server.SetRootedBankState(100, 70, 0)
		_, err := server.GetBlockHeight(t.Context(), jsonrpc.RawParams(`[]`))
		require.Error(t, err)
	})
	t.Run("zero bank", func(t *testing.T) {
		server.SetRootedBankState(0, 0, 0)
		defer server.SetRootedBankState(100, 70, 0)
		got, err := server.GetBlockHeight(t.Context(), nil)
		require.NoError(t, err)
		require.Zero(t, got)
	})
	t.Run("missing root height", func(t *testing.T) {
		server.SetRootedBankState(100, 0, 0)
		defer server.SetRootedBankState(100, 70, 0)
		_, err := server.GetBlockHeight(t.Context(), nil)
		require.Error(t, err)
	})
	t.Run("missing processed height", func(t *testing.T) {
		publish(150, 0)
		defer publish(150, 90)
		_, err := server.GetBlockHeight(t.Context(), jsonrpc.RawParams(`[{"commitment":"processed"}]`))
		require.Error(t, err)
	})
	t.Run("tip before RPC acceptance", func(t *testing.T) {
		defer publish(150, 90)
		sysvars, err := sealevel.NewBankSysvars(151)
		require.NoError(t, err)
		bank := &sealevel.SlotCtx{Slot: 151, Blockhash: [32]byte{3}}
		require.NoError(t, bank.PublishBankSysvars(sysvars))
		replay.UpdateChainTipFromSlotCtxWithBankMetadata(bank, nil, nil, replay.ChainTipIdentity{}, replay.ChainTipBankMetadata{BlockHeight: 91})
		params := jsonrpc.RawParams(`[{"commitment":"processed"}]`)
		_, err = server.GetBlockHeight(t.Context(), params)
		require.ErrorContains(t, err, "no processed bank")
		_, err = server.GetLatestBlockhash(t.Context(), params)
		require.ErrorContains(t, err, "no processed bank")

		server.SetSlotCtx(bank)
		height, err := server.GetBlockHeight(t.Context(), params)
		require.NoError(t, err)
		require.Equal(t, uint64(91), height)
		hash, err := server.GetLatestBlockhash(t.Context(), params)
		require.NoError(t, err)
		require.Equal(t, uint64(151), hash.Context.Slot)
		require.Equal(t, (solana.Hash{3}).String(), hash.Value.Blockhash)
	})
	t.Run("reset and replacement generation", func(t *testing.T) {
		params := jsonrpc.RawParams(`[{"commitment":"processed"}]`)
		replay.ResetChainTip()
		_, err := server.GetBlockHeight(t.Context(), params)
		require.Error(t, err)
		publish(140, 85)
		got, err := server.GetBlockHeight(t.Context(), params)
		require.NoError(t, err)
		require.Equal(t, uint64(85), got)
		server.InvalidateHealth()
		_, err = server.GetBlockHeight(t.Context(), params)
		require.Error(t, err)
	})
}
