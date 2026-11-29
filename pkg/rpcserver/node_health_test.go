package rpcserver

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestGetHealthHTTP(t *testing.T) {
	server := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{}, solana.Hash{1})
	require.NoError(t, server.listener.Close())
	server.SetSlotCtx(&sealevel.SlotCtx{Slot: 42})
	server.SetHealthSlotSource(func() (uint64, bool) { return 42, true })
	resp := httptest.NewRecorder()
	server.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"jsonrpc":"2.0","id":7,"method":"getHealth"}`)))
	require.Equal(t, http.StatusOK, resp.Code)
	var result struct {
		ID     int                   `json:"id"`
		Result string                `json:"result"`
		Error  *jsonrpc.JSONRPCError `json:"error"`
	}
	require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &result))
	require.Equal(t, 7, result.ID)
	require.Nil(t, result.Error)
	require.Equal(t, "ok", result.Result)
}

func uint64Ptr(value uint64) *uint64 { return &value }
