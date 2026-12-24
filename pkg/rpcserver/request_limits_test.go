package rpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// A request over the size limit, or a batch over the call limit, is refused
// before the JSON-RPC server reads it; one within the limits passes with its
// body intact.
func TestRequestLimits(t *testing.T) {
	server := &RpcServer{}
	bytesLimit, calls := server.requestLimits()
	require.EqualValues(t, 16<<20, bytesLimit)
	require.Equal(t, 100, calls)

	try := func(body string) (refused bool, status int, reply string, left string) {
		request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
		recorder := httptest.NewRecorder()
		_, refused = server.limitRequest(recorder, request)
		rest, _ := io.ReadAll(request.Body)
		return refused, recorder.Code, recorder.Body.String(), string(rest)
	}
	one := `{"jsonrpc":"2.0","id":1,"method":"getSlot"}`
	refused, _, _, left := try(one)
	require.False(t, refused)
	require.Equal(t, one, left)

	server.SetRequestLimits(1, 3)
	batch := func(n int) string { return "[" + strings.TrimSuffix(strings.Repeat(one+",", n), ",") + "]" }
	refused, _, _, left = try(batch(3))
	require.False(t, refused)
	require.Equal(t, batch(3), left)
	refused, status, reply, _ := try(" " + batch(4))
	require.True(t, refused)
	require.Equal(t, http.StatusBadRequest, status)
	require.Contains(t, reply, "batch of more than 3 calls is over the limit")

	// The JSON-RPC server's decoder acts on a leading batch and ignores what
	// follows: a batch with trailing input must not slip past the count.
	for _, body := range []string{batch(4) + "x", batch(4) + "]", batch(2) + " " + batch(2), batch(4)[:len(batch(4))-1], "[" + one + ",,]"} {
		refused, status, _, _ = try(body)
		require.True(t, refused, body)
		require.Equal(t, http.StatusBadRequest, status, body)
	}
	refused, _, _, _ = try(batch(3) + "\n")
	require.False(t, refused)

	// With both limits disabled, a large valid batch is still accepted.
	server.SetRequestLimits(-1, -1)
	refused, _, _, left = try(batch(500))
	require.False(t, refused)
	require.Equal(t, batch(500), left)
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions, http.MethodConnect, http.MethodTrace} {
		t.Run(method, func(t *testing.T) {
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, httptest.NewRequest(method, "/", strings.NewReader(one)))
			require.Equal(t, http.StatusNotFound, rec.Code)
		})
	}
}

func TestHTTPDispatchRequiresCompleteRequest(t *testing.T) {
	rpc := &RpcServer{genesisHash: "genesis"}
	const call = `{"jsonrpc":"2.0","id":1,"method":"getGenesisHash","params":[]}`
	large := call + strings.Repeat(" ", maxQuietMethodProbeBody-len(call))
	batch := "[" + large + "]"
	check := func(t *testing.T, req *http.Request, status int) {
		t.Helper()
		rec := httptest.NewRecorder()
		rpc.ServeHTTP(rec, req)
		require.Equal(t, status, rec.Code, rec.Body.String())
		require.JSONEq(t, `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}`, rec.Body.String())
	}
	for _, tc := range []struct {
		name  string
		body  io.Reader
		limit int
	}{
		{"trailing junk", strings.NewReader(large + "x"), 0},
		{"unknown length second value", io.MultiReader(strings.NewReader(large), strings.NewReader(call)), 0},
		{"non-JSON whitespace", strings.NewReader(call + "\v"), 0},
		{"unlimited batch", strings.NewReader(batch + batch), -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpc.SetRequestLimits(tc.limit, tc.limit)
			check(t, httptest.NewRequest(http.MethodPost, "/", tc.body), http.StatusInternalServerError)
		})
	}
	t.Run("read error after valid prefix", func(t *testing.T) {
		rpc.SetRequestLimits(0, 0)
		req := httptest.NewRequest(http.MethodPost, "/", io.MultiReader(strings.NewReader(call), iotest.ErrReader(io.ErrUnexpectedEOF)))
		req.ContentLength = int64(len(call) + 1)
		check(t, req, http.StatusBadRequest)
	})
}

func TestWebSocketRequestSize(t *testing.T) {
	rpc := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{}, solana.Hash{1})
	require.NoError(t, rpc.listener.Close())
	rpc.SetRequestLimits(1, 0)
	endpoint := httptest.NewServer(rpc)
	defer endpoint.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(endpoint.URL, "http"), nil)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(10*time.Second)))
	call := `{"jsonrpc":"2.0","id":1,"method":"getGenesisHash","params":[]}`
	message := call + strings.Repeat(" ", (1<<20)-len(call))
	require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(message)))
	var reply struct{ Result string }
	require.NoError(t, conn.ReadJSON(&reply))
	require.Equal(t, (solana.Hash{1}).String(), reply.Result)
	// The limit covers the complete message even when the writer fragments it.
	writer, err := conn.NextWriter(websocket.TextMessage)
	require.NoError(t, err)
	_, err = io.WriteString(writer, message)
	require.NoError(t, err)
	_, err = io.WriteString(writer, " ")
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	_, _, err = conn.ReadMessage()
	require.True(t, websocket.IsCloseError(err, websocket.CloseMessageTooBig), "%v", err)
}

func TestIDBatch(t *testing.T) {
	rpc := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{}, solana.Hash{1})
	require.NoError(t, rpc.listener.Close())
	post := func(body string) string {
		w := httptest.NewRecorder()
		rpc.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)))
		return w.Body.String()
	}
	const notify = `{"jsonrpc":"2.0","method":"unknown"}`
	require.Empty(t, post(notify))
	require.Empty(t, post("["+notify+"]"))
	body := post(`[` + notify + `,
		{"id":null,"method":"getGenesisHash"},
		{"method":"getGenesisHash"},
		{"id":9007199254740993,"method":"getGenesisHash","params":[1]},
		{"id":"0","method":"getGenesisHash"}]`)
	var responses []struct {
		ID    json.RawMessage
		Error *struct{ Code int }
	}
	require.NoError(t, json.Unmarshal([]byte(body), &responses))
	require.Len(t, responses, 3)
	require.Equal(t, "null", string(responses[0].ID))
	require.Equal(t, "9007199254740993", string(responses[1].ID))
	require.NotNil(t, responses[1].Error)
	require.Equal(t, -32602, responses[1].Error.Code)
	require.Equal(t, `"0"`, string(responses[2].ID))
}

func TestHTTPDispatchUsesConfiguredLimit(t *testing.T) {
	rpc := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{}, solana.Hash{1})
	require.NoError(t, rpc.listener.Close())
	call := `{"jsonrpc":"2.0","id":1,"method":"getGenesisHash","params":[]}`
	// Use a small initial dispatch limit to exercise replacement without a
	// 100 MiB fixture. Leave the HTTP batch limit at its default.
	for _, limit := range []int{128, -1} {
		rpc.configureRPCService(16)
		rpc.SetRequestLimits(limit, 0)
		response := httptest.NewRecorder()
		rpc.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(call)))
		require.Equal(t, http.StatusOK, response.Code)
		require.Contains(t, response.Body.String(), (solana.Hash{1}).String())
	}

	rpc.SetRequestLimits(1, 0)
	body := call + strings.Repeat(" ", (1<<20)-len(call))
	for _, length := range []string{"known", "unknown"} {
		t.Run(length, func(t *testing.T) {
			post := func(body string) *httptest.ResponseRecorder {
				req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
				if length == "unknown" {
					req.ContentLength = -1
				}
				rec := httptest.NewRecorder()
				rpc.ServeHTTP(rec, req)
				return rec
			}
			rec := post(body)
			require.Equal(t, http.StatusOK, rec.Code)
			require.Contains(t, rec.Body.String(), (solana.Hash{1}).String())
			rec = post(body + " ")
			require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)
			require.Contains(t, rec.Body.String(), "larger than 1 MiB")
			require.Contains(t, rec.Body.String(), "-32600")
		})
	}
}

// JSON null is not a slot, and a misspelt simulation option is not ignored.
func TestNullSlotAndUnknownSimulateOptionAreRefused(t *testing.T) {
	var slot uint64
	require.False(t, decodeUint64Param([]byte("null"), &slot))
	require.False(t, decodeUint64Param([]byte(`"5"`), &slot))
	require.False(t, decodeUint64Param([]byte("-1"), &slot))
	require.True(t, decodeUint64Param([]byte("7"), &slot))
	require.EqualValues(t, 7, slot)
	_, _, extra := parseCommitmentConfig([]any{"value", nil, 1}, 1)
	require.ErrorAs(t, extra, new(*InvalidParamsError))

	_, err := parseSimulateConfig([]json.RawMessage{nil, json.RawMessage(`{"slot":5,"accountOverride":{}}`)})
	var invalid *InvalidParamsError
	require.ErrorAs(t, err, &invalid)
	require.Contains(t, invalid.Message, "accountOverride")
	conf, err := parseSimulateConfig([]json.RawMessage{nil, json.RawMessage(`{"slot":5,"accounts":{"addresses":[],"encoding":"base65"}}`)})
	require.NoError(t, err)
	require.ErrorAs(t, checkSimulateConfig(conf), &invalid)
	require.Contains(t, invalid.Message, "unsupported accounts encoding: base65")
	conf, err = parseSimulateConfig([]json.RawMessage{nil, json.RawMessage(`{"accounts":{"addresses":[],"encoding":"base64+zstd"}}`)})
	require.NoError(t, err)
	require.NoError(t, checkSimulateConfig(conf))
}

// A node that keeps no signature outcomes says which setting is missing.
func TestSignatureStatusesNamesTheMissingServeLevel(t *testing.T) {
	_, err := (&RpcServer{}).GetSignatureStatuses(t.Context(), []byte(`[[],{"searchTransactionHistory":true}]`))
	var notServed *methodNotServedError
	require.ErrorAs(t, err, &notServed)
	require.Contains(t, notServed.Error(), "rpc.serve wallet")
	server := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{}, solana.Hash{})
	require.NoError(t, server.listener.Close())
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"getSignatureStatuses","params":[[]]}`)))
	require.Contains(t, rec.Body.String(), `"code":-32601`)
}

func TestOversizedBase58RejectedFastWithoutEcho(t *testing.T) {
	huge := strings.Repeat("2", 100_000)
	server := &RpcServer{epochSchedule: &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}}
	server.EnablePrioritizationFees()
	server.SetRootedBankState(10, 10, 0)

	calls := []struct {
		name string
		fn   func() error
	}{
		{"getBalance", func() error {
			_, err := server.GetBalance(t.Context(), mustRawParams(t, []any{huge}))
			return err
		}},
		{"isBlockhashValid", func() error {
			_, err := server.IsBlockhashValid(t.Context(), mustRawParams(t, []any{huge}))
			return err
		}},
		{"getInflationReward", func() error {
			_, err := server.GetInflationReward(t.Context(), mustRawParams(t, []any{[]string{huge}}))
			return err
		}},
		{"getLeaderSchedule", func() error {
			_, err := server.GetLeaderSchedule(t.Context(), mustRawParams(t, []any{map[string]any{"identity": huge}}))
			return err
		}},
		{"getVoteAccounts", func() error {
			_, err := server.GetVoteAccounts(t.Context(), mustRawParams(t, []any{map[string]any{"votePubkey": huge}}))
			return err
		}},
		{"getBlockProduction", func() error {
			_, err := server.GetBlockProduction(t.Context(), mustRawParams(t, []any{map[string]any{"identity": huge}}))
			return err
		}},
		{"getRecentPrioritizationFees", func() error {
			_, err := server.GetRecentPrioritizationFees(t.Context(), mustRawParams(t, []any{[]string{huge}}))
			return err
		}},
		{"getSignaturesForAddress", func() error {
			_, err := server.GetSignaturesForAddress(t.Context(), mustRawParams(t, []any{huge}))
			return err
		}},
		{"simulateAccountOverride", func() error {
			raw, _ := json.Marshal(map[string]any{"slot": 5, "accountOverrides": map[string]any{huge: map[string]any{}}})
			_, err := parseSimulateConfig([]json.RawMessage{nil, raw})
			return err
		}},
		{"simulateRequestedAccount", func() error {
			raw, _ := json.Marshal(map[string]any{"accounts": map[string]any{"addresses": []string{huge}}})
			conf, err := parseSimulateConfig([]json.RawMessage{nil, raw})
			if err != nil {
				return err
			}
			return checkSimulateConfig(conf)
		}},
	}
	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Now()
			err := tc.fn()
			require.Less(t, time.Since(start), 250*time.Millisecond)
			var invalid *InvalidParamsError
			require.ErrorAs(t, err, &invalid)
			require.Less(t, len(invalid.Message), 512, "error must not echo unbounded input")
		})
	}
}

func TestGetInflationRewardValidatesBeforeRecoveryLock(t *testing.T) {
	server := &RpcServer{}
	server.historyRecoveryMu.Lock()
	defer server.historyRecoveryMu.Unlock()

	done := make(chan error, 1)
	go func() {
		_, err := server.GetInflationReward(t.Context(), mustRawParams(t, []any{[]string{"bad"}}))
		done <- err
	}()
	select {
	case err := <-done:
		var invalid *InvalidParamsError
		require.ErrorAs(t, err, &invalid)
	case <-time.After(time.Second):
		t.Fatal("GetInflationReward blocked on historyRecoveryMu during param validation")
	}
}

func TestQueryMethodsRefuseWebSocketBypass(t *testing.T) {
	server := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, solana.Hash{1})
	require.NoError(t, server.listener.Close())
	server.SetRootedBankState(10, 10, 0)
	endpoint := httptest.NewServer(server)
	defer endpoint.Close()

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(endpoint.URL, "http"), nil)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))

	for _, req := range []string{
		`{"jsonrpc":"2.0","id":1,"method":"getLeaderSchedule","params":[]}`,
		`{"jsonrpc":"2.0","id":2,"method":"getBlockProduction","params":[]}`,
		`{"jsonrpc":"2.0","id":3,"method":"getHistoryCoverage","params":[]}`,
		`{"jsonrpc":"2.0","id":4,"method":"getSignaturesForAddress","params":["11111111111111111111111111111111"]}`,
	} {
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(req)))
		_, data, err := conn.ReadMessage()
		require.NoError(t, err)
		var reply map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(data, &reply))
		requireGetBlockHistoryError(t, reply, 1, "query response unavailable")
	}
}

func TestBatchedGetAccountInfoCapsCumulativeData(t *testing.T) {
	owner := &historyResponseOwner{}
	ctx := context.WithValue(t.Context(), queryResponseKey{}, owner)
	const limit = 10 << 20
	require.NoError(t, chargeAccountResponseBytes(ctx, 6<<20, limit, 10))
	rem, limited := remainingAccountResponseBytes(ctx, limit)
	require.True(t, limited)
	require.Equal(t, uint64(4<<20), rem)
	require.NoError(t, chargeAccountResponseBytes(ctx, 4<<20, limit, 10))
	rem, limited = remainingAccountResponseBytes(ctx, limit)
	require.True(t, limited)
	require.Zero(t, rem)
	err := chargeAccountResponseBytes(ctx, 1, limit, 10)
	var invalid *InvalidParamsError
	require.ErrorAs(t, err, &invalid)
	require.Contains(t, invalid.Message, "batched account responses exceed 10 MiB")
	_ = jsonrpc.RawParams(nil)
}

func TestBoundedErrorTextPreventsAmplification(t *testing.T) {
	huge := strings.Repeat("\x7f", 100_000)
	got := boundedErrorText(huge, 32)
	require.Equal(t, strings.Repeat("?", 32)+"...", got)
	_, _, err := parseCommitmentConfig([]any{map[string]any{"commitment": huge}}, 0)
	var invalid *InvalidParamsError
	require.ErrorAs(t, err, &invalid)
	require.Less(t, len(invalid.Message), 128)
}

func TestRequestIDAndMixedBatchUnknownMethodBounds(t *testing.T) {
	server := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, solana.Hash{1})
	require.NoError(t, server.listener.Close())

	// Oversized ID is rejected before echoing.
	hugeID := `"` + strings.Repeat("<", 1024) + `"`
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"jsonrpc":"2.0","id":`+hugeID+`,"method":"getGenesisHash"}`)))
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), `"code":-32600`)
	require.Less(t, rec.Body.Len(), 256)

	// Valid non-object JSON primitive returns -32600 Invalid request.
	rec = httptest.NewRecorder()
	server.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`123`)))
	require.Equal(t, http.StatusBadRequest, rec.Code)
	require.Contains(t, rec.Body.String(), `"code":-32600`)

	// Mixed batch with a large unknown method name must bound the echoed error.
	hugeMethod := strings.Repeat("<", 10_000)
	rec = httptest.NewRecorder()
	server.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`[{"jsonrpc":"2.0","id":1,"method":"getGenesisHash"},{"jsonrpc":"2.0","id":2,"method":"`+hugeMethod+`"}]`)))
	require.Less(t, rec.Body.Len(), 1024)
	require.Contains(t, rec.Body.String(), `"code":-32601`)

	// Base-port WebSocket unknown/empty method returns bounded error directly.
	endpoint := httptest.NewServer(server)
	defer endpoint.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(endpoint.URL, "http"), nil)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))

	require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":1,"method":"`+hugeMethod+`"}`)))
	_, data, err := conn.ReadMessage()
	require.NoError(t, err)
	require.Less(t, len(data), 512)
	require.Contains(t, string(data), `"code":-32601`)

	require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":2,"method":""}`)))
	_, data, err = conn.ReadMessage()
	require.NoError(t, err)
	require.Contains(t, string(data), `"code":-32600`)
}

func TestSanitizeAdmissionAndNumberEchoBounds(t *testing.T) {
	server := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, solana.Hash{1})
	require.NoError(t, server.listener.Close())

	// 1. SendTransaction with oversized payload (error contains "encoded/raw") and '/' encoding
	// must keep typed -32602 InvalidParamsError instead of being clobbered by path sanitizer.
	oversized := strings.Repeat("1", maxBase58TxSize+10)
	_, err := server.SendTransaction(context.Background(), jsonrpc.RawParams(`["`+oversized+`"]`))
	var invalid *InvalidParamsError
	require.ErrorAs(t, err, &invalid)
	require.Contains(t, invalid.Message, "encoded/raw")

	_, err = server.SendTransaction(context.Background(), jsonrpc.RawParams(`["1111",{"encoding":"bad/enc"}]`))
	require.ErrorAs(t, err, &invalid)
	require.Contains(t, invalid.Message, "unsupported encoding")

	// 2. Oversized numeric token in config or params must not echo megabytes of digits.
	hugeNum := strings.Repeat("9", 64<<10)
	_, err = server.GetSlot(context.Background(), jsonrpc.RawParams(`[{"minContextSlot":`+hugeNum+`}]`))
	require.ErrorAs(t, err, &invalid)
	require.Less(t, len(invalid.Message), 512)

	_, err = server.GetFirstAvailableBlock(context.Background(), jsonrpc.RawParams(`[`+hugeNum+`]`))
	require.ErrorAs(t, err, &invalid)
	require.Less(t, len(invalid.Message), 512)

	// 3. HTTP batch of 3 simulateTransaction calls enforces the 2-call query response budget.
	endpoint := httptest.NewServer(server)
	defer endpoint.Close()
	tx := solana.Transaction{
		Signatures: []solana.Signature{{1}},
		Message: solana.Message{
			AccountKeys: []solana.PublicKey{{1}},
			Header:      solana.MessageHeader{NumRequiredSignatures: 1},
		},
	}
	wire, err := tx.MarshalBinary()
	require.NoError(t, err)
	txJSON, err := json.Marshal(wire)
	require.NoError(t, err)
	// Use base64 encoding directly via encoding/json marshaling of []byte.
	call := `{"jsonrpc":"2.0","id":1,"method":"simulateTransaction","params":[` + string(txJSON) + `,{"encoding":"base64"}]}`
	batch := `[` + call + `,` + strings.Replace(call, `"id":1`, `"id":2`, 1) + `,` + strings.Replace(call, `"id":1`, `"id":3`, 1) + `]`
	resp, err := http.Post(endpoint.URL, "application/json", strings.NewReader(batch))
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	var replies []struct {
		ID    int `json:"id"`
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(body, &replies))
	require.Len(t, replies, 3)
	require.NotNil(t, replies[2].Error)
	require.Contains(t, replies[2].Error.Message, errQueryResponseUnavailable.Error())

	// 4. Joined typed RPC errors and joined context errors must strip sibling local paths
	// while returning the direct RPCErrorCodec / context error for go-jsonrpc dispatch.
	pathErr := &fs.PathError{Op: "open", Path: "/secret/local/db/MANIFEST-0001", Err: fs.ErrPermission}
	joinedTyped := errors.Join(&transactionHistoryNotAvailableError{}, pathErr)
	sanitized := sanitizeStoragePathError("history", "history failed", joinedTyped)
	codec, direct := sanitized.(jsonrpc.RPCErrorCodec)
	require.True(t, direct, "sanitized typed error must satisfy direct RPCErrorCodec switch")
	jerr, cerr := codec.ToJSONRPCError()
	require.NoError(t, cerr)
	require.Equal(t, jsonrpc.ErrorCode(-32011), jerr.Code)
	require.NotContains(t, sanitized.Error(), "/secret/local")

	joinedCtx := errors.Join(context.Canceled, pathErr)
	sanitizedCtx := sanitizeStoragePathError("history", "history failed", joinedCtx)
	require.Equal(t, context.Canceled, sanitizedCtx)
	require.NotContains(t, sanitizedCtx.Error(), "/secret/local")

	// 5. viewError must preserve accountsdb.ErrAccountDataLimit even when wrapped with an appendvec path.
	wrappedBudget := fmt.Errorf("unmarshal account at /secret/local/accounts/123.4@64: %w", accountsdb.ErrAccountDataLimit)
	gotBudget := viewError(wrappedBudget)
	require.ErrorIs(t, gotBudget, accountsdb.ErrAccountDataLimit)
	require.NotContains(t, gotBudget.Error(), "/secret/local")
}

type headerOnlyTestAccounts struct {
	durable        map[solana.PublicKey]*accounts.Account
	fullReads      int
	headerReads    int
	lastBatchLimit uint64
}

func (a *headerOnlyTestAccounts) Generation() uint64 { return 0 }
func (a *headerOnlyTestAccounts) LookupAt([32]byte, uint64) (*accounts.Account, bool) {
	return nil, false
}
func (a *headerOnlyTestAccounts) LookupHeaderAt([32]byte, uint64) (*accounts.AccountHeader, bool) {
	return nil, false
}
func (a *headerOnlyTestAccounts) ReadPublication() (uint64, uint64, bool) { return 0, 10, true }
func (a *headerOnlyTestAccounts) GetDurable(pk solana.PublicKey) (*accounts.Account, error) {
	a.fullReads++
	return a.durable[pk], nil
}
func (a *headerOnlyTestAccounts) GetDurableHeader(pk solana.PublicKey) (*accounts.AccountHeader, error) {
	a.headerReads++
	acct := a.durable[pk]
	if acct == nil {
		return nil, nil
	}
	return &accounts.AccountHeader{
		Key:        pk,
		Lamports:   acct.Lamports,
		Owner:      acct.Owner,
		Executable: acct.Executable,
		RentEpoch:  acct.RentEpoch,
		DataLen:    uint64(len(acct.Data)),
	}, nil
}
func (a *headerOnlyTestAccounts) GetDurableBatch(_ context.Context, pks []solana.PublicKey, limit uint64) ([]*accounts.Account, error) {
	a.lastBatchLimit = limit
	out := make([]*accounts.Account, len(pks))
	var used uint64
	for i, pk := range pks {
		acct := a.durable[pk]
		if acct == nil {
			continue
		}
		if limit != bankview.NoDataLimit && uint64(len(acct.Data)) > limit-used {
			return nil, accountsdb.ErrAccountDataLimit
		}
		a.fullReads++
		used += uint64(len(acct.Data))
		out[i] = acct
	}
	return out, nil
}

func TestHeaderOnlyBalanceTokenAndOversizedALT(t *testing.T) {
	server := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, solana.Hash{1})
	require.NoError(t, server.listener.Close())

	hugeKey := solana.PublicKey{42}
	hugeAcct := &accounts.Account{
		Key:      hugeKey,
		Lamports: 987654321,
		Owner:    addresses.SystemProgramAddr,
		Data:     make([]byte, 1<<20), // 1 MiB non-token, non-ALT account
	}
	store := &headerOnlyTestAccounts{durable: map[solana.PublicKey]*accounts.Account{hugeKey: hugeAcct}}
	view := testView(t, 10, 10)
	server.BankViews().Reset(store)
	server.BankViews().PublishProcessed(view)
	server.BankViews().MarkFinalized(10)

	// 1. getBalance must use header-only read (0 payload reads).
	bal, err := server.GetBalance(context.Background(), jsonrpc.RawParams(fmt.Sprintf(`[%q]`, hugeKey.String())))
	require.NoError(t, err)
	require.Equal(t, uint64(987654321), bal.Value)
	require.Equal(t, 0, store.fullReads, "getBalance must not read account payload bytes")
	require.Greater(t, store.headerReads, 0)

	// 2. getTokenAccountBalance / getTokenSupply must reject non-token 1 MiB account at header (0 payload reads).
	_, err = server.GetTokenAccountBalance(context.Background(), jsonrpc.RawParams(fmt.Sprintf(`[%q]`, hugeKey.String())))
	var invalid *InvalidParamsError
	require.ErrorAs(t, err, &invalid)
	require.Contains(t, invalid.Message, "not a Token account")
	require.Equal(t, 0, store.fullReads)

	_, err = server.GetTokenSupply(context.Background(), jsonrpc.RawParams(fmt.Sprintf(`[%q]`, hugeKey.String())))
	require.ErrorAs(t, err, &invalid)
	require.Contains(t, invalid.Message, "not a Token mint")
	require.Equal(t, 0, store.fullReads)

	// 3. Base-port WS historical getBalance / getAccountInfo must be refused before history reads.
	wsCtx := context.WithValue(context.Background(), rpcWebSocketKey{}, struct{}{})
	_, err = server.GetBalance(wsCtx, jsonrpc.RawParams(fmt.Sprintf(`[%q,{"slot":5}]`, hugeKey.String())))
	require.ErrorIs(t, err, errQueryResponseUnavailable)
	_, err = server.GetAccountInfo(wsCtx, jsonrpc.RawParams(fmt.Sprintf(`[%q,{"slot":5}]`, hugeKey.String())))
	require.ErrorIs(t, err, errQueryResponseUnavailable)

	// 4. captureSimulation with oversized non-ALT AddressTableLookup must reject at 8,248-byte limit
	// and report exact InvalidAddressLookupTableOwner with 0 full payload reads.
	db := newRPCAccountsDB(t)
	server.acctsDb = db
	v0Tx := &solana.Transaction{
		Signatures: []solana.Signature{{1}},
		Message: solana.Message{
			AccountKeys: []solana.PublicKey{{1}, {2}},
			Header:      solana.MessageHeader{NumRequiredSignatures: 1},
			AddressTableLookups: solana.MessageAddressTableLookupSlice{{
				AccountKey:      hugeKey,
				WritableIndexes: []uint8{0},
			}},
		},
	}
	v0Tx.Message.SetVersion(solana.MessageVersionV0)
	store.fullReads = 0
	var lookupErrMsg string
	bank := simulationBankFixtureAt(t, 10, solana.Hash{10}, 5000)
	err = server.readView(context.Background(), commitmentConfig{level: bankview.Processed}, func(r *bankview.Read) error {
		_, _, _, txErr, capErr := server.captureSimulation(context.Background(), bank, viewSimulationSource{ctx: context.Background(), r: r}, v0Tx, nil, false, false, nil)
		if capErr != nil {
			return capErr
		}
		if txErr != nil {
			lookupErrMsg = sendTransactionErrorMessage(txErr)
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 0, store.fullReads, "oversized non-ALT lookup must not read payload bytes")
	require.Equal(t, maxAddressLookupTableReadBytes, store.lastBatchLimit)
	require.Contains(t, lookupErrMsg, "InvalidAddressLookupTableOwner")
}

func TestPubSubAccountSubscribeSkipsUnmodifiedAndCapsGlobal(t *testing.T) {
	db := newRPCAccountsDB(t)
	ws := accounts.NewWorkingSet()
	quietKey := solana.PublicKey{11}
	busyKey := solana.PublicKey{12}
	_, err := db.CommitBatch([]accounts.SlotDelta{{Slot: 10, Delta: []*accounts.Account{
		{Key: quietKey, Lamports: 50, Data: []byte("quiet")},
	}}}, 10, nil, nil)
	require.NoError(t, err)

	server := NewRpcServer(db, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32}, solana.Hash{1})
	require.NoError(t, server.listener.Close())
	server.BankViews().Reset(bankview.StoreAccounts{WorkingSet: ws, DB: db})
	ws.Add(11, []*accounts.Account{{Key: busyKey, Lamports: 1}})
	v11 := testView(t, 11, 11)
	v11.ParentSlot = 10
	server.BankViews().PublishProcessed(v11)

	ps := NewPubSub(server)
	c := &pubsubClient{ctx: t.Context(), out: make(chan [][]byte, 8), done: make(chan struct{})}
	require.NoError(t, ps.handle(c, &pubsubRequest{ID: json.RawMessage("1"), Method: "accountSubscribe", Params: json.RawMessage(fmt.Sprintf(`[%q,{"commitment":"processed"}]`, quietKey.String()))}))
	<-c.out

	// Slot 12 modifies only busyKey; quietKey is untouched in WorkingSet and must
	// not trigger any notification (or require reading quietKey).
	ws.Add(12, []*accounts.Account{{Key: busyKey, Lamports: 2}})
	v12 := testView(t, 12, 12)
	v12.ParentSlot = 11
	server.BankViews().PublishProcessed(v12)
	ps.handleEvent(t.Context(), <-ps.events)
	require.Empty(t, c.out)

	// Slot 13 modifies quietKey; must notify cleanly.
	ws.Add(13, []*accounts.Account{{Key: quietKey, Lamports: 99, Data: []byte("changed")}})
	v13 := testView(t, 13, 13)
	v13.ParentSlot = 12
	server.BankViews().PublishProcessed(v13)
	ps.handleEvent(t.Context(), <-ps.events)
	require.Len(t, c.out, 1)
	var frame wsFrame
	require.NoError(t, json.Unmarshal((<-c.out)[0], &frame))
	var got GetAccountInfoResp
	require.NoError(t, json.Unmarshal(frame.Params.Result, &got))
	require.EqualValues(t, 13, got.Context.Slot)
	require.EqualValues(t, 99, got.Value.Lamports)

	// Global accountSubscribe cap rejects excess subscriptions.
	ps.mu.Lock()
	ps.accountSubs = maxGlobalAccountSubs
	ps.mu.Unlock()
	err = ps.handle(c, &pubsubRequest{ID: json.RawMessage("2"), Method: "accountSubscribe", Params: json.RawMessage(fmt.Sprintf(`[%q]`, busyKey.String()))})
	var invalid *InvalidParamsError
	require.ErrorAs(t, err, &invalid)
	require.Contains(t, invalid.Message, "account subscription limit reached")

	// accountSubscribe must reject durable commitment.
	ps.mu.Lock()
	ps.accountSubs = 0
	ps.mu.Unlock()
	err = ps.handle(c, &pubsubRequest{ID: json.RawMessage("3"), Method: "accountSubscribe", Params: json.RawMessage(fmt.Sprintf(`[%q,{"commitment":"durable"}]`, busyKey.String()))})
	require.ErrorAs(t, err, &invalid)
	require.Contains(t, invalid.Message, "durable")

	// Global programSubscribe cap rejects excess subscriptions.
	ps.mu.Lock()
	ps.programSubs = maxGlobalProgramSubs
	ps.mu.Unlock()
	err = ps.handle(c, &pubsubRequest{ID: json.RawMessage("4"), Method: "programSubscribe", Params: json.RawMessage(fmt.Sprintf(`[%q,{"commitment":"processed"}]`, solana.SystemProgramID.String()))})
	require.ErrorAs(t, err, &invalid)
	require.Contains(t, invalid.Message, "program subscription limit reached")

	// Global signatureSubscribe and logsSubscribe caps reject excess subscriptions.
	ps.mu.Lock()
	ps.sigSubs = maxGlobalSignatureSubs
	ps.logSubs = maxGlobalLogSubs
	ps.mu.Unlock()
	err = ps.subscribe(c, json.RawMessage("5"), &subscription{kind: "signature", level: bankview.Processed, sig: solana.Signature{9}})
	require.ErrorAs(t, err, &invalid)
	require.Contains(t, invalid.Message, "signature subscription limit reached")
	err = ps.subscribe(c, json.RawMessage("6"), &subscription{kind: "logs", level: bankview.Processed, allLogs: true})
	require.ErrorAs(t, err, &invalid)
	require.Contains(t, invalid.Message, "logs subscription limit reached")
}

func TestPubSubPerClientUnindexedIsolationAndToken2022Budget(t *testing.T) {
	// 1. Per-client unindexed budget: client A subscribing with future minContextSlot
	// to two 10 MiB accounts (> 16 MiB per-client limit) disconnects ONLY client A,
	// while client B subscribed to a small account still receives its notification.
	big1, big2, smallKey := solana.PublicKey{61}, solana.PublicKey{62}, solana.PublicKey{63}
	store := &headerOnlyTestAccounts{durable: map[solana.PublicKey]*accounts.Account{
		big1:     {Key: big1, Lamports: 100, Owner: addresses.SystemProgramAddr, Data: make([]byte, 10<<20)},
		big2:     {Key: big2, Lamports: 100, Owner: addresses.SystemProgramAddr, Data: make([]byte, 10<<20)},
		smallKey: {Key: smallKey, Lamports: 55, Owner: addresses.SystemProgramAddr, Data: []byte("ok")},
	}}
	server := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32}, solana.Hash{1})
	require.NoError(t, server.listener.Close())
	server.BankViews().Reset(store)
	server.BankViews().PublishProcessed(testView(t, 10, 10))

	ps := NewPubSub(server)
	cliA := &pubsubClient{ctx: t.Context(), out: make(chan [][]byte, 8), done: make(chan struct{})}
	cliB := &pubsubClient{ctx: t.Context(), out: make(chan [][]byte, 8), done: make(chan struct{})}
	require.NoError(t, ps.handle(cliA, &pubsubRequest{ID: json.RawMessage("1"), Method: "accountSubscribe", Params: json.RawMessage(fmt.Sprintf(`[%q,{"commitment":"processed","minContextSlot":11,"encoding":"base64","dataSlice":{"offset":0,"length":0}}]`, big1.String()))}))
	<-cliA.out
	require.NoError(t, ps.handle(cliA, &pubsubRequest{ID: json.RawMessage("2"), Method: "accountSubscribe", Params: json.RawMessage(fmt.Sprintf(`[%q,{"commitment":"processed","minContextSlot":11,"encoding":"base64","dataSlice":{"offset":0,"length":0}}]`, big2.String()))}))
	<-cliA.out
	require.NoError(t, ps.handle(cliB, &pubsubRequest{ID: json.RawMessage("3"), Method: "accountSubscribe", Params: json.RawMessage(fmt.Sprintf(`[%q,{"commitment":"processed","minContextSlot":11}]`, smallKey.String()))}))
	<-cliB.out

	server.BankViews().PublishProcessed(testView(t, 11, 11))
	ps.handleEvent(t.Context(), <-ps.events)

	select {
	case <-cliA.done:
	default:
		t.Fatal("attacker client exceeding per-client unindexed budget must be disconnected")
	}
	select {
	case <-cliB.done:
		t.Fatal("unrelated small subscriber must NOT be disconnected by another client's budget exhaustion")
	default:
	}
	require.Len(t, cliB.out, 1, "healthy subscriber must still receive its notification")

	// 2. Token-2022 <= 256 KiB reads must charge cumulative HTTP batch bytes and trigger
	// query admission / budget enforcement rather than slipping through uncharged.
	t22Mint := solana.PublicKey{70}
	mintData := make([]byte, 200<<10) // 200 KiB Token-2022 mint (<= 256 KiB)
	mintData[44] = 6                  // decimals
	mintData[45] = 1                  // initialized
	store.durable[t22Mint] = &accounts.Account{
		Key:      t22Mint,
		Lamports: 1_000_000,
		Owner:    rpcindex.Token2022Program,
		Data:     mintData,
	}
	server.SetMultipleAccountsDataLimit(1) // 1 MiB batch cap
	endpoint := httptest.NewServer(server)
	defer endpoint.Close()
	// 6 x 200 KiB = 1.2 MiB > 1 MiB cap: must hit budget before completing all 6 calls.
	var calls []string
	for i := 1; i <= 6; i++ {
		calls = append(calls, fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"getTokenSupply","params":[%q,{"commitment":"processed"}]}`, i, t22Mint.String()))
	}
	resp, err := http.Post(endpoint.URL, "application/json", strings.NewReader("["+strings.Join(calls, ",")+"]"))
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	var replies []struct {
		ID    int `json:"id"`
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, json.Unmarshal(body, &replies))
	require.Len(t, replies, 6)
	require.NotNil(t, replies[5].Error, "cumulative <=256 KiB Token-2022 batch must enforce data budget")
	require.Contains(t, replies[5].Error.Message, "budget")
}

func TestPubSubSignatureBatchOver256AndUncertainBank(t *testing.T) {
	server, root, _, _ := signatureStatusFixture(t)
	views := server.BankViews()
	views.Reset(bankview.DurableAccounts{DB: server.acctsDb})
	base := testView(t, 20, 20)
	base.Blockhash = solana.Hash(root.ID.Blockhash)
	views.PublishProcessed(base)
	views.MarkFinalized(20)

	ps := NewPubSub(server)
	attacker := &pubsubClient{ctx: t.Context(), out: make(chan [][]byte, 512), done: make(chan struct{})}
	victim := &pubsubClient{ctx: t.Context(), out: make(chan [][]byte, 8), done: make(chan struct{})}
	// Register 260 distinct unfound signatures (>256 LookupSelected limit).
	for i := 0; i < 260; i++ {
		var sig solana.Signature
		sig[0] = byte(i + 1)
		sig[1] = byte(i >> 8)
		require.NoError(t, ps.subscribe(attacker, json.RawMessage("1"), &subscription{kind: "signature", level: bankview.Processed, sig: sig}))
		<-attacker.out
	}
	targetSig := solana.Signature{99, 88, 77}
	require.NoError(t, ps.subscribe(victim, json.RawMessage("2"), &subscription{kind: "signature", level: bankview.Processed, sig: targetSig}))
	<-victim.out

	// Publish an incomplete bank (slot 21, complete=false) so LookupSelected marks
	// misses as uncertain, followed by complete bank 22 carrying targetSig alongside
	// the 260 unfound signatures; targetSig must still notify cleanly.
	v21 := testView(t, 21, 21)
	v21.Blockhash = statusPublish(t, server, 21, false).Blockhash
	views.PublishProcessed(v21)
	ps.handleEvent(t.Context(), <-ps.events)

	v22 := testView(t, 22, 22)
	v22.Blockhash = statusPublish(t, server, 22, true, txstatus.SignatureResult{Signature: targetSig}).Blockhash
	views.PublishProcessed(v22)
	ps.handleEvent(t.Context(), <-ps.events)

	require.Len(t, victim.out, 1, "found signature must notify even with >256 active subs and incomplete cache bank")
	var frame wsFrame
	require.NoError(t, json.Unmarshal((<-victim.out)[0], &frame))
	require.Equal(t, "signatureNotification", frame.Method)
	require.JSONEq(t, `{"context":{"slot":22},"value":{"err":null}}`, string(frame.Params.Result))
}

func TestParamHeapAmplificationRejectedEarly(t *testing.T) {
	server := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{}, solana.Hash{1})
	require.NoError(t, server.listener.Close())

	// 1. Multi-MiB flat param arrays must be rejected in O(1) memory across
	// no-param, standard, optional-param, and simulation handlers.
	bigZeros := jsonrpc.RawParams("[" + strings.Repeat("0,", 100000) + "0]")
	bigObjs := jsonrpc.RawParams("[" + strings.Repeat("{},", 100000) + "{}]")
	_, err := server.GetHealth(t.Context(), bigZeros)
	require.Error(t, err)
	_, err = server.GetSlot(t.Context(), bigZeros)
	require.Error(t, err)
	_, err = server.GetBalance(t.Context(), bigZeros)
	require.Error(t, err)
	_, err = server.GetEpochSchedule(t.Context(), bigObjs)
	require.Error(t, err)
	_, err = server.SimulateTransaction(t.Context(), bigZeros)
	require.Error(t, err)
	_, err = server.SimulateTransactions(t.Context(), bigZeros)
	require.Error(t, err)

	// 2. Oversized nested arrays/maps inside simulateTransaction(s) must stop
	// at the configured element limit (including duplicate keys in accountOverrides).
	tooManyTxs := jsonrpc.RawParams(`[[` + strings.Repeat(`"",`, 2000) + `""]]`)
	_, err = server.SimulateTransactions(t.Context(), tooManyTxs)
	require.Error(t, err)
	require.Contains(t, err.Error(), "accepts at most")

	tooManyAddrs := jsonrpc.RawParams(`["",{"accounts":{"addresses":[` + strings.Repeat(`"",`, 2000) + `""]}}]`)
	_, err = server.SimulateTransaction(t.Context(), tooManyAddrs)
	require.Error(t, err)
	require.Contains(t, err.Error(), "Too many accounts provided")

	dupOverrides := jsonrpc.RawParams(`["",{"slot":1,"accountOverrides":{` + strings.Repeat(`"1":{},`, 2000) + `"1":{}}}]`)
	_, err = server.SimulateTransaction(t.Context(), dupOverrides)
	require.Error(t, err)
	require.Contains(t, err.Error(), "too many accountOverrides")

	// 3. Base-port WS xrpc.cancel must reject oversized params without allocating
	// all elements and keep the connection usable.
	endpoint := httptest.NewServer(server)
	defer endpoint.Close()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(endpoint.URL, "http"), nil)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(10*time.Second)))
	cancelFlood := `{"jsonrpc":"2.0","id":1,"method":"xrpc.cancel","params":[` + strings.Repeat("0,", 50000) + `0]}`
	require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(cancelFlood)))
	require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":2,"method":"getGenesisHash","params":[]}`)))
	var reply struct{ Result string }
	require.NoError(t, conn.ReadJSON(&reply))
	require.Equal(t, (solana.Hash{1}).String(), reply.Result)
}

func TestPubSubGlobalSlotRootCapsAndPremarshaledFrames(t *testing.T) {
	server := &RpcServer{}
	views := server.BankViews()
	views.Reset(bankview.DurableAccounts{})
	ps := NewPubSub(server)

	// Fill global slot subscription cap across multiple clients (1024 per client).
	var clients []*pubsubClient
	for c := 0; c < maxGlobalSlotSubs/maxSubscriptionsPer; c++ {
		cli := &pubsubClient{ctx: t.Context(), out: make(chan [][]byte, maxSubscriptionsPer+4), done: make(chan struct{})}
		clients = append(clients, cli)
		for i := 0; i < maxSubscriptionsPer; i++ {
			require.NoError(t, ps.subscribe(cli, json.RawMessage("1"), &subscription{kind: "slot", level: bankview.Processed}))
			<-cli.out
		}
	}
	extra := &pubsubClient{ctx: t.Context(), out: make(chan [][]byte, 8), done: make(chan struct{})}
	err := ps.subscribe(extra, json.RawMessage("1"), &subscription{kind: "slot", level: bankview.Processed})
	require.Error(t, err)
	require.Contains(t, err.Error(), "slot subscription limit reached")

	// Root subscription still succeeds up to global cap and premarshaled frames
	// match notificationFrame wire JSON.
	require.NoError(t, ps.subscribe(extra, json.RawMessage("2"), &subscription{kind: "root", level: bankview.Finalized}))
	<-extra.out

	v := testView(t, 50, 50)
	v.ParentSlot = 49
	views.PublishProcessed(v)
	for len(ps.events) > 0 {
		ps.handleEvent(t.Context(), <-ps.events)
	}
	views.MarkFinalized(50)
	for len(ps.events) > 0 {
		ps.handleEvent(t.Context(), <-ps.events)
	}

	var slotFrame wsFrame
	require.NoError(t, json.Unmarshal((<-clients[0].out)[0], &slotFrame))
	require.Equal(t, "slotNotification", slotFrame.Method)
	require.JSONEq(t, `{"parent":49,"root":0,"slot":50}`, string(slotFrame.Params.Result))

	var rootFrame wsFrame
	require.NoError(t, json.Unmarshal((<-extra.out)[0], &rootFrame))
	require.Equal(t, "rootNotification", rootFrame.Method)
	require.JSONEq(t, `50`, string(rootFrame.Params.Result))
}

func TestRPCMetaStrippedBeforeDispatcher(t *testing.T) {
	// aliasRPCRequests strips "meta" (all case variants) before go-jsonrpc decodes.
	raw := []byte(`{"jsonrpc":"2.0","id":7,"method":"getGenesisHash","params":[],"META":{"SpanContext":"AAAA","k":"v"}}`)
	normalized, ids, err := aliasRPCRequests(raw)
	require.NoError(t, err)
	require.Len(t, ids, 1)
	require.NotContains(t, strings.ToLower(string(normalized)), "spancontext")
	require.NotContains(t, strings.ToLower(string(normalized)), `"meta"`)

	// HTTP and base-port WS requests with large "meta" still succeed with original ID
	// and never pass "meta" into go-jsonrpc.
	server := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{}, solana.Hash{2})
	require.NoError(t, server.listener.Close())
	endpoint := httptest.NewServer(server)
	defer endpoint.Close()

	hugeMeta := `{"jsonrpc":"2.0","id":42,"method":"getGenesisHash","params":[],"meta":{"SpanContext":"` + strings.Repeat("A", 65536) + `"}}`
	resp, err := http.Post(endpoint.URL, "application/json", strings.NewReader(hugeMeta))
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	var httpReply struct {
		ID     int    `json:"id"`
		Result string `json:"result"`
	}
	require.NoError(t, json.Unmarshal(body, &httpReply))
	require.Equal(t, 42, httpReply.ID)
	require.Equal(t, (solana.Hash{2}).String(), httpReply.Result)

	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(endpoint.URL, "http"), nil)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(10*time.Second)))
	require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(hugeMeta)))
	var wsReply struct {
		ID     int    `json:"id"`
		Result string `json:"result"`
	}
	require.NoError(t, conn.ReadJSON(&wsReply))
	require.Equal(t, 42, wsReply.ID)
	require.Equal(t, (solana.Hash{2}).String(), wsReply.Result)
}

func TestDuplicateAndCompoundRPCIDRejected(t *testing.T) {
	server := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{}, solana.Hash{3})
	require.NoError(t, server.listener.Close())
	endpoint := httptest.NewServer(server)
	defer endpoint.Close()

	hugeCompound := `[` + strings.Repeat(`{},`, 20000) + `{}]`
	cases := []struct {
		name string
		path string
		body string
	}{
		{"http duplicate compound id", "/", `{"jsonrpc":"2.0","method":"getGenesisHash","id":` + hugeCompound + `,"id":1}`},
		{"http case-variant ID", "/", `{"jsonrpc":"2.0","method":"getGenesisHash","ID":` + hugeCompound + `,"id":1}`},
		{"http batch duplicate id", "/", `[{"jsonrpc":"2.0","method":"getGenesisHash","id":1},{"jsonrpc":"2.0","method":"getGenesisHash","ID":` + hugeCompound + `,"id":2}]`},
		{"http duplicate scalar id", "/", `{"jsonrpc":"2.0","method":"getGenesisHash","id":null,"id":1}`},
		{"pinned duplicate compound id", "/at/10", `{"jsonrpc":"2.0","method":"getGenesisHash","ID":[{},{}],"id":1}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := http.Post(endpoint.URL+tc.path, "application/json", strings.NewReader(tc.body))
			require.NoError(t, err)
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, http.StatusBadRequest, resp.StatusCode, string(body))
			require.Contains(t, string(body), "Invalid request ID")
		})
	}

	// Valid single null ID still works cleanly.
	resp, err := http.Post(endpoint.URL, "application/json", strings.NewReader(`{"jsonrpc":"2.0","method":"getGenesisHash","id":null}`))
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
	require.Contains(t, string(body), (solana.Hash{3}).String())

	// Base-port WS rejects duplicate/compound ID by closing the socket without dispatching.
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(endpoint.URL, "http"), nil)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	wsBad := `{"jsonrpc":"2.0","method":"getGenesisHash","ID":` + hugeCompound + `,"id":1}`
	require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(wsBad)))
	_, _, err = conn.ReadMessage()
	require.Error(t, err, "base-port WS must disconnect on duplicate/compound ID")
}

func TestAliasHeadroomAndJSONRPCExpansion(t *testing.T) {
	// 1. aliasRPCRequests must replace arbitrary jsonrpc strings (e.g. U+2028)
	// with "2.0" rather than expanding them 2x-3x.
	bigVersion := strings.Repeat("\u2028", 16384)
	raw := []byte(`{"jsonrpc":"` + bigVersion + `","id":null,"method":"getGenesisHash","params":[]}`)
	normalized, ids, err := aliasRPCRequests(raw)
	require.NoError(t, err)
	require.Len(t, ids, 1)
	require.Less(t, len(normalized), 128)
	require.Contains(t, string(normalized), `"jsonrpc":"2.0"`)

	// 2. writeRPCIDs must pass through top-level "id":null errors verbatim.
	var passthrough strings.Builder
	nullErr := []byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"Parse error"}}`)
	n, err := writeRPCIDs(&passthrough, ids, nullErr)
	require.NoError(t, err)
	require.Equal(t, len(nullErr), n)
	require.Equal(t, string(nullErr), passthrough.String())

	// 3. A valid max-size aliased HTTP batch whose aliased IDs grow slightly
	// past the wire limit must still succeed (not return empty HTTP 500).
	server := NewRpcServer(nil, 0, &sealevel.SysvarEpochSchedule{}, solana.Hash{4})
	require.NoError(t, server.listener.Close())
	server.SetRequestLimits(1, 100)
	endpoint := httptest.NewServer(server)
	defer endpoint.Close()

	calls := make([]string, 0, 100)
	calls = append(calls, `{"jsonrpc":"2.0","id":null,"method":"getGenesisHash","params":[]}`)
	for i := 1; i < 99; i++ {
		calls = append(calls, `{"jsonrpc":"2.0","id":1,"method":"getGenesisHash","params":[]}`)
	}
	prefix := "[" + strings.Join(calls, ",") + `,{"jsonrpc":"2.0","id":1,"method":"getGenesisHash","params":["`
	suffix := `"]}]`
	padLen := (1 << 20) - len(prefix) - len(suffix)
	require.Greater(t, padLen, 0)
	batchBody := prefix + strings.Repeat("a", padLen) + suffix
	require.Equal(t, 1<<20, len(batchBody))

	resp, err := http.Post(endpoint.URL, "application/json", strings.NewReader(batchBody))
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NotEmpty(t, body)
	var replies []map[string]any
	require.NoError(t, json.Unmarshal(body, &replies), string(body))
	require.Len(t, replies, 100)
	require.Equal(t, (solana.Hash{4}).String(), replies[0]["result"])
}
