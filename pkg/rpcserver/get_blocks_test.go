package rpcserver

import (
	"context"
	"encoding/json"
	"fmt"

	"net/http"
	"net/http/httptest"

	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/blockhistory"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

func getBlocksFixture(t *testing.T) (*RpcServer, *httptest.Server) {
	t.Helper()
	db := newRPCAccountsDB(t)
	store, err := blockhistory.Open(t.TempDir(), 100)
	require.NoError(t, err)
	for _, slot := range []uint64{10, 12} {
		if slot == 12 {
			require.NoError(t, store.RecordSkipped(11))
		}
		require.NoError(t, store.RecordBlock(&b.Block{Slot: slot, Blockhash: solana.Hash{byte(slot)}}))
		require.NoError(t, store.Prepare(slot))
		_, err := db.CommitBatch([]accounts.SlotDelta{{Slot: slot, Delta: []*accounts.Account{{Key: solana.PublicKey{205}, Lamports: slot}}}}, slot, nil, nil)
		require.NoError(t, err)
		require.NoError(t, store.SetRooted(slot))
	}
	server := NewRpcServer(db, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, solana.Hash{})
	require.NoError(t, server.listener.Close())
	server.blockHistory = store
	server.SetRootedBankState(12, 2, 0)
	endpoint := httptest.NewServer(server)
	t.Cleanup(endpoint.Close)
	return server, endpoint
}

type blocksReadContext struct {
	context.Context
	checks int
	action func()
}

func (ctx *blocksReadContext) Err() error {
	ctx.checks++
	if ctx.checks == 3 {
		ctx.action()
	}
	return ctx.Context.Err()
}

func TestGetBlocksSharedQueryBatchAndWebSocket(t *testing.T) {
	server, endpoint := getBlocksFixture(t)
	data, err := historyHTTPPost(endpoint.URL, `[
		{"jsonrpc":"2.0","id":1,"method":"getBlocks","params":[10,12]},
		{"jsonrpc":"2.0","id":2,"method":"getMultipleAccounts","params":[[]]},
		{"jsonrpc":"2.0","id":3,"method":"getBlocks","params":[10,12]},
		{"jsonrpc":"2.0","id":4,"method":"getSlot","params":[]}
	]`)
	require.NoError(t, err)
	var replies []map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &replies))
	require.Len(t, replies, 4)
	require.JSONEq(t, `[10,12]`, string(replies[0]["result"]))
	require.Contains(t, replies[1], "result")
	requireGetBlockHistoryError(t, replies[2], 1, "query response unavailable")
	require.JSONEq(t, `12`, string(replies[3]["result"]))
	require.Eventually(t, func() bool { return len(server.queryResponses) == 0 }, time.Second, time.Millisecond)
	connection, response, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(endpoint.URL, "http"), nil)
	require.Error(t, err)
	require.Nil(t, connection)
	require.NotNil(t, response)
	require.Equal(t, http.StatusBadRequest, response.StatusCode, "existing outer probe guard rejects an empty upgrade GET")
	require.NoError(t, response.Body.Close())
	// Exercise the registered transport with real request ownership, bypassing
	// only the pre-existing outer probe guard, not query admission itself.
	transport := newQueryWebSocketProbe(t, server)
	connection, _, err = websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(transport.URL, "http"), nil)
	require.NoError(t, err)
	defer connection.Close()
	require.NoError(t, connection.SetReadDeadline(time.Now().Add(2*time.Second)))
	var reply map[string]json.RawMessage
	for _, payload := range []string{
		`{"jsonrpc":"2.0","id":1,"method":"getBlocks","params":[10,12]}`,
		fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"getMultipleAccounts","params":[[%q]]}`, solana.PublicKey{205}),
	} {
		require.NoError(t, connection.WriteMessage(websocket.TextMessage, []byte(payload)))
		_, data, err = connection.ReadMessage()
		require.NoError(t, err)
		reply = nil
		require.NoError(t, json.Unmarshal(data, &reply))
		requireGetBlockHistoryError(t, reply, 1, "query response unavailable")
	}
	require.NoError(t, connection.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":2,"method":"getSlot","params":[]}`)))
	_, data, err = connection.ReadMessage()
	require.NoError(t, err)
	reply = nil
	require.NoError(t, json.Unmarshal(data, &reply))
	require.JSONEq(t, `12`, string(reply["result"]))
	require.Zero(t, len(server.queryResponses))
	_, err = server.GetMultipleAccounts(t.Context(), jsonrpc.RawParams(`[[]]`))
	require.ErrorIs(t, err, errQueryResponseUnavailable)
}

type queryResponseWriteGate struct {
	http.ResponseWriter
	ctx     context.Context
	entered chan<- struct{}
	release <-chan struct{}
	once    sync.Once
}

func (w *queryResponseWriteGate) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *queryResponseWriteGate) Write(data []byte) (int, error) {
	w.once.Do(func() { w.entered <- struct{}{} })
	select {
	case <-w.release:
		return w.ResponseWriter.Write(data)
	case <-w.ctx.Done():
		return 0, w.ctx.Err()
	}
}

func TestHistoricalRPCsAgreeAcrossPublicationRecoveryAndPruning(t *testing.T) {
	server, block, endpoint := getBlockHistoryHTTPFixture(t)
	// Structural payloads and controlled publication exercise the actual SDK
	// and HTTP path, not replay or a production indexer's durable side effects.
	second := block
	second.ID.Slot, second.ID.Blockhash = 22, [32]byte{22}
	second.ParentSlot, second.PreviousBlockhash = 20, block.ID.Blockhash
	second.Bankhash = [32]byte{32}
	record, tx, _ := historyResponseFixture(t, solana.MessageVersionLegacy)
	tx.Signatures[0][2] = 22
	var err error
	record.Transaction, err = tx.MarshalBinary()
	require.NoError(t, err)
	record.FirstSignature = [64]byte(tx.Signatures[0])
	second.Records = append(second.Records[:0:0], record)
	_, err = server.acctsDb.CommitBatch([]accounts.SlotDelta{{Slot: 22, Delta: []*accounts.Account{{Key: solana.PublicKey{201}, Lamports: 22}}}}, 22, map[uint64][32]byte{22: second.Bankhash}, nil)
	require.NoError(t, err)
	server.blockHistory, err = blockhistory.Open(t.TempDir(), 100)
	require.NoError(t, err)
	require.NoError(t, server.RecordBlockHistory(&b.Block{Slot: 18, Blockhash: solana.Hash{18}}))
	require.NoError(t, server.RecordSkippedBlockHistory(19))
	require.NoError(t, server.RecordBlockHistory(&b.Block{Slot: 20, Blockhash: solana.Hash(block.ID.Blockhash), ParentSlot: block.ParentSlot, LastBlockhash: solana.Hash(block.PreviousBlockhash)}))
	require.NoError(t, server.RecordSkippedBlockHistory(21))
	publishTransactionHistorySummary(t, server, second)
	server.SetRootedBankState(22, 8, 2)
	server.resultCache, err = txstatus.NewResultCache(txstatus.ResultBankID{Slot: 22, Blockhash: solana.Hash(second.ID.Blockhash)})
	require.NoError(t, err)
	require.NoError(t, server.transactionHistory.WriteBlock(block))
	client := rpc.New(endpoint.URL)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	end := uint64(22)
	listed, err := client.GetBlocks(t.Context(), 19, &end, rpc.CommitmentFinalized)
	require.NoError(t, err)
	require.Equal(t, rpc.BlocksResult{20, 22}, listed)
	sig := solana.Signature(second.Records[0].FirstSignature)
	query := fmt.Sprintf(`[%q]`, sig)
	status := func() *rpc.SignatureStatusesResult {
		t.Helper()
		got, err := client.GetSignatureStatuses(t.Context(), true, sig)
		require.NoError(t, err)
		require.Len(t, got.Value, 1)
		return got.Value[0]
	}
	require.JSONEq(t, "null", string(getBlockHistoryHTTPCall(t, endpoint, "getTransaction", query)["result"]))
	require.Nil(t, status())
	key := solana.PublicKey{201}
	batch, err := client.GetMultipleAccounts(t.Context(), key, solana.PublicKey{99}, key)
	require.NoError(t, err)
	require.Equal(t, end, batch.Context.Slot)
	require.Len(t, batch.Value, 3)
	require.Equal(t, end, batch.Value[0].Lamports)
	require.Nil(t, batch.Value[1])
	require.Equal(t, batch.Value[0], batch.Value[2])
	for _, check := range []struct {
		slot uint64
		wire []byte
	}{
		{20, block.Records[0].Transaction},
		{22, second.Records[0].Transaction},
	} {
		opts := &rpc.GetBlockOpts{Encoding: solana.EncodingBase64, Commitment: rpc.CommitmentFinalized}
		if check.slot == 22 {
			_, err := client.GetBlockWithOpts(t.Context(), check.slot, opts)
			require.Error(t, err, "a listed slot is not proof of retained transactions")
			require.NoError(t, server.transactionHistory.WriteBlock(second))
		}
		got, err := client.GetBlockWithOpts(t.Context(), check.slot, opts)
		require.NoError(t, err)
		require.Len(t, got.Transactions, 1)
		tx, err := got.Transactions[0].GetTransaction()
		require.NoError(t, err)
		wire, err := tx.MarshalBinary()
		require.NoError(t, err)
		require.Equal(t, check.wire, wire)
	}
	point, err := client.GetTransaction(t.Context(), sig, &rpc.GetTransactionOpts{Encoding: solana.EncodingBase64})
	require.NoError(t, err)
	require.Equal(t, end, point.Slot)
	finalized := status()
	require.NotNil(t, finalized)
	require.Equal(t, rpc.ConfirmationStatusFinalized, finalized.ConfirmationStatus)

	server.SetHistoryRecoveryPending(true)
	for _, call := range []struct{ method, params string }{
		{"getBlocks", "[19,22]"},
		{"getBlock", "[22]"},
		{"getTransaction", query},
		{"getSignatureStatuses", statusParams([]solana.Signature{sig}, `,{"searchTransactionHistory":true}`)},
	} {
		reply := getBlockHistoryHTTPCall(t, endpoint, call.method, call.params)
		require.Contains(t, reply, "error")
		require.NotContains(t, reply, "result")
	}
	server.SetHistoryRecoveryPending(false)
	require.NotNil(t, status(), "the same receipt becomes available once recovery ends")
	var slots rpc.BlocksResult
	require.Error(t, client.RPCCallForInto(t.Context(), &slots, "getBlocks", []any{17, 22, map[string]any{"minContextSlot": 22}}), "unknown coverage is not an empty range")
	require.Error(t, client.RPCCallForInto(t.Context(), &slots, "getBlocks", []any{19, 23, map[string]any{"minContextSlot": 23}}), "do not clamp a range when its requested root is unavailable")
	removed, err := server.transactionHistory.PruneBefore(23, 64)
	require.NoError(t, err)
	require.Equal(t, uint32(2), removed)
	listed, err = client.GetBlocks(t.Context(), 19, &end, rpc.CommitmentFinalized)
	require.NoError(t, err)
	require.Equal(t, rpc.BlocksResult{20, 22}, listed)
	_, err = client.GetBlockWithOpts(t.Context(), 20, &rpc.GetBlockOpts{Encoding: solana.EncodingBase64})
	require.Error(t, err, "summaries outlive pruned transaction payloads")
	require.JSONEq(t, "null", string(getBlockHistoryHTTPCall(t, endpoint, "getTransaction", query)["result"]))
	require.Nil(t, status())
}
