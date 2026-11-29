package rpcserver

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
	"github.com/stretchr/testify/require"
)

// These tests exercise the registered HTTP handler, real retained stores, and
// SDK decoding. The retained transactions are structural fixtures, not replay
// execution or finality proof; no current account/lookup reader is supplied.
func getBlockHistoryHTTPFixture(t *testing.T) (*RpcServer, transactionhistory.Block, *httptest.Server) {
	t.Helper()
	fixture, block := transactionHistoryReadFixture(t)
	server := NewRpcServer(fixture.acctsDb, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, solana.Hash{1})
	require.NoError(t, server.listener.Close())
	server.blockHistory = fixture.blockHistory
	server.InitTransactionHistory(fixture.transactionHistory)
	server.SetRootedBankState(20, 7, 1)
	endpoint := httptest.NewServer(server)
	t.Cleanup(endpoint.Close)
	return server, block, endpoint
}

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

func requireGetBlockHistoryError(t *testing.T, body map[string]json.RawMessage, code int, message string) {
	t.Helper()
	require.NotContains(t, body, "result", "an error must not leak a partial block")
	var rpcError struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	require.NoError(t, json.Unmarshal(body["error"], &rpcError))
	require.Equal(t, code, rpcError.Code)
	require.Equal(t, message, rpcError.Message)
	require.NotContains(t, historyResponseObject(t, body["error"]), "data")
}

func TestHistoryBlockAndTransactionAgreeOnHTTPAndSDK(t *testing.T) {
	server, block, endpoint := getBlockHistoryHTTPFixture(t)
	block.Records = nil
	var expectedMetadata []*transactionhistory.Metadata
	versions := []solana.MessageVersion{solana.MessageVersionLegacy, solana.MessageVersionV0, solana.MessageVersionV1}
	for i, version := range versions {
		_, tx, fixture := historyResponseFixture(t, version)
		tx.Signatures[0][63] = byte(100 + i)
		record, metadata := historyResponseRecord(t, tx, fixture.AccountKeys)
		block.Records = append(block.Records, record)
		expectedMetadata = append(expectedMetadata, metadata)
	}
	require.NoError(t, server.transactionHistory.WriteBlock(block))
	maximum := uint64(1)
	client := rpc.New(endpoint.URL)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	for _, encoding := range []solana.EncodingType{solana.EncodingJSON, solana.EncodingBase64} {
		t.Run(string(encoding), func(t *testing.T) {
			got, err := client.GetBlockWithOpts(t.Context(), 20, &rpc.GetBlockOpts{Encoding: encoding, MaxSupportedTransactionVersion: &maximum})
			require.NoError(t, err)
			require.Equal(t, solana.Hash(block.ID.Blockhash), got.Blockhash)
			require.Equal(t, solana.Hash(block.PreviousBlockhash), got.PreviousBlockhash)
			require.Equal(t, block.ParentSlot, got.ParentSlot)
			require.NotNil(t, got.BlockHeight)
			require.Equal(t, uint64(7), *got.BlockHeight)
			require.NotNil(t, got.BlockTime)
			require.Equal(t, int64(1_700_000_000), int64(*got.BlockTime))
			require.Len(t, got.Transactions, len(block.Records))
			for i, transaction := range got.Transactions {
				signature := solana.Signature(block.Records[i].FirstSignature)
				point, err := client.GetTransaction(t.Context(), signature, &rpc.GetTransactionOpts{
					Encoding: encoding, MaxSupportedTransactionVersion: &maximum,
				})
				require.NoError(t, err)
				require.Equal(t, block.ID.Slot, point.Slot)
				require.NotNil(t, point.BlockTime)
				require.EqualValues(t, *got.BlockTime, *point.BlockTime)
				require.Equal(t, transaction.Meta, point.Meta)
				decoded, err := transaction.GetTransaction()
				require.NoError(t, err)
				wire, err := decoded.MarshalBinary()
				require.NoError(t, err)
				require.Equal(t, block.Records[i].Transaction, wire, "record %d", i)
				pointTx, err := point.Transaction.GetTransaction()
				require.NoError(t, err)
				pointWire, err := pointTx.MarshalBinary()
				require.NoError(t, err)
				require.Equal(t, wire, pointWire)
				require.NotNil(t, transaction.Meta)
				require.Nil(t, transaction.Meta.Err)
				require.Equal(t, expectedMetadata[i].Fee, transaction.Meta.Fee)
				require.Equal(t, expectedMetadata[i].PreBalances, transaction.Meta.PreBalances)
				require.Equal(t, expectedMetadata[i].PostBalances, transaction.Meta.PostBalances)
				require.NotNil(t, transaction.Meta.ComputeUnitsConsumed)
				require.Zero(t, *transaction.Meta.ComputeUnitsConsumed)
			}
			require.Equal(t, expectedMetadata[1].AccountKeys[2:5], []solana.PublicKey(got.Transactions[1].Meta.LoadedAddresses.Writable))
			require.Equal(t, expectedMetadata[1].AccountKeys[5:], []solana.PublicKey(got.Transactions[1].Meta.LoadedAddresses.ReadOnly))
			body := getBlockHistoryHTTPCall(t, endpoint, "getBlock", fmt.Sprintf(`[20,{"encoding":%q,"maxSupportedTransactionVersion":1}]`, encoding))
			require.NotContains(t, body, "error")
			result := historyResponseObject(t, body["result"])
			var transactions []map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(result["transactions"], &transactions))
			require.Len(t, transactions, 3)
			for i, transaction := range transactions {
				signature := solana.Signature(block.Records[i].FirstSignature)
				point := getBlockHistoryHTTPCall(t, endpoint, "getTransaction",
					fmt.Sprintf(`[%q,{"encoding":%q,"maxSupportedTransactionVersion":1}]`, signature, encoding))
				require.NotContains(t, point, "error")
				record := historyResponseObject(t, point["result"])
				for _, field := range []string{"transaction", "meta", "version"} {
					require.JSONEq(t, string(transaction[field]), string(record[field]), field)
				}
				if encoding == solana.EncodingBase64 {
					var tuple []string
					require.NoError(t, json.Unmarshal(transaction["transaction"], &tuple))
					require.Equal(t, []string{base64.StdEncoding.EncodeToString(block.Records[i].Transaction), "base64"}, tuple)
				} else {
					require.Contains(t, historyResponseObject(t, transaction["transaction"]), "message")
				}
			}
			require.JSONEq(t, `"legacy"`, string(transactions[0]["version"]))
			require.JSONEq(t, `0`, string(transactions[1]["version"]))
			require.JSONEq(t, `1`, string(transactions[2]["version"]))
			require.Zero(t, len(server.transactionHistoryReads))
		})
	}
	for _, record := range block.Records[1:] {
		body := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q]`, solana.Signature(record.FirstSignature)))
		require.NotContains(t, body, "result")
		require.JSONEq(t, "-32015", string(historyResponseObject(t, body["error"])["code"]))
	}
	legacy := block.Records[0]
	legacySig := solana.Signature(legacy.FirstSignature)
	point := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q,"base64"]`, legacySig))
	require.NotContains(t, point, "error")
	require.JSONEq(t, fmt.Sprintf(`[%q,"base64"]`, base64.StdEncoding.EncodeToString(legacy.Transaction)),
		string(historyResponseObject(t, point["result"])["transaction"]))
	bad := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q,{"maxSupportedTransactionVersion":-1}]`, legacySig))
	requireGetBlockHistoryError(t, bad, -32602, "invalid maxSupportedTransactionVersion")
}
