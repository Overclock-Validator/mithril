package rpcserver

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"
)

func TestRetainedReceiptBeforeFold(t *testing.T) {
	for _, name := range []string{"finalized", "snapshot", "bypassed", "wrong-parent", "wrong-bank", "duplicate", "recovery"} {
		t.Run(name, func(t *testing.T) {
			s, block, endpoint := getBlockHistoryHTTPFixture(t)
			first := uint64(20)
			if name == "snapshot" {
				first = 21
				s.acctsDb = newRPCAccountsDB(t)
				s.SetRootedExecutionBank(&replay.ChainTipSnapshot{Slot: 20, BlockHeight: 7, LastBlockhash: solana.Hash{20}, Bankhash: solana.Hash{30}})
			}
			views := s.BankViews()
			views.Reset(bankview.DurableAccounts{DB: s.acctsDb})
			for slot := first; slot <= 22; slot++ {
				v := testView(t, slot, slot)
				v.Replayable, v.Bankhash, v.BlockTime = true, solana.Hash{byte(slot + 10)}, int64(slot)
				if name == "bypassed" && slot == 22 {
					v.ParentSlot = 20
				}
				views.PublishProcessed(v)
			}
			if name == "duplicate" {
				require.NoError(t, s.transactionHistory.WriteBlock(block))
			}
			block.ID.Slot, block.ID.Blockhash = 21, [32]byte{21}
			block.ParentSlot, block.PreviousBlockhash = 20, [32]byte{20}
			block.ParentBankhash, block.Bankhash = [32]byte{30}, [32]byte{31}
			if name == "wrong-parent" {
				block.ParentBankhash[0]++
			}
			if name == "wrong-bank" {
				block.Bankhash[0]++
			}
			require.NoError(t, s.transactionHistory.WriteBlock(block))
			sig := solana.Signature(block.Records[0].FirstSignature)
			read := func(min int) map[string]json.RawMessage {
				return getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q,{"minContextSlot":%d}]`, sig, min))
			}
			views.MarkFinalized(20)
			if name == "finalized" {
				require.Equal(t, "null", string(read(20)["result"]))
			}
			views.MarkFinalized(22)
			s.SetHistoryRecoveryPending(name == "recovery")
			body := read(22)
			switch name {
			case "finalized", "snapshot":
				require.NotContains(t, body, "error")
				require.JSONEq(t, "21", string(historyResponseObject(t, body["result"])["slot"]))
				for _, details := range []string{"full", "signatures"} {
					page := getBlockHistoryHTTPCall(t, endpoint, "getBlock", fmt.Sprintf(`[21,{"transactionDetails":%q,"rewards":false}]`, details))
					require.Contains(t, string(page["result"]), sig.String())
				}
				require.Contains(t, getBlockHistoryHTTPCall(t, endpoint, "getBlock", "[21]"), "error")
			case "bypassed":
				require.Equal(t, "null", string(body["result"]))
			default:
				requireGetBlockHistoryError(t, body, -32011, "Transaction history is not available from this node")
			}
		})
	}
}

func TestGetTransactionSnapshotDuringPublication(t *testing.T) {
	t.Run("older receipt while fold is ahead of publication", func(t *testing.T) {
		s, block := transactionHistoryReadFixture(t)
		require.NoError(t, s.transactionHistory.WriteBlock(block))
		_, err := s.acctsDb.CommitBatch([]accounts.SlotDelta{{Slot: 21}}, 21, map[uint64][32]byte{21: {31}}, nil)
		require.NoError(t, err)
		views := s.BankViews()
		views.Reset(bankview.DurableAccounts{DB: s.acctsDb})
		v := testView(t, 21, 8)
		v.Replayable = true
		views.PublishProcessed(v)
		views.MarkFinalized(21)
		_, _, found, err := s.readTransactionHistoryTransaction(t.Context(), block.Records[0].FirstSignature, 20)
		require.NoError(t, err)
		require.True(t, found)
	})

	server, block := transactionHistoryReadFixture(t)
	server.SetRootedBankState(10, 6, 0)
	// Publish after the first engine snapshot, before it looks up the signature.
	published := false
	ctx := scanCheckContext{Context: t.Context(), check: func() {
		if !published && len(server.transactionHistoryReads) != 0 {
			require.NoError(t, server.transactionHistory.WriteBlock(block))
			server.SetRootedBankState(20, 7, 1)
			published = true
		}
	}}
	sig := block.Records[0].FirstSignature
	_, _, _, err := server.readTransactionHistoryTransaction(ctx, sig, 20)
	var floor *MinContextSlotNotReachedError
	require.ErrorAs(t, err, &floor)
	require.Equal(t, uint64(10), floor.ContextSlot)
	require.False(t, published)

	_, record, found, err := server.readTransactionHistoryTransaction(ctx, sig, 10)
	require.True(t, published)
	require.NoError(t, err)
	require.True(t, found, "an earlier snapshot cannot prove absence at slot 20")
	require.Equal(t, block.Records[0], record)
}

func TestGetTransactionRootedContextFloor(t *testing.T) {
	server, block, endpoint := getBlockHistoryHTTPFixture(t)
	require.NoError(t, server.transactionHistory.WriteBlock(block))
	sig := solana.Signature(block.Records[0].FirstSignature)
	miss := sig
	miss[0]++
	call := func(t *testing.T, signature solana.Signature, floor string) map[string]json.RawMessage {
		return getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q,{"commitment":"finalized","minContextSlot":%s,"maxSupportedTransactionVersion":1}]`, signature, floor))
	}
	for _, s := range []solana.Signature{sig, miss} {
		t.Run("future", func(t *testing.T) {
			body := call(t, s, "21")
			require.JSONEq(t, `{"code":-32016,"message":"Minimum context slot has not been reached","data":{"contextSlot":20}}`, string(body["error"]))
			require.NotContains(t, body, "result")
		})
	}
	require.NoError(t, historyReselectionCommit(server, 24))
	server.SetRootedBankState(24, 8, 1)
	t.Run("transaction may precede floor", func(t *testing.T) {
		body := call(t, sig, "24")
		require.NotContains(t, body, "error")
		require.JSONEq(t, "20", string(historyResponseObject(t, body["result"])["slot"]))
		require.JSONEq(t, "null", string(call(t, miss, "24")["result"]))
	})
	t.Run("malformed", func(t *testing.T) {
		requireGetBlockHistoryError(t, call(t, miss, `"25"`), -32602, "invalid minContextSlot")
	})
	server.InitTransactionHistory(nil)
	t.Run("history disabled before floor", func(t *testing.T) {
		requireGetBlockHistoryError(t, call(t, sig, "25"), -32011, "Transaction history is not available from this node")
	})
}

func TestGetTransactionHistoryHTTPAndSDK(t *testing.T) {
	for _, version := range []solana.MessageVersion{solana.MessageVersionLegacy, solana.MessageVersionV0, solana.MessageVersionV1} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			server, block, endpoint := getBlockHistoryHTTPFixture(t)
			record, _, _ := historyResponseFixture(t, version)
			block.Records = []transactionhistory.Record{record}
			require.NoError(t, server.transactionHistory.WriteBlock(block))
			signature := solana.Signature(record.FirstSignature)
			client := rpc.New(endpoint.URL)
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			if version != solana.MessageVersionV1 {
				encoded := base58.Encode(record.Transaction)
				tx := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q,{"encoding":"base58","maxSupportedTransactionVersion":0}]`, signature))
				require.NotContains(t, tx, "error")
				require.JSONEq(t, fmt.Sprintf(`[%q,"base58"]`, encoded), string(historyResponseObject(t, tx["result"])["transaction"]))
				full := getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[20,{"encoding":"binary","maxSupportedTransactionVersion":0}]`)
				require.NotContains(t, full, "error")
				var records []map[string]json.RawMessage
				require.NoError(t, json.Unmarshal(historyResponseObject(t, full["result"])["transactions"], &records))
				require.Len(t, records, 1)
				require.JSONEq(t, fmt.Sprintf("%q", encoded), string(records[0]["transaction"]))
			}
			maximum := uint64(1)
			for _, encoding := range []solana.EncodingType{solana.EncodingJSON, solana.EncodingBase64} {
				got, err := client.GetTransaction(t.Context(), signature, &rpc.GetTransactionOpts{Encoding: encoding, MaxSupportedTransactionVersion: &maximum})
				require.NoError(t, err)
				require.Equal(t, uint64(20), got.Slot)
				require.NotNil(t, got.BlockTime)
				require.Equal(t, int64(1_700_000_000), int64(*got.BlockTime))
				tx, err := got.Transaction.GetTransaction()
				require.NoError(t, err)
				wire, err := tx.MarshalBinary()
				require.NoError(t, err)
				require.Equal(t, record.Transaction, wire)
			}
			for _, encoding := range []string{"json", "base64", "jsonParsed"} {
				transactionBody := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q,{"encoding":%q,"maxSupportedTransactionVersion":1}]`, signature, encoding))
				blockBody := getBlockHistoryHTTPCall(t, endpoint, "getBlock", fmt.Sprintf(`[20,{"encoding":%q,"maxSupportedTransactionVersion":1}]`, encoding))
				require.NotContains(t, transactionBody, "error")
				require.NotContains(t, blockBody, "error")
				transaction := historyResponseObject(t, transactionBody["result"])
				if encoding == "jsonParsed" {
					message := historyResponseObject(t, historyResponseObject(t, transaction["transaction"])["message"])
					require.NotContains(t, message, "header")
					require.NotContains(t, historyResponseObject(t, transaction["meta"]), "loadedAddresses")
					require.Equal(t, version == solana.MessageVersionV0, message["addressTableLookups"] != nil)
					require.Equal(t, version == solana.MessageVersionV1, message["transactionConfig"] != nil)
				}
				blockResult := historyResponseObject(t, blockBody["result"])
				var records []map[string]json.RawMessage
				require.NoError(t, json.Unmarshal(blockResult["transactions"], &records))
				require.Len(t, records, 1)
				for _, field := range []string{"transaction", "meta", "version"} {
					require.JSONEq(t, string(records[0][field]), string(transaction[field]), field)
				}
			}
			if version != solana.MessageVersionLegacy {
				body := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q]`, signature))
				var rpcError struct {
					Code int `json:"code"`
				}
				require.NoError(t, json.Unmarshal(body["error"], &rpcError))
				require.Equal(t, -32015, rpcError.Code)
				require.NotContains(t, body, "result")
			}
		})
	}
}

func TestGetTransactionHistorySelection(t *testing.T) {
	for _, name := range []string{"unknown", "orphan", "unconfirmed", "pruned", "canonical-with-orphan", "watched", "pending", "damaged-metadata", "bankhash-mismatch", "duplicate-canonical", "disabled"} {
		t.Run(name, func(t *testing.T) {
			server, block, endpoint := getBlockHistoryHTTPFixture(t)
			signature := solana.Signature(block.Records[0].FirstSignature)
			switch name {
			case "unknown":
				signature[0]++
			case "watched":
				server.SetHistoryWatch(1)
			case "orphan":
				block.ID.Blockhash[0]++
			case "unconfirmed":
				server.SetRootedBankState(19, 6, 0)
			case "pending":
				server.SetHistoryRecoveryPending(true)
			case "damaged-metadata":
				block.Records[0].Metadata = []byte{1}
			case "bankhash-mismatch":
				block.Bankhash[0]++
			case "duplicate-canonical":
				block.Records = append(block.Records, block.Records[0])
			case "canonical-with-orphan":
				orphan := block
				orphan.ID.Blockhash[0]++
				require.NoError(t, server.transactionHistory.WriteBlock(orphan))
			}
			require.NoError(t, server.transactionHistory.WriteBlock(block))
			if name == "pruned" {
				_, err := server.transactionHistory.PruneBefore(21, 1)
				require.NoError(t, err)
			}
			if name == "disabled" {
				server.InitTransactionHistory(nil)
			}
			body := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q]`, signature))
			switch name {
			case "unknown", "orphan", "unconfirmed", "pruned":
				require.NotContains(t, body, "error")
				require.Equal(t, "null", string(body["result"]))
			case "canonical-with-orphan":
				require.NotContains(t, body, "error")
				require.NotEqual(t, "null", string(body["result"]))
			case "watched":
				require.NotContains(t, body, "error")
				result := historyResponseObject(t, body["result"])
				require.Contains(t, result, "transaction")
				require.NotContains(t, result, "transactionIndex")
			default:
				requireGetBlockHistoryError(t, body, -32011, "Transaction history is not available from this node")
			}
		})
	}
}

func TestGetTransactionHistoryConfig(t *testing.T) {
	server, block, endpoint := getBlockHistoryHTTPFixture(t)
	require.NoError(t, server.transactionHistory.WriteBlock(block))
	signature := solana.Signature(block.Records[0].FirstSignature).String()
	for _, suffix := range []string{"", `,null`, `,{}`, `,"base64"`, `,"base58"`, `,"binary"`, `,{"encoding":"jsonParsed"}`, `,{"encoding":null,"commitment":null,"maxSupportedTransactionVersion":null}`, `,{"commitment":"confirmed"}`, `,{"commitment":"finalized"}`} {
		body := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q%s]`, signature, suffix))
		require.NotContains(t, body, "error", suffix)
		result := historyResponseObject(t, body["result"])
		require.NotContains(t, result, "version", "legacy without max-version omits version")
	}
	for _, config := range []string{`[]`, `1`, `true`, `{"encoding":"base58","maxSupportedTransactionVersion":1}`, `{"commitment":"processed"}`, `{"encoding":false}`, `{"maxSupportedTransactionVersion":-1}`, `{"maxSupportedTransactionVersion":256}`, `{"maxSupportedTransactionVersion":0.9}`, `{"maxSupportedTransactionVersion":1e0}`, `{"maxSupportedTransactionVersion":"0"}`} {
		body := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q,%s]`, signature, config))
		var rpcError struct {
			Code int `json:"code"`
		}
		require.NoError(t, json.Unmarshal(body["error"], &rpcError))
		require.Equal(t, -32602, rpcError.Code, config)
		require.NotContains(t, body, "result")
	}
	for _, params := range []string{`[]`, `[null]`, `[1]`, `["bad"]`, fmt.Sprintf(`[%q]`, strings.Repeat("1", 89)), fmt.Sprintf(`[%q,{},{}]`, signature)} {
		body := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", params)
		var rpcError struct {
			Code int `json:"code"`
		}
		require.NoError(t, json.Unmarshal(body["error"], &rpcError))
		require.Equal(t, -32602, rpcError.Code, params)
	}
}
