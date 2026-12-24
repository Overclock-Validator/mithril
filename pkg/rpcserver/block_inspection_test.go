package rpcserver

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

type inspectingReplayer struct {
	fakeTransactionReplayer
	deps   func(slot uint64) (*replay.BlockDependencies, error)
	replay func(slot uint64, index, maxData int) (*replay.TransactionReplay, error)
}

func (f *inspectingReplayer) BlockDependencies(_ context.Context, slot uint64) (*replay.BlockDependencies, error) {
	return f.deps(slot)
}

func (f *inspectingReplayer) ReplayBlockTransaction(_ context.Context, slot uint64, index, maxData int) (*replay.TransactionReplay, error) {
	return f.replay(slot, index, maxData)
}

// getBlockDependencies and replayBlockTransaction render what the replayer
// returns, refuse bad parameters, and report a slot the node cannot serve
// with the standard block errors.
func TestBlockInspectionMethods(t *testing.T) {
	server, _, endpoint := getBlockHistoryHTTPFixture(t)
	record, _, _ := historyResponseFixture(t, solana.MessageVersionLegacy)
	server.transactionHistory = nil
	sig := solana.Signature(record.FirstSignature)
	var askedData []int
	server.InitTransactionReplayer(&inspectingReplayer{
		deps: func(slot uint64) (*replay.BlockDependencies, error) {
			switch slot {
			case 15:
				return &replay.BlockDependencies{Slot: 15, ParentSlot: 13, BlockHeight: 9, Blockhash: [32]byte{5},
					Keys: []solana.PublicKey{{1}, {2}, {3}},
					Transactions: []replay.BlockDependencyTransaction{
						{Signature: sig, Recorded: true, ComputeUnits: 4000, Payer: 0, Programs: []int{2}, Writable: []int{0, 1}, Readonly: []int{2}, Changed: []int{0}},
						{Signature: solana.Signature{9}, Recorded: true, Failed: true, Payer: 1, Writable: []int{1}, Changed: []int{1}},
					}}, nil
			case 14:
				return nil, replay.ErrNoBlockAtSlot
			}
			return nil, replay.ErrSlotNotCheckpointed
		},
		replay: func(slot uint64, index, maxData int) (*replay.TransactionReplay, error) {
			askedData = append(askedData, maxData)
			if slot != 15 {
				return nil, replay.ErrSlotNotCheckpointed
			}
			if index != 0 {
				return nil, replay.ErrTransactionNotInBlock
			}
			return &replay.TransactionReplay{Slot: 15, Signature: sig, Record: record, LogMessages: []string{"Program log: stepped"},
				Index: 0, Cone: []int{0}, BlockTransactions: 2,
				PostAccounts: []replay.ReplayedAccount{{Key: solana.PublicKey{1}, Lamports: 77, Owner: solana.PublicKey{4}, Space: 3, Data: []byte{1, 2, 3}}}}, nil
		},
	})

	server.SetRootedBankState(13, 6, 1)
	requireGetBlockHistoryError(t, getBlockHistoryHTTPCall(t, endpoint, "getBlockDependencies", `[15]`), -32004, "Block not available for slot 15")
	requireGetBlockHistoryError(t, getBlockHistoryHTTPCall(t, endpoint, "replayBlockTransaction", `[15,0]`), -32004, "Block not available for slot 15")
	server.SetRootedBankState(15, 7, 1)
	body := getBlockHistoryHTTPCall(t, endpoint, "getBlockDependencies", `[15]`)
	require.NotContains(t, body, "error")
	var deps BlockDependenciesResp
	require.NoError(t, json.Unmarshal(body["result"], &deps))
	require.Equal(t, uint64(13), deps.ParentSlot)
	require.Len(t, deps.Keys, 3)
	require.Equal(t, solana.PublicKey{1}.String(), deps.Keys[0])
	require.Len(t, deps.Transactions, 2)
	require.Equal(t, sig.String(), deps.Transactions[0].Signature)
	require.Equal(t, []int{0}, deps.Transactions[0].Changed)
	require.Equal(t, []int{}, deps.Transactions[1].Readonly, "an empty list, not null")
	require.True(t, deps.Transactions[1].Failed)

	body = getBlockHistoryHTTPCall(t, endpoint, "replayBlockTransaction", `[15, 0, {"accountData": true}]`)
	require.NotContains(t, body, "error")
	result := historyResponseObject(t, body["result"])
	require.JSONEq(t, "15", string(result["slot"]))
	require.JSONEq(t, "[0]", string(result["cone"]))
	require.JSONEq(t, "2", string(result["blockTransactions"]))
	var meta struct {
		LogMessages []string `json:"logMessages"`
	}
	require.NoError(t, json.Unmarshal(result["meta"], &meta))
	require.Equal(t, []string{"Program log: stepped"}, meta.LogMessages)
	var accounts []ReplayedAccountPayload
	require.NoError(t, json.Unmarshal(result["accounts"], &accounts))
	require.Len(t, accounts, 1)
	require.Equal(t, uint64(77), accounts[0].Lamports)
	require.Equal(t, []string{"AQID", "base64"}, *accounts[0].Data)
	require.Equal(t, []int{maxInspectedAccountData}, askedData)

	// Without accountData no data is asked for.
	getBlockHistoryHTTPCall(t, endpoint, "replayBlockTransaction", `[15, 0]`)
	require.Equal(t, 0, askedData[len(askedData)-1])

	requireGetBlockHistoryError(t, getBlockHistoryHTTPCall(t, endpoint, "getBlockDependencies", `[14]`), -32007, "Slot 14 was skipped")
	requireGetBlockHistoryError(t, getBlockHistoryHTTPCall(t, endpoint, "getBlockDependencies", `[99]`), -32004, "Block not available for slot 99")
	requireGetBlockHistoryError(t, getBlockHistoryHTTPCall(t, endpoint, "replayBlockTransaction", `[99, 0]`), -32004, "Block not available for slot 99")
	calls := len(askedData)
	for _, bad := range []struct{ method, params string }{
		{"getBlockDependencies", `[]`}, {"getBlockDependencies", `["x"]`}, {"getBlockDependencies", `[15, 1]`},
		{"replayBlockTransaction", `[15]`}, {"replayBlockTransaction", `[15, -1]`}, {"replayBlockTransaction", `[15, "a"]`},
		{"replayBlockTransaction", `[15, null]`}, {"replayBlockTransaction", `[15, 0, {"encoding":"hex"}]`},
	} {
		body := getBlockHistoryHTTPCall(t, endpoint, bad.method, bad.params)
		require.Contains(t, body, "error", "%s %s", bad.method, bad.params)
	}
	require.Len(t, askedData, calls, "invalid requests must not execute a transaction")
	// A transaction index past the block's end is an error, not a null.
	body = getBlockHistoryHTTPCall(t, endpoint, "replayBlockTransaction", `[15, 7]`)
	require.Contains(t, body, "error")

	server.SetHistoryRecoveryPending(true)
	requireGetBlockHistoryError(t, getBlockHistoryHTTPCall(t, endpoint, "getBlockDependencies", `[15]`), -32004, "Block not available for slot 15")
	requireGetBlockHistoryError(t, getBlockHistoryHTTPCall(t, endpoint, "replayBlockTransaction", `[15, 0]`), -32004, "Block not available for slot 15")
}
