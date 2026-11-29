package rpcserver

import (
	"bytes"
	"encoding/json"

	"net/http/httptest"

	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"

	"github.com/stretchr/testify/require"
)

func TestSignatureStatusesWaitForFirstDurableCheckpoint(t *testing.T) {
	db := newRPCAccountsDB(t)
	server := NewRpcServer(db, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, solana.Hash{1})
	require.NoError(t, server.listener.Close())
	server.SetRootedBankState(20, 20, 0)
	var err error
	server.resultCache, err = txstatus.NewResultCache(txstatus.ResultBankID{Slot: 20, Blockhash: solana.Hash{20}})
	require.NoError(t, err)
	signature := solana.Signature{1}
	root := statusPublish(t, server, 21, true, txstatus.SignatureResult{Signature: signature})
	_, stable := db.CommittedAccountVersion()
	require.True(t, stable)
	require.Zero(t, db.DurableThrough())
	view, err := server.readSignatureStatuses(t.Context(), []solana.Signature{signature}, signatureStatusConfig{commitment: "processed"})
	require.ErrorIs(t, err, transactionhistory.ErrUnavailable)
	require.Empty(t, view.Results)

	_, err = db.CommitBatch([]accounts.SlotDelta{{Slot: 21, Delta: []*accounts.Account{{Key: solana.PublicKey{1}, Lamports: 1}}}}, 21, nil, nil)
	require.NoError(t, err)
	require.NoError(t, server.resultCache.Root(root))
	server.SetRootedBankState(21, 21, 0)
	view, err = server.readSignatureStatuses(t.Context(), []solana.Signature{signature}, signatureStatusConfig{commitment: "processed"})
	require.NoError(t, err)
	require.Len(t, view.Results, 1)
	require.True(t, view.Results[0].Found)
	require.Equal(t, uint64(21), view.Results[0].Slot)
}

func TestSignatureStatusesForwardCacheReselection(t *testing.T) {
	for _, tc := range []struct {
		name           string
		appends, reads int
	}{
		{"one forward append", 1, 2},
		{"second append exceeds retry limit", 2, 2},
		{"invalidated cache must not retry", 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, block, _, _ := signatureStatusFixture(t)
			require.NoError(t, server.transactionHistory.WriteBlock(block))
			hook := historyReselectionHook(t, server, func(read int) error {
				if tc.appends == 0 {
					server.resultCache.Invalidate()
				} else if read <= tc.appends {
					view, err := server.resultCache.Lookup(nil)
					if err != nil {
						return err
					}
					return server.resultCache.Publish(txstatus.ResultBank{
						ID:     txstatus.ResultBankID{Slot: 20 + uint64(read), Blockhash: solana.Hash{byte(read)}},
						Parent: view.Tip, Complete: true,
					})
				}
				return nil
			})
			view, err := server.readSignatureStatuses(t.Context(), []solana.Signature{block.Records[0].FirstSignature},
				signatureStatusConfig{history: true})
			require.Equal(t, tc.reads, hook.reads)
			if tc.appends != 1 {
				require.ErrorIs(t, err, transactionhistory.ErrUnavailable)
				require.Zero(t, view)
				return
			}
			require.NoError(t, err)
			latest, err := server.resultCache.Lookup(nil)
			require.NoError(t, err)
			require.Equal(t, latest.Generation, view.Generation)
			require.Equal(t, latest.Tip, view.Tip)
			require.Len(t, view.Results, 1)
			require.True(t, view.Results[0].Found)
			require.True(t, view.Results[0].Finalized)
			require.Equal(t, uint64(20), view.Results[0].Slot)
		})
	}
}

// These are real HTTP/cache/store fixtures with explicitly supplied selected
// roots and accepted outcomes, not node owner/finality or replay execution proof.
func signatureStatusFixture(t *testing.T) (*RpcServer, transactionhistory.Block, *httptest.Server, *rpc.Client) {
	t.Helper()
	server, block, endpoint := getBlockHistoryHTTPFixture(t)
	var err error
	server.resultCache, err = txstatus.NewResultCache(txstatus.ResultBankID{Slot: 20, Blockhash: solana.Hash(block.ID.Blockhash)})
	require.NoError(t, err)
	client := rpc.New(endpoint.URL)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return server, block, endpoint, client
}

func statusPublish(t *testing.T, server *RpcServer, slot uint64, complete bool, results ...txstatus.SignatureResult) txstatus.ResultBankID {
	t.Helper()
	view, err := server.resultCache.Lookup(nil)
	require.NoError(t, err)
	id := txstatus.ResultBankID{Slot: slot, Blockhash: solana.Hash{byte(slot), 1}}
	err = server.resultCache.Publish(txstatus.ResultBank{ID: id, Parent: view.Tip, Complete: complete, Results: results})
	if complete {
		require.NoError(t, err)
	} else {
		require.ErrorIs(t, err, txstatus.ErrResultUnavailable)
	}
	return id
}

func statusParams(signatures []solana.Signature, config string) string {
	encoded := make([]string, len(signatures))
	for i, signature := range signatures {
		encoded[i] = signature.String()
	}
	raw, _ := json.Marshal(encoded)
	return "[" + string(raw) + config + "]"
}

func statusCall(t *testing.T, endpoint *httptest.Server, signatures []solana.Signature, config string) map[string]json.RawMessage {
	t.Helper()
	return getBlockHistoryHTTPCall(t, endpoint, "getSignatureStatuses", statusParams(signatures, config))
}

func TestSignatureStatusesHTTPAndSDK(t *testing.T) {
	server, block, endpoint, client := signatureStatusFixture(t)
	signatures := []solana.Signature{{1}, {2}, {3}, {4}}
	errors := []json.RawMessage{nil, json.RawMessage(`{"InstructionError":[0,{"Custom":0}]}`),
		json.RawMessage(`{"InstructionError":[1,{"Custom":6001}]}`), json.RawMessage(`"AccountNotFound"`)}
	results := make([]txstatus.SignatureResult, len(signatures))
	for i := range signatures {
		results[i] = txstatus.SignatureResult{Signature: signatures[i], Error: append(json.RawMessage(nil), errors[i]...)}
	}
	tip := statusPublish(t, server, 25, true, results...) // Skipped numeric slots do not manufacture confirmations.
	for i := range results {
		if len(results[i].Error) > 0 {
			results[i].Error[0] = 'X'
		}
	}
	ordered := []solana.Signature{signatures[1], {99}, signatures[0], signatures[1], signatures[2], signatures[3]}
	got, err := client.GetSignatureStatuses(t.Context(), false, ordered...)
	require.NoError(t, err)
	require.Equal(t, uint64(25), got.Context.Slot)
	require.Len(t, got.Value, len(ordered))
	require.Nil(t, got.Value[1])
	require.Equal(t, got.Value[0], got.Value[3])
	require.Nil(t, got.Value[2].Err)
	for i, value := range got.Value {
		if i == 1 {
			continue
		}
		require.Equal(t, rpc.ConfirmationStatusProcessed, value.ConfirmationStatus)
		require.NotNil(t, value.Confirmations)
		require.Zero(t, *value.Confirmations)
	}
	body := statusCall(t, endpoint, signatures, "")
	var raw struct {
		Value []map[string]json.RawMessage `json:"value"`
	}
	require.NoError(t, json.Unmarshal(body["result"], &raw))
	for i, value := range raw.Value {
		if errors[i] == nil {
			require.JSONEq(t, "null", string(value["err"]))
			require.JSONEq(t, `{"Ok":null}`, string(value["status"]))
		} else {
			require.JSONEq(t, string(errors[i]), string(value["err"]))
			require.JSONEq(t, `{"Err":`+string(errors[i])+`}`, string(value["status"]))
		}
	}
	require.NoError(t, server.resultCache.Root(tip))
	_, err = server.acctsDb.CommitBatch([]accounts.SlotDelta{{Slot: 25}}, 25, nil, nil)
	require.NoError(t, err)
	server.SetRootedBankState(25, 8, 4)
	got, err = client.GetSignatureStatuses(t.Context(), false, signatures...)
	require.NoError(t, err)
	for _, value := range got.Value {
		require.Equal(t, rpc.ConfirmationStatusFinalized, value.ConfirmationStatus)
		require.Nil(t, value.Confirmations)
	}
	empty, err := client.GetSignatureStatuses(t.Context(), false, []solana.Signature{}...)
	require.NoError(t, err)
	require.NotNil(t, empty.Value)
	require.Empty(t, empty.Value)

	require.NoError(t, server.transactionHistory.WriteBlock(block))
	got, err = client.GetSignatureStatuses(t.Context(), true, solana.Signature(block.Records[0].FirstSignature))
	require.NoError(t, err)
	require.NotNil(t, got.Value[0])
	require.Equal(t, block.ID.Slot, got.Value[0].Slot)
}

func TestSignatureStatusesHistoricalAmbiguityAndBudgets(t *testing.T) {
	for _, name := range []string{"ambiguous", "bytes", "operations"} {
		t.Run(name, func(t *testing.T) {
			server, block, endpoint, _ := signatureStatusFixture(t)
			signature := solana.Signature(block.Records[0].FirstSignature)
			if name == "bytes" {
				metadata, err := transactionhistory.UnmarshalMetadata(block.Records[0].Metadata)
				require.NoError(t, err)
				metadata.InnerInstructions = []transactionhistory.InnerInstructionGroup{{Index: 0}}
				for range 16 {
					metadata.InnerInstructions[0].Instructions = append(metadata.InnerInstructions[0].Instructions,
						transactionhistory.InnerInstruction{ProgramIDIndex: 1, Data: bytes.Repeat([]byte{1}, 10<<10)})
				}
				block.Records[0].Metadata, err = metadata.MarshalBinary()
				require.NoError(t, err)
			}
			require.NoError(t, server.transactionHistory.WriteBlock(block))
			if name == "ambiguous" {
				second := block
				second.ID = transactionhistory.BlockID{Slot: 10, Blockhash: block.PreviousBlockhash}
				second.ParentSlot, second.PreviousBlockhash = 0, [32]byte{9}
				second.Bankhash = block.ParentBankhash
				require.NoError(t, server.transactionHistory.WriteBlock(second))
				publishTransactionHistorySummary(t, server, second)
				// The helper's temporary root 10 correctly drops its old
				// future summary; republish 20 so both candidates really match.
				publishTransactionHistorySummary(t, server, block)
				_, err := server.blockHistory.Get(10)
				require.NoError(t, err)
				_, err = server.blockHistory.Get(20)
				require.NoError(t, err)
			}
			if name == "operations" {
				for i := byte(1); i <= 20; i++ {
					orphan := block
					orphan.ID.Blockhash[1] = i
					require.NoError(t, server.transactionHistory.WriteBlock(orphan))
				}
			}
			signatures := []solana.Signature{signature}
			if name != "ambiguous" {
				signatures = make([]solana.Signature, 256)
				for i := range signatures {
					signatures[i] = signature
				}
			}
			requireGetBlockHistoryError(t, statusCall(t, endpoint, signatures, `,{"searchTransactionHistory":true}`),
				-32000, "Signature status unavailable")
			if name != "ambiguous" {
				view, err := server.readSignatureStatuses(t.Context(), signatures, signatureStatusConfig{history: true})
				require.ErrorIs(t, err, transactionhistory.ErrLimit, "refusal must be the shared work budget, not another fixture error")
				require.Equal(t, txstatus.ResultView{}, view, "earlier selected records must not escape a later limit")
			}
			require.Zero(t, len(server.transactionHistoryReads))
		})
	}
}
