package rpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
	"github.com/stretchr/testify/require"
)

type fakeTransactionReplayer func(solana.Signature) (*replay.TransactionReplay, error)

func (f fakeTransactionReplayer) FindStatus(_ context.Context, signature solana.Signature) (*replay.TransactionStatus, error) {
	result, err := f(signature)
	if err != nil || result == nil {
		return nil, err
	}
	return &replay.TransactionStatus{Slot: result.Slot, Error: result.Error}, nil
}

func (f fakeTransactionReplayer) ReplayBlock(context.Context, uint64) (*replay.BlockReplay, error) {
	return nil, replay.ErrSlotNotCheckpointed
}

func (f fakeTransactionReplayer) BlockDependencies(context.Context, uint64) (*replay.BlockDependencies, error) {
	return nil, replay.ErrSlotNotCheckpointed
}

func (f fakeTransactionReplayer) ReplayBlockTransaction(context.Context, uint64, int, int) (*replay.TransactionReplay, error) {
	return nil, replay.ErrSlotNotCheckpointed
}

func (f fakeTransactionReplayer) BankAt(context.Context, uint64) (*replay.HistoryBank, error) {
	return nil, replay.ErrSlotNotCheckpointed
}

func (f fakeTransactionReplayer) PrefixBank(context.Context, uint64) (*replay.HistoryBank, error) {
	return nil, replay.ErrSlotNotCheckpointed
}

func (f fakeTransactionReplayer) PrefixAccounts(context.Context, uint64, int, []solana.PublicKey) (*replay.BlockPrefix, error) {
	return nil, replay.ErrSlotNotCheckpointed
}

func (f fakeTransactionReplayer) BlockHeader(context.Context, uint64) (*replay.BlockReplay, error) {
	return nil, replay.ErrSlotNotCheckpointed
}

func (f fakeTransactionReplayer) AcquireTurn(context.Context) (func(), error) {
	return func() {}, nil
}

func (f fakeTransactionReplayer) ReplayTailBlock(context.Context, *replay.TailBlock) (*replay.BlockReplay, error) {
	return nil, replay.ErrTailBlockNotHeld
}

func (f fakeTransactionReplayer) TailBlockSignatures(*replay.TailBlock) ([]solana.Signature, error) {
	return nil, replay.ErrTailBlockNotHeld
}

func (f fakeTransactionReplayer) ReplayTailTransaction(context.Context, *replay.TailBlock, solana.Signature) (*replay.TransactionReplay, error) {
	return nil, replay.ErrTailBlockNotHeld
}

func (f fakeTransactionReplayer) TailStatus(context.Context, *replay.TailBlock, solana.Signature) (*replay.TransactionStatus, error) {
	return nil, replay.ErrTailBlockNotHeld
}

func (f fakeTransactionReplayer) BlockHeaderOnly(context.Context, uint64) (*replay.BlockReplay, error) {
	return nil, replay.ErrSlotNotCheckpointed
}

func (f fakeTransactionReplayer) FindTransaction(_ context.Context, signature solana.Signature) (*replay.TransactionReplay, error) {
	return f(signature)
}

// Without a transaction history store, getTransaction answers from a replay
// of the transaction: the same response, null when no block holds it, and an
// error (never null) when the replayer cannot tell.
func TestGetTransactionAnswersByReplay(t *testing.T) {
	server, _, endpoint := getBlockHistoryHTTPFixture(t)
	record, _, _ := historyResponseFixture(t, solana.MessageVersionLegacy)
	known := solana.Signature(record.FirstSignature)
	unknown, broken := solana.Signature{1}, solana.Signature{2}
	blockTime := int64(1_700_000_123)
	server.transactionHistory = nil
	server.InitTransactionReplayer(fakeTransactionReplayer(func(signature solana.Signature) (*replay.TransactionReplay, error) {
		switch signature {
		case known:
			return &replay.TransactionReplay{Slot: 77, Signature: signature, Record: record, BlockTime: &blockTime, Index: 7, IndexKnown: true, LogMessages: []string{"Program log: replayed"}}, nil
		case broken:
			return nil, fmt.Errorf("read spooled slot 77: open /var/lib/node/spool/s77.shreds: %w", replay.ErrSignatureIndexIncomplete)
		}
		return nil, nil
	}))

	body := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q,{"minContextSlot":21}]`, unknown))
	require.JSONEq(t, `{"code":-32016,"message":"Minimum context slot has not been reached","data":{"contextSlot":20}}`, string(body["error"]))
	body = getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q,{"minContextSlot":20}]`, known))
	requireGetBlockHistoryError(t, body, -32011, (&transactionHistoryNotAvailableError{}).Error())
	server.SetRootedBankState(77, 8, 1)
	body = getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q]`, known))
	require.NotContains(t, body, "error")
	result := historyResponseObject(t, body["result"])
	require.JSONEq(t, "77", string(result["slot"]))
	require.JSONEq(t, "7", string(result["transactionIndex"]))
	require.JSONEq(t, "[]", string(historyResponseObject(t, result["meta"])["rewards"]))
	require.JSONEq(t, "1700000123", string(result["blockTime"]))
	want, err := encodeHistoryTransaction(record, "json", nil)
	require.NoError(t, err)
	// The stored record form has no logs; a replay supplies them.
	finishReplayedTransaction(&want, []string{"Program log: replayed"})
	wantMeta, err := json.Marshal(want.Meta)
	require.NoError(t, err)
	require.JSONEq(t, string(wantMeta), string(result["meta"]))

	body = getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q]`, unknown))
	require.NotContains(t, body, "error")
	require.JSONEq(t, "null", string(body["result"]))

	// The standard "history not available" error, and nothing of the node's
	// own paths or internals in it.
	body = getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q]`, broken))
	require.Contains(t, body, "error")
	require.NotContains(t, body, "result")
	requireGetBlockHistoryError(t, body, -32011, (&transactionHistoryNotAvailableError{}).Error())
	require.NotContains(t, string(body["error"]), "spool")

	server.InitTransactionReplayer(fakeTransactionReplayer(func(signature solana.Signature) (*replay.TransactionReplay, error) {
		return &replay.TransactionReplay{Slot: 77, Signature: signature, Record: record}, nil
	}))
	body = getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q]`, known))
	require.NotContains(t, body, "error")
	require.NotContains(t, historyResponseObject(t, body["result"]), "transactionIndex")

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	server.InitTransactionReplayer(fakeTransactionReplayer(func(solana.Signature) (*replay.TransactionReplay, error) {
		cancel()
		return &replay.TransactionReplay{Slot: 77, Record: record}, nil
	}))
	got, err := server.replayedTransaction(ctx, known, blockHistoryConfig{encoding: "json"})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, got)

	// A record the capture could not produce is an error too.
	server.InitTransactionReplayer(fakeTransactionReplayer(func(signature solana.Signature) (*replay.TransactionReplay, error) {
		return &replay.TransactionReplay{Slot: 77, RecordErr: errors.New("no record")}, nil
	}))
	body = getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q]`, known))
	requireGetBlockHistoryError(t, body, -32011, (&transactionHistoryNotAvailableError{}).Error())
}

// Without a transaction history store, getSignatureStatuses with
// searchTransactionHistory resolves what the result cache does not hold
// through the signature index: finalized with the recorded error, null for a
// signature no folded block holds, and an error for the whole call when the
// index cannot rule a signature out.
func TestSignatureStatusesAnswerThroughTheSignatureIndex(t *testing.T) {
	server, _, endpoint, _ := signatureStatusFixture(t)
	recent, ok, failed, unknown, unsure, ahead := solana.Signature{1}, solana.Signature{2}, solana.Signature{3}, solana.Signature{4}, solana.Signature{5}, solana.Signature{6}
	statusPublish(t, server, 21, true, txstatus.SignatureResult{Signature: recent})
	failure := json.RawMessage(`{"InstructionError":[1,{"Custom":6001}]}`)
	asked := 0
	server.transactionHistory = nil
	server.InitTransactionReplayer(fakeTransactionReplayer(func(signature solana.Signature) (*replay.TransactionReplay, error) {
		asked++
		switch signature {
		case ok:
			return &replay.TransactionReplay{Slot: 15}, nil
		case failed:
			return &replay.TransactionReplay{Slot: 16, Error: failure}, nil
		case unsure:
			return nil, replay.ErrSignatureIndexIncomplete
		case ahead:
			return &replay.TransactionReplay{Slot: 1 << 40}, nil
		}
		return nil, nil
	}))
	search := `,{"searchTransactionHistory":true}`

	body := statusCall(t, endpoint, []solana.Signature{recent, ok, failed, unknown}, search)
	require.NotContains(t, body, "error")
	var response GetSignatureStatusesResp
	require.NoError(t, json.Unmarshal(body["result"], &response))
	require.Len(t, response.Value, 4)
	require.Equal(t, uint64(21), response.Value[0].Slot)
	require.Equal(t, uint64(15), response.Value[1].Slot)
	require.Equal(t, "finalized", response.Value[1].ConfirmationStatus)
	require.JSONEq(t, "null", string(response.Value[1].Err))
	require.Equal(t, uint64(16), response.Value[2].Slot)
	require.Equal(t, "finalized", response.Value[2].ConfirmationStatus)
	require.JSONEq(t, string(failure), string(response.Value[2].Err))
	require.JSONEq(t, string(failure), string(response.Value[2].Status.Err))
	require.Nil(t, response.Value[3])
	require.Equal(t, 3, asked, "the result cache answered the recent one")

	// Without the search flag the index is not consulted.
	asked = 0
	body = statusCall(t, endpoint, []solana.Signature{ok}, "")
	require.NotContains(t, body, "error")
	require.Zero(t, asked)

	for _, signature := range []solana.Signature{unsure, ahead} {
		requireGetBlockHistoryError(t, statusCall(t, endpoint, []solana.Signature{ok, signature}, search),
			-32000, "Signature status unavailable")
	}
}

type fakeBlockReplayer struct {
	fakeTransactionReplayer
	executed, headers int
	// headersOnly counts the header reads that asked for no signatures.
	headersOnly int
	block       func(slot uint64, executed bool) (*replay.BlockReplay, error)
}

func (f *fakeBlockReplayer) ReplayBlock(_ context.Context, slot uint64) (*replay.BlockReplay, error) {
	f.executed++
	return f.block(slot, true)
}

func (f *fakeBlockReplayer) BlockHeader(_ context.Context, slot uint64) (*replay.BlockReplay, error) {
	f.headers++
	return f.block(slot, false)
}

func (f *fakeBlockReplayer) BlockHeaderOnly(_ context.Context, slot uint64) (*replay.BlockReplay, error) {
	f.headers++
	f.headersOnly++
	return f.block(slot, false)
}

// Without stored block or transaction history, getBlock and getBlockTime
// answer from a replay of the folded block: executed only when results or
// rewards are asked for, a skipped slot and an unavailable block as their
// standard errors.
func TestGetBlockAnswersByReplay(t *testing.T) {
	server, _, endpoint := getBlockHistoryHTTPFixture(t)
	record, _, _ := historyResponseFixture(t, solana.MessageVersionLegacy)
	blockTime := int64(1_700_000_123)
	server.transactionHistory, server.blockHistory = nil, nil
	replayer := &fakeBlockReplayer{block: func(slot uint64, executed bool) (*replay.BlockReplay, error) {
		switch slot {
		case 15:
			block := &replay.BlockReplay{Slot: 15, ParentSlot: 13, BlockHeight: 9, Blockhash: [32]byte{5}, PreviousBlockhash: [32]byte{4},
				BlockTime: &blockTime, Signatures: []solana.Signature{solana.Signature(record.FirstSignature)}}
			if executed {
				block.Executed = true
				block.Records = []transactionhistory.Record{record}
				block.Logs = [][]string{{"Program log: replayed block"}}
				block.Rewards = []rpc.BlockReward{{Pubkey: solana.PublicKey{7}, Lamports: 42, PostBalance: 1042, RewardType: rpc.RewardTypeFee}}
			}
			return block, nil
		case 17:
			// The header is in account history; the block's shreds are gone.
			return &replay.BlockReplay{Slot: 17, ParentSlot: 15, BlockHeight: 10, Blockhash: [32]byte{6}, PreviousBlockhash: [32]byte{5},
				BlockTime: &blockTime, SignaturesMissing: !executed, FromHistory: true}, nil
		case 18, 19:
			// Recovery can finish before the in-flight read returns.
			server.SetHistoryRecoveryPending(true)
			server.SetHistoryRecoveryPending(false)
			if slot == 18 {
				return nil, replay.ErrNoBlockAtSlot
			}
			return &replay.BlockReplay{Slot: slot}, nil
		case 14:
			return nil, replay.ErrNoBlockAtSlot
		case 99:
			return nil, replay.ErrSlotNotCheckpointed
		}
		return nil, errors.New("could not read local spool file")
	}}
	server.InitTransactionReplayer(replayer)

	body := getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[15]`)
	require.NotContains(t, body, "error")
	result := historyResponseObject(t, body["result"])
	require.JSONEq(t, "13", string(result["parentSlot"]))
	require.JSONEq(t, "9", string(result["blockHeight"]))
	require.JSONEq(t, "1700000123", string(result["blockTime"]))
	require.JSONEq(t, fmt.Sprintf("%q", solana.Hash{5}), string(result["blockhash"]))
	require.JSONEq(t, fmt.Sprintf("%q", solana.Hash{4}), string(result["previousBlockhash"]))
	var transactions []map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(result["transactions"], &transactions))
	require.Len(t, transactions, 1)
	want, err := encodeHistoryTransaction(record, "json", nil)
	require.NoError(t, err)
	finishReplayedTransaction(&want, []string{"Program log: replayed block"})
	wantMeta, err := json.Marshal(want.Meta)
	require.NoError(t, err)
	require.JSONEq(t, string(wantMeta), string(transactions[0]["meta"]))
	var rewards []map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(result["rewards"], &rewards))
	require.Len(t, rewards, 1)
	require.JSONEq(t, "42", string(rewards[0]["lamports"]))
	require.Equal(t, 1, replayer.executed)
	require.Equal(t, 0, replayer.headers)

	// Signatures without rewards: nothing is executed.
	body = getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[15,{"transactionDetails":"signatures","rewards":false}]`)
	require.NotContains(t, body, "error")
	result = historyResponseObject(t, body["result"])
	require.JSONEq(t, fmt.Sprintf("[%q]", solana.Signature(record.FirstSignature)), string(result["signatures"]))
	require.NotContains(t, result, "transactions")
	require.NotContains(t, result, "rewards")
	require.Equal(t, 1, replayer.executed)
	require.Equal(t, 1, replayer.headers)

	// Rewards need the block executed, even with no transaction details.
	body = getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[15,{"transactionDetails":"none"}]`)
	require.NotContains(t, body, "error")
	require.Equal(t, 2, replayer.executed)

	body = getBlockHistoryHTTPCall(t, endpoint, "getBlockTime", `[15]`)
	require.NotContains(t, body, "error")
	require.JSONEq(t, "1700000123", string(body["result"]))
	require.Equal(t, 2, replayer.headers)

	body = getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[15,{"rewards":false}]`)
	require.NotContains(t, body, "error")
	result = historyResponseObject(t, body["result"])
	require.NotContains(t, result, "rewards")
	require.NoError(t, json.Unmarshal(result["transactions"], &transactions))
	require.Len(t, transactions, 1)
	require.JSONEq(t, "null", string(historyResponseObject(t, transactions[0]["meta"])["rewards"]))

	for slot, code := range map[int]int{14: int(rpcCodeSlotSkipped), 99: int(rpcCodeBlockNotAvailable)} {
		for _, method := range []string{"getBlock", "getBlockTime"} {
			body = getBlockHistoryHTTPCall(t, endpoint, method, fmt.Sprintf(`[%d]`, slot))
			var rpcErr struct{ Code int }
			require.NoError(t, json.Unmarshal(body["error"], &rpcErr), method)
			require.Equal(t, code, rpcErr.Code, method)
		}
	}
	// A block whose shreds the node no longer holds still has a time and a
	// header; its signatures are not available.
	body = getBlockHistoryHTTPCall(t, endpoint, "getBlockTime", `[17]`)
	require.NotContains(t, body, "error")
	require.JSONEq(t, "1700000123", string(body["result"]))
	body = getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[17,{"transactionDetails":"none","rewards":false}]`)
	require.NotContains(t, body, "error")
	require.JSONEq(t, "15", string(historyResponseObject(t, body["result"])["parentSlot"]))
	body = getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[17,{"transactionDetails":"signatures","rewards":false}]`)
	var gone struct{ Code int }
	require.NoError(t, json.Unmarshal(body["error"], &gone))
	require.Equal(t, int(rpcCodeBlockNotAvailable), gone.Code)

	for _, method := range []string{"getBlock", "getBlockTime"} {
		body = getBlockHistoryHTTPCall(t, endpoint, method, `[16]`)
		requireGetBlockHistoryError(t, body, -32011, (&transactionHistoryNotAvailableError{}).Error())
	}
	body = getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[15,{"transactionDetails":"accounts","maxSupportedTransactionVersion":0}]`)
	require.NotContains(t, body, "error")
	require.Contains(t, string(body["result"]), `"source":"transaction"`)
	require.NotContains(t, string(body["result"]), "innerInstructions")

	requireGetBlockHistoryError(t, getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[18]`), -32004, "Block not available for slot 18")
	requireGetBlockHistoryError(t, getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[19,{"transactionDetails":"none","rewards":false}]`), -32004, "Block not available for slot 19")
}
