package rpcserver

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"math"
	"net/http/httptest"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/programs/system"
	"github.com/stretchr/testify/require"
)

// prefixReplayer serves one block to simulate inside: the bank its
// transactions ran on, and for each position the accounts its earlier
// transactions had written by then.
type prefixReplayer struct {
	fakeTransactionReplayer
	slot         uint64
	bank         *replay.HistoryBank
	transactions int
	at           func(position int) map[solana.PublicKey]*accounts.Account
	banks        int
	asked        [][]solana.PublicKey
}

func (f *prefixReplayer) PrefixBank(_ context.Context, slot uint64) (*replay.HistoryBank, error) {
	if slot != f.slot {
		return nil, replay.ErrSlotNotCheckpointed
	}
	f.banks++
	return f.bank, nil
}

func (f *prefixReplayer) PrefixAccounts(_ context.Context, slot uint64, position int, keys []solana.PublicKey) (*replay.BlockPrefix, error) {
	if slot != f.slot {
		return nil, replay.ErrSlotNotCheckpointed
	}
	if position > f.transactions {
		return nil, replay.ErrPositionNotInBlock
	}
	f.asked = append(f.asked, append([]solana.PublicKey(nil), keys...))
	out := &replay.BlockPrefix{Slot: slot, Position: position, Transactions: f.transactions, Changed: make(map[solana.PublicKey]*accounts.Account)}
	written := f.at(position)
	for _, key := range keys {
		if acct, ok := written[key]; ok {
			out.Changed[key] = acct
		}
	}
	return out, nil
}

// simulateTransaction with slot and position runs inside that block: on the
// block's own bank, with the accounts as the block's earlier transactions
// left them and the parent's for the rest.
func TestSimulationRunsAtAPositionInsideABlock(t *testing.T) {
	server := transactionBankServer(t)
	payer := solana.NewWallet()
	recipient, bystander := solana.PublicKey{75}, solana.PublicKey{76}
	systemProgram := func() *accounts.Account {
		return &accounts.Account{Key: solana.SystemProgramID, Owner: addresses.NativeLoaderAddr, Lamports: 1, Executable: true, RentEpoch: math.MaxUint64}
	}
	wallet := func(key solana.PublicKey, lamports uint64) *accounts.Account {
		return &accounts.Account{Key: key, Owner: addresses.SystemProgramAddr, Lamports: lamports, RentEpoch: math.MaxUint64}
	}
	_, err := server.acctsDb.CommitBatch([]accounts.SlotDelta{{Slot: 100, Delta: []*accounts.Account{
		wallet(payer.PublicKey(), 10_000_000), wallet(recipient, 2_000_000), systemProgram(),
	}}}, 100, nil, nil)
	require.NoError(t, err)
	server.SetRootedExecutionBank(server.rootedBank.Load().executionBank)
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}
	rpc := NewRpcServer(server.acctsDb, 0, schedule, solana.Hash{1})
	require.NoError(t, rpc.listener.Close())
	rpc.SetRootedBankState(100, 70, 0)
	rpc.SetRootedExecutionBank(server.rootedBank.Load().executionBank)
	rpc.SetSlotCtx(server.getSlotCtx())

	// The block at slot 101 has three transactions. Its parent left the
	// payer 70 and the recipient 9 (millions of lamports); the block's
	// second transaction paid the recipient 5 more, and its third emptied
	// the payer's account.
	parentBank := server.rootedBank.Load().executionBank
	blockBank := replay.NextBlockBank(parentBank, parentBank.Slot+1, schedule)
	require.NotNil(t, blockBank)
	parent := map[solana.PublicKey]*accounts.Account{
		payer.PublicKey():      wallet(payer.PublicKey(), 70_000_000),
		recipient:              wallet(recipient, 9_000_000),
		solana.SystemProgramID: systemProgram(),
	}
	replayer := &prefixReplayer{
		slot: blockBank.Slot, transactions: 3,
		bank: &replay.HistoryBank{Bank: parentBank, Next: blockBank, NextRecorded: true,
			Read: func(_ context.Context, keys []solana.PublicKey) ([]*accounts.Account, error) {
				out := make([]*accounts.Account, len(keys))
				for i, key := range keys {
					out[i] = parent[key]
				}
				return out, nil
			}},
		at: func(position int) map[solana.PublicKey]*accounts.Account {
			written := make(map[solana.PublicKey]*accounts.Account)
			if position >= 2 {
				written[recipient] = wallet(recipient, 14_000_000)
				written[bystander] = wallet(bystander, 1)
			}
			if position >= 3 {
				written[payer.PublicKey()] = nil
			}
			return written
		},
	}
	endpoint := httptest.NewServer(rpc)
	t.Cleanup(endpoint.Close)

	transfer := func(lamports uint64) string {
		tx, err := solana.NewTransaction([]solana.Instruction{system.NewTransferInstruction(lamports, payer.PublicKey(), recipient).Build()}, solana.Hash{11})
		require.NoError(t, err)
		_, err = tx.Sign(func(key solana.PublicKey) *solana.PrivateKey {
			if key == payer.PublicKey() {
				return &payer.PrivateKey
			}
			return nil
		})
		require.NoError(t, err)
		wire, err := tx.MarshalBinary()
		require.NoError(t, err)
		return base64.StdEncoding.EncodeToString(wire)
	}
	post := func(method string, params []any, into any) string {
		request, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
		require.NoError(t, err)
		response, err := endpoint.Client().Post(endpoint.URL, "application/json", bytes.NewReader(request))
		require.NoError(t, err)
		reply := struct {
			Result any             `json:"result"`
			Error  json.RawMessage `json:"error"`
		}{Result: into}
		err = json.NewDecoder(response.Body).Decode(&reply)
		require.NoError(t, response.Body.Close())
		require.NoError(t, err)
		return string(reply.Error)
	}
	call := func(config map[string]any) (SimulateTransactionResp, string) {
		config["encoding"], config["sigVerify"] = "base64", true
		var out SimulateTransactionResp
		failure := post("simulateTransaction", []any{transfer(100), config}, &out)
		return out, failure
	}

	// No account history: refused.
	_, failure := call(map[string]any{"slot": 101, "position": 1})
	require.Contains(t, failure, "keeps no account history")
	rpc.InitTransactionReplayer(replayer)

	// position needs slot, and has no clock to freeze.
	_, failure = call(map[string]any{"position": 1})
	require.Contains(t, failure, "position needs slot")
	_, failure = call(map[string]any{"slot": 101, "position": 1, "frozenClock": true})
	require.Contains(t, failure, "frozenClock may not be used with position")

	// At the block's start nothing of the block has run: the parent's
	// accounts, on the block's own slot. No cone is asked for.
	start, failure := call(map[string]any{"slot": 101, "position": 0})
	require.Empty(t, failure)
	require.Nil(t, start.Value.Err)
	require.Equal(t, uint64(101), start.Context.Slot)
	require.Equal(t, []uint64{70_000_000, 9_000_000, 1}, *start.Value.PreBalances)
	require.Empty(t, replayer.asked)

	// After the first transaction, which wrote none of these accounts: the
	// same balances, and the accounts the transaction names were asked for.
	one, failure := call(map[string]any{"slot": 101, "position": 1})
	require.Empty(t, failure)
	require.Equal(t, []uint64{70_000_000, 9_000_000, 1}, *one.Value.PreBalances)
	require.Len(t, replayer.asked, 1)
	require.ElementsMatch(t, []solana.PublicKey{payer.PublicKey(), recipient, solana.SystemProgramID}, replayer.asked[0])

	// After the second, the recipient holds what that transaction left.
	two, failure := call(map[string]any{"slot": 101, "position": 2})
	require.Empty(t, failure)
	require.Nil(t, two.Value.Err)
	require.Equal(t, uint64(101), two.Context.Slot)
	require.Equal(t, []uint64{70_000_000, 14_000_000, 1}, *two.Value.PreBalances)
	require.Equal(t, []uint64{70_000_000 - 5100, 14_000_100, 1}, *two.Value.PostBalances)

	// An override still applies on top of the state at the position.
	over, failure := call(map[string]any{"slot": 101, "position": 2, "accountOverrides": map[string]any{
		payer.PublicKey().String(): map[string]any{"lamports": 20_000_000},
	}})
	require.Empty(t, failure)
	require.Equal(t, []uint64{20_000_000, 14_000_000, 1}, *over.Value.PreBalances)

	// After the third the payer's account is gone: the transaction fails as
	// it would have there, though the parent's state could pay for it.
	three, failure := call(map[string]any{"slot": 101, "position": 3})
	require.Empty(t, failure)
	require.NotNil(t, three.Value.Err)

	// A position past the block's end, and a slot history does not hold.
	_, failure = call(map[string]any{"slot": 101, "position": 4})
	require.Contains(t, failure, "not in the block")
	_, failure = call(map[string]any{"slot": 90, "position": 1})
	require.NotEmpty(t, failure)

	// A sequence at a position: the bank is rebuilt once, each account is
	// asked for once, and the second transaction runs on what the first
	// left, on top of the state at the position.
	replayer.banks, replayer.asked = 0, nil
	var sequence SimulateTransactionsResp
	failure = post("simulateTransactions", []any{[]string{transfer(100), transfer(200)},
		map[string]any{"encoding": "base64", "sigVerify": true, "slot": 101, "position": 2}}, &sequence)
	require.Empty(t, failure)
	require.Len(t, sequence.Value.Results, 2)
	require.Nil(t, sequence.Value.FailedIndex)
	require.Equal(t, uint64(101), sequence.Context.Slot)
	require.Equal(t, []uint64{70_000_000, 14_000_000, 1}, *sequence.Value.Results[0].PreBalances)
	require.Equal(t, []uint64{70_000_000 - 5100, 14_000_100, 1}, *sequence.Value.Results[1].PreBalances)
	require.Equal(t, []uint64{70_000_000 - 10_300, 14_000_300, 1}, *sequence.Value.Results[1].PostBalances)
	require.Equal(t, 1, replayer.banks)
	require.Len(t, replayer.asked, 1)
}
