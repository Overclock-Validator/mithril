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

// pastBankReplayer serves one rebuilt bank, as account history would.
type pastBankReplayer struct {
	fakeTransactionReplayer
	bank  *replay.HistoryBank
	asked []uint64
}

func (f *pastBankReplayer) BankAt(_ context.Context, slot uint64) (*replay.HistoryBank, error) {
	f.asked = append(f.asked, slot)
	if slot != f.bank.Bank.Slot {
		return nil, replay.ErrSlotNotCheckpointed
	}
	return f.bank, nil
}

// simulateTransaction with a slot runs on the bank and the accounts of that
// past slot, not on the node's current state, and accountOverrides replace
// accounts before it runs.
func TestSimulationRunsOnPastSlotWithOverrides(t *testing.T) {
	server := transactionBankServer(t)
	payer := solana.NewWallet()
	recipient := solana.PublicKey{75}
	_, err := server.acctsDb.CommitBatch([]accounts.SlotDelta{{Slot: 100, Delta: []*accounts.Account{
		{Key: payer.PublicKey(), Owner: addresses.SystemProgramAddr, Lamports: 10_000_000, RentEpoch: math.MaxUint64},
		{Key: recipient, Owner: addresses.SystemProgramAddr, Lamports: 2_000_000, RentEpoch: math.MaxUint64},
		{Key: solana.SystemProgramID, Owner: addresses.NativeLoaderAddr, Lamports: 1, Executable: true, RentEpoch: math.MaxUint64},
	}}}, 100, nil, nil)
	require.NoError(t, err)
	server.SetRootedExecutionBank(server.rootedBank.Load().executionBank)
	rpc := NewRpcServer(server.acctsDb, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, solana.Hash{1})
	require.NoError(t, rpc.listener.Close())
	rpc.SetRootedBankState(100, 70, 0)
	rpc.SetRootedExecutionBank(server.rootedBank.Load().executionBank)
	rpc.SetSlotCtx(server.getSlotCtx())

	// The past bank: the rooted bank's parameters, with other balances.
	past := map[solana.PublicKey]*accounts.Account{
		payer.PublicKey():      {Key: payer.PublicKey(), Owner: addresses.SystemProgramAddr, Lamports: 70_000_000, RentEpoch: math.MaxUint64},
		recipient:              {Key: recipient, Owner: addresses.SystemProgramAddr, Lamports: 9_000_000, RentEpoch: math.MaxUint64},
		solana.SystemProgramID: {Key: solana.SystemProgramID, Owner: addresses.NativeLoaderAddr, Lamports: 1, Executable: true, RentEpoch: math.MaxUint64},
	}
	replayer := &pastBankReplayer{bank: &replay.HistoryBank{
		Bank: server.rootedBank.Load().executionBank,
		Read: func(_ context.Context, keys []solana.PublicKey) ([]*accounts.Account, error) {
			out := make([]*accounts.Account, len(keys))
			for i, key := range keys {
				out[i] = past[key]
			}
			return out, nil
		},
	}}
	endpoint := httptest.NewServer(rpc)
	t.Cleanup(endpoint.Close)

	tx, err := solana.NewTransaction([]solana.Instruction{system.NewTransferInstruction(100, payer.PublicKey(), recipient).Build()}, solana.Hash{11})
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
	call := func(config map[string]any) (SimulateTransactionResp, string) {
		config["encoding"], config["sigVerify"] = "base64", true
		request, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "simulateTransaction", "params": []any{base64.StdEncoding.EncodeToString(wire), config}})
		require.NoError(t, err)
		response, err := endpoint.Client().Post(endpoint.URL, "application/json", bytes.NewReader(request))
		require.NoError(t, err)
		var reply struct {
			Result SimulateTransactionResp `json:"result"`
			Error  json.RawMessage         `json:"error"`
		}
		err = json.NewDecoder(response.Body).Decode(&reply)
		require.NoError(t, response.Body.Close())
		require.NoError(t, err)
		return reply.Result, string(reply.Error)
	}

	// No account history: a past slot is refused, the present still works.
	_, failure := call(map[string]any{"slot": 100})
	require.Contains(t, failure, "keeps no account history")
	now, failure := call(map[string]any{"commitment": "finalized"})
	require.Empty(t, failure)
	require.Equal(t, []uint64{10_000_000, 2_000_000, 1}, *now.Value.PreBalances)

	rpc.InitTransactionReplayer(replayer)
	rpc.SetHistoryRecoveryPending(true)
	_, failure = call(map[string]any{"slot": 100})
	require.Contains(t, failure, errHistoryRecovering.Error())
	require.Empty(t, replayer.asked)
	rpc.SetHistoryRecoveryPending(false)
	then, failure := call(map[string]any{"slot": 100})
	require.Empty(t, failure)
	require.Nil(t, then.Value.Err)
	require.Equal(t, uint64(100), then.Context.Slot)
	require.Equal(t, []uint64{70_000_000, 9_000_000, 1}, *then.Value.PreBalances)
	require.Equal(t, []uint64{70_000_000 - 5100, 9_000_000 + 100, 1}, *then.Value.PostBalances)
	require.Equal(t, []uint64{100}, replayer.asked)

	// An override replaces the account the past slot held.
	changed, failure := call(map[string]any{"slot": 100, "accountOverrides": map[string]any{
		recipient.String(): map[string]any{"lamports": 4_000_000},
	}})
	require.Empty(t, failure)
	require.Nil(t, changed.Value.Err)
	require.Equal(t, []uint64{70_000_000, 4_000_000, 1}, *changed.Value.PreBalances)
	require.Equal(t, []uint64{70_000_000 - 5100, 4_000_100, 1}, *changed.Value.PostBalances)

	// The payer emptied: the transaction fails as it would have then.
	broke, failure := call(map[string]any{"slot": 100, "accountOverrides": map[string]any{
		payer.PublicKey().String(): map[string]any{"lamports": 0},
	}})
	require.Empty(t, failure)
	require.NotNil(t, broke.Value.Err)

	// Data on an account that does not exist then, without lamports, would
	// be dropped: refused instead. With lamports the account is created.
	ghost := solana.PublicKey{99}
	_, failure = call(map[string]any{"slot": 100, "accountOverrides": map[string]any{
		ghost.String(): map[string]any{"data": base64.StdEncoding.EncodeToString([]byte{1, 2, 3})},
	}, "accounts": map[string]any{"addresses": []string{ghost.String()}, "encoding": "base64"}})
	require.Contains(t, failure, "does not exist at that slot")
	require.Contains(t, failure, "-32602")
	made, failure := call(map[string]any{"slot": 100, "accountOverrides": map[string]any{
		ghost.String(): map[string]any{"lamports": 1_000_000, "data": base64.StdEncoding.EncodeToString([]byte{1, 2, 3})},
	}, "accounts": map[string]any{"addresses": []string{ghost.String()}, "encoding": "base64"}})
	require.Empty(t, failure)
	require.Nil(t, made.Value.Err)
	require.EqualValues(t, 1_000_000, (*made.Value.Accounts)[0].Lamports)
	_, failure = call(map[string]any{"slot": 100, "accountOverrides": map[string]any{solana.PublicKey(sealevel.SysvarInstructionsAddr).String(): map[string]any{"lamports": 5}}})
	require.Contains(t, failure, "cannot replace the sysvar")

	// A slot history does not hold, and misuse of the options.
	_, failure = call(map[string]any{"slot": 99})
	require.NotEmpty(t, failure)
	_, failure = call(map[string]any{"accountOverrides": map[string]any{recipient.String(): map[string]any{"lamports": 5}}})
	require.Contains(t, failure, "accountOverrides needs slot")
	_, failure = call(map[string]any{"slot": 100, "minContextSlot": 1})
	require.Contains(t, failure, "minContextSlot may not be used with slot")
	_, failure = call(map[string]any{"slot": 100, "accountOverrides": map[string]any{solana.PublicKey(sealevel.SysvarClockAddr).String(): map[string]any{"lamports": 5}}})
	require.Contains(t, failure, "cannot replace the sysvar")

	// With the following block's clock at hand, the simulation runs on it:
	// the context names that block's slot, and the accounts are still the
	// past slot's. frozenClock keeps the past slot's own clock.
	base := replayer.bank.Bank
	clock, ok := base.BankSysvars.Clock()
	require.True(t, ok)
	clockAccount, ok := base.BankSysvars.CloneAccount(sealevel.SysvarClockAddr)
	require.True(t, ok)
	clock.Slot = 103
	clockAccount.Data = clock.MustMarshal()
	nextSysvars, err := base.BankSysvars.DeriveOwned(103, clockAccount)
	require.NoError(t, err)
	next := *base
	next.Slot, next.BankSysvars = 103, nextSysvars
	replayer.bank.Next = &next
	later, failure := call(map[string]any{"slot": 100})
	require.Empty(t, failure)
	require.Nil(t, later.Value.Err)
	require.Equal(t, uint64(103), later.Context.Slot)
	require.Equal(t, []uint64{70_000_000, 9_000_000, 1}, *later.Value.PreBalances)
	frozen, failure := call(map[string]any{"slot": 100, "frozenClock": true})
	require.Empty(t, failure)
	require.Equal(t, uint64(100), frozen.Context.Slot)
	_, failure = call(map[string]any{"frozenClock": true})
	require.Contains(t, failure, "frozenClock needs slot")

	// Nothing reached the node's own accounts.
	stored, err := server.acctsDb.GetAccount(100, payer.PublicKey())
	require.NoError(t, err)
	require.Equal(t, uint64(10_000_000), stored.Lamports)
}
