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

// simulateTransactions runs its transactions in order, each on what the
// earlier ones left, stops at the first failure, and keeps nothing.
func TestSimulateTransactionsCarriesState(t *testing.T) {
	server := transactionBankServer(t)
	payer, middle := solana.NewWallet(), solana.NewWallet()
	recipient := solana.PublicKey{75}
	system1 := &accounts.Account{Key: solana.SystemProgramID, Owner: addresses.NativeLoaderAddr, Lamports: 1, Executable: true, RentEpoch: math.MaxUint64}
	_, err := server.acctsDb.CommitBatch([]accounts.SlotDelta{{Slot: 100, Delta: []*accounts.Account{
		{Key: payer.PublicKey(), Owner: addresses.SystemProgramAddr, Lamports: 10_000_000, RentEpoch: math.MaxUint64},
		{Key: recipient, Owner: addresses.SystemProgramAddr, Lamports: 2_000_000, RentEpoch: math.MaxUint64},
		system1,
	}}}, 100, nil, nil)
	require.NoError(t, err)
	server.SetRootedExecutionBank(server.rootedBank.Load().executionBank)
	rpc := NewRpcServer(server.acctsDb, 0, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, solana.Hash{1})
	require.NoError(t, rpc.listener.Close())
	rpc.SetRootedBankState(100, 70, 0)
	rpc.SetRootedExecutionBank(server.rootedBank.Load().executionBank)
	rpc.SetSlotCtx(server.getSlotCtx())
	// The past slot holds other balances than the present, and no account
	// for the middle wallet in either.
	past := map[solana.PublicKey]*accounts.Account{
		payer.PublicKey():      {Key: payer.PublicKey(), Owner: addresses.SystemProgramAddr, Lamports: 70_000_000, RentEpoch: math.MaxUint64},
		recipient:              {Key: recipient, Owner: addresses.SystemProgramAddr, Lamports: 9_000_000, RentEpoch: math.MaxUint64},
		solana.SystemProgramID: system1,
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
	rpc.InitTransactionReplayer(replayer)
	endpoint := httptest.NewServer(rpc)
	t.Cleanup(endpoint.Close)

	transfer := func(from *solana.Wallet, to solana.PublicKey, lamports uint64) string {
		tx, err := solana.NewTransaction([]solana.Instruction{system.NewTransferInstruction(lamports, from.PublicKey(), to).Build()}, solana.Hash{11})
		require.NoError(t, err)
		_, err = tx.Sign(func(key solana.PublicKey) *solana.PrivateKey {
			if key == from.PublicKey() {
				return &from.PrivateKey
			}
			return nil
		})
		require.NoError(t, err)
		wire, err := tx.MarshalBinary()
		require.NoError(t, err)
		return base64.StdEncoding.EncodeToString(wire)
	}
	call := func(txs any, config map[string]any) (SimulateTransactionsResp, string) {
		config["encoding"], config["sigVerify"] = "base64", true
		request, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "simulateTransactions", "params": []any{txs, config}})
		require.NoError(t, err)
		response, err := endpoint.Client().Post(endpoint.URL, "application/json", bytes.NewReader(request))
		require.NoError(t, err)
		var reply struct {
			Result SimulateTransactionsResp `json:"result"`
			Error  json.RawMessage          `json:"error"`
		}
		err = json.NewDecoder(response.Body).Decode(&reply)
		require.NoError(t, response.Body.Close())
		require.NoError(t, err)
		return reply.Result, string(reply.Error)
	}

	fund := transfer(payer, middle.PublicKey(), 5_000_000) // creates the middle wallet
	spend := transfer(middle, recipient, 400_000)          // possible only after fund
	again := transfer(middle, recipient, 100_000)
	tooMuch := transfer(middle, recipient, 50_000_000)

	// Alone, the middle wallet has nothing to spend.
	alone, failure := call([]string{spend}, map[string]any{"slot": 100})
	require.Empty(t, failure)
	require.NotNil(t, alone.Value.Results[0].Err)
	require.Equal(t, 0, *alone.Value.FailedIndex)

	before := len(replayer.asked)
	run, failure := call([]string{fund, spend, again, tooMuch, fund}, map[string]any{"slot": 100})
	require.Empty(t, failure)
	require.Equal(t, before+1, len(replayer.asked), "the past bank is rebuilt once for the request, not once per transaction")
	require.Equal(t, uint64(100), run.Context.Slot)
	require.Len(t, run.Value.Results, 4, "the transaction after the failure does not run")
	require.Equal(t, 3, *run.Value.FailedIndex)
	require.Nil(t, run.Value.Stopped)
	for i := 0; i < 3; i++ {
		require.Nil(t, run.Value.Results[i].Err, "transaction %d", i)
	}
	require.NotNil(t, run.Value.Results[3].Err)
	const fee = 5000
	require.Equal(t, []uint64{70_000_000, 0, 1}, *run.Value.Results[0].PreBalances)
	require.Equal(t, []uint64{70_000_000 - 5_000_000 - fee, 5_000_000, 1}, *run.Value.Results[0].PostBalances)
	require.Equal(t, []uint64{5_000_000, 9_000_000, 1}, *run.Value.Results[1].PreBalances)
	require.Equal(t, []uint64{5_000_000 - 400_000 - fee, 9_400_000, 1}, *run.Value.Results[1].PostBalances)
	require.Equal(t, []uint64{4_600_000 - fee, 9_400_000, 1}, *run.Value.Results[2].PreBalances)
	require.Equal(t, []uint64{4_500_000 - 2*fee, 9_500_000, 1}, *run.Value.Results[2].PostBalances)
	require.Equal(t, []uint64{4_500_000 - 2*fee, 9_500_000, 1}, *run.Value.Results[3].PreBalances)

	// continueOnError: the failed transaction costs its fee and the next one
	// runs on that.
	on, failure := call([]string{fund, tooMuch, again, tooMuch}, map[string]any{"slot": 100, "continueOnError": true})
	require.Empty(t, failure)
	require.Len(t, on.Value.Results, 4)
	require.Equal(t, 1, *on.Value.FailedIndex)
	require.NotNil(t, on.Value.Results[1].Err)
	require.Nil(t, on.Value.Results[2].Err)
	require.NotNil(t, on.Value.Results[3].Err)
	require.Equal(t, []uint64{5_000_000 - fee, 9_000_000, 1}, *on.Value.Results[2].PreBalances)
	require.Equal(t, []uint64{5_000_000 - 100_000 - 2*fee, 9_100_000, 1}, *on.Value.Results[2].PostBalances)

	// An override applies before the first transaction; what the sequence
	// writes afterwards wins over it.
	seeded, failure := call([]string{spend, again}, map[string]any{"slot": 100, "accountOverrides": map[string]any{
		middle.PublicKey().String(): map[string]any{"lamports": 3_000_000},
	}})
	require.Empty(t, failure)
	require.Nil(t, seeded.Value.FailedIndex)
	require.Equal(t, []uint64{3_000_000, 9_000_000, 1}, *seeded.Value.Results[0].PreBalances)
	require.Equal(t, []uint64{3_000_000 - 400_000 - fee, 9_400_000, 1}, *seeded.Value.Results[1].PreBalances)

	// On the present state too, with its own balances.
	now, failure := call([]string{fund, spend}, map[string]any{"commitment": "finalized"})
	require.Empty(t, failure)
	require.Nil(t, now.Value.FailedIndex)
	require.Equal(t, []uint64{10_000_000, 0, 1}, *now.Value.Results[0].PreBalances)
	require.Equal(t, []uint64{5_000_000 - 400_000 - fee, 2_400_000, 1}, *now.Value.Results[1].PostBalances)

	// Bad requests: nothing runs.
	_, failure = call([]string{}, map[string]any{})
	require.Contains(t, failure, "non-empty array")
	_, failure = call("not a list", map[string]any{})
	require.Contains(t, failure, "non-empty array")
	single, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "simulateTransaction", "params": []any{fund, map[string]any{"encoding": "base64", "continueOnError": true}}})
	require.NoError(t, err)
	refused, err := endpoint.Client().Post(endpoint.URL, "application/json", bytes.NewReader(single))
	require.NoError(t, err)
	var refusal bytes.Buffer
	_, err = refusal.ReadFrom(refused.Body)
	require.NoError(t, refused.Body.Close())
	require.NoError(t, err)
	require.Contains(t, refusal.String(), "continueOnError is an option of simulateTransactions")
	_, failure = call([]string{fund, "!!!"}, map[string]any{"slot": 100})
	require.Contains(t, failure, "transaction 1: failed to decode")

	// Nothing reached the node's accounts, and a later call starts afresh.
	stored, err := server.acctsDb.GetAccount(100, payer.PublicKey())
	require.NoError(t, err)
	require.Equal(t, uint64(10_000_000), stored.Lamports)
	fresh, failure := call([]string{spend}, map[string]any{"slot": 100})
	require.Empty(t, failure)
	require.NotNil(t, fresh.Value.Results[0].Err)

	// The cached bank cannot survive recovery, even when the gate reopens
	// while loading the second transaction's recipient.
	read := replayer.bank.Read
	replayer.bank.Read = func(ctx context.Context, keys []solana.PublicKey) ([]*accounts.Account, error) {
		for _, key := range keys {
			if key == recipient {
				rpc.SetHistoryRecoveryPending(true)
				rpc.SetHistoryRecoveryPending(false)
			}
		}
		return read(ctx, keys)
	}
	dropped, failure := call([]string{fund, spend}, map[string]any{"slot": 100})
	require.Contains(t, failure, errHistoryRecovering.Error())
	require.Empty(t, dropped.Value.Results)

	// Bound sequence length, account address count, and reject invalid requested account addresses.
	tooMany := make([]string, maxSimulateTransactions+1)
	for i := range tooMany {
		tooMany[i] = fund
	}
	_, failure = call(tooMany, map[string]any{"slot": 100})
	require.Contains(t, failure, "at most")
	tooManyAddrs := make([]string, maxSimulateAccountAddresses+1)
	for i := range tooManyAddrs {
		tooManyAddrs[i] = payer.PublicKey().String()
	}
	_, failure = call([]string{fund}, map[string]any{"slot": 100, "accounts": map[string]any{"addresses": tooManyAddrs}})
	require.Contains(t, failure, "Too many accounts provided")
	_, failure = call([]string{fund}, map[string]any{"slot": 100, "accounts": map[string]any{"addresses": []string{"not-a-pubkey"}}})
	require.Contains(t, failure, "invalid account address")

	// Repeating a large account key in accounts.addresses must fail cleanly before OOM.
	bigKey := solana.PublicKey{42}
	bigAcct := &accounts.Account{Key: bigKey, Lamports: 1, Data: make([]byte, 10<<20)}
	dups := make([]string, 10)
	for i := range dups {
		dups[i] = bigKey.String()
	}
	_, _, renderErr := renderRequestedAccounts(
		simulateTransactionConfig{accounts: &simulateAccountsConfig{addresses: dups, encoding: "base64"}},
		nil,
		&simulationAccounts{
			bank:     &replay.ChainTipSnapshot{Slot: 100},
			accounts: map[solana.PublicKey]*accounts.Account{bigKey: bigAcct},
		},
		100,
	)
	var invalid *InvalidParamsError
	require.ErrorAs(t, renderErr, &invalid)
	require.Contains(t, invalid.Message, "exceeds")
}
