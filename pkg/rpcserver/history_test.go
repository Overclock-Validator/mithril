package rpcserver

import (
	"context"
	"encoding/binary"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/rpcdb"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/watch"
	"github.com/gagliardetto/solana-go"
	solanarpc "github.com/gagliardetto/solana-go/rpc"
	"github.com/stretchr/testify/require"
)

func historyTx(t *testing.T, payer, to solana.PublicKey, sigByte byte) *solana.Transaction {
	t.Helper()
	ix := solana.NewInstruction(solana.SystemProgramID, solana.AccountMetaSlice{
		solana.Meta(payer).WRITE().SIGNER(), solana.Meta(to).WRITE(),
	}, []byte{2, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0})
	tx, err := solana.NewTransaction([]solana.Instruction{ix}, solana.Hash{9}, solana.TransactionPayer(payer))
	require.NoError(t, err)
	tx.Signatures = []solana.Signature{{sigByte, 1}}
	return tx
}

func enableTestWallet(t *testing.T, server *RpcServer, wallet solana.PublicKey) string {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, server.EnableHistory(dir, solana.Hash{1}, []solana.PublicKey{wallet}, 0))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		joined, err := server.Shutdown(ctx)
		require.NoError(t, err)
		require.True(t, joined)
	})
	return dir
}

func TestWalletHistoryWaitsForCapture(t *testing.T) {
	server, client, _ := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32})
	store, err := rpcdb.Open(t.TempDir(), solana.Hash{1})
	require.NoError(t, err)
	wallet := solana.PublicKey{1}
	ix := rpcindex.New(store, watch.NewRegistry())
	ix.Registry().AddKeys(watch.Key{Key: wallet, Kind: watch.Wallet})
	server.history = ix
	done := make(chan struct{})
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	tx := historyTx(t, wallet, solana.PublicKey{2}, 5)
	ix.CompletedBlock(10, solana.Hash{10}, &b.Block{Slot: 10, Transactions: []*solana.Transaction{tx}},
		[]*rpcindex.Captured{{Signature: tx.Signatures[0], Keys: tx.Message.AccountKeys}}, nil)
	server.BankViews().PublishProcessed(testView(t, 10, 10))
	server.BankViews().MarkFinalized(10)
	_, err = client.GetSignaturesForAddress(t.Context(), wallet)
	require.ErrorContains(t, err, "not available")

	go func() { defer close(done); ix.Run(t.Context()) }()
	t.Cleanup(func() { <-done })
	got, err := client.GetSignaturesForAddress(t.Context(), wallet)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, tx.Signatures[0], got[0].Signature)
	// The store can advance before the selected bank or pending list does.
	future := solana.Signature{8}
	prev := ix.Pending(wallet, 10)[0]
	overlap := store.NewBatch()
	require.NoError(t, overlap.PutTransaction(prev))
	require.NoError(t, overlap.PutTransaction(&rpcdb.TxRecord{Signature: future, Slot: 11, Addresses: []solana.PublicKey{wallet}}))
	require.NoError(t, overlap.Commit())
	one := 1
	for _, opts := range []*solanarpc.GetSignaturesForAddressOpts{{Before: future, Limit: &one}, {Until: future, Limit: &one}} {
		rows, err := client.GetSignaturesForAddressWithOpts(t.Context(), wallet, opts)
		require.NoError(t, err)
		if opts.Before == future {
			require.Equal(t, got, rows)
		} else {
			require.Empty(t, rows)
		}
	}
	_, err = client.GetSignaturesForAddressWithOpts(t.Context(), wallet, &solanarpc.GetSignaturesForAddressOpts{
		Until: solana.Signature{9}, Limit: &one,
	})
	require.ErrorContains(t, err, "signature is not indexed")
	ix.Finalized(10)
	ix.Sync()
	row, ok, err := store.Transaction(tx.Signatures[0])
	require.NoError(t, err)
	require.True(t, ok)
	row.Flags |= rpcdb.Failed
	batch := store.NewBatch()
	require.NoError(t, batch.PutTransaction(row))
	require.NoError(t, batch.Commit())
	_, err = client.GetSignaturesForAddress(t.Context(), wallet)
	require.ErrorContains(t, err, "not available", "a failed transaction without its error must not look successful")
}

func TestHistoryMethodsServeWatchedWallet(t *testing.T) {
	server, client, _ := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32, LeaderScheduleSlotOffset: 32})
	wallet, other := solana.PublicKey{1}, solana.PublicKey{2}
	dir := enableTestWallet(t, server, wallet)
	ix := server.RPCIndexer()
	views := server.BankViews()

	sent := historyTx(t, wallet, other, 1)
	for i, key := range []solana.PublicKey{
		solana.MemoProgramIDV1, solana.MemoProgramID,
		solana.MustPublicKeyFromBase58("Memo4c2pN8afCj432Lb7RMVKi9PbQnnW7ewFFaV3oAH"),
	} {
		sent.Message.Instructions = append(sent.Message.Instructions, solana.CompiledInstruction{
			ProgramIDIndex: uint16(len(sent.Message.AccountKeys)), Data: []solana.Base58{[]byte("a"), []byte("€"), {255}}[i],
		})
		sent.Message.AccountKeys = append(sent.Message.AccountKeys, key)
		sent.Message.Header.NumReadonlyUnsignedAccounts++
	}
	failed := historyTx(t, other, wallet, 2)
	recent := historyTx(t, wallet, other, 3)
	capture := func(tx *solana.Transaction) *rpcindex.Captured {
		return &rpcindex.Captured{Signature: tx.Signatures[0], Keys: tx.Message.AccountKeys, Fee: 5000,
			PreBalances: []uint64{10, 0, 1}, PostBalances: []uint64{4, 1, 1}}
	}
	failedCapture := capture(failed)
	failedCapture.Err = errSentinel{}
	failedCapture.ErrJSON = []byte(`{"InstructionError":[0,{"Custom":1}]}`)

	views.PublishProcessed(testView(t, 20, 20))
	ix.CompletedBlock(20, solana.Hash{20}, &b.Block{Slot: 20, UnixTimestamp: 1_700_000_000, Transactions: []*solana.Transaction{sent, failed}}, []*rpcindex.Captured{capture(sent), failedCapture}, nil)
	views.PublishProcessed(testView(t, 21, 21))
	ix.CompletedBlock(21, solana.Hash{21}, &b.Block{Slot: 21, Transactions: []*solana.Transaction{recent}}, []*rpcindex.Captured{capture(recent)}, nil)
	views.MarkFinalized(20)
	ix.Finalized(20)
	views.MarkNotarized(21, solana.Hash{21, 1})
	ix.Sync()

	ctx := t.Context()
	confirmed, err := client.GetSignaturesForAddressWithOpts(ctx, wallet, &solanarpc.GetSignaturesForAddressOpts{Commitment: solanarpc.CommitmentConfirmed})
	require.NoError(t, err)
	require.Len(t, confirmed, 2, "notarization must not expose slot 21 as confirmed")
	notarized, err := client.GetSignaturesForAddressWithOpts(ctx, wallet, &solanarpc.GetSignaturesForAddressOpts{Commitment: "notarized"})
	require.NoError(t, err)
	require.Len(t, notarized, 3)
	require.Equal(t, recent.Signatures[0], notarized[0].Signature)
	require.Equal(t, solanarpc.ConfirmationStatusProcessed, notarized[0].ConfirmationStatus)
	require.Equal(t, failed.Signatures[0], confirmed[0].Signature)
	require.NotNil(t, confirmed[0].Err)
	require.Nil(t, confirmed[0].Memo)
	require.NotNil(t, confirmed[1].Memo)
	require.Equal(t, "[1] a; [3] €; [1] (unparseable)", *confirmed[1].Memo)
	require.Equal(t, solanarpc.ConfirmationStatusFinalized, confirmed[1].ConfirmationStatus)
	require.EqualValues(t, 1_700_000_000, *confirmed[1].BlockTime)

	final, err := client.GetSignaturesForAddress(ctx, wallet)
	require.NoError(t, err)
	require.Len(t, final, 2, "finalized commitment excludes slot 21")
	for _, limit := range []int{0, 1001} {
		var rows []SignatureForAddress
		err = client.RPCCallForInto(ctx, &rows, "getSignaturesForAddress", []any{wallet.String(), map[string]int{"limit": limit}})
		require.ErrorContains(t, err, "Invalid limit")
	}
	var rows []SignatureForAddress
	err = client.RPCCallForInto(ctx, &rows, "getSignaturesForAddress", []any{wallet.String(), map[string]int{"minContextSlot": 21}})
	require.ErrorContains(t, err, "-32016")

	before := failed.Signatures[0]
	page, err := client.GetSignaturesForAddressWithOpts(ctx, wallet, &solanarpc.GetSignaturesForAddressOpts{Commitment: solanarpc.CommitmentConfirmed, Before: before})
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, sent.Signatures[0], page[0].Signature)

	page, err = client.GetSignaturesForAddressWithOpts(ctx, wallet, &solanarpc.GetSignaturesForAddressOpts{
		Commitment: "notarized", Before: recent.Signatures[0], Until: recent.Signatures[0],
	})
	require.NoError(t, err)
	require.Empty(t, page)

	// A flush commits rows before removing them from the pending set.
	overlap := ix.Store().NewBatch()
	require.NoError(t, overlap.PutTransaction(ix.Pending(wallet, 21)[0]))
	require.NoError(t, overlap.Commit())
	one := 1
	page, err = client.GetSignaturesForAddressWithOpts(ctx, wallet, &solanarpc.GetSignaturesForAddressOpts{
		Commitment: "notarized", Before: recent.Signatures[0], Limit: &one,
	})
	require.NoError(t, err)
	require.Len(t, page, 1)
	require.Equal(t, failed.Signatures[0], page[0].Signature)

	// The background index may advance while a request still sees bank 20.
	ix.Finalized(21)
	ix.Sync()
	indexed, err := client.GetSignaturesForAddressWithOpts(ctx, wallet, &solanarpc.GetSignaturesForAddressOpts{Limit: &one})
	require.NoError(t, err)
	require.Len(t, indexed, 1)
	require.Equal(t, failed.Signatures[0], indexed[0].Signature)
	server.SetHistoryRecoveryPending(true)
	_, err = client.GetSignaturesForAddress(ctx, wallet)
	require.ErrorContains(t, err, "recovery")
	server.SetHistoryRecoveryPending(false)

	_, err = client.GetSignaturesForAddress(ctx, solana.PublicKey{3})
	require.Error(t, err, "unwatched addresses are refused")

	joined, err := server.Shutdown(ctx)
	require.NoError(t, err)
	require.True(t, joined)
	store, err := rpcdb.Open(dir, solana.Hash{1})
	require.NoError(t, err)
	defer store.Close()
	entries, err := store.SignaturesForAddress(wallet, nil, nil, 10, ^uint64(0))
	require.NoError(t, err)
	require.Len(t, entries, 3)
}

func TestWalletHistoryRejectsFullRegistryOnReopen(t *testing.T) {
	defer func(max int) { watch.MaxKeys = max }(watch.MaxKeys)
	watch.MaxKeys = 1
	dir := t.TempDir()
	open := func(key byte) error {
		s := &RpcServer{}
		if err := s.EnableHistory(dir, solana.Hash{1}, []solana.PublicKey{{key}}, 0); err != nil {
			return err
		}
		_, err := s.Shutdown(t.Context())
		return err
	}
	require.NoError(t, open(1))
	require.ErrorContains(t, open(2), "watch limit")
	require.NoError(t, open(1))
}

func TestWalletHistoryRechecksRestoredRoot(t *testing.T) {
	dir := t.TempDir()
	wallet, other := solana.PublicKey{1}, solana.PublicKey{2}
	open := func(root uint64) *RpcServer {
		s := &RpcServer{}
		require.NoError(t, s.EnableHistory(dir, solana.Hash{1}, []solana.PublicKey{wallet}, root))
		t.Cleanup(func() {
			joined, err := s.Shutdown(context.Background())
			require.NoError(t, err)
			require.True(t, joined)
		})
		s.RPCIndexer().Sync()
		return s
	}
	old := open(10)
	ix := old.RPCIndexer()
	tx := historyTx(t, wallet, other, 11)
	ix.CompletedBlock(11, solana.Hash{11}, &b.Block{Slot: 11, Transactions: []*solana.Transaction{tx}},
		[]*rpcindex.Captured{{Signature: tx.Signatures[0], Keys: tx.Message.AccountKeys}}, nil)
	// The watermark bank itself has no watched activity.
	ix.CompletedBlock(12, solana.Hash{12}, nil, nil, nil)
	ix.Finalized(12)
	ix.Sync()
	read := func(s *RpcServer) ([]SignatureForAddress, error) {
		return s.signaturesForAddress(t.Context(), wallet, nil, nil, 10, 12)
	}
	got, err := read(old)
	require.NoError(t, err, "live finality may run ahead of the last fold")
	require.Len(t, got, 1)
	_, err = old.Shutdown(t.Context())
	require.NoError(t, err)

	s := open(10)
	ix = s.RPCIndexer()
	_, err = read(s)
	require.ErrorAs(t, err, new(*transactionHistoryNotAvailableError))
	ix.CompletedBlock(12, solana.Hash{12}, nil, nil, nil)
	ix.Finalized(12)
	ix.Sync()
	got, err = read(s)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, tx.Signatures[0].String(), got[0].Signature)

	// A replacement chain with no watched transactions must not resurrect
	// the old signature when it reaches the same height, even after restart.
	ix.BeginReplay(10)
	ix.CompletedBlock(12, solana.Hash{99}, nil, nil, nil)
	ix.Finalized(12)
	ix.Sync()
	_, err = read(s)
	require.ErrorAs(t, err, new(*transactionHistoryNotAvailableError))
	_, err = s.Shutdown(t.Context())
	require.NoError(t, err)
	_, err = read(open(13))
	require.ErrorAs(t, err, new(*transactionHistoryNotAvailableError))

	// A durable bank can also get ahead of the last persisted wallet rows.
	dir = t.TempDir()
	s = open(10)
	// A token scan can precede the first finalized row. Its marker is
	// not the slot where the wallet itself was registered.
	batch := s.RPCIndexer().Store().NewBatch()
	require.NoError(t, batch.PutWatch(0, other, uint8(watch.TokenAccount), 0))
	require.NoError(t, batch.Commit())
	_, err = s.Shutdown(t.Context())
	require.NoError(t, err)
	s = open(10)
	ix = s.RPCIndexer()
	ix.CompletedBlock(11, solana.Hash{11}, nil, nil, nil)
	ix.Finalized(11)
	ix.CompletedBlock(12, solana.Hash{12}, &b.Block{Slot: 12, Transactions: []*solana.Transaction{tx}},
		[]*rpcindex.Captured{{Signature: tx.Signatures[0], Keys: tx.Message.AccountKeys}}, nil)
	ix.Sync()
	got, err = read(s)
	require.NoError(t, err)
	require.Len(t, got, 1)
	_, err = s.Shutdown(t.Context())
	require.NoError(t, err)
	_, err = read(open(12))
	require.ErrorAs(t, err, new(*transactionHistoryNotAvailableError))

	// An old token discovery could overwrite the only explicit wallet.
	dir = t.TempDir()
	s = open(10)
	batch = s.RPCIndexer().Store().NewBatch()
	require.NoError(t, batch.PutWatch(0, wallet, uint8(watch.TokenAccount), 0))
	require.NoError(t, batch.Commit())
	_, err = s.Shutdown(t.Context())
	require.NoError(t, err)
	_, err = read(open(12))
	require.ErrorAs(t, err, new(*transactionHistoryNotAvailableError))
}

type errSentinel struct{}

func (errSentinel) Error() string { return "custom" }

func TestTokenBalanceAndSupply(t *testing.T) {
	server, client, accts := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32, LeaderScheduleSlotOffset: 32})
	mint, tokenAcct, owner := solana.PublicKey{5}, solana.PublicKey{6}, solana.PublicKey{7, 13: 1}
	accts.durable[mint] = simulationMint(mint, rpcindex.SPLTokenProgram, 6)
	binary.LittleEndian.PutUint64(accts.durable[mint].Data[36:44], 2_500_000)
	accts.durable[tokenAcct] = splAccount(tokenAcct, mint, owner, 1_500_000)
	mismatch, native := solana.PublicKey{8}, solana.PublicKey{9}
	accts.durable[mismatch] = splAccount(mismatch, mint, owner, 1)
	accts.durable[mismatch].Owner = rpcindex.Token2022Program
	accts.durable[native] = splAccount(native, solana.WrappedSol, owner, 1)
	extended := solana.PublicKey{10}
	accts.durable[extended] = simulationMint(extended, rpcindex.Token2022Program, 20)
	accts.durable[extended].Data = append(accts.durable[extended].Data, make([]byte, 84)...)
	accts.durable[extended].Data[165] = 1
	binary.LittleEndian.PutUint64(accts.durable[extended].Data[36:], 1)
	server.BankViews().PublishProcessed(testView(t, 30, 30))

	balance, err := client.GetTokenAccountBalance(t.Context(), tokenAcct, solanarpc.CommitmentProcessed)
	require.NoError(t, err)
	require.Equal(t, "1500000", balance.Value.Amount)
	require.Equal(t, "1.5", balance.Value.UiAmountString)
	require.EqualValues(t, 6, balance.Value.Decimals)

	supply, err := client.GetTokenSupply(t.Context(), mint, solanarpc.CommitmentProcessed)
	require.NoError(t, err)
	require.Equal(t, "2500000", supply.Value.Amount)
	require.EqualValues(t, 30, supply.Context.Slot)

	_, err = client.GetTokenAccountBalance(t.Context(), mint, solanarpc.CommitmentProcessed)
	require.Error(t, err, "a mint is not a token account")
	_, err = client.GetTokenSupply(t.Context(), tokenAcct, solanarpc.CommitmentProcessed)
	require.Error(t, err, "the owner's byte at offset 45 does not make a token account a mint")

	_, err = client.GetTokenAccountBalance(t.Context(), mismatch, solanarpc.CommitmentProcessed)
	require.Error(t, err, "token and mint must belong to the same program")
	wrapped, err := client.GetTokenAccountBalance(t.Context(), native, solanarpc.CommitmentProcessed)
	require.NoError(t, err)
	require.EqualValues(t, 9, wrapped.Value.Decimals)
	extendedSupply, err := client.GetTokenSupply(t.Context(), extended, solanarpc.CommitmentProcessed)
	require.NoError(t, err)
	require.Nil(t, extendedSupply.Value.UiAmount)
	require.Equal(t, "0.00000000000000000001", extendedSupply.Value.UiAmountString)

	// A 10% continuous rate for one year changes the display, not the supply.
	interest := simulationMint(extended, rpcindex.Token2022Program, 2)
	interest.Data = append(interest.Data, make([]byte, 84)...)
	interest.Data[165] = 1
	interest.Data = append(interest.Data, 10, 0, 52, 0) // InterestBearingConfig
	interest.Data = append(interest.Data, make([]byte, 52)...)
	binary.LittleEndian.PutUint64(interest.Data[36:], 10_000)
	binary.LittleEndian.PutUint16(interest.Data[170+50:], 1_000)
	clock := sealevel.SysvarClock{Slot: 31, UnixTimestamp: 31_556_736}
	accts.ws.Add(31, []*accounts.Account{interest, {Key: sealevel.SysvarClockAddr, Lamports: 1, Data: clock.MustMarshal()}})
	server.BankViews().PublishProcessed(testView(t, 31, 31))
	bearing, err := client.GetTokenSupply(t.Context(), extended, solanarpc.CommitmentProcessed)
	require.NoError(t, err)
	require.Equal(t, "10000", bearing.Value.Amount)
	require.Equal(t, "110.52", bearing.Value.UiAmountString)
	server.BankViews().PublishProcessed(testView(t, 32, 32))
	_, err = client.GetTokenSupply(t.Context(), extended, solanarpc.CommitmentProcessed)
	require.ErrorContains(t, err, "Node is unhealthy", "do not reuse another bank's clock")
}

func TestGetTokenAccountsByOwnerFromDiscoveries(t *testing.T) {
	server, client, accts := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32, LeaderScheduleSlotOffset: 32})
	wallet, mint := solana.PublicKey{1}, solana.PublicKey{5}
	enableTestWallet(t, server, wallet)
	ix := server.RPCIndexer()
	views := server.BankViews()

	mintData := make([]byte, 82)
	mintData[44], mintData[45] = 6, 1
	accts.durable[mint] = &accounts.Account{Key: mint, Lamports: 1, Owner: [32]byte(rpcindex.SPLTokenProgram), Data: mintData}
	held, gone := solana.PublicKey{10}, solana.PublicKey{11}
	for _, k := range []solana.PublicKey{held, gone} {
		data := make([]byte, 165)
		copy(data[0:32], mint[:])
		copy(data[32:64], wallet[:])
		binary.LittleEndian.PutUint64(data[64:72], 2_000_000)
		data[72], data[129] = 1, 1
		copy(data[76:108], gone[:])
		binary.LittleEndian.PutUint64(data[121:129], 500_000)
		copy(data[133:165], wallet[:])
		data[108] = 1
		accts.durable[k] = &accounts.Account{Key: k, Lamports: 2_039_280, Owner: [32]byte(rpcindex.SPLTokenProgram), Data: data}
	}
	views.PublishProcessed(testView(t, 40, 40))
	ix.CompletedBlock(40, solana.Hash{40}, &b.Block{Slot: 40}, nil, []rpcindex.TokenAccountChange{
		{Owner: wallet, Mint: mint, Account: held, Program: rpcindex.SPLTokenProgram},
		{Owner: wallet, Mint: mint, Account: gone, Program: rpcindex.SPLTokenProgram},
	})
	// gone is closed in slot 41.
	views.PublishProcessed(testView(t, 41, 41))
	accts.ws.Add(41, []*accounts.Account{{Key: gone}})
	ix.CompletedBlock(41, solana.Hash{41}, &b.Block{Slot: 41}, nil, []rpcindex.TokenAccountChange{{Account: gone, Closed: true}})
	views.MarkFinalized(41)
	ix.Finalized(41)
	ix.Sync()

	ctx := t.Context()
	_, err := client.GetTokenAccountsByOwner(ctx, wallet, &solanarpc.GetTokenAccountsConfig{Mint: &mint}, &solanarpc.GetTokenAccountsOpts{Commitment: solanarpc.CommitmentFinalized})
	require.Error(t, err, "without allowPartial the node refuses an incomplete enumeration")

	var resp struct {
		Result GetTokenAccountsByOwnerResp `json:"result"`
		Error  any                         `json:"error"`
	}
	url := newViewServerEndpoint(t, server)
	callJSONRPC(t, url, `{"jsonrpc":"2.0","id":1,"method":"getTokenAccountsByOwner","params":["`+wallet.String()+`",{"mint":"`+mint.String()+`"},{"encoding":"jsonParsed","allowPartial":true}]}`, &resp)
	require.Nil(t, resp.Error)
	require.EqualValues(t, 41, resp.Result.Context.Slot)
	require.Len(t, resp.Result.Value, 1, "the closed account is gone")
	require.Equal(t, held.String(), resp.Result.Value[0].Pubkey)
	parsed := resp.Result.Value[0].Account.(map[string]any)["data"].(map[string]any)["parsed"].(map[string]any)["info"].(map[string]any)
	require.Equal(t, "2", parsed["tokenAmount"].(map[string]any)["uiAmountString"])
	require.Equal(t, gone.String(), parsed["delegate"])
	require.Equal(t, "0.5", parsed["delegatedAmount"].(map[string]any)["uiAmountString"])
	require.Equal(t, wallet.String(), parsed["closeAuthority"])
	require.NotContains(t, parsed, "rentExemptReserve")

	rows, err := ix.Store().TokenAccounts(wallet)
	require.NoError(t, err)
	require.Len(t, rows, 1, "finalization persisted the creation and the close")
}

func newViewServerEndpoint(t *testing.T, server *RpcServer) string {
	t.Helper()
	endpoint := httptest.NewServer(server)
	t.Cleanup(endpoint.Close)
	return endpoint.URL
}
