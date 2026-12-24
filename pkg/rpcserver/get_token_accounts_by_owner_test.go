package rpcserver

import (
	"encoding/base64"
	"encoding/binary"
	"math"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/rpcdb"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/watch"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestGetTokenAccountsByOwnerHandoff(t *testing.T) {
	server, client, accts := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32})
	store, err := rpcdb.Open(t.TempDir(), solana.Hash{1})
	require.NoError(t, err)
	ix := rpcindex.New(store, watch.NewRegistry())
	server.history = ix
	done := make(chan struct{})
	go func() { defer close(done); ix.Run(t.Context()) }()
	t.Cleanup(func() { <-done; require.NoError(t, store.Close()) })

	wallet, mint, key := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{3}
	accts.durable[key] = splAccount(key, mint, wallet, 15)
	change := rpcindex.TokenAccountChange{Owner: wallet, Mint: mint, Account: key, Program: rpcindex.SPLTokenProgram}
	old, closed, fresh := change, change, change
	old.Account, closed.Account, fresh.Account = solana.PublicKey{4}, solana.PublicKey{5}, solana.PublicKey{6}
	ix.CompletedBlock(9, solana.Hash{9}, nil, nil, []rpcindex.TokenAccountChange{change, old, closed})
	ix.Finalized(9)
	ix.CompletedBlock(10, solana.Hash{10}, nil, nil, []rpcindex.TokenAccountChange{change, fresh})
	ix.Sync()
	accts.durable[old.Account] = splAccount(old.Account, mint, solana.PublicKey{7}, 1)
	accts.durable[closed.Account] = &accounts.Account{Key: closed.Account}
	server.BankViews().PublishProcessed(testView(t, 10, 10))
	server.BankViews().MarkFinalized(10)
	filter := map[string]any{"programId": rpcindex.SPLTokenProgram.String()}
	config := map[string]any{"encoding": "jsonParsed", "allowPartial": true}
	list := func() (GetTokenAccountsByOwnerResp, error) {
		var resp GetTokenAccountsByOwnerResp
		err := client.RPCCallForInto(t.Context(), &resp, "getTokenAccountsByOwner", []any{wallet.String(), filter, config})
		return resp, err
	}
	filter["mint"] = nil
	_, err = list()
	require.ErrorContains(t, err, "exactly one")
	delete(filter, "mint")
	config["minContextSlot"] = ^uint64(0)
	_, err = list()
	require.ErrorContains(t, err, "Minimum context slot")
	delete(config, "minContextSlot")
	parsed, err := list()
	require.NoError(t, err)
	require.Empty(t, parsed.Value, "jsonParsed omits undecodable token accounts")
	filter = map[string]any{"mint": mint.String()}
	config["encoding"] = "base64"
	_, err = list()
	require.ErrorContains(t, err, "could not find mint")
	filter = map[string]any{"programId": rpcindex.SPLTokenProgram.String()}
	pending, err := list()
	require.NoError(t, err)
	require.Len(t, pending.Value, 1)
	expected := []any{base64.StdEncoding.EncodeToString(accts.durable[key].Data), "base64"}
	require.Equal(t, expected, pending.Value[0].Account.(map[string]any)["data"], "no mint: do not invent decimals")
	// Flush while the durable iterator still sees only slot 9. Reading
	// pending after that iterator would lose fresh; change appears in both.
	flushed := false
	ctx := &blocksReadContext{Context: t.Context(), action: func() {
		ix.Finalized(10)
		ix.Sync()
		flushed = true
	}}
	keys, err := server.tokenAccountCandidates(ctx, wallet, 10, true)
	require.NoError(t, err)
	require.True(t, flushed)
	require.Equal(t, []solana.PublicKey{key, old.Account, closed.Account, fresh.Account}, keys)
	durable, err := list()
	require.NoError(t, err)
	require.Equal(t, pending, durable)

	// A newer finalized transfer has removed this row. The older bank must
	// not report an empty wallet just because its index has moved ahead.
	change.Owner = solana.PublicKey{4}
	ix.CompletedBlock(11, solana.Hash{11}, nil, nil, []rpcindex.TokenAccountChange{change})
	ix.Finalized(11)
	ix.Sync()
	_, err = list()
	require.ErrorContains(t, err, "Node is unhealthy")
}

func scaledTokenMint(mint solana.PublicKey, decimals uint8, factor float64, at uint64, next float64) *accounts.Account {
	a := simulationMint(mint, rpcindex.Token2022Program, decimals)
	a.Data = append(a.Data, make([]byte, 84)...)
	a.Data[165] = 1
	a.Data = append(a.Data, 25, 0, 56, 0) // ScaledUiAmountConfig
	a.Data = append(a.Data, make([]byte, 32)...)
	a.Data = binary.LittleEndian.AppendUint64(a.Data, math.Float64bits(factor))
	a.Data = binary.LittleEndian.AppendUint64(a.Data, at)
	a.Data = binary.LittleEndian.AppendUint64(a.Data, math.Float64bits(next))
	return a
}

func TestTokenAccountsByDelegateAndOwnerAtSelectedBank(t *testing.T) {
	server, client, accts := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32})
	owner, delegate := solana.PublicKey{1}, solana.PublicKey{2}
	mint, extended := solana.PublicKey{3}, solana.PublicKey{4}
	index := enableAccountIndex(t, server, "delegate:"+delegate.String(), "mint:"+mint.String())
	approve := func(a *accounts.Account) {
		a.Data[72] = 1
		copy(a.Data[76:108], delegate[:])
		binary.LittleEndian.PutUint64(a.Data[121:], 1)
	}
	spl := splAccount(solana.PublicKey{5}, mint, owner, 25)
	approve(spl)
	token := splAccount(solana.PublicKey{6}, extended, owner, ^uint64(0))
	token.Owner = rpcindex.Token2022Program
	token.Data = append(token.Data, 2, 7, 0, 0, 0) // account with immutable owner
	token.Data[108] = 2
	approve(token)
	t22Mint := simulationMint(extended, rpcindex.Token2022Program, 20)
	t22Mint.Data = append(t22Mint.Data, make([]byte, 84)...)
	t22Mint.Data[165] = 1
	publish := func(slot uint64, changed ...*accounts.Account) {
		index.Add(changed)
		accts.ws.Add(slot, changed)
		server.BankViews().PublishProcessed(testView(t, slot, slot))
	}
	other := solana.PublicKey{7}
	shared := splAccount(solana.PublicKey{8}, mint, other, 10)
	approve(shared)
	copy(shared.Data[76:108], other[:])
	publish(10, spl, shared, token, t22Mint, simulationMint(mint, rpcindex.SPLTokenProgram, 1))
	server.BankViews().MarkFinalized(10)

	byProgram := map[string]string{"programId": rpcindex.SPLTokenProgram.String()}
	byMint := map[string]string{"mint": extended.String()}
	conf := map[string]any{"encoding": "jsonParsed"}
	list := func(filter map[string]string) (KeyedAccountsResp, error) {
		var out KeyedAccountsResp
		err := client.RPCCallForInto(t.Context(), &out, "getTokenAccountsByDelegate", []any{delegate.String(), filter, conf})
		return out, err
	}
	// Delegate queries are not restricted to a watched wallet.
	out, err := list(byProgram)
	require.NoError(t, err)
	require.Len(t, out.Value, 1)
	require.Equal(t, spl.Key.String(), out.Value[0].Pubkey)
	_, err = list(map[string]string{"mint": extended.String(), "programId": rpcindex.Token2022Program.String()})
	require.ErrorContains(t, err, "exactly one")
	_, err = list(map[string]string{"programId": solana.SystemProgramID.String()})
	require.ErrorContains(t, err, "unrecognized")
	conf["allowPartial"] = true
	_, err = list(byMint)
	require.ErrorContains(t, err, "owner queries only")
	delete(conf, "allowPartial")

	// A later bank revokes the delegate but leaves its bytes in the account.
	// Its different mint precision must not leak into finalized results.
	revoked := spl.Clone()
	revoked.Data[72] = 0
	current := token.Clone()
	binary.LittleEndian.PutUint64(current.Data[64:], 1_250_000)
	clock := sealevel.SysvarClock{Slot: 11, UnixTimestamp: 99}
	moved := shared.Clone()
	copy(moved.Data[32:64], owner[:])
	moved.Data[72] = 0
	publish(11, revoked, moved, current, scaledTokenMint(extended, 6, 2, 100, 3),
		&accounts.Account{Key: sealevel.SysvarClockAddr, Lamports: 1, Data: clock.MustMarshal()})
	// Only the mint is indexed for this address. Its old authority still
	// applies on the finalized bank, but not on the processed bank.
	for _, method := range []string{"getTokenAccountsByOwner", "getTokenAccountsByDelegate"} {
		for _, level := range []string{"finalized", "processed"} {
			var rows KeyedAccountsResp
			require.NoError(t, client.RPCCallForInto(t.Context(), &rows, method, []any{
				other.String(), map[string]string{"mint": mint.String()}, map[string]string{"commitment": level, "encoding": "base64"},
			}))
			if level == "finalized" {
				require.Len(t, rows.Value, 1)
				require.Equal(t, shared.Key.String(), rows.Value[0].Pubkey)
			} else {
				require.Empty(t, rows.Value)
			}
		}
	}
	final, err := list(byMint)
	require.NoError(t, err)
	require.EqualValues(t, 10, final.Context.Slot)
	require.Len(t, final.Value, 1)
	data := final.Value[0].Account.(map[string]any)["data"].(map[string]any)
	require.Equal(t, "spl-token-2022", data["program"])
	info := data["parsed"].(map[string]any)["info"].(map[string]any)
	require.Equal(t, "frozen", info["state"])
	require.Equal(t, owner.String(), info["owner"])
	require.Equal(t, delegate.String(), info["delegate"])
	amount := info["tokenAmount"].(map[string]any)
	require.Equal(t, "18446744073709551615", amount["amount"])
	require.Nil(t, amount["uiAmount"])
	require.Equal(t, "0.18446744073709551615", amount["uiAmountString"])
	require.Equal(t, "0.00000000000000000001", info["delegatedAmount"].(map[string]any)["uiAmountString"])

	enableTestWallet(t, server, owner)
	ix := server.RPCIndexer()
	ix.CompletedBlock(10, solana.Hash{10}, nil, nil, []rpcindex.TokenAccountChange{
		{Owner: owner, Mint: extended, Account: token.Key, Program: rpcindex.Token2022Program},
	})
	var owned KeyedAccountsResp
	err = client.RPCCallForInto(t.Context(), &owned, "getTokenAccountsByOwner", []any{owner.String(), byMint, map[string]any{"encoding": "jsonParsed", "allowPartial": true}})
	require.NoError(t, err)
	require.Equal(t, final, owned)
	// An unrelated wallet index cannot displace a complete mint selection.
	require.NoError(t, client.RPCCallForInto(t.Context(), &owned, "getTokenAccountsByOwner", []any{
		other.String(), map[string]string{"mint": mint.String()}, map[string]any{"allowPartial": true, "encoding": "base64"},
	}))
	require.Len(t, owned.Value, 1)
	require.Equal(t, shared.Key.String(), owned.Value[0].Pubkey)
	// Register without scheduling enumeration so this pending state is deterministic.
	ix.Registry().AddKeys(watch.Key{Key: other, Kind: watch.Wallet})
	var pending KeyedAccountsResp
	require.NoError(t, client.RPCCallForInto(t.Context(), &pending, "getTokenAccountsByOwner", []any{
		other.String(), map[string]string{"mint": mint.String()}, map[string]any{"encoding": "base64"},
	}))
	require.Equal(t, owned, pending)

	conf["commitment"] = "processed"
	out, err = list(byProgram)
	require.NoError(t, err)
	require.Empty(t, out.Value)
	byToken2022 := map[string]string{"programId": rpcindex.Token2022Program.String()}
	out, err = list(byToken2022)
	require.NoError(t, err)
	require.EqualValues(t, 11, out.Context.Slot)
	require.Len(t, out.Value, 1)
	data = out.Value[0].Account.(map[string]any)["data"].(map[string]any)
	info = data["parsed"].(map[string]any)["info"].(map[string]any)
	amount = info["tokenAmount"].(map[string]any)
	require.Equal(t, "1250000", amount["amount"])
	require.Equal(t, "2.5", amount["uiAmountString"], "the selected bank is before the new multiplier")
	require.Equal(t, "0.000002", info["delegatedAmount"].(map[string]any)["uiAmountString"])

	badMint := simulationMint(extended, rpcindex.Token2022Program, 6)
	badMint.Data[46] = 2 // invalid freeze authority option
	publish(12, badMint)
	_, err = list(byMint)
	require.ErrorContains(t, err, "mint could not be unpacked")
	out, err = list(byToken2022)
	require.NoError(t, err)
	require.Empty(t, out.Value)

	publish(13, simulationMint(extended, rpcindex.SPLTokenProgram, 6))
	for _, filter := range []map[string]string{byMint, byToken2022} {
		out, err = list(filter)
		require.NoError(t, err)
		require.Empty(t, out.Value, "an otherwise valid mint from the other token program is not a match")
	}

	// Binary slices need neither the bank's Clock nor a display conversion.
	conf["encoding"] = "base64"
	conf["dataSlice"] = map[string]int{"offset": 64, "length": 8}
	publish(14, scaledTokenMint(extended, 6, 2, 100, 3))
	out, err = list(byMint)
	require.NoError(t, err)
	require.Len(t, out.Value, 1)
	require.Equal(t, []any{base64.StdEncoding.EncodeToString(current.Data[64:72]), "base64"}, out.Value[0].Account.(map[string]any)["data"])

	for i, mutate := range []func(*accounts.Account){
		func(a *accounts.Account) { a.Data[73] = 1 }, // invalid four-byte delegate tag
		func(a *accounts.Account) { a.Data[76]++ },   // reassigned delegate
		func(a *accounts.Account) { a.Data[108] = 3 },
		func(a *accounts.Account) { a.Data = a.Data[:80] },
		func(a *accounts.Account) { a.Lamports = 0 },
	} {
		a := spl.Clone()
		mutate(a)
		publish(uint64(15+i), a)
		out, err = list(byProgram)
		require.NoError(t, err)
		require.Empty(t, out.Value, "stale delegate candidate at slot %d", 15+i)
	}

	// Exhaust only the delegate bucket. Its finalized mint still has complete coverage.
	extra := token.Clone()
	for i := range rpcindex.MaxIndexKeys {
		binary.LittleEndian.PutUint64(extra.Key[:], uint64(i))
		index.Add([]*accounts.Account{extra})
	}
	conf["commitment"] = "finalized"
	_, err = list(byProgram)
	require.ErrorContains(t, err, "account index capacity exceeded")
	out, err = list(map[string]string{"mint": mint.String()})
	require.NoError(t, err)
	require.Len(t, out.Value, 1)
	require.Equal(t, spl.Key.String(), out.Value[0].Pubkey)
}
