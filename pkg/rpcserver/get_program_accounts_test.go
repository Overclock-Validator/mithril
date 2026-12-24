package rpcserver

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"
)

// enableAccountIndex retains the working set from newViewServer. Add test
// records to that set and the index before publishing each bank.
func enableAccountIndex(t *testing.T, s *RpcServer, entries ...string) *rpcindex.AccountIndex {
	t.Helper()
	selectors, err := rpcindex.ParseAccountSelectors(entries)
	require.NoError(t, err)
	db := newRPCAccountsDB(t)
	index, stop := selectors.Start(t.Context(), db)
	t.Cleanup(stop)
	kind, key, _ := strings.Cut(entries[0], ":")
	var address solana.PublicKey
	if kind != "supply" && kind != "largest" {
		address, err = solana.PublicKeyFromBase58(key)
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		_, err := index.Candidates(kind, address)
		return err == nil
	}, 5*time.Second, time.Millisecond)
	ws := s.BankViews().Accounts().(*viewAccounts).ws
	s.BankViews().Reset(bankview.StoreAccounts{WorkingSet: ws, DB: db, Index: index})
	return index
}

func TestGetProgramAccountsHTTP(t *testing.T) {
	s, client, state := newViewServer(t, sealevel.SysvarEpochSchedule{})
	program := solana.PublicKey{9}
	index := enableAccountIndex(t, s, "program:"+program.String())
	previous := []*accounts.Account{
		{Key: solana.PublicKey{4}, Owner: program, Lamports: 1, Data: []byte{5, 4}},
		{Key: solana.PublicKey{2}, Owner: program, Lamports: 1, Data: []byte{5, 2}},
	}
	index.Add(previous)
	state.ws.Add(10, previous)
	s.BankViews().PublishProcessed(testView(t, 10, 10))
	s.BankViews().MarkFinalized(10)
	// The index still includes a closed key, a reassigned key, and a key
	// that never reached either published bank.
	changed := []*accounts.Account{
		{Key: previous[0].Key},
		{Key: previous[1].Key, Owner: [32]byte{8}, Lamports: 1, Data: []byte{5, 2}},
		{Key: solana.PublicKey{3}, Owner: program, Lamports: 1, Data: []byte{6, 3}},
		{Key: solana.PublicKey{1}, Owner: program, Lamports: 1, Data: []byte{5, 1}},
	}
	index.Add(changed)
	index.Add([]*accounts.Account{{Key: solana.PublicKey{7}, Owner: program, Lamports: 1}})
	state.ws.Add(11, changed)
	s.BankViews().PublishProcessed(testView(t, 11, 11))

	ctx := t.Context()
	// Omit the config entirely: the SDK convenience method asks for base64.
	var root []KeyedAccount
	require.NoError(t, client.RPCCallForInto(ctx, &root, "getProgramAccounts", []any{program}))
	require.Len(t, root, 2)
	require.Equal(t, previous[1].Key.String(), root[0].Pubkey)
	require.Equal(t, previous[0].Key.String(), root[1].Pubkey)
	require.Equal(t, base58.Encode(previous[1].Data), root[0].Account.(map[string]any)["data"])

	one := uint64(1)
	opts := &rpc.GetProgramAccountsOpts{
		Commitment: rpc.CommitmentProcessed,
		DataSlice:  &rpc.DataSlice{Offset: &one, Length: &one},
		Filters:    []rpc.RPCFilter{{DataSize: 2}, {Memcmp: &rpc.RPCFilterMemcmp{Bytes: solana.Base58{5}}}},
	}
	got, err := client.GetProgramAccountsWithContext(ctx, program, opts)
	require.NoError(t, err)
	require.EqualValues(t, 11, got.Context.Slot)
	require.Equal(t, apiVersion(), *got.Context.ApiVersion)
	require.Len(t, got.Value, 1)
	require.Equal(t, changed[3].Key, got.Value[0].Pubkey)
	require.EqualValues(t, 2, got.Value[0].Account.Space)
	require.Equal(t, []byte{1}, got.Value[0].Account.Data.GetBinary())

	opts.Filters[0].DataSize = 3
	empty, err := client.GetProgramAccountsWithOpts(ctx, program, opts)
	require.NoError(t, err)
	require.NotNil(t, empty)
	require.Empty(t, empty)
	floor := uint64(11)
	_, err = client.GetProgramAccountsWithOpts(ctx, program, &rpc.GetProgramAccountsOpts{MinContextSlot: &floor})
	require.ErrorContains(t, err, "-32016")
	_, err = client.GetProgramAccounts(ctx, solana.PublicKey{8})
	require.ErrorContains(t, err, "-32010")
	index.AccountsChanged(10, nil, true)
	_, err = client.GetProgramAccounts(ctx, program)
	require.ErrorContains(t, err, "-32005")
}

func TestGetProgramAccountsParsedToken(t *testing.T) {
	s, client, state := newViewServer(t, sealevel.SysvarEpochSchedule{})
	program := solana.TokenProgramID
	index := enableAccountIndex(t, s, "program:"+program.String())
	mint, owner := solana.PublicKey{1}, solana.PublicKey{2}
	token := splAccount(solana.PublicKey{3}, mint, owner, 123)
	missingMint := splAccount(solana.PublicKey{4}, solana.PublicKey{5}, owner, 123)
	rows := []*accounts.Account{token, simulationMint(mint, program, 2), missingMint}
	config := map[string]any{"filters": []string{"tokenAccountState"}, "encoding": "jsonParsed"}
	c := startPubSub(t, s)
	c.call("programSubscribe", program.String(), config)
	c.call("rootSubscribe")
	state.ws.Add(10, rows)
	index.Add(rows)
	s.BankViews().PublishProcessed(testView(t, 10, 10))
	state.ws.Add(11, []*accounts.Account{simulationMint(mint, program, 4)})
	s.BankViews().PublishProcessed(testView(t, 11, 11))
	s.BankViews().MarkFinalized(10)

	var got rpc.GetProgramAccountsResult
	require.NoError(t, client.RPCCallForInto(t.Context(), &got, "getProgramAccounts", []any{program, config}))
	require.Len(t, got, 1)
	require.Equal(t, token.Key, got[0].Pubkey)
	require.JSONEq(t, fmt.Sprintf(`{"program":"spl-token","space":165,"parsed":{"type":"account","info":{
		"mint":%q,"owner":%q,"state":"initialized","isNative":false,
		"tokenAmount":{"amount":"123","decimals":2,"uiAmount":1.23,"uiAmountString":"1.23"}}}}`, mint, owner),
		string(got[0].Account.Data.GetRawJSON()))
	var notification struct {
		Context GetAccountInfoRespContext
		Value   struct {
			Pubkey  string
			Account struct{ Data json.RawMessage }
		}
	}
	require.NoError(t, json.Unmarshal(c.notification("programNotification"), &notification))
	require.EqualValues(t, 10, notification.Context.Slot)
	require.Equal(t, token.Key.String(), notification.Value.Pubkey)
	require.JSONEq(t, string(got[0].Account.Data.GetRawJSON()), string(notification.Value.Account.Data))
	require.Equal(t, "rootNotification", c.read().Method, "do not send a token with an invalid mint")
}

func TestIndexedAccountResultLimit(t *testing.T) {
	key := solana.PublicKey{1}
	entry, err := json.Marshal([]KeyedAccount{{Pubkey: key.String(), Account: "data"}})
	require.NoError(t, err)
	// Include array delimiters in the budget without a 64 MiB fixture.
	list := accountList{bytes: indexedAccountBytes - len(entry) + 1}
	var invalid *InvalidParamsError
	require.ErrorAs(t, list.append(key, "data"), &invalid)
	require.Empty(t, list.values)
	list = accountList{bytes: indexedAccountBytes - len(entry)}
	require.NoError(t, list.append(key, "data"))
}
