package rpcserver

import (
	"context"
	"encoding/binary"
	"sort"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	solanarpc "github.com/gagliardetto/solana-go/rpc"
	"github.com/gagliardetto/solana-go/rpc/jsonrpc"
	"github.com/stretchr/testify/require"
)

// scannableAccounts adds an account-store scan to viewAccounts. The scan
// waits for gate, so a test can observe a wallet before it is enumerated.
type scannableAccounts struct {
	*viewAccounts
	gate chan struct{}
}

func (s *scannableAccounts) ScanAccounts(ctx context.Context, cfg accountsdb.ScanRecordsConfig, fn func(pubkey, owner [32]byte, lamports uint64, data []byte)) error {
	select {
	case <-s.gate:
	case <-ctx.Done():
		return ctx.Err()
	}
	programs := map[[32]byte]bool{}
	for _, p := range cfg.Programs {
		programs[p] = true
	}
	visit := func(a *accounts.Account) {
		if programs[a.Owner] {
			fn(a.Key, a.Owner, a.Lamports, a.Data)
		}
	}
	s.ws.RangeVersions(func(_ uint64, a *accounts.Account) { visit(a) })
	for _, a := range s.durable {
		visit(a)
	}
	return nil
}

func splAccount(key, mint, owner solana.PublicKey, amount uint64) *accounts.Account {
	data := make([]byte, 165)
	copy(data[0:32], mint[:])
	copy(data[32:64], owner[:])
	binary.LittleEndian.PutUint64(data[64:72], amount)
	data[108] = 1
	return &accounts.Account{Key: key, Lamports: 2_039_280, Owner: [32]byte(rpcindex.SPLTokenProgram), Data: data}
}

func TestGetTokenAccountsByOwnerListsIdleAccountsAfterEnumeration(t *testing.T) {
	server, client, plain := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32, LeaderScheduleSlotOffset: 32})
	accts := &scannableAccounts{viewAccounts: plain, gate: make(chan struct{})}
	views := server.BankViews()
	views.Reset(accts)

	wallet, buyer, mint := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{5}
	idle, sold, fresh := solana.PublicKey{10}, solana.PublicKey{11}, solana.PublicKey{12}
	// Before registration the wallet holds idle and sold; neither is touched
	// again until sold changes hands in slot 20.
	plain.durable[mint] = simulationMint(mint, rpcindex.SPLTokenProgram, 6)
	plain.durable[idle] = splAccount(idle, mint, wallet, 1)
	plain.durable[sold] = splAccount(sold, mint, wallet, 2)
	enableTestWallet(t, server, wallet)
	ix := server.RPCIndexer()

	views.PublishProcessed(testView(t, 10, 10))
	views.MarkFinalized(10)
	// Slot 20 creates fresh for the wallet (discovered at commit) and moves
	// sold to another owner.
	plain.ws.Add(20, []*accounts.Account{splAccount(fresh, mint, wallet, 3), splAccount(sold, mint, buyer, 2)})
	ix.CompletedBlock(20, solana.Hash{20}, &b.Block{Slot: 20}, nil, []rpcindex.TokenAccountChange{
		{Owner: wallet, Mint: mint, Account: fresh, Program: rpcindex.SPLTokenProgram},
	})
	views.PublishProcessed(testView(t, 20, 20))

	ctx := t.Context()
	list := func(commitment solanarpc.CommitmentType) ([]string, uint64, error) {
		out, err := client.GetTokenAccountsByOwner(ctx, wallet, &solanarpc.GetTokenAccountsConfig{Mint: &mint},
			&solanarpc.GetTokenAccountsOpts{Commitment: commitment, Encoding: "base64"})
		if err != nil {
			return nil, 0, err
		}
		var keys []string
		for _, a := range out.Value {
			keys = append(keys, a.Pubkey.String())
		}
		sort.Strings(keys)
		return keys, out.Context.Slot, nil
	}

	_, _, err := list(solanarpc.CommitmentProcessed)
	require.ErrorContains(t, err, "still being enumerated")
	var rpcErr *jsonrpc.RPCError
	require.ErrorAs(t, err, &rpcErr)
	require.EqualValues(t, rpcCodeNodeUnhealthy, rpcErr.Code)

	close(accts.gate)
	require.Eventually(t, func() bool { _, _, err := list(solanarpc.CommitmentProcessed); return err == nil }, 5*time.Second, time.Millisecond)

	got, slot, err := list(solanarpc.CommitmentProcessed)
	require.NoError(t, err)
	require.EqualValues(t, 20, slot)
	require.Equal(t, sortedKeys(idle, fresh), got, "slot 20: sold has a new owner, fresh is new")

	got, slot, err = list(solanarpc.CommitmentFinalized)
	require.NoError(t, err)
	require.EqualValues(t, 10, slot)
	require.Equal(t, sortedKeys(idle, sold), got, "slot 10: before the sale and before fresh existed")

	_, err = client.GetTokenAccountsByOwner(ctx, buyer, &solanarpc.GetTokenAccountsConfig{Mint: &mint}, nil)
	require.ErrorContains(t, err, "only for watched wallets")
}

func sortedKeys(keys ...solana.PublicKey) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = k.String()
	}
	sort.Strings(out)
	return out
}

func TestTokenLargestAccountsAtSelectedBank(t *testing.T) {
	s, client, state := newViewServer(t, sealevel.SysvarEpochSchedule{})
	mint := solana.PublicKey{90}
	idx := enableAccountIndex(t, s, "mint:"+mint.String())
	publish := func(slot uint64, changes ...*accounts.Account) {
		idx.Add(changes)
		state.ws.Add(slot, changes)
		s.BankViews().PublishProcessed(testView(t, slot, slot))
	}
	records := []*accounts.Account{simulationMint(mint, rpcindex.SPLTokenProgram, 2)}
	for i := byte(1); i <= 22; i++ {
		records = append(records, splAccount(solana.PublicKey{i}, mint, solana.PublicKey{40}, 123))
	}
	// Raw integers differing by one must not tie at float precision.
	binary.LittleEndian.PutUint64(records[1].Data[64:], ^uint64(0))
	binary.LittleEndian.PutUint64(records[2].Data[64:], ^uint64(1))
	publish(10, records...)
	s.BankViews().MarkFinalized(10)
	publish(11, &accounts.Account{Key: records[1].Key}, splAccount(records[2].Key, solana.PublicKey{91}, solana.PublicKey{40}, 1))
	get := func(commitment solanarpc.CommitmentType, slot uint64) *solanarpc.GetTokenLargestAccountsResult {
		out, err := client.GetTokenLargestAccounts(t.Context(), mint, commitment)
		require.NoError(t, err)
		require.Equal(t, slot, out.Context.Slot)
		require.Len(t, out.Value, 20)
		return out
	}
	root := get(solanarpc.CommitmentFinalized, 10)
	require.Equal(t, "18446744073709551615", root.Value[0].Amount)
	require.Equal(t, "184467440737095516.14", root.Value[1].UiAmountString)
	require.Equal(t, records[5].Key, root.Value[19].Address)
	tip := get(solanarpc.CommitmentProcessed, 11)
	for i, entry := range tip.Value {
		require.Equal(t, records[22-i].Key, entry.Address)
	}
	state.ws.EvictFrom(11)
	s.BankViews().Abandon(11)
	require.Equal(t, root, get(solanarpc.CommitmentProcessed, 10))
	_, err := client.GetTokenLargestAccounts(t.Context(), solana.PublicKey{91}, "")
	require.ErrorContains(t, err, "-32010")
}
