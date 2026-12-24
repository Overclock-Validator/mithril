package rpcserver

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
	"github.com/stretchr/testify/require"
)

func TestLargestAccountsCoverage(t *testing.T) {
	s, cl, state := newViewServer(t, sealevel.SysvarEpochSchedule{})
	idx := enableAccountIndex(t, s, "largest:100")
	var changed []*accounts.Account
	for i := byte(1); i <= 21; i++ {
		changed = append(changed, lamportsAccount(solana.PublicKey{i}, 100))
	}
	idx.Add(changed)
	state.ws.Add(10, changed)
	s.BankViews().PublishProcessed(testView(t, 10, 10))
	s.BankViews().MarkFinalized(10)
	result, err := cl.GetLargestAccounts(t.Context(), rpc.CommitmentFinalized, "")
	require.NoError(t, err)
	require.Len(t, result.Value, 20)
	for i, v := range result.Value {
		require.Equal(t, changed[20-i].Key, v.Address)
	}
	state.ws.Add(11, []*accounts.Account{{Key: changed[20].Key}, lamportsAccount(changed[19].Key, 99)})
	s.BankViews().PublishProcessed(testView(t, 11, 11))
	_, err = cl.GetLargestAccounts(t.Context(), rpc.CommitmentProcessed, "")
	require.ErrorContains(t, err, "Node is unhealthy")
	root, err := cl.GetLargestAccounts(t.Context(), rpc.CommitmentFinalized, "")
	require.NoError(t, err)
	require.Equal(t, result, root)
}

func TestSupplyAndLargestAtSelectedBank(t *testing.T) {
	s, cl, state := newViewServer(t, sealevel.SysvarEpochSchedule{})
	idx := enableAccountIndex(t, s, "supply", "largest:1")
	fixed := solana.MustPublicKeyFromBase58("9huDUZfxoJ7wGMTffUE7vh1xePqef7gyrLJu9NApncqA")
	withdrawer := solana.MustPublicKeyFromBase58("3FFaheyqtyAXZSYxDzsr5CVKvJuvZD1WE1VEsBtDbRqB")
	stake := func(k byte, amount, until uint64, authority solana.PublicKey) *accounts.Account {
		v := sealevel.StakeStateV2{Status: sealevel.StakeStateV2StatusInitialized}
		v.Initialized.Meta.Lockup.UnixTimeStamp = until
		v.Initialized.Meta.Authorized.Withdrawer = authority
		data, err := sealevel.MarshalStakeStake(&v)
		require.NoError(t, err)
		return &accounts.Account{Key: solana.PublicKey{k}, Lamports: amount, Owner: solana.StakeProgramID, Data: data}
	}
	publish := func(slot uint64, total uint64, changed ...*accounts.Account) {
		clock := sealevel.SysvarClock{Slot: slot, UnixTimestamp: int64(slot)}
		changed = append(changed, &accounts.Account{Key: sealevel.SysvarClockAddr, Lamports: 1, Data: clock.MustMarshal()})
		idx.Add(changed)
		state.ws.Add(slot, changed)
		v := testView(t, slot, slot)
		v.Capitalization, v.CapitalizationKnown = total, true
		s.BankViews().PublishProcessed(v)
	}
	locked := stake(3, 50, 11, solana.PublicKey{})
	restricted := stake(4, 40, 0, withdrawer)
	expired := stake(5, 30, ^uint64(0), solana.PublicKey{})
	publish(10, 141, lamportsAccount(fixed, 20), locked, restricted, expired)
	s.BankViews().MarkFinalized(10)
	publish(11, 141)
	root, err := cl.GetSupply(t.Context(), rpc.CommitmentConfirmed)
	require.NoError(t, err)
	require.EqualValues(t, 10, root.Context.Slot)
	require.EqualValues(t, 110, root.Value.NonCirculating)
	require.EqualValues(t, 31, root.Value.Circulating)
	require.Len(t, root.Value.NonCirculatingAccounts, 216)
	require.Contains(t, root.Value.NonCirculatingAccounts, solana.PublicKey(locked.Key))
	tip, err := cl.GetSupplyWithOpts(t.Context(), &rpc.GetSupplyOpts{Commitment: rpc.CommitmentProcessed, ExcludeNonCirculatingAccountsList: true})
	require.NoError(t, err)
	require.EqualValues(t, 60, tip.Value.NonCirculating)
	require.EqualValues(t, 81, tip.Value.Circulating)
	require.Equal(t, []solana.PublicKey{}, tip.Value.NonCirculatingAccounts)
	var nullExclude GetSupplyResp
	require.NoError(t, cl.RPCCallForInto(t.Context(), &nullExclude, "getSupply", []any{map[string]any{"commitment": "processed", "excludeNonCirculatingAccountsList": nil}}))
	require.EqualValues(t, 60, nullExclude.Value.NonCirculating)
	require.Len(t, nullExclude.Value.NonCirculatingAccounts, 215)
	require.Contains(t, nullExclude.Value.NonCirculatingAccounts, solana.PublicKey(restricted.Key).String())
	top, err := cl.GetLargestAccounts(t.Context(), rpc.CommitmentProcessed, rpc.LargestAccountsFilterNonCirculating)
	require.NoError(t, err)
	require.Equal(t, []rpc.LargestAccountsResult{{Address: restricted.Key, Lamports: 40}, {Address: fixed, Lamports: 20}}, top.Value)
	live, err := cl.GetLargestAccounts(t.Context(), rpc.CommitmentProcessed, rpc.LargestAccountsFilterCirculating)
	require.NoError(t, err)
	require.Len(t, live.Value, 3)
	require.Equal(t, locked.Key, live.Value[0].Address)
	minSlot := uint64(11)
	_, err = cl.GetSupplyWithOpts(t.Context(), &rpc.GetSupplyOpts{Commitment: rpc.CommitmentFinalized, MinContextSlot: &minSlot})
	require.ErrorContains(t, err, "-32016")
	_, err = cl.GetLargestAccounts(t.Context(), rpc.CommitmentProcessed, "invalid")
	require.ErrorContains(t, err, "-32602")
	publish(12, 59)
	_, err = cl.GetSupply(t.Context(), rpc.CommitmentProcessed)
	require.ErrorContains(t, err, "Node is unhealthy", "reject inconsistent capitalization")
	s.BankViews().PublishProcessed(testView(t, 13, 13))
	_, err = cl.GetSupply(t.Context(), rpc.CommitmentProcessed)
	require.ErrorContains(t, err, "Node is unhealthy", "do not guess a missing total")
	_, err = cl.GetLargestAccounts(t.Context(), rpc.CommitmentProcessed, rpc.LargestAccountsFilterCirculating)
	require.ErrorContains(t, err, "Node is unhealthy", "do not reuse an earlier clock to classify lockups")
}
