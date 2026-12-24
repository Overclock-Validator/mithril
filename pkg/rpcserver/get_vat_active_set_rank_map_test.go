package rpcserver

import (
	"math/big"
	"testing"

	bls12381 "github.com/Overclock-Validator/gnark-crypto/ecc/bls12-381"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"
)

func TestGetVatActiveSetRankMap(t *testing.T) {
	server, client, _ := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32})
	views := server.BankViews()
	views.PublishProcessed(testView(t, 39, 1))
	views.MarkFinalized(39)
	_, err := server.GetVatActiveSetRankMap(t.Context(), []byte("[40]"))
	require.ErrorAs(t, err, new(*NodeUnhealthyError)) // no frozen consensus data

	cache := epochstakes.NewEpochStakesCache()
	voteA, voteB := solana.PublicKey{1}, solana.PublicKey{2}
	nodeA, nodeB := solana.PublicKey{3}, solana.PublicKey{4}
	var key bls12381.G1Affine
	a := key.ScalarMultiplicationBase(big.NewInt(1)).Bytes()
	b := key.ScalarMultiplicationBase(big.NewInt(2)).Bytes()
	votes := map[solana.PublicKey]*epochstakes.VoteAccount{
		voteA: {NodePubkey: nodeA, BlsPubkeyCompressed: &a},
		voteB: {NodePubkey: nodeB, BlsPubkeyCompressed: &b},
		{5}:   {NodePubkey: solana.PublicKey{6}}, // no BLS key; not in ranked total
	}
	cache.PutEpoch(1, map[solana.PublicKey]uint64{voteA: 2, voteB: 3, {5}: 4}, votes, 9)
	cache.PutEpoch(2, map[solana.PublicKey]uint64{voteA: 7}, votes, 7)
	first := testView(t, 40, 2)
	first.ConsensusStakes = cache.CaptureView()
	first.EpochStakes = map[solana.PublicKey]uint64{voteA: 7}
	views.PublishProcessed(first)
	views.MarkFinalized(40)
	cache.PutEpoch(1, map[solana.PublicKey]uint64{voteB: 8}, votes, 8)
	next := testView(t, 41, 3)
	next.ConsensusStakes = cache.CaptureView()
	views.PublishProcessed(next)

	read := func(params ...any) GetVatActiveSetRankMapResp {
		t.Helper()
		var result GetVatActiveSetRankMapResp
		require.NoError(t, client.RPCCallForInto(t.Context(), &result, "getVatActiveSetRankMap", params))
		return result
	}
	full := read(45)
	require.EqualValues(t, 40, full.Context.Slot)
	require.Equal(t, &VatActiveSetRankMap{Epoch: 1, TotalStake: 5, Validators: []VatValidator{
		{0, voteB.String(), nodeB.String(), base58.Encode(b[:]), 3},
		{1, voteA.String(), nodeA.String(), base58.Encode(a[:]), 2},
	}}, full.Value)
	filtered := read(40, map[string]any{"identity": nodeA.String(), "minContextSlot": 40})
	require.Equal(t, full.Value.TotalStake, filtered.Value.TotalStake)
	require.Equal(t, full.Value.Validators[1:], filtered.Value.Validators)
	require.Equal(t, []VatValidator{}, read(40, map[string]any{"identity": voteA.String()}).Value.Validators)
	owned, err := server.GetVatActiveSetRankMap(t.Context(), []byte("[40]"))
	require.NoError(t, err)
	owned.Value.Validators[0].Stake = 99
	require.Equal(t, full, read(40))
	require.EqualValues(t, 7, read(64).Value.TotalStake) // retained future epoch
	require.Nil(t, read(96).Value)
	_, err = server.GetVatActiveSetRankMap(t.Context(), []byte(`[96,{"minContextSlot":41}]`))
	require.ErrorAs(t, err, new(*MinContextSlotNotReachedError))
	for _, params := range []string{`[]`, `[null]`, `[40,{"identity":"bad"}]`, `[40,{"commitment":"finalized"}]`} {
		_, err = server.GetVatActiveSetRankMap(t.Context(), []byte(params))
		require.ErrorAs(t, err, new(*InvalidParamsError), params)
	}
	views.MarkFinalized(41)
	require.EqualValues(t, 8, read(40).Value.TotalStake)
	cache.PutEpoch(1, map[solana.PublicKey]uint64{voteB: 8, {7}: 4}, votes, 12)
	incomplete := testView(t, 42, 4)
	incomplete.ConsensusStakes = cache.CaptureView()
	views.PublishProcessed(incomplete)
	views.MarkFinalized(42)
	_, err = server.GetVatActiveSetRankMap(t.Context(), []byte("[40]"))
	require.ErrorAs(t, err, new(*NodeUnhealthyError))
}
