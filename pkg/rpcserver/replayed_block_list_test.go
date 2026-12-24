package rpcserver

import (
	"context"
	"encoding/json"
	"math"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// listingReplayer keeps blocks 3, 5, 7 and 10, recorded from slot 2 through 10.
type listingReplayer struct{ tailReplayer }

func (f *listingReplayer) FoldedBlocks(_ context.Context, from, to uint64) ([]uint64, error) {
	if from < 2 || to > 10 {
		return nil, replay.ErrSlotNotCheckpointed
	}
	out := []uint64{}
	for _, slot := range []uint64{3, 5, 7, 10} {
		if slot >= from && slot <= to {
			out = append(out, slot)
		}
	}
	return out, nil
}

func (f *listingReplayer) FoldedThrough() (uint64, bool) { return 10, true }

func (f *listingReplayer) FirstHeldBlock(context.Context) (uint64, bool, error) { return 5, true, nil }

// A node without stored block history lists the folded blocks and, after
// them, the finalized ones not folded yet; never the processed ones above.
func TestBlocksAreListedFromReplayAndTail(t *testing.T) {
	b, _ := newTailBank(t)
	lister := &listingReplayer{}
	b.server.transactionReplayer = lister
	require.NotNil(t, b.server.replayedBlockLister())
	for n, want := range map[uint64][]uint64{1: {7}, 3: {7, 10, 12}} {
		page, _, err := b.server.replayedBlocks(t.Context(), lister, 7, 14, blocksConfig{limit: n})
		require.NoError(t, err)
		require.Equal(t, want, page)
	}
	list := func(start, last uint64) ([]uint64, error) {
		got, tip, err := b.server.replayedBlocks(context.Background(), lister, start, last, blocksConfig{})
		if err == nil {
			require.EqualValues(t, 14, tip)
		}
		return got, err
	}
	for _, tc := range []struct {
		start, last uint64
		want        []uint64
	}{
		{4, 14, []uint64{5, 7, 10, 12, 14}},
		{4, math.MaxUint64, []uint64{5, 7, 10, 12, 14}},
		{11, 13, []uint64{12}},
		{13, 13, []uint64{}},
		{8, 9, []uint64{}},
		{14, 3, []uint64{}},
		{15, 20, []uint64{}},
	} {
		got, err := list(tc.start, tc.last)
		require.NoError(t, err, "%v", tc)
		require.Equal(t, tc.want, got, "%v", tc)
	}
	// Older than the records: an error, not an empty list.
	_, err := list(1, 5)
	var unavailable *BlockNotAvailableError
	require.ErrorAs(t, err, &unavailable)

	later := uint64(15)
	_, _, err = b.server.replayedBlocks(context.Background(), lister, 4, 14, blocksConfig{MinContextSlot: &later})
	var minContext *MinContextSlotNotReachedError
	require.ErrorAs(t, err, &minContext)

	// A snapshot parent does not invalidate the replayed descendants.
	publishUnfoldedViews(t, b, false)
	slots, err := list(11, 14)
	require.NoError(t, err)
	require.Equal(t, []uint64{12, 14}, slots)
}

func TestReplayedBlocksBeforeFinalizedView(t *testing.T) {
	lister := &listingReplayer{}
	server := &RpcServer{acctsDb: newRPCAccountsDB(t), transactionReplayer: lister}
	publish := func(slot uint64) {
		_, err := server.acctsDb.CommitBatch([]accounts.SlotDelta{{Slot: slot}}, slot, nil, nil)
		require.NoError(t, err)
		server.SetRootedBankState(slot, 0, 0)
		server.BankViews().Reset(nil)
	}
	// A snapshot's scalar fallback is not a replayed block.
	server.SetRootedBankState(2, 0, 0)
	_, _, err := server.replayedBlocks(t.Context(), lister, 2, 2, blocksConfig{})
	var unavailable *BlockNotAvailableError
	require.ErrorAs(t, err, &unavailable)
	// Account history has staged through 10 but only 3 is published.
	publish(3)
	slots, tip, err := server.replayedBlocks(t.Context(), lister, 3, 99, blocksConfig{})
	require.NoError(t, err)
	require.EqualValues(t, 3, tip)
	require.Equal(t, []uint64{3}, slots)
	_, err = server.GetFirstAvailableBlock(t.Context(), nil)
	require.Error(t, err)
	floor := uint64(5)
	_, _, err = server.replayedBlocks(t.Context(), lister, 3, 99, blocksConfig{MinContextSlot: &floor})
	var minContext *MinContextSlotNotReachedError
	require.ErrorAs(t, err, &minContext)
	require.EqualValues(t, 3, minContext.ContextSlot)

	publish(10)
	slots, tip, err = server.replayedBlocks(t.Context(), lister, 4, 99, blocksConfig{})
	require.NoError(t, err)
	require.EqualValues(t, 10, tip)
	require.Equal(t, []uint64{5, 7, 10}, slots)
	first, err := server.GetFirstAvailableBlock(t.Context(), nil)
	require.NoError(t, err)
	require.EqualValues(t, 5, first)

	server.SetHistoryRecoveryPending(true)
	slots, tip, err = server.replayedBlocks(t.Context(), lister, 3, 99, blocksConfig{})
	require.ErrorAs(t, err, &unavailable)
	require.Nil(t, slots)
	require.Zero(t, tip)
}

// transactionDetails "accounts" lists each account with whether it signs, can
// be written and came from a lookup table, and leaves out the rest.
func TestTransactionAccountsOnly(t *testing.T) {
	key := func(n byte) solana.PublicKey { return solana.PublicKey{n, 0xaa} }
	build := func(v0 bool, details string, rewards bool) historyTransactionResponse {
		tx := &solana.Transaction{Signatures: []solana.Signature{{1}, {2}}, Message: solana.Message{
			// payer, read-only signer, writable, sysvar asked writable, program
			AccountKeys:  solana.PublicKeySlice{key(1), key(2), key(3), solana.SysVarClockPubkey, key(5)},
			Header:       solana.MessageHeader{NumRequiredSignatures: 2, NumReadonlySignedAccounts: 1, NumReadonlyUnsignedAccounts: 1},
			Instructions: []solana.CompiledInstruction{{ProgramIDIndex: 4}, {ProgramIDIndex: 2}},
		}}
		keys := tx.Message.AccountKeys
		if v0 {
			_, err := tx.Message.SetVersion(solana.MessageVersionV0)
			require.NoError(t, err)
			tx.Message.AddressTableLookups = solana.MessageAddressTableLookupSlice{{AccountKey: key(8), WritableIndexes: solana.Uint8SliceAsNum{0}, ReadonlyIndexes: solana.Uint8SliceAsNum{1}}}
			keys = append(keys, key(6), key(7))
		}
		record, _ := historyResponseRecord(t, tx, keys)
		result, err := encodeBlockReceipt(record, blockHistoryConfig{details: details, rewards: rewards, maxVersion: new(uint8)})
		require.NoError(t, err)
		finishReplayedTransaction(&result, []string{"x"})
		return result
	}
	for _, v0 := range []bool{false, true} {
		tx := build(v0, "accounts", true)
		got := tx.Transaction.(accountsListTransaction)
		require.Equal(t, []string{solana.Signature{1}.String(), solana.Signature{2}.String()}, got.Signatures)
		want := []parsedAccountEntry{
			{key(1).String(), true, true, "transaction"},
			{key(2).String(), false, true, "transaction"},
			{key(3).String(), false, false, "transaction"}, // called as a program
			{solana.SysVarClockPubkey.String(), false, false, "transaction"},
			{key(5).String(), false, false, "transaction"},
		}
		if v0 {
			want = append(want, parsedAccountEntry{key(6).String(), true, false, "lookupTable"}, parsedAccountEntry{key(7).String(), false, false, "lookupTable"})
		}
		require.Equal(t, want, got.AccountKeys)
		encoded, err := json.Marshal(tx)
		require.NoError(t, err)
		require.Contains(t, string(encoded), `"rewards":[]`)
		for _, left := range []string{"logMessages", "innerInstructions", "loadedAddresses", "computeUnitsConsumed"} {
			require.NotContains(t, string(encoded), left)
		}
	}
	tx := build(false, "accounts", false)
	encoded, err := json.Marshal(tx.Meta)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), "rewards")
	full, err := json.Marshal(build(true, "full", true).Meta)
	require.NoError(t, err)
	require.Contains(t, string(full), "logMessages")
}
