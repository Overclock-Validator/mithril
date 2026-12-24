package replay

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestIndexedSignatureMatches(t *testing.T) {
	store, err := history.Open(t.TempDir(), history.Options{SegmentChunks: 4})
	require.NoError(t, err)
	defer store.Close()
	hash := [32]byte{1}
	require.NoError(t, store.AppendKeys(10, 11, nil, &history.BankData{Slots: []history.SlotBank{{Slot: 10, Blockhash: hash}}}))
	sig := solana.Signature{1}
	hit := &solana.Transaction{Signatures: []solana.Signature{sig}}
	collision := &solana.Transaction{Signatures: []solana.Signature{{0: 1, 8: 2}}}
	for _, tc := range []struct {
		name      string
		slot      uint64
		hash      [32]byte
		tx        *solana.Transaction
		pos       uint32
		hit, fail bool
	}{
		{"match", 10, hash, hit, 0, true, false},
		{"collision", 10, hash, collision, 0, false, false},
		{"wrong block", 10, [32]byte{2}, collision, 0, false, true},
		{"wrong position", 10, hash, hit, 1, false, true},
		{"missing transaction", 10, hash, nil, 0, false, true},
		{"missing signature", 10, hash, &solana.Transaction{}, 0, false, true},
		{"wrong prefix", 10, hash, &solana.Transaction{Signatures: []solana.Signature{{2}}}, 0, false, true},
		{"unverified collision", 11, hash, collision, 0, false, true},
		{"legacy match", 11, hash, hit, 0, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &block.Block{Slot: tc.slot, Blockhash: tc.hash, Transactions: []*solana.Transaction{tc.tx}}
			got, err := indexedSignatureMatches(store, b, tc.pos, sig, store.Generation())
			require.Equal(t, tc.hit, got)
			require.Equal(t, tc.fail, err != nil, "err: %v", err)
		})
	}
	// Generation mismatch must reject instead of falling through to legacy ErrNoBank match.
	b := &block.Block{Slot: 11, Blockhash: hash, Transactions: []*solana.Transaction{hit}}
	got, err := indexedSignatureMatches(store, b, 0, sig, store.Generation()+1)
	require.False(t, got)
	require.ErrorIs(t, err, ErrSignatureIndexIncomplete)
}

// A fold recorded without its signatures puts every fold before it outside
// what a lookup can vouch for, even when the newest folds are indexed: a
// signature with no candidate must then not be answered "no such
// transaction".
func TestSignatureIndexMustReachBackToTheStartOfHistory(t *testing.T) {
	store, err := history.Open(t.TempDir(), history.Options{SegmentChunks: 4, KeepSegments: 100})
	require.NoError(t, err)
	defer store.Close()
	indexed := func(from, to uint64) *history.BankData {
		return &history.BankData{Signatures: []history.SlotSignatures{{Slot: from, Prefixes: []uint64{from}}}}
	}
	var unknown [64]byte
	unknown[0] = 0xee
	reach := func() (bool, bool) {
		_, from, _, complete, err := store.TransactionsBySignature(unknown[:])
		require.NoError(t, err)
		return complete, signatureIndexReachesBack(store, from)
	}
	require.True(t, signatureIndexReachesBack(store, 0), "an empty history has no gap")

	require.NoError(t, store.AppendKeys(100, 109, nil, indexed(100, 109)))
	require.NoError(t, store.AppendKeys(110, 119, nil, indexed(110, 119)))
	complete, back := reach()
	require.True(t, complete)
	require.True(t, back)

	// A fold without signatures, then indexed folds again: the index is
	// unbroken from the newest fold back to slot 130 only.
	require.NoError(t, store.AppendKeys(120, 129, nil, nil))
	require.NoError(t, store.AppendKeys(130, 139, nil, indexed(130, 139)))
	complete, back = reach()
	require.True(t, complete, "the newest fold is indexed, which is all the store's flag says")
	require.False(t, back, "slots 100 to 129 are not covered")
}
