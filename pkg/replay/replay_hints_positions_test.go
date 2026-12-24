package replay

import (
	"testing"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// A node can execute a resolved copy of a transaction and leave the block's
// own without its lookup-table addresses. The hint of a transaction that
// changed such an address is still stored, by the positions recorded when it
// executed.
func TestEncodeReplayHintsForUnresolvedLookups(t *testing.T) {
	payer, static, table, loaded := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{3}, solana.PublicKey{4}
	tx := &solana.Transaction{Signatures: []solana.Signature{{9}}}
	tx.Message.SetVersion(solana.MessageVersionV0)
	tx.Message.AccountKeys = []solana.PublicKey{payer, static}
	tx.Message.AddressTableLookups = solana.MessageAddressTableLookupSlice{{AccountKey: table, WritableIndexes: []uint8{0}, ReadonlyIndexes: []uint8{1}}}
	require.False(t, tx.Message.IsResolved())
	block := &b.Block{Slot: 5, Blockhash: [32]byte{7}, Transactions: []*solana.Transaction{tx}}
	encode := func(hint txHint) []ReplayHintRecord {
		encoded, err := encodeReplayHints(block, &blockHints{blockhash: block.Blockhash, bySig: map[solana.Signature]txHint{tx.Signatures[0]: hint}})
		require.NoError(t, err)
		_, records, err := DecodeReplayHints(encoded)
		require.NoError(t, err)
		require.Len(t, records, 1)
		return records
	}

	records := encode(txHint{kcu: 3, touched: []solana.PublicKey{static, loaded}, positions: []uint8{1, 2}})
	require.True(t, records[0].Present)
	require.Equal(t, []uint8{1, 2}, records[0].Touched)

	// Not recorded with positions: the loaded address cannot be placed.
	require.False(t, encode(txHint{kcu: 3, touched: []solana.PublicKey{static, loaded}})[0].Present)
	// A position that names another static key, or lies past every address
	// the transaction can name, is not trusted.
	require.False(t, encode(txHint{kcu: 3, touched: []solana.PublicKey{static, loaded}, positions: []uint8{0, 2}})[0].Present)
	require.False(t, encode(txHint{kcu: 3, touched: []solana.PublicKey{static, loaded}, positions: []uint8{1, 4}})[0].Present)
	// Static keys alone are found by key, with or without positions.
	require.Equal(t, []uint8{1}, encode(txHint{kcu: 3, touched: []solana.PublicKey{static}})[0].Touched)
}
