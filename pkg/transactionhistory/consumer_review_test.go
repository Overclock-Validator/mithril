package transactionhistory

import (
	"encoding/binary"

	"testing"

	"github.com/Overclock-Validator/mithril/pkg/tpu/txfixture"
	"github.com/Overclock-Validator/mithril/pkg/tpu/wire"
	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

func consumerBlock(t *testing.T, slot uint64, fork byte) Block {
	t.Helper()
	raw, err := txfixture.SignedTransferWire(slot)
	require.NoError(t, err)
	view, err := wire.Sanitize(raw)
	require.NoError(t, err)
	record := Record{Transaction: raw, Metadata: []byte{1, 2, 3}}
	copy(record.FirstSignature[:], view.FirstSignature())
	return Block{
		ID:         BlockID{Slot: slot, Blockhash: [32]byte{fork}},
		ParentSlot: slot - 1, PreviousBlockhash: [32]byte{7},
		Bankhash: [32]byte{fork, 8}, ParentBankhash: [32]byte{9},
		CaptureVersion: CaptureVersion, Records: []Record{record},
	}
}

func consumerStore(t *testing.T) *Store {
	t.Helper()
	store, err := openStore("history", [32]byte{1}, DefaultLimits(), vfs.NewMem())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func TestConsumerReviewNamespaceRefusal(t *testing.T) {
	for _, damage := range []string{"genesis", "missing", "version"} {
		t.Run(damage, func(t *testing.T) {
			fs := vfs.NewMem()
			genesis := [32]byte{1}
			store, err := openStore("history", genesis, DefaultLimits(), fs)
			require.NoError(t, err)
			block := consumerBlock(t, 42, 1)
			require.NoError(t, store.WriteBlock(block))
			switch damage {
			case "missing":
				require.NoError(t, store.db.Delete(namespaceKey, pebble.Sync))
			case "version":
				value := binary.BigEndian.AppendUint32([]byte("mithril-transaction-history\x00"), formatVersion+1)
				value = append(value, genesis[:]...)
				require.NoError(t, store.db.Set(namespaceKey, value, pebble.Sync))
			}
			require.NoError(t, store.Close())
			requested := genesis
			if damage == "genesis" {
				requested[0]++
			}
			invalid, err := openStore("history", requested, DefaultLimits(), fs)
			require.Error(t, err)
			require.Nil(t, invalid)
			if damage == "genesis" {
				reopened, err := openStore("history", genesis, DefaultLimits(), fs)
				require.NoError(t, err)
				view, err := reopened.Snapshot()
				require.NoError(t, err)
				got, err := view.Block(block.ID)
				require.NoError(t, err)
				require.Equal(t, block, got)
				require.NoError(t, view.Close())
				require.NoError(t, reopened.Close())
			}
		})
	}
}

func TestConsumerReviewForkIdentityIsImmutable(t *testing.T) {
	store := consumerStore(t)
	left := consumerBlock(t, 42, 1)
	right := consumerBlock(t, 42, 2)
	require.NoError(t, store.WriteBlock(left))
	require.NoError(t, store.WriteBlock(right))
	conflict := left
	conflict.ParentBankhash[0]++
	require.ErrorIs(t, store.WriteBlock(conflict), ErrConflict)
	conflict = left
	conflict.Records = append([]Record(nil), left.Records...)
	conflict.Records[0].Metadata = []byte{4}
	require.ErrorIs(t, store.WriteBlock(conflict), ErrConflict)
	view, err := store.Snapshot()
	require.NoError(t, err)
	defer func() { require.NoError(t, view.Close()) }()
	refs, err := view.SignatureRefs(left.Records[0].FirstSignature)
	require.NoError(t, err)
	require.Len(t, refs, 2)
	require.Equal(t, left.ID, refs[0].Block)
	require.Equal(t, right.ID, refs[1].Block)
	for _, want := range []Block{left, right} {
		got, err := view.Block(want.ID)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestConsumerReviewPointReceiptBindsHeader(t *testing.T) {
	store := consumerStore(t)
	block := consumerBlock(t, 42, 1)
	require.NoError(t, store.WriteBlock(block))
	completion, err := prepareBlock(block, DefaultLimits())
	require.NoError(t, err)
	completion.block.ParentBankhash[0]++
	require.NoError(t, store.db.Set(blockKey('c', block.ID), encodeCompletion(completion), pebble.Sync))
	view, err := store.Snapshot()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, view.Close()) })
	ref := Ref{Block: block.ID, FirstSignature: block.Records[0].FirstSignature}
	_, err = view.Transaction(ref)
	require.ErrorIs(t, err, ErrUnavailable)
	_, err = view.SignatureRefs(ref.FirstSignature)
	require.ErrorIs(t, err, ErrUnavailable)
}

func TestConsumerReviewSignatureCandidateLimit(t *testing.T) {
	limits := DefaultLimits()
	limits.MaxSignatureRefs = 1
	store, err := openStore("history", [32]byte{1}, limits, vfs.NewMem())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	left, right := consumerBlock(t, 42, 1), consumerBlock(t, 42, 2)
	require.NoError(t, store.WriteBlock(left))
	require.NoError(t, store.WriteBlock(right))
	view, err := store.Snapshot()
	require.NoError(t, err)
	defer func() { require.NoError(t, view.Close()) }()
	refs, err := view.SignatureRefs(left.Records[0].FirstSignature)
	require.ErrorIs(t, err, ErrLimit)
	require.Nil(t, refs)
	for _, block := range []Block{left, right} {
		got, err := view.Transaction(Ref{Block: block.ID, FirstSignature: block.Records[0].FirstSignature})
		require.NoError(t, err)
		require.Equal(t, block.Records[0], got)
	}
}
