package replay

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/fixtures"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/stretchr/testify/require"
)

func openFoldedHistory(t *testing.T) (*accountsdb.AccountsDb, *history.Store) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	t.Cleanup(db.CloseDb)
	store, err := history.Open(filepath.Join(dir, "history"), history.Options{SegmentChunks: 64})
	require.NoError(t, err)
	t.Cleanup(func() { store.Close() })
	require.NoError(t, db.SetHistory(store))
	return db, store
}

func TestFirstHeldBlockMatchesFoldedBank(t *testing.T) {
	const slot = 102815960
	packets := fixtures.DataShreds(t, "mainnet", slot)
	block, err := turbine.BlockFromSpooledPackets(slot, packets)
	require.NoError(t, err)
	db, store := openFoldedHistory(t)
	q := &CheckpointQuerier{DB: db, ShredDir: t.TempDir()}
	spool, err := turbine.OpenShredSpool(q.ShredDir, 0)
	require.NoError(t, err)
	for _, packet := range packets {
		spool.Append(slot, packet)
	}
	spool.Close()

	for _, wrongFork := range []bool{true, false} {
		hash := block.Blockhash
		if wrongFork {
			hash[0] ^= 1
		}
		require.NoError(t, store.AppendKeys(slot-1, slot, nil, &history.BankData{Slots: []history.SlotBank{
			{Slot: slot - 1, BlockHeight: 10}, {Slot: slot, BlockHeight: 11, Blockhash: hash},
		}}))
		got, ok, err := q.findFirstHeldBlock(t.Context(), store)
		if wrongFork {
			require.False(t, ok)
			require.NoError(t, store.TruncateFrom(slot-1))
		} else {
			require.NoError(t, err)
			require.True(t, ok)
			require.EqualValues(t, slot, got)
		}
	}
}

// A fold can be kept without its bank records. Its blocks then have no bank
// record, like a skipped slot, but they are real blocks: getBlock must not
// call them skipped. A slot is skipped only when the blocks recorded on both
// sides follow one another.
func TestFoldedTellsASkippedSlotFromAFoldWithoutBankRecords(t *testing.T) {
	db, store := openFoldedHistory(t)

	bank := func(height uint64, slots ...uint64) *history.BankData {
		d := &history.BankData{}
		for i, slot := range slots {
			record := history.SlotBank{Slot: slot, BlockHeight: height + uint64(i), LamportsPerSignature: 5000}
			record.Blockhash[0] = byte(slot)
			d.Slots = append(d.Slots, record)
		}
		last := slots[len(slots)-1]
		d.Top = &history.ChunkBank{Slot: last, AccountsLtHash: make([]byte, 2048), RecentBlockhashes: []history.BlockhashFee{{LamportsPerSignature: 5000}}}
		return d
	}
	// Blocks at 101 and 103 (102 skipped), then a fold with no bank
	// records, then blocks again.
	require.NoError(t, store.AppendKeys(100, 109, nil, bank(50, 101, 103, 109)))
	require.NoError(t, store.AppendKeys(110, 119, nil, nil))
	require.NoError(t, store.AppendKeys(120, 129, nil, bank(60, 120, 121)))

	q := &CheckpointQuerier{DB: db}
	require.NoError(t, q.folded(101))
	require.ErrorIs(t, q.folded(102), ErrNoBlockAtSlot, "a slot between two consecutive blocks was skipped")
	for _, slot := range []uint64{112, 115, 119} {
		err := q.folded(slot)
		require.ErrorIs(t, err, ErrSlotNotCheckpointed, "slot %d is in a fold kept without bank records", slot)
		require.NotErrorIs(t, err, ErrNoBlockAtSlot)
	}
}

// A bank record that names a block further back than the one before it as
// its parent is not answered from, nor is anything executed on that parent.
func TestBankRecordParentMustBeTheBlockBefore(t *testing.T) {
	prev := history.SlotBank{Slot: 100, BlockHeight: 50}
	require.NoError(t, followsByHeight(prev, history.SlotBank{Slot: 103, Parent: 100, BlockHeight: 51}))
	err := followsByHeight(prev, history.SlotBank{Slot: 130, Parent: 100, BlockHeight: 61})
	require.ErrorIs(t, err, errHistoryCannotAnswer)
}
