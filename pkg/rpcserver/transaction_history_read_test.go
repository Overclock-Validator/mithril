package rpcserver

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/blockhistory"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func putRPCBankHashBytes(t *testing.T, db *accountsdb.AccountsDb, slot uint64, hash []byte) {
	t.Helper()
	require.NoError(t, db.BankHashStore.Set(binary.LittleEndian.AppendUint64(nil, slot), hash, nil))
}

// These fixtures exercise real stores and AccountsDB fold/rewind, not execution
// or finality validation. The parent payload is deliberately not retained.
func transactionHistoryReadFixture(t *testing.T) (*RpcServer, transactionhistory.Block) {
	t.Helper()
	db := newRPCAccountsDB(t)
	for _, slot := range []uint64{10, 20} {
		_, err := db.CommitBatch([]accounts.SlotDelta{{Slot: slot, Delta: []*accounts.Account{{
			Key: solana.PublicKey{201}, Lamports: slot,
		}}}}, slot, nil, nil)
		require.NoError(t, err)
	}
	record, _, _ := historyResponseFixture(t, solana.MessageVersionLegacy)
	block := transactionhistory.Block{
		ID:         transactionhistory.BlockID{Slot: 20, Blockhash: [32]byte{20}},
		ParentSlot: 10, PreviousBlockhash: [32]byte{10},
		Bankhash: [32]byte{30}, ParentBankhash: [32]byte{31},
		CaptureVersion: transactionhistory.CaptureVersion, Records: []transactionhistory.Record{record},
	}
	putRPCBankHashBytes(t, db, 10, block.ParentBankhash[:])
	putRPCBankHashBytes(t, db, 20, block.Bankhash[:])
	summaries, err := blockhistory.Open(t.TempDir(), 100)
	require.NoError(t, err)
	store, err := transactionhistory.Open(t.TempDir(), [32]byte{1}, transactionhistory.DefaultLimits())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	server := &RpcServer{acctsDb: db, blockHistory: summaries}
	server.InitTransactionHistory(store)
	server.SetRootedBankState(20, 7, 1)
	publishTransactionHistorySummary(t, server, block)
	return server, block
}

func publishTransactionHistorySummary(t *testing.T, server *RpcServer, block transactionhistory.Block) {
	t.Helper()
	require.NoError(t, server.RecordBlockHistory(&b.Block{
		Slot: block.ID.Slot, ParentSlot: block.ParentSlot, BlockHeight: 7,
		Blockhash: solana.Hash(block.ID.Blockhash), LastBlockhash: solana.Hash(block.PreviousBlockhash),
		UnixTimestamp: 1_700_000_000,
	}))
	require.NoError(t, server.PrepareBlockHistory(block.ID.Slot))
	require.NoError(t, server.SetRootedBlockHistorySlot(block.ID.Slot))
}

func TestTransactionHistoryReadSameSlotForkSelection(t *testing.T) {
	server, first := transactionHistoryReadFixture(t)
	second := first
	second.ID.Blockhash[0]++
	second.Bankhash[0]++
	require.NoError(t, server.transactionHistory.WriteBlock(first))
	require.NoError(t, server.transactionHistory.WriteBlock(second))
	snapshot, release, err := server.acquireTransactionHistory(t.Context())
	require.NoError(t, err)
	defer func() { require.NoError(t, release()) }()
	refs, err := snapshot.SignatureRefs(first.Records[0].FirstSignature)
	require.NoError(t, err)
	require.Len(t, refs, 2, "storage keeps fork candidates separate rather than choosing one")
	for _, selected := range []transactionhistory.Block{first, second} {
		putRPCBankHashBytes(t, server.acctsDb, 20, selected.Bankhash[:])
		publishTransactionHistorySummary(t, server, selected)
		server.SetRootedBankState(20, 7, 1)
		for _, candidate := range []transactionhistory.Block{first, second} {
			summary, err := server.selectTransactionHistoryBlock(snapshot, candidate.ID)
			if candidate.ID == selected.ID {
				require.NoError(t, err)
				require.Equal(t, solana.Hash(selected.ID.Blockhash).String(), summary.Blockhash)
			} else {
				require.ErrorIs(t, err, transactionhistory.ErrUnavailable)
				require.Zero(t, summary)
			}
		}
		_, got, err := server.readTransactionHistoryBlock(t.Context(), 20)
		require.NoError(t, err)
		require.Equal(t, selected, got)
	}
}

func TestTransactionHistoryReadRejectsPartialRewind(t *testing.T) {
	server, block := transactionHistoryReadFixture(t)
	require.NoError(t, server.transactionHistory.WriteBlock(block))
	rewound := filepath.Join(server.acctsDb.AcctsDir, "rewound")
	require.NoError(t, os.WriteFile(rewound, nil, 0o600))
	_, err := server.acctsDb.RewindToBatchBoundary(10)
	require.Error(t, err)
	_, stable := server.acctsDb.CommittedAccountVersion()
	require.False(t, stable)
	require.Equal(t, uint64(20), server.acctsDb.DurableThrough())
	require.Equal(t, uint64(20), server.rootedBank.Load().Slot)
	require.Equal(t, uint64(20), server.blockHistory.Rooted())
	summary, got, err := server.readTransactionHistoryBlock(t.Context(), 20)
	require.ErrorIs(t, err, transactionhistory.ErrUnavailable,
		"the unchanged slot watermarks do not make a partially rewound account view stable")
	require.Zero(t, summary)
	require.Zero(t, got)
	require.NoError(t, os.Remove(rewound))
	_, err = server.acctsDb.RewindToBatchBoundary(10)
	require.NoError(t, err)
	_, stable = server.acctsDb.CommittedAccountVersion()
	require.True(t, stable)
	require.Equal(t, uint64(10), server.acctsDb.DurableThrough())
}
