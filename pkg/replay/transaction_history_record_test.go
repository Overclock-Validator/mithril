package replay

import (
	"slices"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func capturedHistoryBlock(t *testing.T) *blockMetadata {
	t.Helper()
	env := newLifecycleEnv(t)
	txs := transferTransactions(t, 4, 999_000)
	block := env.block(txs)
	block.MarkTransactionSignaturesVerified()
	var capture blockMetadataCapture
	ctx, err := processBlock(env.acctsDb, block, env.epochSchedule, 4, nil,
		&persistedTracker{}, &lifecycleTail{durable: env.durable}, NewTransactionStatusCache(), false, env.parent, &capture)
	require.NoError(t, err)
	require.NoError(t, capture.Err)
	require.NotNil(t, capture.Record)
	require.Equal(t, ctx.FinalBankhash, capture.Record.Bankhash[:])
	require.Equal(t, block.LastBlockhash, capture.Record.PreviousBlockhash)
	return capture.Record
}

func TestHistoryRecordRejectsIncompleteCapture(t *testing.T) {
	original := capturedHistoryBlock(t).Transactions[0]
	for _, mutate := range []func(*transactionMetadata){
		func(record *transactionMetadata) { record.preTokens.Mints = map[solana.PublicKey]tokenMintState{} },
		func(record *transactionMetadata) { record.AccountKeys = nil },
		func(record *transactionMetadata) {
			record.AccountKeys = slices.Clone(record.AccountKeys)
			record.AccountKeys[0][0] ^= 1
		},
		func(record *transactionMetadata) { record.PostBalances = nil },
		func(record *transactionMetadata) { record.Error = nil },
		func(record *transactionMetadata) { record.Transaction = append(slices.Clone(record.Transaction), 0) },
		func(record *transactionMetadata) { record.InnerInstructions = []InnerInstructionsList{{Index: 255}} },
	} {
		record := *original
		mutate(&record)
		encoded, err := record.historyRecord()
		require.Error(t, err)
		require.Equal(t, transactionhistory.Record{}, encoded)
	}
}
