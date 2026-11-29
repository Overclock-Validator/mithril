package replay

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/tpu/txfixture"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func blockMetadataGroupOutcome(t *testing.T, env *groupExecutionEnv) groupExecutionOutcome {
	t.Helper()
	parent, err := env.parent.GetAccountWithoutLock(txfixture.PayerPubkey())
	require.NoError(t, err)
	return groupExecutionOutcome{
		payer: env.lamports(t, txfixture.PayerPubkey()), dest: env.lamports(t, txfixture.DestPubkey()),
		fees: env.exec.txFeeAccumulator.TotalFees, cu: env.exec.totalCU,
		processed: env.exec.processedTxCount, sigs: env.exec.processedSignatures,
		executeMask: append([]bool(nil), env.exec.execute...), modified: env.modifiedKeys(),
		parentPayerLamports: parent.Lamports,
	}
}

func requireBlockMetadataOrder(t *testing.T, txs []*solana.Transaction, records []*transactionMetadata) {
	t.Helper()
	require.Len(t, records, len(txs))
	for i, tx := range txs {
		wire, err := tx.MarshalBinary()
		require.NoError(t, err)
		record := records[i]
		require.NotNil(t, record)
		require.Equal(t, wire, record.Transaction, "transaction %d wire order", i)
		require.Equal(t, []solana.PublicKey(tx.Message.AccountKeys), record.AccountKeys)
		require.Equal(t, uint64(5_000), record.Fee)
		require.Empty(t, record.PreTokenBalances)
		require.Empty(t, record.PostTokenBalances)
		require.Equal(t, transactionTokenSnapshot{}, record.preTokens)
		require.Equal(t, transactionTokenSnapshot{}, record.postTokens)
		if i > 0 {
			require.Equal(t, records[i-1].PostBalances, record.PreBalances, "transaction %d committed boundary", i)
		}
		if i < 2 {
			require.JSONEq(t, "null", string(record.Error))
		} else {
			require.JSONEq(t, `{"InsufficientFundsForRent":{"account_index":0}}`, string(record.Error))
		}
	}
}

func TestStreamingHistoryAndResultsMatchWholeBlock(t *testing.T) {
	previous := StreamingExecutionCfg
	StreamingExecutionCfg = StreamingExecutionConfig{Enabled: true}
	t.Cleanup(func() { StreamingExecutionCfg = previous })
	env := newLifecycleEnv(t)
	txs := transferTransactions(t, 12, 999_000)
	tail := &lifecycleTail{durable: env.durable}
	block := env.block(txs)
	block.MarkTransactionSignaturesVerified()
	var whole blockMetadataCapture
	ctx, err := processBlock(env.acctsDb, block, env.epochSchedule, 4, nil,
		&persistedTracker{}, tail, NewTransactionStatusCache(), false, env.parent, &whole)
	require.NoError(t, err)
	require.NoError(t, whole.Err)
	require.NotNil(t, whole.Record)
	require.Nil(t, whole.records)
	require.Equal(t, block.Slot, whole.Record.Slot)
	require.Equal(t, block.ParentSlot, whole.Record.ParentSlot)
	require.Equal(t, block.Blockhash, whole.Record.Blockhash)
	require.Equal(t, block.ParentBankhash, whole.Record.ParentBankhash)
	require.Equal(t, ctx.FinalBankhash, whole.Record.Bankhash[:])
	requireBlockMetadataOrder(t, txs, whole.Record.Transactions)
	want := lifecycleOutcomeOf(t, ctx, tail)
	disabledWhole := lifecycleWholeBlock(t, env, txs, 4)
	requireSameLifecycleOutcome(t, disabledWhole, want)
	require.Equal(t, disabledWhole.delta, want.delta)

	for _, tc := range []struct {
		name   string
		splits []int
		suffix int
	}{{"groups", []int{3, 7}, 0}, {"groups and suffix", []int{4}, 3}, {"only suffix", nil, 12}} {
		t.Run(tc.name, func(t *testing.T) {
			disabled, _ := lifecycleStream(t, env, txs, tc.splits, tc.suffix, 4)
			var capture blockMetadataCapture
			var results blockResultCapture
			got, _ := lifecycleStreamResults(t, env, txs, tc.splits, tc.suffix, 4, &capture, &results)
			requireSameLifecycleOutcome(t, want, got)
			require.Equal(t, disabled, got, "streaming capture off/on")
			require.Equal(t, want.delta, got.delta)
			require.NoError(t, capture.Err)
			require.Equal(t, whole.Record, capture.Record, "complete ordered record survives accepted stream closure")
			require.Nil(t, capture.records)
			require.NoError(t, results.err)
			require.True(t, results.sealed)
			require.True(t, results.bank.Complete)
			require.Len(t, results.bank.Results, len(txs))
			for i, result := range results.bank.Results {
				require.Equal(t, txs[i].Signatures[0], result.Signature)
				if len(result.Error) != 0 {
					require.JSONEq(t, string(capture.Record.Transactions[i].Error), string(result.Error))
				} else {
					require.JSONEq(t, "null", string(capture.Record.Transactions[i].Error))
				}
			}
		})
	}
}
