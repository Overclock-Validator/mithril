package replay

import (
	"errors"
	"fmt"
	"sync"

	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/tpu/txfixture"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/programs/system"
	"github.com/stretchr/testify/require"
)

func TestMetadataBudgetSurvivesCaptureReset(t *testing.T) {
	ctx, cleanup := newCommitTestSlotCtx()
	defer cleanup()
	tx := signLifecycleInstructions(t, system.NewTransferInstruction(8, txfixture.PayerPubkey(), txfixture.DestPubkey()).Build())
	var budget metadataBudget
	require.True(t, budget.reserve(metadataBlockLimit))
	capture := &transactionMetadataCapture{Record: &transactionMetadata{}, Err: errors.New("previous attempt"), budget: &budget}
	var wg sync.WaitGroup
	fee, _, err := processTransaction(ctx, &wg, tx, nil, nil, nil, false, nil, nil, capture, nil)
	wg.Wait()
	require.NoError(t, err)
	require.NotNil(t, fee)
	require.ErrorIs(t, capture.Err, errMetadataBudget)
	require.Nil(t, capture.Record)
	require.Same(t, &budget, capture.budget)
	require.Equal(t, uint64(metadataBlockLimit), budget.used.Load())
}

func TestMetadataBudgetStreamingExhaustionPreservesExecution(t *testing.T) {
	txs := transferTransactions(t, 5, 100)
	wireSize, err := txverify.TransactionWireSize(txs[0])
	require.NoError(t, err)
	charge := uint64(metadataRecordBaseCharge - solana.MaxTransactionSizeV1 + wireSize + len(txs[0].Message.AccountKeys)*metadataRecordKeyCharge)
	// Native transfers now capture two stable logs, including per-entry overhead.
	charge += uint64(2*32 + len("Program "+solana.SystemProgramID.String()+" invoke [1]") + len("Program "+solana.SystemProgramID.String()+" success"))
	for _, workers := range []int{0, 4} {
		t.Run(fmt.Sprintf("workers%d", workers), func(t *testing.T) {
			var outcomes [2]groupExecutionOutcome
			var states [2][]*accounts.Account
			for enabled := range 2 {
				env := newGroupExecutionEnv(t, workers, 10_000_000)
				func() {
					defer env.cleanup()
					defer env.exec.close()
					var capture blockMetadataCapture
					if enabled == 1 {
						// Seed prior aggregate usage instead of allocating 64 MiB.
						capture.budget.used.Store(metadataBlockLimit - 3*charge)
						env.exec.metadata = &capture
					}
					require.NoError(t, env.exec.executeTransactionGroup(txs[:2], nil, false))
					if enabled == 1 {
						require.NoError(t, capture.Err)
						require.Len(t, capture.records, 2)
						require.Equal(t, uint64(metadataBlockLimit)-charge, capture.budget.used.Load())
					}
					require.NoError(t, env.exec.executeTransactionGroup(txs[2:4], nil, false))
					require.NoError(t, env.exec.executeTransactionGroup(txs[4:], nil, false))
					outcomes[enabled] = blockMetadataGroupOutcome(t, env)
					states[enabled] = metadataFailureState(t, env.exec.slotCtx.Accounts, txs[0].Message.AccountKeys)
					if enabled == 1 {
						require.ErrorIs(t, capture.Err, errMetadataBudget)
						require.Nil(t, capture.Record)
						require.Nil(t, capture.records, "no earlier group records may survive overflow")
						require.Equal(t, uint64(metadataBlockLimit), capture.budget.used.Load())
					}
				}()
			}
			require.Equal(t, outcomes[0], outcomes[1])
			require.Equal(t, states[0], states[1])
		})
	}
}
