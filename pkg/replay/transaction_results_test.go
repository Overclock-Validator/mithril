package replay

import (
	"fmt"
	"strings"
	"testing"

	b "github.com/Overclock-Validator/mithril/pkg/block"

	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/gagliardetto/solana-go"

	"github.com/stretchr/testify/require"
)

func TestTransactionResultsBoundNormalizedErrors(t *testing.T) {
	tx := &solana.Transaction{Signatures: []solana.Signature{{1}}}
	index, text := uint8(4), strings.Repeat("x", metadataErrorTextLimit+1)
	result := &TransactionError{ErrorType: TransactionErrorInstructionError, InstructionIndex: &index}
	for cause, want := range map[error]string{
		sealevel.InstrErrCustomCode{Code: 1}:         `{"InstructionError":[4,{"Custom":1}]}`,
		sealevel.InstrErrComputationalBudgetExceeded: `{"InstructionError":[4,"ComputationalBudgetExceeded"]}`,
	} {
		result.InstructionError = fmt.Errorf("%s: %w", text, cause)
		var capture transactionResultCapture
		capture.finish(tx, result)
		require.NoError(t, capture.err)
		require.True(t, capture.recorded)
		require.JSONEq(t, want, string(capture.result.Error))
	}
	result.InstructionError = fmt.Errorf("%s", text)
	var capture transactionResultCapture
	capture.finish(tx, result)
	require.ErrorIs(t, capture.err, txstatus.ErrResultInput)
}

func resultSessionFor(t *testing.T, block *b.Block) (*TransactionResultSession, *txstatus.ResultCache) {
	t.Helper()
	cache, err := txstatus.NewResultCache(txstatus.ResultBankID{Slot: block.ParentSlot, Blockhash: block.LastBlockhash})
	require.NoError(t, err)
	session, err := NewTransactionResultSession(cache, "verifying")
	require.NoError(t, err)
	return session, cache
}

func TestTransactionResultsWholeBlockAcceptance(t *testing.T) {
	for _, workers := range []int{0, 4} {
		for _, mode := range []string{"history off", "history busy", "rejected", "cache unavailable"} {
			t.Run(fmt.Sprintf("workers%d/%s", workers, mode), func(t *testing.T) {
				env := newLifecycleEnv(t)
				txs := transferTransactions(t, 12, 999_000)
				want := lifecycleWholeBlock(t, env, txs, workers)
				block := env.block(txs)
				block.MarkTransactionSignaturesVerified()
				session, cache := resultSessionFor(t, block)
				if mode == "cache unavailable" {
					cache.Invalidate()
				}
				var history *TransactionHistorySession
				if mode == "history busy" {
					entered, release := make(chan struct{}), make(chan struct{})
					history = &TransactionHistorySession{write: func(transactionhistory.Block) error { close(entered); <-release; return nil }}
					defer func() { close(release); requireHistorySessionStopped(t, history, nil) }()
					capture := history.begin()
					capture.Record = &blockMetadata{Slot: 6}
					history.finish(capture, true)
					<-entered
				}
				tail := &lifecycleTail{durable: env.durable}
				ctx, err := processBlockWithCaptures(env.acctsDb, block, env.epochSchedule, workers, nil,
					&persistedTracker{}, tail, NewTransactionStatusCache(), false, env.parent, history, session)
				require.NoError(t, err)
				require.Equal(t, want, lifecycleOutcomeOf(t, ctx, tail))
				require.True(t, session.current.sealed)
				require.True(t, session.current.bank.Complete)
				signatures := make([]solana.Signature, len(txs))
				for i, tx := range txs {
					signatures[i] = tx.Signatures[0]
				}
				before, err := cache.Lookup(signatures)
				if mode != "cache unavailable" {
					require.NoError(t, err)
					for _, result := range before.Results {
						require.False(t, result.Found)
					}
				}
				if mode == "rejected" {
					// Models a summary recorder or Engine.OnReplayResult rejection;
					// this is not a complete ReplayBlocks consensus-engine fixture.
					session.discard()
					got, err := cache.Lookup(signatures)
					require.NoError(t, err)
					require.Equal(t, before, got)
					return
				}
				err = session.acceptBlock(block)
				require.Nil(t, session.current)
				if mode == "cache unavailable" {
					require.ErrorIs(t, err, txstatus.ErrResultUnavailable)
					return
				}
				require.NoError(t, err)
				got, err := cache.Lookup(signatures)
				require.NoError(t, err)
				require.Equal(t, resultBlockID(block), got.Tip)
				for i, result := range got.Results {
					require.True(t, result.Found)
					require.False(t, result.Finalized)
					if i < 2 {
						require.Nil(t, result.Error)
					} else {
						require.JSONEq(t, `{"InsufficientFundsForRent":{"account_index":0}}`, string(result.Error))
					}
				}
			})
		}
	}
}

func TestTransactionResultsStreamAbortDropsPartialResults(t *testing.T) {
	txs := transferTransactions(t, 1, 999_000)
	h := newStreamingTestHarness(t)
	var capture blockResultCapture
	h.env.exec.results = &capture
	require.NoError(t, h.env.exec.executeTransactionGroup(txs[:1], nil, false))
	require.Len(t, capture.records, 1)
	require.Error(t, h.env.exec.executeTransactionGroup(txs[:1], nil, false), "duplicate aborts the candidate")
	h.exec.discard("duplicate result candidate")
	require.Error(t, capture.err)
	require.Nil(t, capture.records)
	require.False(t, capture.sealed)
}
