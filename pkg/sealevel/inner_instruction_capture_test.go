package sealevel

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/stretchr/testify/require"
)

func TestBoundedInnerInstructionsOversizeDoesNotChangeExecution(t *testing.T) {
	// Direct invocation deliberately bypasses the syscall's size checks. The
	// optional recorder must not change the native instruction's error or CU.
	data := make([]byte, MaxCpiInstructionDataLen+1)
	data[0] = 255
	var baseline TransactionAccounts
	for _, bounded := range []bool{false, true} {
		txAccounts := NewTransactionAccounts([]accounts.Account{{
			Key: addresses.SystemProgramAddr, Owner: addresses.NativeLoaderAddr, Lamports: 1, Executable: true,
		}})
		txCtx := NewTransactionCtx(*txAccounts, 5, 64)
		parent, err := txCtx.NextInstructionCtx()
		require.NoError(t, err)
		parent.Configure([]uint64{0}, nil, nil)
		require.NoError(t, txCtx.Push())
		ctx := &ExecutionCtx{TransactionContext: txCtx, ComputeMeter: cu.NewComputeMeterDefault(), RecordInnerInstructions: true, SkipTimingMetrics: true}
		if bounded {
			ctx.EnableBoundedInnerInstructions()
		}
		require.ErrorIs(t, ctx.ProcessInstruction(data, nil, []uint64{0}), InstrErrInvalidInstructionData)
		require.Equal(t, uint64(2), txCtx.InstructionTraceLength())
		require.Equal(t, uint64(1), ctx.StackHeight())
		require.Equal(t, uint64(cu.CUSystemProgramDefaultComputeUnits), ctx.ComputeMeter.Used())
		if bounded {
			require.ErrorIs(t, ctx.InnerInstructionsCaptureError, errInnerInstructionCaptureLimit)
			require.Nil(t, ctx.InnerInstrs)
			require.Equal(t, baseline, txCtx.Accounts)
		} else {
			require.NoError(t, ctx.InnerInstructionsCaptureError)
			require.Len(t, ctx.InnerInstrs, 1)
			require.Equal(t, data, ctx.InnerInstrs[0].Data)
			baseline = txCtx.Accounts
		}
	}
}
