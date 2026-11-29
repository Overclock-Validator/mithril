package sealevel

import (
	"encoding/binary"

	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func stableLogTestContext() (*ExecutionCtx, *LogRecorder, []InstructionAccount, []byte) {
	txAccounts := NewTransactionAccounts([]accounts.Account{
		{Key: addresses.SystemProgramAddr, Owner: addresses.NativeLoaderAddr, Lamports: 1, Executable: true},
		{Key: solana.PublicKey{31}, Owner: addresses.SystemProgramAddr, Lamports: 100},
		{Key: solana.PublicKey{32}, Owner: addresses.SystemProgramAddr, Lamports: 100},
	})
	tx := NewTransactionCtx(*txAccounts, 5, 64)
	logger := new(LogRecorder)
	ctx := &ExecutionCtx{TransactionContext: tx, ComputeMeter: cu.NewComputeMeterDefault(), Log: logger, SkipTimingMetrics: true}
	instructionAccounts := []InstructionAccount{
		{IndexInTransaction: 1, IndexInCaller: 1, IndexInCallee: 0, IsSigner: true, IsWritable: true},
		{IndexInTransaction: 2, IndexInCaller: 2, IndexInCallee: 1, IsWritable: true},
	}
	data := make([]byte, 12)
	binary.LittleEndian.PutUint32(data, SystemProgramInstrTypeTransfer)
	binary.LittleEndian.PutUint64(data[4:], 1)
	return ctx, logger, instructionAccounts, data
}

func TestStableInstructionLogsSuccessFailureAndNesting(t *testing.T) {
	program := solana.PublicKey(addresses.SystemProgramAddr).String()
	ctx, log, instructionAccounts, data := stableLogTestContext()
	require.NoError(t, ctx.ProcessInstruction(data, instructionAccounts, []uint64{0}))
	require.Equal(t, []string{"Program " + program + " invoke [1]", "Program " + program + " success"}, log.Logs)
	ctx, log, instructionAccounts, _ = stableLogTestContext()
	require.ErrorIs(t, ctx.ProcessInstruction([]byte{255}, instructionAccounts, []uint64{0}), InstrErrInvalidInstructionData)
	require.Equal(t, []string{"Program " + program + " invoke [1]", "Program " + program + " failed: invalid instruction data"}, log.Logs)
	ctx, log, instructionAccounts, data = stableLogTestContext()
	parent, err := ctx.TransactionContext.NextInstructionCtx()
	require.NoError(t, err)
	parentAccounts := append(append([]InstructionAccount(nil), instructionAccounts...), InstructionAccount{IndexInTransaction: 0, IndexInCaller: 0, IndexInCallee: 2})
	parent.Configure([]uint64{0}, parentAccounts, nil)
	require.NoError(t, ctx.Push())
	require.NoError(t, ctx.NativeInvoke(Instruction{ProgramId: addresses.SystemProgramAddr, Data: data, Accounts: []AccountMeta{
		{Pubkey: solana.PublicKey{31}, IsSigner: true, IsWritable: true},
		{Pubkey: solana.PublicKey{32}, IsWritable: true},
	}}, nil))
	require.Equal(t, []string{"Program " + program + " invoke [2]", "Program " + program + " success"}, log.Logs)
	require.Equal(t, uint64(1), ctx.StackHeight())
}
