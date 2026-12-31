package sealevel

import (
	"encoding/binary"
	"testing"

	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestCPIRejectsMisalignedInstruction(t *testing.T) {
	for _, call := range []func(sbpf.VM, uint64, uint64, uint64, uint64, uint64) (uint64, error){
		SyscallInvokeSignedCImpl, SyscallInvokeSignedRustImpl,
	} {
		vm, _ := newMemSyscallVM(t, make([]byte, 256), nil)
		_, err := call(vm, testInput+4, 0, 0, 0, 0)
		require.ErrorIs(t, err, SyscallErrUnalignedPointer)
	}
}

func TestCPIInstructionMappedBeforeSizeCheck(t *testing.T) {
	for _, rust := range []bool{false, true} {
		_, translate := localMetaTranslators(rust)
		input := make([]byte, 256)
		dataLen := input[32:] // SolInstruction.data_len
		dataAddr := input[24:]
		if rust {
			dataLen = input[40:] // StableInstruction.data.len
		}
		putU64s(input, testInput+128) // The program id in C, the empty account list in Rust.
		binary.LittleEndian.PutUint64(dataLen, MaxCpiInstructionDataLen+1)

		vm, ctx := localMetaVM(input, 3, 100_000)
		defer vm.Finish()
		binary.LittleEndian.PutUint64(dataAddr, testUnmapped)
		_, err := translate(vm, testInput)
		requireBadAccess(t, err, testUnmapped)

		// With the data mapped, its size is the error, and nothing is charged.
		large := append(input, make([]byte, MaxCpiInstructionDataLen+1)...)
		binary.LittleEndian.PutUint64(large[24:], testInput+256)
		vm, ctx = localMetaVM(large, 3, 100_000)
		defer vm.Finish()
		_, err = translate(vm, testInput)
		require.ErrorIs(t, err, SyscallErrMaxInstructionDataLenExceeded)
		require.EqualValues(t, 100_000, ctx.ComputeMeter.Remaining())
	}
}

func TestCPISignerChecks(t *testing.T) {
	input := make([]byte, 1024)
	vm, _ := newMemSyscallVM(t, input, nil)
	translate := func(addr, n uint64) error {
		_, err := translateSigners(vm, solana.PublicKey{1}, addr, n)
		return err
	}
	requireBadAccess(t, translate(testUnmapped, MaxSigners+1), testUnmapped)
	require.ErrorIs(t, translate(testInput, MaxSigners+1), SyscallErrTooManySigners)
	require.ErrorIs(t, translate(testInput+4, 1), SyscallErrUnalignedPointer)

	// Too many seeds is an instruction error, which the transaction reports as
	// it is, but only once the list of seeds is known to be mapped.
	putU64s(input, testUnmapped, MaxSeeds+1)
	requireBadAccess(t, translate(testInput, 1), testUnmapped)
	putU64s(input, testInput+16, MaxSeeds+1)
	require.ErrorIs(t, translate(testInput, 1), InstrErrMaxSeedLengthExceeded)
}

// Only the pointers inside the two Rc<RefCell<_>> have to be mapped. The
// counters in front of them may lie outside the program's memory.
func TestCPIRustAccountInfoNeedsNoRcCounters(t *testing.T) {
	ctx, vm, caller, _ := agaveCPITestAccount(t, "copied", []byte("foo"), false)
	info := agaveCPIRustAccountInfo(t, ctx, vm, caller)
	lamports, err := vm.Read64(info.LamportsBoxAddr + solRcRefCellValueOffset)
	require.NoError(t, err)
	info.LamportsBoxAddr = sbpf.VaddrHeap - solRcRefCellValueOffset
	require.NoError(t, vm.Write64(sbpf.VaddrHeap, lamports))
	got, err := callerAccountFromAccountInfoRust(vm, ctx, 0, info, false)
	require.NoError(t, err)
	require.Equal(t, caller.Lamports, got.Lamports)
}

func TestCPIRefusesPrecompilesBeforeAccounts(t *testing.T) {
	for _, programID := range []solana.PublicKey{a.Secp256kPrecompileAddr, a.Ed25519PrecompileAddr, a.Secp256r1PrecompileAddr} {
		ctx, vm, _, _ := agaveCPITestAccount(t, "copied", nil, false)
		mem, err := vm.Translate(sbpf.VaddrHeap, 128, true)
		require.NoError(t, err)
		putU64s(mem, sbpf.VaddrHeap+64)
		copy(mem[64:], programID[:])
		_, err = SyscallInvokeSignedCImpl(vm, sbpf.VaddrHeap, 0, 0, 0, 0)
		require.ErrorIs(t, err, SyscallErrProgramNotSupported, programID.String())
		require.Len(t, ctx.TransactionContext.InstructionStack, 1)
	}
}

func TestPrepareInstructionCheckOrder(t *testing.T) {
	setup := func() (*ExecutionCtx, solana.PublicKey) {
		ctx := serializationTestContext(t, 2)
		ix, err := ctx.TransactionContext.CurrentInstructionCtx()
		require.NoError(t, err)
		ix.InstructionAccounts[0].IsWritable = false
		ix.InstructionAccounts[2].IsWritable = false // The same account again.
		return ctx, ctx.TransactionContext.Accounts.Accounts[1].Key
	}

	// An unknown program is reported before a change of privileges.
	ctx, readonly := setup()
	escalated := []AccountMeta{{Pubkey: readonly, IsWritable: true}}
	_, _, err := ctx.PrepareInstruction(Instruction{ProgramId: solana.PublicKey{0xee}, Accounts: escalated}, nil)
	require.ErrorIs(t, err, InstrErrMissingAccount)

	// A program that only the transaction knows is reported after it.
	ctx, _ = setup()
	program := ctx.TransactionContext.Accounts.Accounts[0].Key
	_, _, err = ctx.PrepareInstruction(Instruction{ProgramId: program, Accounts: escalated}, nil)
	require.ErrorIs(t, err, InstrErrPrivilegeEscalation)
	ctx, _ = setup()
	_, _, err = ctx.PrepareInstruction(Instruction{ProgramId: program}, nil)
	require.ErrorIs(t, err, InstrErrMissingAccount)

	// The program's executable flag stops counting with its feature.
	ctx, notExecutable := setup()
	_, _, err = ctx.PrepareInstruction(Instruction{ProgramId: notExecutable}, nil)
	require.ErrorIs(t, err, InstrErrAccountNotExecutable)
	ctx, _ = setup()
	ctx.Features.EnableFeature(features.RemoveAccountsExecutableFlagChecks, 0)
	_, _, err = ctx.PrepareInstruction(Instruction{ProgramId: notExecutable}, nil)
	require.NoError(t, err)
}
