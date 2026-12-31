package sealevel

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// These tests pin the order and the kind of the checks in Agave's syscalls.
// A program cannot catch a syscall's error, but the compute units it leaves and
// whether it fails at all are consensus.

const (
	testInput    = sbpf.VaddrInput
	testUnmapped = uint64(0x9_0000_0000)
)

func putU64s(b []byte, values ...uint64) {
	for i, v := range values {
		binary.LittleEndian.PutUint64(b[i*8:], v)
	}
}

func requireBadAccess(t *testing.T, err error, addr uint64) {
	t.Helper()
	var bad sbpf.ExcBadAccess
	require.ErrorAs(t, err, &bad)
	require.Equal(t, addr, bad.Addr)
}

func TestSyscallsRejectMisalignedPointers(t *testing.T) {
	const misaligned = testInput + 4
	for name, call := range map[string]func(sbpf.VM) (uint64, error){
		"log data":  func(vm sbpf.VM) (uint64, error) { return SyscallLogDataImpl(vm, misaligned, 1) },
		"sha256":    func(vm sbpf.VM) (uint64, error) { return SyscallSha256Impl(vm, misaligned, 1, testInput+64) },
		"sha512":    func(vm sbpf.VM) (uint64, error) { return SyscallSha512Impl(vm, misaligned, 1, testInput+64) },
		"keccak256": func(vm sbpf.VM) (uint64, error) { return SyscallKeccak256Impl(vm, misaligned, 1, testInput+64) },
		"blake3":    func(vm sbpf.VM) (uint64, error) { return SyscallBlake3Impl(vm, misaligned, 1, testInput+64) },
		"poseidon": func(vm sbpf.VM) (uint64, error) {
			return SyscallPoseidonImpl(vm, 0, 0, misaligned, 1, testInput+64)
		},
		"memcmp result": func(vm sbpf.VM) (uint64, error) {
			return SyscallMemcmpImpl(vm, testInput, testInput, 8, testInput+66)
		},
		"program address": func(vm sbpf.VM) (uint64, error) {
			return SyscallCreateProgramAddressImpl(vm, misaligned, 1, testInput+64, testInput+96)
		},
		"sibling instruction": func(vm sbpf.VM) (uint64, error) {
			return SyscallGetProcessedSiblingInstructionImpl(vm, 0, misaligned, 0, 0, 0)
		},
	} {
		t.Run(name, func(t *testing.T) {
			vm, ctx := newMemSyscallVM(t, make([]byte, 256), nil)
			ctx.TransactionContext = &TransactionCtx{InstructionTrace: []InstructionCtx{{Data: []byte{1}}, {}, {}}, InstructionStack: []uint64{1}}
			_, err := call(vm)
			require.ErrorIs(t, err, SyscallErrUnalignedPointer)
		})
	}
}

// Programs of the deprecated loader may pass any address.
func TestDeprecatedLoaderPointersNeedNoAlignment(t *testing.T) {
	vm, _ := newMemSyscallVM(t, make([]byte, 64), nil)
	ctx := serializationTestContext(t, 1)
	executionCtx(vm).TransactionContext = ctx.TransactionContext
	_, err := translateType(vm, testInput+1, 8, 8, false)
	require.ErrorIs(t, err, SyscallErrUnalignedPointer)
	ctx.TransactionContext.Accounts.Accounts[0].Owner = a.BpfLoaderDeprecatedAddr
	_, err = translateType(vm, testInput+1, 8, 8, false)
	require.NoError(t, err)
}

func TestTranslateSlice(t *testing.T) {
	vm, _ := newMemSyscallVM(t, make([]byte, 64), nil)
	got, err := translateSlice(vm, testUnmapped+1, 0, 16, 8, false)
	require.NoError(t, err)
	require.Empty(t, got)
	_, err = translateSlice(vm, testInput, math.MaxInt64/16+1, 16, 8, false)
	require.ErrorIs(t, err, SyscallErrInvalidLength)
	_, err = translateSlice(vm, testUnmapped+1, 1, 16, 8, false)
	requireBadAccess(t, err, testUnmapped+1)
}

func TestTranslateOutputs(t *testing.T) {
	vm, _ := newMemSyscallVM(t, make([]byte, 64), nil)
	var out [2][]byte
	require.ErrorIs(t, translateOutputs(vm, []vmRange{{testInput, 16, 1}, {testInput + 15, 8, 1}}, out[:]), SyscallErrCopyOverlapping)
	require.NoError(t, translateOutputs(vm, []vmRange{{testInput, 16, 1}, {testInput + 16, 8, 1}}, out[:]))
	require.Len(t, out[0], 16)
	require.Len(t, out[1], 8)
	require.NoError(t, translateOutputs(vm, []vmRange{{testInput, 16, 1}, {testInput + 8, 0, 1}}, out[:]),
		"an empty range overlaps nothing")
}

func TestReturnDataWritesNothingOnError(t *testing.T) {
	for name, programIDAddr := range map[string]uint64{"overlap": testInput + 8, "unmapped": testUnmapped} {
		t.Run(name, func(t *testing.T) {
			input := make([]byte, 128)
			vm, ctx := newMemSyscallVM(t, input, nil)
			ctx.TransactionContext = &TransactionCtx{}
			ctx.TransactionContext.SetReturnData(solana.PublicKey{1}, bytes.Repeat([]byte{7}, 32))
			_, err := SyscallGetReturnDataImpl(vm, testInput, 32, programIDAddr)
			require.Error(t, err)
			require.Equal(t, make([]byte, 128), input)
		})
	}
}

func TestProgramAddressMapsSeedsBeforeCounting(t *testing.T) {
	vm, _ := newMemSyscallVM(t, make([]byte, 512), nil)
	_, err := SyscallCreateProgramAddressImpl(vm, testUnmapped, MaxSeeds+1, testInput, testInput)
	requireBadAccess(t, err, testUnmapped)
	_, err = SyscallTryFindProgramAddressImpl(vm, testInput, MaxSeeds+1, testInput, testInput, testInput)
	require.ErrorIs(t, err, SyscallErrMaxSeedLengthExceeded)
}

func TestSecp256k1RecoverMapsResultFirst(t *testing.T) {
	vm, _ := newMemSyscallVM(t, make([]byte, 128), nil)
	_, err := SyscallSecp256k1RecoverImpl(vm, testUnmapped, 0, testUnmapped+64, testUnmapped+128)
	requireBadAccess(t, err, testUnmapped+128)
}

func TestLogDataPaysForAllFieldsFirst(t *testing.T) {
	input := make([]byte, 64)
	putU64s(input, testUnmapped, 8, testInput, 1_000)
	vm, ctx := newMemSyscallVM(t, input, nil)
	ctx.Log = &LogRecorder{}
	ctx.ComputeMeter = cu.NewComputeMeter(3*cu.CUSyscallBaseCost + 1_007)
	_, err := SyscallLogDataImpl(vm, testInput, 2)
	require.ErrorIs(t, err, InstrErrComputationalBudgetExceeded)
	require.Zero(t, ctx.ComputeMeter.Remaining())

	ctx.ComputeMeter = cu.NewComputeMeter(3*cu.CUSyscallBaseCost + 1_008)
	_, err = SyscallLogDataImpl(vm, testInput, 2)
	requireBadAccess(t, err, testUnmapped)
	require.Zero(t, ctx.ComputeMeter.Remaining())
}

func TestSyscallsReportExhaustedBudget(t *testing.T) {
	for name, call := range map[string]func(sbpf.VM) (uint64, error){
		"memcpy": func(vm sbpf.VM) (uint64, error) { return SyscallMemcpyImpl(vm, testInput, testInput+64, 8) },
		"edwards subtract": func(vm sbpf.VM) (uint64, error) {
			return SyscallCurveGroupOpsImpl(vm, Curve25519Edwards, CurveOpSub, testInput, testInput, testInput)
		},
		"edwards multiply": func(vm sbpf.VM) (uint64, error) {
			return SyscallCurveGroupOpsImpl(vm, Curve25519Edwards, CurveOpMul, testInput, testInput, testInput)
		},
	} {
		t.Run(name, func(t *testing.T) {
			vm, ctx := newMemSyscallVM(t, make([]byte, 128), nil)
			ctx.ComputeMeter = cu.NewComputeMeter(1)
			_, err := call(vm)
			require.ErrorIs(t, err, InstrErrComputationalBudgetExceeded)
		})
	}
}

func TestSysvarSyscallsWritePaddingAsZeros(t *testing.T) {
	input := bytes.Repeat([]byte{0xff}, 512)
	vm, ctx := newMemSyscallVM(t, input, nil)
	ctx.Accounts = accounts.NewMemAccounts()
	for _, key := range [][32]byte{SysvarRentAddr, SysvarEpochRewardsAddr} {
		require.NoError(t, ctx.Accounts.SetAccount(&key, &accounts.Account{Key: key, Lamports: 1}))
	}
	WriteRentSysvar(&ctx.Accounts, SysvarRent{LamportsPerUint8Year: 1, ExemptionThreshold: 2, BurnPercent: 50})
	WriteEpochRewardsSysvar(&ctx.Accounts, SysvarEpochRewards{})
	_, err := SyscallGetRentSysvarImpl(vm, testInput)
	require.NoError(t, err)
	require.Equal(t, []byte{50, 0, 0, 0, 0, 0, 0, 0, 0xff}, input[16:25])
	_, err = SyscallGetEpochRewardsSysvarImpl(vm, testInput+128)
	require.NoError(t, err)
	require.Equal(t, append(make([]byte, 16), 0xff), input[128+80:128+97])
}
