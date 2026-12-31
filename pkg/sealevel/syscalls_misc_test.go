package sealevel

import (
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	"github.com/stretchr/testify/require"
)

// sol_panic_ charges one compute unit for each byte of the file name before
// it reads the name, as in Agave.
func TestSyscallPanicChargesFileName(t *testing.T) {
	const memSize = 128
	name := strings.Repeat("a", 59) + ".rs" // 62 bytes
	badAccess := func(t *testing.T, err error) {
		var bad sbpf.ExcBadAccess
		require.ErrorAs(t, err, &bad)
	}
	is := func(want error) func(*testing.T, error) {
		return func(t *testing.T, err error) { require.ErrorIs(t, err, want) }
	}
	panicked := func(want string) func(*testing.T, error) {
		return func(t *testing.T, err error) { require.EqualError(t, err, want) }
	}
	for _, tc := range []struct {
		name      string
		budget    uint64
		addr, len uint64
		check     func(*testing.T, error)
		remaining uint64
	}{
		{"charged", 1000, 0, 62, panicked("SBF program Panicked in " + name + " at 12:34"), 938},
		{"exact budget", 62, 0, 62, panicked("SBF program Panicked in " + name + " at 12:34"), 0},
		{"one short", 61, 0, 62, is(InstrErrComputationalBudgetExceeded), 0},
		{"empty name", 10, 0, 0, panicked("SBF program Panicked in  at 12:34"), 10},
		{"invalid utf8", 1000, 100, 4, is(SyscallErrInvalidString), 996},
		{"overlong utf8", 3, 104, 3, is(SyscallErrInvalidString), 0},
		{"no budget, empty name", 0, 0, 0, panicked("SBF program Panicked in  at 12:34"), 0},
		{"unreadable, charged", 1000, memSize - 4, 8, badAccess, 992},
		{"unreadable, one short", 7, memSize - 4, 8, is(InstrErrComputationalBudgetExceeded), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vm := newBls12_381SyscallTestVM(memSize)
			vm.ctx.ComputeMeter = cu.NewComputeMeter(tc.budget)
			copy(vm.mem, name)
			vm.mem[101] = 0xff
			copy(vm.mem[104:], "\xe0\x80\x80")
			_, err := SyscallPanicImpl(vm, tc.addr, tc.len, 12, 34)
			tc.check(t, err)
			require.Equal(t, tc.remaining, vm.ComputeMeter().Remaining())
		})
	}
}

// The error a program's failure is reported with follows the syscall's.
func TestSyscallPanicInstructionError(t *testing.T) {
	for _, tc := range []struct {
		budget uint64
		want   error
	}{
		{100, InstrErrProgramFailedToComplete},
		{3, InstrErrComputationalBudgetExceeded},
	} {
		vm := newBls12_381SyscallTestVM(16)
		vm.ctx.ComputeMeter = cu.NewComputeMeter(tc.budget)
		copy(vm.mem, "a.rs")
		_, err := SyscallPanicImpl(vm, 0, 4, 1, 1)
		run := &sbpf.Exception{Detail: sbpf.ExcSyscallError{Err: err}}
		require.ErrorIs(t, normalizeProgramRunErr(run), tc.want)
	}
}

func TestSyscallAbortText(t *testing.T) {
	vm := newBls12_381SyscallTestVM(0)
	before := vm.ComputeMeter().Remaining()
	_, err := SyscallAbortImpl(vm)
	require.EqualError(t, err, "SBF program panicked")
	require.Equal(t, before, vm.ComputeMeter().Remaining())
}
