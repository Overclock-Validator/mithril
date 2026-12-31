package conformance

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	sealevelPkg "github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// The error numbers Firedancer's syscall fixtures use for these two syscalls.
const (
	fixtureSyscallInvalidString   = 1
	fixtureSyscallAbort           = 2
	fixtureSyscallPanic           = 3
	fixtureInstrBudgetExceededErr = 38
)

// Runs Firedancer's sol_panic_ and abort fixtures: the kind of error, and the
// compute units left after it.
func TestConformance_Syscall_PanicAbort(t *testing.T) {
	for _, dir := range []string{"panic", "abort"} {
		paths, err := filepath.Glob(filepath.Join("test-vectors/syscall/fixtures", dir, "*.fix"))
		require.NoError(t, err)
		if len(paths) == 0 {
			t.Skip("test-vectors not available")
		}
		for _, path := range paths {
			t.Run(dir+"/"+filepath.Base(path), func(t *testing.T) { runPanicAbortFixture(t, path) })
		}
	}
}

func runPanicAbortFixture(t *testing.T, path string) {
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	fixture := new(SyscallFixture)
	require.NoError(t, proto.Unmarshal(data, fixture))
	in, want := fixture.GetInput(), fixture.GetOutput()
	regs, call := in.GetVmCtx(), in.GetSyscallInvocation()

	meter := cu.NewComputeMeter(in.GetInstrCtx().GetCuAvail())
	execCtx := &sealevelPkg.ExecutionCtx{Log: &sealevelPkg.LogRecorder{}, ComputeMeter: meter}
	vm := sbpf.NewInterpreter(&sbpf.Program{RO: regs.GetRodata()}, &sbpf.VMOpts{
		HeapMax:      int(regs.GetHeapMax()),
		ComputeMeter: &execCtx.ComputeMeter,
		Context:      execCtx,
	})
	defer vm.Finish()
	if prefix := call.GetHeapPrefix(); len(prefix) > 0 {
		heap, err := vm.Translate(sbpf.VaddrHeap, uint64(len(prefix)), true)
		require.NoError(t, err)
		copy(heap, prefix)
	}

	syscall, ok := sealevelPkg.Syscalls(&execCtx.Features, false, sbpf.SymbolHash(string(call.GetFunctionName())))
	require.True(t, ok)
	_, err = syscall.Invoke(vm, regs.GetR1(), regs.GetR2(), regs.GetR3(), regs.GetR4(), regs.GetR5())
	require.Error(t, err)

	switch {
	case want.GetErrorKind() == ErrKind_INSTRUCTION && want.GetError() == fixtureInstrBudgetExceededErr:
		require.ErrorIs(t, err, sealevelPkg.InstrErrComputationalBudgetExceeded)
	case want.GetErrorKind() == ErrKind_SYSCALL && want.GetError() == fixtureSyscallInvalidString:
		require.ErrorIs(t, err, sealevelPkg.SyscallErrInvalidString)
	case want.GetErrorKind() == ErrKind_SYSCALL && want.GetError() == fixtureSyscallAbort:
		require.EqualError(t, err, "SBF program panicked")
	case want.GetErrorKind() == ErrKind_SYSCALL && want.GetError() == fixtureSyscallPanic:
		require.ErrorContains(t, err, "SBF program Panicked in ")
		require.False(t, errors.Is(err, sealevelPkg.InstrErrComputationalBudgetExceeded))
	default:
		t.Fatalf("unexpected fixture result %v %d", want.GetErrorKind(), want.GetError())
	}
	require.Equal(t, want.GetCuAvail(), execCtx.ComputeMeter.Remaining())
}
