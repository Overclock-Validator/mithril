package sealevel

import (
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
)

// NewSyscallVM maps the current instruction's memory the way
// executeLoadedProgram does, but runs nothing. Conformance tests use it to call
// one syscall on a VM they fill themselves. It returns the input buffer and the
// regions the VM maps at sbpf.VaddrInput; a syscall that changes the mapping
// changes these regions. The caller must call Finish on the VM.
func NewSyscallVM(execCtx *ExecutionCtx, program *sbpf.Program, heapSize int) (*sbpf.Interpreter, []byte, []sbpf.InputRegion, error) {
	txCtx := execCtx.TransactionContext
	instrCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return nil, nil, nil, err
	}
	programAcct, err := instrCtx.BorrowLastProgramAccount(txCtx)
	if err != nil {
		return nil, nil, nil, err
	}
	isLoaderDeprecated := programAcct.Owner() == a.BpfLoaderDeprecatedAddr
	programAcct.Drop()

	var input []byte
	var metadatas []serializedAcctMetadata
	var regions []sbpf.InputRegion
	if isLoaderDeprecated {
		input, _, metadatas, regions, err = serializeParametersUnaligned(execCtx)
	} else {
		input, _, metadatas, regions, err = serializeParametersAlignedInto(execCtx, nil, nil, nil, true)
	}
	if err != nil {
		return nil, nil, nil, err
	}
	execCtx.serializedAccountMetadataStack = append(execCtx.serializedAccountMetadataStack, metadatas)

	return sbpf.NewInterpreter(program, &sbpf.VMOpts{
		HeapMax:      heapSize,
		Syscalls:     executionSyscalls(execCtx),
		ComputeMeter: &execCtx.ComputeMeter,
		Context:      execCtx,
		Input:        input,
		InputRegions: regions,
		InputOnWrite: directMappedInputOnWrite,
		DisableStackFrameGaps: execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments) ||
			!program.SbpfVersion.StackFrameGaps(),
	}), input, regions, nil
}
