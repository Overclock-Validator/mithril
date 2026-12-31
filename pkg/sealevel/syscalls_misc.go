package sealevel

import (
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/Overclock-Validator/mithril/pkg/sbpf"
)

// errAborted has the text Agave gives SyscallError::Abort.
var errAborted = errors.New("SBF program panicked")

// SyscallAbortImpl is the implementation for the abort syscall. As in Agave,
// it charges nothing of its own.
func SyscallAbortImpl(_ sbpf.VM) (uint64, error) {
	return syscallErr(errAborted)
}

var SyscallAbort = sbpf.SyscallFunc0(SyscallAbortImpl)

// SyscallPanicImpl is the implementation for the panic (sol_panic_) syscall.
// The transaction fails whatever happens here, but the compute units it used
// are reported and count toward block cost limits. Like Agave, charge one unit
// for each byte of the file name before reading it.
func SyscallPanicImpl(vm sbpf.VM, fileNameAddr, len, line, column uint64) (uint64, error) {
	if err := executionCtx(vm).ComputeMeter.Consume(len); err != nil {
		return syscallCuErr()
	}

	fileName, err := vm.Translate(fileNameAddr, len, false)
	if err != nil {
		return syscallErr(err)
	}
	if !utf8.Valid(fileName) {
		return syscallErr(SyscallErrInvalidString)
	}

	return syscallErr(fmt.Errorf("SBF program Panicked in %s at %d:%d", fileName, line, column))
}

var SyscallPanic = sbpf.SyscallFunc4(SyscallPanicImpl)

//go:generate go run github.com/Overclock-Validator/mithril/pkg/sealevel/syscalls_gen syscalls.go
