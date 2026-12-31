package sealevel

import (
	"errors"
	"math"
	"unsafe"

	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/safemath"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
)

func isNonOverlapping(src, srcLen, dst, dstLen uint64) bool {
	if srcLen == 0 || dstLen == 0 {
		return true
	}

	if src > dst {
		return src-dst >= dstLen
	} else {
		return dst-src >= srcLen
	}
}

func syscallErrCustom(msg string) (uint64, error) {
	return math.MaxUint64, errors.New(msg)
}

func syscallCheckAligned(execCtx *ExecutionCtx) bool {
	txCtx := execCtx.TransactionContext
	if txCtx == nil {
		return true
	}
	instrCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return true
	}
	programAcct, err := instrCtx.BorrowLastProgramAccount(txCtx)
	if err != nil {
		return true
	}
	defer programAcct.Drop()

	return programAcct.Owner() != a.BpfLoaderDeprecatedAddr
}

// translateType maps one value of the given size, like Agave's translate_type:
// the address has to be mapped first and aligned second.
func translateType(vm sbpf.VM, addr, size, alignment uint64, write bool) ([]byte, error) {
	mem, err := vm.Translate(addr, size, write)
	if err != nil {
		return nil, err
	}
	// The address first: finding the program's loader costs more, and only a
	// misaligned address needs it.
	if addr%alignment != 0 && syscallCheckAligned(executionCtx(vm)) {
		return nil, SyscallErrUnalignedPointer
	}
	return mem, nil
}

// translateSlice maps count values, like Agave's translate_slice. An empty
// slice is valid at any address.
func translateSlice(vm sbpf.VM, addr, count, elemSize, alignment uint64, write bool) ([]byte, error) {
	if count == 0 {
		return nil, nil
	}
	size := safemath.SaturatingMulU64(count, elemSize)
	if size > math.MaxInt64 {
		return nil, SyscallErrInvalidLength
	}
	return translateType(vm, addr, size, alignment, write)
}

// translateBytesErr turns the error of a failed vm.Translate of bytes into
// translateSlice's. A range this long never maps, so the length only matters
// then, and hashing many short slices does not pay for the check.
func translateBytesErr(err error, size uint64) error {
	if size > math.MaxInt64 {
		return SyscallErrInvalidLength
	}
	return err
}

// vmRange is a range of VM memory that a syscall writes.
type vmRange struct {
	addr, size, alignment uint64
}

// translateOutputs maps every range for writing and refuses ranges that share
// memory, like Agave's translate_mut!. A write can copy or grow an account and
// so move its memory, which is why each range is mapped once before any result
// is kept. Overlap is judged on host memory, where an empty range has none.
func translateOutputs(vm sbpf.VM, ranges []vmRange, out [][]byte) error {
	for _, r := range ranges {
		if _, err := vm.Translate(r.addr, r.size, true); err != nil {
			return err
		}
	}
	for i, r := range ranges {
		var err error
		if out[i], err = translateSlice(vm, r.addr, r.size, 1, r.alignment, true); err != nil {
			return err
		}
	}
	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if slicesOverlap(out[i], out[j]) {
				return SyscallErrCopyOverlapping
			}
		}
	}
	return nil
}

func slicesOverlap(a, b []byte) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	aStart, bStart := uintptr(unsafe.Pointer(&a[0])), uintptr(unsafe.Pointer(&b[0]))
	return aStart < bStart+uintptr(len(b)) && bStart < aStart+uintptr(len(a))
}

func syscallParameterAddressRestricted(execCtx *ExecutionCtx, addr uint64) bool {
	return execCtx.Features.IsActive(features.SyscallParameterAddressRestrictions) && addr >= sbpf.VaddrInput
}

func syscallErr(err error) (uint64, error) {
	return math.MaxUint64, err
}

func syscallCuErr() (uint64, error) {
	return math.MaxUint64, InstrErrComputationalBudgetExceeded
}

func syscallSuccess(result uint64) (uint64, error) {
	return result, nil
}
