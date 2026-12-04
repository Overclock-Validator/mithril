package sealevel

import (
	"encoding/binary"
	"errors"

	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	"github.com/Overclock-Validator/mithril/pkg/solana"
)

const MaxSeeds = 16
const MaxSeedLen = 32

func translateAndValidateSeedsInto(vm sbpf.VM, seedsAddr, seedsLen uint64, buf *[MaxSeeds][]byte) ([][]byte, error) {
	if seedsLen > MaxSeeds {
		return nil, SyscallErrMaxSeedLengthExceeded
	}

	if syscallAddressRequiresAlignment(executionCtx(vm), seedsAddr, 8) {
		return nil, errors.New("SyscallError::UnalignedPointer")
	}

	seedsData, err := vm.Translate(seedsAddr, seedsLen*16, false)
	if err != nil {
		return nil, err
	}

	seedsRet := buf[:0]
	for count := uint64(0); count < seedsLen; count++ {
		off := count * 16
		addr := binary.LittleEndian.Uint64(seedsData[off : off+8])
		length := binary.LittleEndian.Uint64(seedsData[off+8 : off+16])

		if length > MaxSeedLen {
			return nil, SyscallErrMaxSeedLengthExceeded
		}

		data, err := vm.Translate(addr, length, false)
		if err != nil {
			return nil, err
		}
		seedsRet = append(seedsRet, data)
	}

	return seedsRet, nil
}

func translateAndValidateSeeds(vm sbpf.VM, seedsAddr, seedsLen uint64) ([][]byte, error) {
	var buf [MaxSeeds][]byte
	seeds, err := translateAndValidateSeedsInto(vm, seedsAddr, seedsLen, &buf)
	if err != nil {
		return nil, err
	}
	out := make([][]byte, len(seeds))
	copy(out, seeds)
	return out, nil
}

func SyscallCreateProgramAddressImpl(vm sbpf.VM, seedsAddr, seedsLen, programIdAddr, addressAddr uint64) (uint64, error) {
	execCtx := executionCtx(vm)
	err := execCtx.ComputeMeter.Consume(cu.CUCreateProgramAddressUnits)
	if err != nil {
		return syscallCuErr()
	}

	var seedsBuf [MaxSeeds][]byte
	seeds, err := translateAndValidateSeedsInto(vm, seedsAddr, seedsLen, &seedsBuf)
	if err != nil {
		return syscallErr(err)
	}

	programId, err := vm.Translate(programIdAddr, 32, false)
	if err != nil {
		return syscallErr(err)
	}

	newAddress, err := solana.CreateProgramAddress32(seeds, programId)
	if err != nil {
		return syscallSuccess(1)
	}

	address, err := vm.Translate(addressAddr, 32, true)
	if err != nil {
		return syscallErr(err)
	}

	copy(address, newAddress[:])
	return syscallSuccess(0)
}

var SyscallCreateProgramAddress = sbpf.SyscallFunc4(SyscallCreateProgramAddressImpl)

func SyscallTryFindProgramAddressImpl(vm sbpf.VM, seedsAddr, seedsLen, programIdAddr, addressAddr, bumpSeedAddr uint64) (uint64, error) {
	execCtx := executionCtx(vm)
	err := execCtx.ComputeMeter.Consume(cu.CUCreateProgramAddressUnits)
	if err != nil {
		return syscallCuErr()
	}

	var seedsBuf [MaxSeeds][]byte
	seeds, err := translateAndValidateSeedsInto(vm, seedsAddr, seedsLen, &seedsBuf)
	if err != nil {
		return syscallErr(err)
	}

	programId, err := vm.Translate(programIdAddr, 32, false)
	if err != nil {
		return syscallErr(err)
	}

	newAddress, bumpSeed, found, err := solana.FindProgramAddress32(seeds, programId, func() error {
		return execCtx.ComputeMeter.Consume(cu.CUCreateProgramAddressUnits)
	})
	if err != nil {
		return syscallCuErr()
	}
	if found {
		bumpSeedOut, err := vm.Translate(bumpSeedAddr, 1, true)
		if err != nil {
			return syscallErr(err)
		}
		addressOut, err := vm.Translate(addressAddr, 32, true)
		if err != nil {
			return syscallErr(err)
		}
		if !isNonOverlapping(bumpSeedAddr, 1, addressAddr, 32) {
			return syscallErr(SyscallErrCopyOverlapping)
		}
		bumpSeedOut[0] = bumpSeed
		copy(addressOut, newAddress[:])
		return syscallSuccess(0)
	}

	// address not found
	return syscallSuccess(1)
}

var SyscallTryFindProgramAddress = sbpf.SyscallFunc5(SyscallTryFindProgramAddressImpl)
