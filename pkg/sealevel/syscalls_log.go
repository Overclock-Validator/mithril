package sealevel

import (
	"encoding/base64"
	"fmt"
	"unicode/utf8"

	//"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/safemath"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	"github.com/gagliardetto/solana-go"
)

func SyscallLogImpl(vm sbpf.VM, ptr, strlen uint64) (uint64, error) {
	//mlog.Log.Debugf("SyscallLog")

	execCtx := executionCtx(vm)

	cost := max(cu.CUSyscallBaseCost, strlen)
	err := execCtx.ComputeMeter.Consume(cost)
	if err != nil {
		return syscallCuErr()
	}

	buf := make([]byte, strlen)
	if err = vm.Read(ptr, buf); err != nil {
		return syscallErr(err)
	}
	if !utf8.Valid(buf) {
		return syscallErr(SyscallErrInvalidString)
	}

	if !execCtx.logsDiscarded() {
		execCtx.Log.Log("Program log: " + string(buf))
	}

	return syscallSuccess(0)
}

var SyscallLog = sbpf.SyscallFunc2(SyscallLogImpl)

func SyscallLog64Impl(vm sbpf.VM, r1, r2, r3, r4, r5 uint64) (uint64, error) {
	//mlog.Log.Debugf("SyscallLog64")

	execCtx := executionCtx(vm)
	err := execCtx.ComputeMeter.Consume(cu.CULog64Units)
	if err != nil {
		return syscallCuErr()
	}

	if !execCtx.logsDiscarded() {
		msg := fmt.Sprintf("Program log: %#x, %#x, %#x, %#x, %#x\n", r1, r2, r3, r4, r5)
		execCtx.Log.Log(msg)
	}
	return syscallSuccess(0)
}

var SyscallLog64 = sbpf.SyscallFunc5(SyscallLog64Impl)

func SyscallLogCUsImpl(vm sbpf.VM) (uint64, error) {
	//mlog.Log.Debugf("SyscallLogCUs")

	execCtx := executionCtx(vm)
	err := execCtx.ComputeMeter.Consume(cu.CUSyscallBaseCost)
	if err != nil {
		return syscallCuErr()
	}

	if !execCtx.logsDiscarded() {
		msg := fmt.Sprintf("Program consumption: %d units remaining", execCtx.ComputeMeter.Remaining())
		execCtx.Log.Log(msg)
	}
	return syscallSuccess(0)
}

var SyscallLogCUs = sbpf.SyscallFunc0(SyscallLogCUsImpl)

func SyscallLogPubkeyImpl(vm sbpf.VM, pubkeyAddr uint64) (uint64, error) {
	//mlog.Log.Debugf("SyscallLogPubkey")

	execCtx := executionCtx(vm)
	err := execCtx.ComputeMeter.Consume(cu.CULogPubkeyUnits)
	if err != nil {
		return syscallCuErr()
	}

	var pubkey solana.PublicKey
	if err = vm.Read(pubkeyAddr, pubkey[:]); err != nil {
		return syscallErr(err)
	}

	if !execCtx.logsDiscarded() {
		execCtx.Log.Log("Program log: " + pubkey.String())
	}
	return syscallSuccess(0)
}

var SyscallLogPubkey = sbpf.SyscallFunc1(SyscallLogPubkeyImpl)

func SyscallLogDataImpl(vm sbpf.VM, addr uint64, len uint64) (uint64, error) {
	//mlog.Log.Debugf("SyscallLogData")

	execCtx := executionCtx(vm)
	err := execCtx.ComputeMeter.Consume(cu.CUSyscallBaseCost)
	if err != nil {
		return syscallCuErr()
	}

	mem, err := translateSlice(vm, addr, len, SolSignerSeedsCSize, 8, false)
	if err != nil {
		return syscallErr(err)
	}

	err = execCtx.ComputeMeter.Consume(safemath.SaturatingMulU64(len, cu.CUSyscallBaseCost))
	if err != nil {
		return syscallCuErr()
	}

	// All the data is paid for before any of it is mapped.
	fields := func(i uint64) (field VectorDescrC) {
		field.decode(mem[i*SolSignerSeedsCSize:])
		return field
	}
	var dataLen uint64
	for i := range len {
		dataLen = safemath.SaturatingAddU64(dataLen, fields(i).Len)
	}
	err = execCtx.ComputeMeter.Consume(dataLen)
	if err != nil {
		return syscallCuErr()
	}

	// Every translation below happens whether or not the line is kept; only
	// its encoding is skipped.
	discard := execCtx.logsDiscarded()
	msg := ""

	for i := range len {
		field := fields(i)
		data, err := translateSlice(vm, field.Addr, field.Len, 1, 1, false)
		if err != nil {
			return syscallErr(err)
		}
		if discard {
			continue
		}
		encodedStr := base64.StdEncoding.EncodeToString(data)

		msg += fmt.Sprintf("%s ", encodedStr)
	}

	if !discard {
		execCtx.Log.Log("Program log: " + msg)
	}

	return syscallSuccess(0)
}

var SyscallLogData = sbpf.SyscallFunc2(SyscallLogDataImpl)
