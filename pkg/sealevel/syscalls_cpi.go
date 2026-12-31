package sealevel

import (
	"bytes"
	"encoding/binary"
	"sync"

	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/mlog"

	//"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/safemath"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	mithrilsolana "github.com/Overclock-Validator/mithril/pkg/solana"
	"github.com/gagliardetto/solana-go"
)

const (
	MaxSigners                 = 16
	MaxCpiInstructionDataLen   = 10 * 1024
	MaxCpiInstructionAccounts  = 255
	MaxCpiAccountInfos         = 128
	MaxCpiAccountInfosSimd0339 = 255
	AccountInfoByteSize        = 80

	solAccountInfoCDataLenOffset    = 16
	solRcRefCellValueOffset         = 24 // two reference counts and the borrow flag
	solAccountInfoRustDataLenOffset = 32
)

func checkInstructionSize(execCtx *ExecutionCtx, numAccounts uint64, dataLen uint64) error {
	if execCtx.Features.IsActive(features.LoosenCpiSizeRestriction) {
		if dataLen > MaxCpiInstructionDataLen {
			return SyscallErrMaxInstructionDataLenExceeded
		}

		if numAccounts > MaxCpiInstructionAccounts {
			return SyscallErrMaxInstructionAccountsExceeded
		}
	} else {
		size := safemath.SaturatingAddU64(safemath.SaturatingMulU64(numAccounts, AccountMetaSize), dataLen)
		if size > cu.CUMaxCpiInstructionSize {
			return SyscallErrInstructionTooLarge
		}
	}
	return nil
}

// consumeCpiInstructionCost charges for copying the instruction data and the
// account metas. The metas cost 34 bytes each in both ABIs.
func consumeCpiInstructionCost(execCtx *ExecutionCtx, numAccounts, dataLen uint64) error {
	if !execCtx.Features.IsActive(features.LoosenCpiSizeRestriction) {
		return nil
	}
	cost := dataLen / cu.CUCpiBytesPerUnit
	if execCtx.Features.IsActive(features.IncreaseCpiAccountInfoLimit) {
		metasCost := safemath.SaturatingMulU64(numAccounts, AccountMetaSize) / cu.CUCpiBytesPerUnit
		cost = safemath.SaturatingAddU64(cost, metasCost)
	}
	if err := execCtx.ComputeMeter.Consume(cost); err != nil {
		return InstrErrComputationalBudgetExceeded
	}
	return nil
}

// translateInstructionC follows Agave's translate_instruction_common. The
// checks run in its order, because the first one that fails decides the error:
// everything is mapped, then the sizes are checked, then the copy is paid for,
// and only then the account metas are read.
func translateInstructionC(vm sbpf.VM, addr uint64) (Instruction, error) {
	execCtx := executionCtx(vm)

	ixData, err := translateType(vm, addr, SolInstructionCStructSize, 8, false)
	if err != nil {
		return Instruction{}, err
	}

	var ix SolInstructionC
	ix.decode(ixData)

	pkData, err := vm.Translate(ix.ProgramIdAddr, solana.PublicKeyLength, false)
	if err != nil {
		return Instruction{}, err
	}
	programId := solana.PublicKeyFromBytes(pkData)

	accountMetasData, err := translateSlice(vm, ix.AccountsAddr, ix.AccountsLen, SolAccountMetaCSize, 8, false)
	if err != nil {
		return Instruction{}, err
	}

	data, err := translateSlice(vm, ix.DataAddr, ix.DataLen, 1, 1, false)
	if err != nil {
		return Instruction{}, err
	}

	err = checkInstructionSize(execCtx, ix.AccountsLen, ix.DataLen)
	if err != nil {
		return Instruction{}, err
	}

	err = consumeCpiInstructionCost(execCtx, ix.AccountsLen, ix.DataLen)
	if err != nil {
		return Instruction{}, err
	}

	accounts := make([]AccountMeta, ix.AccountsLen)
	for i := range accounts {
		var accountMeta SolAccountMetaC
		accountMeta.decode(accountMetasData[i*SolAccountMetaCSize:])
		if accountMeta.IsSigner > 1 || accountMeta.IsWritable > 1 {
			return Instruction{}, InstrErrInvalidArgument
		}

		pubkeyData, err := vm.Translate(accountMeta.PubkeyAddr, solana.PublicKeyLength, false)
		if err != nil {
			return Instruction{}, err
		}
		accounts[i] = AccountMeta{
			Pubkey:     solana.PublicKeyFromBytes(pubkeyData),
			IsSigner:   accountMeta.IsSigner == 1,
			IsWritable: accountMeta.IsWritable == 1,
		}
	}

	// The instruction trace must retain the data even if the caller reuses its buffer.
	return Instruction{Accounts: accounts, Data: bytes.Clone(data), ProgramId: programId}, nil
}

// translateInstructionRust follows Agave's translate_instruction_rust, in the
// same order as translateInstructionC.
func translateInstructionRust(vm sbpf.VM, addr uint64) (Instruction, error) {
	execCtx := executionCtx(vm)

	ixData, err := translateType(vm, addr, SolInstructionRustStructSize, 8, false)
	if err != nil {
		return Instruction{}, err
	}

	var ix SolInstructionRust
	ix.decode(ixData)

	accountMetasData, err := translateSlice(vm, ix.Accounts.Addr, ix.Accounts.Len, AccountMetaSize, 1, false)
	if err != nil {
		return Instruction{}, err
	}

	data, err := translateSlice(vm, ix.Data.Addr, ix.Data.Len, 1, 1, false)
	if err != nil {
		return Instruction{}, err
	}

	err = checkInstructionSize(execCtx, ix.Accounts.Len, ix.Data.Len)
	if err != nil {
		return Instruction{}, err
	}

	err = consumeCpiInstructionCost(execCtx, ix.Accounts.Len, ix.Data.Len)
	if err != nil {
		return Instruction{}, err
	}

	accountMetas := make([]AccountMeta, ix.Accounts.Len)
	for i := range accountMetas {
		if err := accountMetas[i].decode(accountMetasData[i*AccountMetaSize:]); err != nil {
			return Instruction{}, err
		}
	}

	// The instruction trace must retain the data even if the caller reuses its buffer.
	return Instruction{Accounts: accountMetas, Data: bytes.Clone(data), ProgramId: ix.Pubkey}, nil
}

func translateSigners(vm sbpf.VM, programId solana.PublicKey, signersSeedsAddr, signersSeedsLen uint64) ([]solana.PublicKey, error) {
	if signersSeedsLen == 0 {
		return nil, nil
	}

	// As in Agave, a list has to be mapped before its length is checked.
	signerSeedsMem, err := translateSlice(vm, signersSeedsAddr, signersSeedsLen, SolSignerSeedsCSize, 8, false)
	if err != nil {
		return nil, err
	}
	if signersSeedsLen > MaxSigners {
		return nil, SyscallErrTooManySigners
	}

	pdas := make([]solana.PublicKey, 0, signersSeedsLen)
	var seedBytesBuf [MaxSeeds][]byte

	for count := uint64(0); count < signersSeedsLen; count++ {
		var signerSeed VectorDescrC
		signerSeed.decode(signerSeedsMem[count*SolSignerSeedsCSize:])

		mem, err := translateSlice(vm, signerSeed.Addr, signerSeed.Len, SolSignerSeedsCSize, 8, false)
		if err != nil {
			return nil, err
		}
		if signerSeed.Len > MaxSeeds {
			// An instruction error in Agave, so the caller sees it as such.
			return nil, InstrErrMaxSeedLengthExceeded
		}

		seedBytes := seedBytesBuf[:0]
		for i := uint64(0); i < signerSeed.Len; i++ {
			var seed VectorDescrC
			seed.decode(mem[i*SolSignerSeedsCSize:])
			seedFragmentMem, err := translateSlice(vm, seed.Addr, seed.Len, 1, 1, false)
			if err != nil {
				return nil, err
			}
			seedBytes = append(seedBytes, seedFragmentMem)
		}

		// The PDA syscalls' derivation, whose on-curve check is memoized.
		pubkey, err := mithrilsolana.CreateProgramAddress32(seedBytes, programId[:])
		if err != nil {
			return nil, PubkeyErrInvalidSeeds
		}
		pdas = append(pdas, solana.PublicKey(pubkey))
	}

	return pdas, nil
}

func isBpfLoaderUpgradebleUpgradeInstr(data []byte) bool {
	return len(data) != 0 && data[0] == 3
}

func isBpfLoaderUpgradebleSetAuthorityInstr(data []byte) bool {
	return len(data) != 0 && data[0] == 4
}

func isBpfLoaderUpgradebleSetAuthorityCheckedInstr(data []byte) bool {
	return len(data) != 0 && data[0] == 7
}

func isBpfLoaderUpgradebleCloseInstr(data []byte) bool {
	return len(data) != 0 && data[0] == 5
}

func isPrecompile(programId solana.PublicKey) bool {
	return programId == a.Secp256kPrecompileAddr ||
		programId == a.Ed25519PrecompileAddr ||
		programId == a.Secp256r1PrecompileAddr
}

func checkAuthorizedProgram(execCtx *ExecutionCtx, programId solana.PublicKey, instructionData []byte) error {

	if programId == a.NativeLoaderAddr ||
		programId == solana.BPFLoaderProgramID ||
		programId == solana.BPFLoaderDeprecatedProgramID ||
		(programId == solana.BPFLoaderUpgradeableProgramID &&
			!(isBpfLoaderUpgradebleUpgradeInstr(instructionData) ||
				isBpfLoaderUpgradebleSetAuthorityInstr(instructionData) ||
				(execCtx.Features.IsActive(features.EnableBpfLoaderSetAuthorityCheckedIx) && isBpfLoaderUpgradebleSetAuthorityCheckedInstr(instructionData)) ||
				isBpfLoaderUpgradebleCloseInstr(instructionData))) ||
		isPrecompile(programId) {
		return SyscallErrProgramNotSupported
	}

	return nil
}

func checkAccountInfos(execCtx *ExecutionCtx, numAccountInfos uint64) error {
	if execCtx.Features.IsActive(features.LoosenCpiSizeRestriction) {
		var maxAccountInfos uint64
		if execCtx.Features.IsActive(features.IncreaseCpiAccountInfoLimit) {
			maxAccountInfos = MaxCpiAccountInfosSimd0339
		} else if execCtx.Features.IsActive(features.IncreaseTxAccountLockLimit) {
			maxAccountInfos = MaxCpiAccountInfos
		} else {
			maxAccountInfos = 64
		}
		if numAccountInfos > maxAccountInfos {
			return SyscallErrMaxInstructionAccountInfosExceeded
		}
	} else {
		adjustedLen := safemath.SaturatingMulU64(numAccountInfos, solana.PublicKeyLength)
		if adjustedLen > cu.CUMaxCpiInstructionSize {
			return SyscallErrTooManyAccounts
		}
	}
	return nil
}

func cpiInvokeUnits(f *features.Features) uint64 {
	if f != nil && f.IsActive(features.IncreaseCpiAccountInfoLimit) {
		return cu.CUInvokeUnitsSimd0339
	}
	return cu.CUInvokeUnits
}

// VASA's account regions require the same AccountInfo validation as the
// parameter-address feature. Agave v4.4.1 applies these checks when reading
// the caller's serialized account data.
func cpiAccountInfoValidationActive(execCtx *ExecutionCtx) bool {
	return execCtx.Features.IsActive(features.SyscallParameterAddressRestrictions) ||
		execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments)
}

func cpiInputAddressRestricted(execCtx *ExecutionCtx, addr uint64) bool {
	return cpiAccountInfoValidationActive(execCtx) && addr >= sbpf.VaddrInput
}

func syscallParameterAddressRangeRestricted(execCtx *ExecutionCtx, addr, size uint64) bool {
	return cpiAccountInfoValidationActive(execCtx) &&
		safemath.SaturatingAddU64(addr, size) >= sbpf.VaddrInput
}

func currentSerializedAccountMetadata(execCtx *ExecutionCtx, indexInCaller uint64) (serializedAcctMetadata, error) {
	if len(execCtx.serializedAccountMetadataStack) == 0 {
		return serializedAcctMetadata{}, InstrErrMissingAccount
	}
	accountMetadatas := execCtx.serializedAccountMetadataStack[len(execCtx.serializedAccountMetadataStack)-1]
	if indexInCaller >= uint64(len(accountMetadatas)) {
		return serializedAcctMetadata{}, InstrErrMissingAccount
	}
	return accountMetadatas[indexInCaller], nil
}

func checkAccountInfoPointer(vmAddr, expectedVmAddr uint64) error {
	if vmAddr != expectedVmAddr {
		return SyscallErrInvalidPointer
	}
	return nil
}

func accountDataLenForCpi(execCtx *ExecutionCtx, refToLenInVm []byte, fallbackLen uint64) uint64 {
	if cpiAccountInfoValidationActive(execCtx) {
		return binary.LittleEndian.Uint64(refToLenInVm)
	}
	return fallbackLen
}

func checkCpiDataLength(execCtx *ExecutionCtx, dataLen, originalDataLen uint64, isLoaderDeprecated bool) error {
	if !cpiAccountInfoValidationActive(execCtx) {
		return nil
	}

	reserved := originalDataLen
	if !isLoaderDeprecated {
		reserved = safemath.SaturatingAddU64(reserved, MaxPermittedDataIncrease)
	}
	if dataLen > reserved {
		return InstrErrInvalidRealloc
	}
	return nil
}

type inputBackingTranslator interface {
	TranslateInput(addr uint64, size uint64) ([]byte, error)
}

type inputRegionDataUpdater interface {
	SetInputRegionData(addr uint64, data []byte, length uint64, writable bool, onWrite func(*sbpf.InputRegion, uint64) error) bool
}

func translateSerializedAccountData(vm sbpf.VM, execCtx *ExecutionCtx, addr, size uint64) ([]byte, error) {
	if accountDataDirectMappingActive(execCtx) {
		return nil, nil
	}
	if execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments) {
		if translator, ok := vm.(inputBackingTranslator); ok {
			return translator.TranslateInput(addr, size)
		}
	}
	return vm.Translate(addr, size, true)
}

// consumeCpiAccountDataEarly charges for an account's data at the point where
// Agave did before syscall_parameter_address_restrictions: before the data is
// mapped. With the restrictions, translateCallerAccountData charges afterwards.
func consumeCpiAccountDataEarly(execCtx *ExecutionCtx, dataLen uint64) error {
	if cpiAccountInfoValidationActive(execCtx) {
		return nil
	}
	if err := execCtx.ComputeMeter.Consume(dataLen / cu.CUCpiBytesPerUnit); err != nil {
		return InstrErrComputationalBudgetExceeded
	}
	return nil
}

func translateCallerAccountData(vm sbpf.VM, execCtx *ExecutionCtx, addr, dataLen, originalDataLen uint64, isLoaderDeprecated bool) ([]byte, error) {
	err := checkCpiDataLength(execCtx, dataLen, originalDataLen, isLoaderDeprecated)
	if err != nil {
		return nil, err
	}
	data, err := translateSerializedAccountData(vm, execCtx, addr, dataLen)
	if err != nil {
		return nil, err
	}
	if cpiAccountInfoValidationActive(execCtx) {
		if err := execCtx.ComputeMeter.Consume(dataLen / cu.CUCpiBytesPerUnit); err != nil {
			return nil, InstrErrComputationalBudgetExceeded
		}
	}
	return data, nil
}

func translateAccountInfosC(vm sbpf.VM, accountInfosAddr, accountInfosLen uint64) ([]SolAccountInfoC, []solana.PublicKey, error) {
	return translateAccountInfosCInto(vm, accountInfosAddr, accountInfosLen, nil, nil)
}

func translateAccountInfosCInto(vm sbpf.VM, accountInfosAddr, accountInfosLen uint64, infosBuf []SolAccountInfoC, keysBuf []solana.PublicKey) ([]SolAccountInfoC, []solana.PublicKey, error) {
	size := safemath.SaturatingMulU64(accountInfosLen, SolAccountInfoCSize)
	execCtx := executionCtx(vm)
	if syscallParameterAddressRangeRestricted(execCtx, accountInfosAddr, size) {
		return nil, nil, SyscallErrInvalidPointer
	}

	accountInfosData, err := translateSlice(vm, accountInfosAddr, accountInfosLen, SolAccountInfoCSize, 8, false)
	if err != nil {
		return nil, nil, err
	}

	err = checkAccountInfos(execCtx, accountInfosLen)
	if err != nil {
		return nil, nil, err
	}

	// translateSlice returned exactly accountInfosLen complete records.
	var accountInfos []SolAccountInfoC
	if cap(infosBuf) > 0 && uint64(cap(infosBuf)) >= accountInfosLen {
		accountInfos = infosBuf[:accountInfosLen]
	} else {
		accountInfos = make([]SolAccountInfoC, accountInfosLen)
	}
	for i := range accountInfos {
		accountInfos[i].decode(accountInfosData[i*SolAccountInfoCSize:])
	}

	if execCtx.Features.IsActive(features.IncreaseCpiAccountInfoLimit) {
		acctInfosBytes := safemath.SaturatingMulU64(uint64(len(accountInfos)), AccountInfoByteSize)
		err = execCtx.ComputeMeter.Consume(acctInfosBytes / cu.CUCpiBytesPerUnit)
		if err != nil {
			return nil, nil, InstrErrComputationalBudgetExceeded
		}
	}

	var accountInfoKeys []solana.PublicKey
	if cap(keysBuf) > 0 && cap(keysBuf) >= len(accountInfos) {
		accountInfoKeys = keysBuf[:0]
	} else {
		accountInfoKeys = make([]solana.PublicKey, 0, len(accountInfos))
	}
	for _, acctInfo := range accountInfos {
		keyData, err := vm.Translate(acctInfo.KeyAddr, 32, false)
		if err != nil {
			return nil, nil, err
		}
		accountInfoKeys = append(accountInfoKeys, solana.PublicKeyFromBytes(keyData))
	}

	return accountInfos, accountInfoKeys, nil
}

func translateAccountInfosRust(vm sbpf.VM, accountInfosAddr, accountInfosLen uint64) ([]SolAccountInfoRust, []solana.PublicKey, error) {
	return translateAccountInfosRustInto(vm, accountInfosAddr, accountInfosLen, nil, nil)
}

func translateAccountInfosRustInto(vm sbpf.VM, accountInfosAddr, accountInfosLen uint64, infosBuf []SolAccountInfoRust, keysBuf []solana.PublicKey) ([]SolAccountInfoRust, []solana.PublicKey, error) {
	size := safemath.SaturatingMulU64(accountInfosLen, SolAccountInfoRustSize)
	execCtx := executionCtx(vm)
	if syscallParameterAddressRangeRestricted(execCtx, accountInfosAddr, size) {
		return nil, nil, SyscallErrInvalidPointer
	}

	accountInfosData, err := translateSlice(vm, accountInfosAddr, accountInfosLen, SolAccountInfoRustSize, 8, false)
	if err != nil {
		return nil, nil, err
	}

	err = checkAccountInfos(execCtx, accountInfosLen)
	if err != nil {
		return nil, nil, err
	}

	// translateSlice returned exactly accountInfosLen complete records.
	var accountInfos []SolAccountInfoRust
	if cap(infosBuf) > 0 && uint64(cap(infosBuf)) >= accountInfosLen {
		accountInfos = infosBuf[:accountInfosLen]
	} else {
		accountInfos = make([]SolAccountInfoRust, accountInfosLen)
	}
	for i := range accountInfos {
		accountInfos[i].decode(accountInfosData[i*SolAccountInfoRustSize:])
	}

	if execCtx.Features.IsActive(features.IncreaseCpiAccountInfoLimit) {
		acctInfosBytes := safemath.SaturatingMulU64(uint64(len(accountInfos)), AccountInfoByteSize)
		err = execCtx.ComputeMeter.Consume(acctInfosBytes / cu.CUCpiBytesPerUnit)
		if err != nil {
			return nil, nil, InstrErrComputationalBudgetExceeded
		}
	}

	var accountInfoKeys []solana.PublicKey
	if cap(keysBuf) > 0 && cap(keysBuf) >= len(accountInfos) {
		accountInfoKeys = keysBuf[:0]
	} else {
		accountInfoKeys = make([]solana.PublicKey, 0, len(accountInfos))
	}
	for _, acctInfo := range accountInfos {
		keyData, err := vm.Translate(acctInfo.PubkeyAddr, 32, false)
		if err != nil {
			return nil, nil, err
		}
		accountInfoKeys = append(accountInfoKeys, solana.PublicKeyFromBytes(keyData))
	}

	return accountInfos, accountInfoKeys, nil
}

func callerAccountFromAccountInfoC(vm sbpf.VM, execCtx *ExecutionCtx, indexInCaller, callerAcctIdx uint64, accountInfo SolAccountInfoC, accountInfosAddr uint64, isLoaderDeprecated bool) (CallerAccount, error) {
	originalDataLen := accountInfo.DataLen
	var accountMetadata serializedAcctMetadata
	var err error
	usesSerializedAccountMetadata := execCtx.Features.IsActive(features.SyscallParameterAddressRestrictions) ||
		execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments)
	if usesSerializedAccountMetadata {
		accountMetadata, err = currentSerializedAccountMetadata(execCtx, indexInCaller)
		if err != nil {
			return CallerAccount{}, err
		}
		originalDataLen = accountMetadata.originalDataLen
	}
	if cpiAccountInfoValidationActive(execCtx) {
		if err = checkAccountInfoPointer(accountInfo.KeyAddr, accountMetadata.vmKeyAddr); err != nil {
			return CallerAccount{}, err
		}
		if err = checkAccountInfoPointer(accountInfo.OwnerAddr, accountMetadata.vmOwnerAddr); err != nil {
			return CallerAccount{}, err
		}
		if err = checkAccountInfoPointer(accountInfo.LamportsAddr, accountMetadata.vmLamportsAddr); err != nil {
			return CallerAccount{}, err
		}
		if err = checkAccountInfoPointer(accountInfo.DataAddr, accountMetadata.vmDataAddr); err != nil {
			return CallerAccount{}, err
		}
	}

	lamports, err := translateType(vm, accountInfo.LamportsAddr, 8, 8, true)
	if err != nil {
		return CallerAccount{}, err
	}

	owner, err := vm.Translate(accountInfo.OwnerAddr, solana.PublicKeyLength, true)
	if err != nil {
		return CallerAccount{}, err
	}

	if err = consumeCpiAccountDataEarly(execCtx, accountInfo.DataLen); err != nil {
		return CallerAccount{}, err
	}

	dataLenVmAddr := accountInfosAddr + (callerAcctIdx * SolAccountInfoCSize) + solAccountInfoCDataLenOffset
	if cpiInputAddressRestricted(execCtx, dataLenVmAddr) {
		return CallerAccount{}, SyscallErrInvalidPointer
	}

	refToLenInVm, err := vm.Translate(dataLenVmAddr, 8, true)
	if err != nil {
		return CallerAccount{}, err
	}

	dataLen := accountDataLenForCpi(execCtx, refToLenInVm, accountInfo.DataLen)
	serializedData, err := translateCallerAccountData(vm, execCtx, accountInfo.DataAddr, dataLen, originalDataLen, isLoaderDeprecated)
	if err != nil {
		return CallerAccount{}, err
	}

	callerAcct := CallerAccount{Lamports: lamports, Owner: owner, OriginalDataLen: originalDataLen,
		SerializedData: serializedData, VmDataAddr: accountInfo.DataAddr, RefToLenInVm: refToLenInVm}

	return callerAcct, nil
}

func callerAccountFromAccountInfoRust(vm sbpf.VM, execCtx *ExecutionCtx, indexInCaller uint64, accountInfo SolAccountInfoRust, isLoaderDeprecated bool) (CallerAccount, error) {
	var accountMetadata serializedAcctMetadata
	var err error
	usesSerializedAccountMetadata := execCtx.Features.IsActive(features.SyscallParameterAddressRestrictions) ||
		execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments)
	if usesSerializedAccountMetadata {
		accountMetadata, err = currentSerializedAccountMetadata(execCtx, indexInCaller)
		if err != nil {
			return CallerAccount{}, err
		}
	}
	if cpiAccountInfoValidationActive(execCtx) {
		if err = checkAccountInfoPointer(accountInfo.PubkeyAddr, accountMetadata.vmKeyAddr); err != nil {
			return CallerAccount{}, err
		}
		if err = checkAccountInfoPointer(accountInfo.OwnerAddr, accountMetadata.vmOwnerAddr); err != nil {
			return CallerAccount{}, err
		}
	}

	// Only the pointer inside the Rc<RefCell<&mut u64>> has to be mapped, not
	// its reference counts.
	lamportsPtrAddr := accountInfo.LamportsBoxAddr + solRcRefCellValueOffset
	lamportsPtr, err := translateType(vm, lamportsPtrAddr, 8, 8, false)
	if err != nil {
		return CallerAccount{}, err
	}
	lamportsAddr := binary.LittleEndian.Uint64(lamportsPtr)
	if cpiInputAddressRestricted(execCtx, lamportsPtrAddr) {
		return CallerAccount{}, SyscallErrInvalidPointer
	}
	if cpiAccountInfoValidationActive(execCtx) {
		if err = checkAccountInfoPointer(lamportsAddr, accountMetadata.vmLamportsAddr); err != nil {
			return CallerAccount{}, err
		}
	}

	lamports, err := translateType(vm, lamportsAddr, 8, 8, true)
	if err != nil {
		return CallerAccount{}, err
	}

	owner, err := vm.Translate(accountInfo.OwnerAddr, solana.PublicKeyLength, true)
	if err != nil {
		return CallerAccount{}, err
	}

	dataSliceAddr := accountInfo.DataBoxAddr + solRcRefCellValueOffset
	if cpiInputAddressRestricted(execCtx, dataSliceAddr) {
		return CallerAccount{}, SyscallErrInvalidPointer
	}

	dataSliceBytes, err := translateType(vm, dataSliceAddr, SolSignerSeedsCSize, 8, false)
	if err != nil {
		return CallerAccount{}, err
	}

	var dataSlice VectorDescrC
	dataSlice.decode(dataSliceBytes)

	originalDataLen := dataSlice.Len
	if usesSerializedAccountMetadata {
		originalDataLen = accountMetadata.originalDataLen
	}
	if cpiAccountInfoValidationActive(execCtx) {
		if err = checkAccountInfoPointer(dataSlice.Addr, accountMetadata.vmDataAddr); err != nil {
			return CallerAccount{}, err
		}
	}
	if err = consumeCpiAccountDataEarly(execCtx, dataSlice.Len); err != nil {
		return CallerAccount{}, err
	}

	dataLenVmAddr := accountInfo.DataBoxAddr + solAccountInfoRustDataLenOffset
	if cpiInputAddressRestricted(execCtx, dataLenVmAddr) {
		return CallerAccount{}, SyscallErrInvalidPointer
	}

	refToLenInVm, err := vm.Translate(dataLenVmAddr, 8, true)
	if err != nil {
		return CallerAccount{}, err
	}

	dataLen := accountDataLenForCpi(execCtx, refToLenInVm, dataSlice.Len)
	serializedData, err := translateCallerAccountData(vm, execCtx, dataSlice.Addr, dataLen, originalDataLen, isLoaderDeprecated)
	if err != nil {
		return CallerAccount{}, err
	}

	callerAcct := CallerAccount{Lamports: lamports, Owner: owner, OriginalDataLen: originalDataLen,
		SerializedData: serializedData, VmDataAddr: dataSlice.Addr, RefToLenInVm: refToLenInVm}

	return callerAcct, nil
}

func updateCalleeAccount(vm sbpf.VM, execCtx *ExecutionCtx, callerAccount CallerAccount, calleeAccount *BorrowedAccount) (bool, error) {
	var err error
	mustUpdateCaller := false

	callerLamports := binary.LittleEndian.Uint64(callerAccount.Lamports)
	if calleeAccount.Account.Lamports != callerLamports {
		err = calleeAccount.SetLamports(callerLamports, execCtx.Features)
		if err != nil {
			return false, err
		}
	}

	if execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments) {
		directMapping := accountDataDirectMappingActive(execCtx)
		prevLen := uint64(len(calleeAccount.Data()))
		postLen := binary.LittleEndian.Uint64(callerAccount.RefToLenInVm)
		if prevLen != postLen {
			if !directMapping && postLen < prevLen {
				previousSerializedData, translateErr := translateSerializedAccountData(vm, execCtx, callerAccount.VmDataAddr, prevLen)
				if translateErr != nil {
					return false, translateErr
				}
				if uint64(len(previousSerializedData)) < prevLen {
					return false, InstrErrAccountDataTooSmall
				}
				for i := postLen; i < prevLen; i++ {
					previousSerializedData[i] = 0
				}
			}
			err = calleeAccount.SetDataLength(postLen, execCtx.Features)
			if err != nil {
				return false, err
			}
			mustUpdateCaller = true
		}

		if !directMapping && calleeAccount.DataCanBeChanged(execCtx.Features) == nil {
			if uint64(len(callerAccount.SerializedData)) < postLen {
				return false, InstrErrAccountDataTooSmall
			}
			err = calleeAccount.SetData(execCtx.Features, bytes.Clone(callerAccount.SerializedData[:postLen]))
			if err != nil {
				return false, err
			}
		}
	} else {
		err1 := calleeAccount.CanDataBeResized(uint64(len(callerAccount.SerializedData)), execCtx.Features)
		err2 := calleeAccount.DataCanBeChanged(execCtx.Features)

		if err1 != nil {
			err = err1
		} else if err2 != nil {
			err = err2
		}

		// can't change data
		if err != nil {
			if !bytes.Equal(callerAccount.SerializedData, calleeAccount.Data()) {
				return false, err
			}
			err = nil
		} else {
			err = calleeAccount.SetData(execCtx.Features, bytes.Clone(callerAccount.SerializedData))
			if err != nil {
				return false, err
			}
		}
	}

	if calleeAccount.Owner() != solana.PublicKeyFromBytes(callerAccount.Owner) {
		err = calleeAccount.SetOwner(execCtx.Features, solana.PublicKeyFromBytes(callerAccount.Owner))
		if err == nil {
			mustUpdateCaller = true
		}
	}

	return mustUpdateCaller, err
}

func updateCallerAccount(vm sbpf.VM, callerAcct *CallerAccount, calleeAcct *BorrowedAccount, isLoaderDeprecated bool) error {
	binary.LittleEndian.PutUint64(callerAcct.Lamports, calleeAcct.Lamports())
	copy(callerAcct.Owner, calleeAcct.Account.Owner[:])

	prevLen := binary.LittleEndian.Uint64(callerAcct.RefToLenInVm)
	postLen := uint64(len(calleeAcct.Data()))
	execCtx := executionCtx(vm)
	syscallParameterAddressRestrictions := cpiAccountInfoValidationActive(execCtx)
	directMapping := accountDataDirectMappingActive(execCtx)
	maxPermittedIncrease := uint64(MaxPermittedDataIncrease)
	if syscallParameterAddressRestrictions && isLoaderDeprecated {
		maxPermittedIncrease = 0
	}
	addressSpaceReservedForAccount := safemath.SaturatingAddU64(callerAcct.OriginalDataLen, maxPermittedIncrease)

	if postLen > addressSpaceReservedForAccount && (syscallParameterAddressRestrictions || prevLen != postLen) {
		return InstrErrInvalidRealloc
	}

	if prevLen != postLen {
		if !directMapping && postLen < prevLen {
			if uint64(len(callerAcct.SerializedData)) < postLen {
				return InstrErrAccountDataTooSmall
			}
			for i := postLen; i < uint64(len(callerAcct.SerializedData)); i++ {
				callerAcct.SerializedData[i] = 0
			}
		}

		if !directMapping {
			sd, err := translateSerializedAccountData(vm, execCtx, callerAcct.VmDataAddr, postLen)
			if err != nil {
				return err
			}
			callerAcct.SerializedData = sd
		}

		binary.LittleEndian.PutUint64(callerAcct.RefToLenInVm, postLen)

		ptrAddr := safemath.SaturatingSubU64(callerAcct.VmDataAddr, 8)
		serializedLenSlice, err := vm.Translate(ptrAddr, 8, false)
		if err != nil {
			return err
		}

		binary.LittleEndian.PutUint64(serializedLenSlice, postLen)
	}

	if directMapping {
		return nil
	}

	toSlice := callerAcct.SerializedData
	fromSlice := calleeAcct.Data()

	if uint64(len(fromSlice)) < postLen {
		return SyscallErrInvalidLength
	}

	fromSlice = fromSlice[:postLen]

	if len(toSlice) != len(fromSlice) {
		return InstrErrAccountDataTooSmall
	}

	copy(toSlice, fromSlice)

	return nil
}

func updateCallerAccountRegion(vm sbpf.VM, execCtx *ExecutionCtx, callerAcct *CallerAccount, calleeAcct *BorrowedAccount, isLoaderDeprecated bool) error {
	reserved := callerAcct.OriginalDataLen
	if !isLoaderDeprecated {
		reserved = safemath.SaturatingAddU64(reserved, MaxPermittedDataIncrease)
	}
	if reserved == 0 {
		return nil
	}

	writable := calleeAcct.DataCanBeChanged(execCtx.Features) == nil
	if accountDataDirectMappingActive(execCtx) {
		updater, ok := vm.(inputRegionDataUpdater)
		if !ok {
			return nil
		}
		// CPI may change ownership as well as data. Rebuild the growth/COW
		// handler from the returned account, as Agave's
		// update_caller_account_region/create_memory_region_of_account do.
		// Newly owned accounts need a handler; accounts no longer owned must
		// lose it. Shared accounts remain read-only until their first write.
		data, writable, onWrite, err := directMappedAccountData(execCtx, calleeAcct, reserved)
		if err != nil {
			return err
		}
		if !updater.SetInputRegionData(callerAcct.VmDataAddr, data, uint64(len(data)), writable, onWrite) {
			return InstrErrMissingAccount
		}
	} else {
		updater, ok := vm.(inputRegionDataUpdater)
		if !ok {
			return nil
		}
		// CPI may change the account owner or length. Keep the serialized
		// backing, and restore the copied region's growth handler accordingly.
		onWrite := copiedAccountDataOnWrite(execCtx, calleeAcct, reserved)
		if !updater.SetInputRegionData(callerAcct.VmDataAddr, nil, uint64(len(calleeAcct.Data())), writable, onWrite) {
			return InstrErrMissingAccount
		}
	}
	return nil
}

func translateAndUpdateAccountsC(vm sbpf.VM, instructionAccts []InstructionAccount, programIndices []uint64, accountInfoKeys []solana.PublicKey, accountInfos []SolAccountInfoC, accountInfosAddr uint64, isLoaderDeprecated bool) (TranslatedAccounts, error) {
	execCtx := executionCtx(vm)
	txCtx := execCtx.TransactionContext
	syscallParameterAddressRestrictions := cpiAccountInfoValidationActive(execCtx)

	ixCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return nil, err
	}

	accounts := make(TranslatedAccounts, 0, len(instructionAccts)+1)

	idx := len(programIndices) - 1
	if idx < 0 {
		mlog.Log.Debugf("translateAndUpdateAccountsC InstrErrMissingAccount [1]")
		return nil, InstrErrMissingAccount
	}
	programAcctIdx := programIndices[idx]
	accounts = append(accounts, TranslatedAccount{IndexOfAccount: programAcctIdx, CallerAccount: nil})

	callerAccts := make([]CallerAccount, 0, len(instructionAccts))
	for instructionAcctIdx, instructionAcct := range instructionAccts {
		if uint64(instructionAcctIdx) != instructionAcct.IndexInCallee {
			continue
		}

		calleeAcct, err := ixCtx.BorrowInstructionAccount(txCtx, instructionAcct.IndexInCaller)
		if err != nil {
			return nil, err
		}

		accountKey, err := txCtx.KeyOfAccountAtIndex(instructionAcct.IndexInTransaction)
		if err != nil {
			calleeAcct.Drop()
			return nil, err
		}

		if calleeAcct.IsExecutable() {
			cost := uint64(len(calleeAcct.Data()) / cu.CUCpiBytesPerUnit)
			err = execCtx.ComputeMeter.Consume(cost)
			calleeAcct.Drop()
			if err != nil {
				return nil, InstrErrComputationalBudgetExceeded
			}
			accounts = append(accounts, TranslatedAccount{IndexOfAccount: instructionAcct.IndexInCaller, CallerAccount: nil})
			continue
		}

		found := false
		for index, accountInfoKey := range accountInfoKeys {
			if accountKey != accountInfoKey {
				continue
			}
			found = true

			accountInfo := accountInfos[index]
			callerAcct, err := callerAccountFromAccountInfoC(vm, execCtx, instructionAcct.IndexInCaller, uint64(index), accountInfo, accountInfosAddr, isLoaderDeprecated)
			if err != nil {
				calleeAcct.Drop()
				return nil, err
			}

			mustUpdateCaller := false
			if !syscallParameterAddressRestrictions {
				mustUpdateCaller, err = updateCalleeAccount(vm, execCtx, callerAcct, calleeAcct)
				if err != nil {
					calleeAcct.Drop()
					return nil, err
				}
			}

			var c *CallerAccount
			if instructionAcct.IsWritable || syscallParameterAddressRestrictions {
				callerAccts = append(callerAccts, callerAcct)
				c = &callerAccts[len(callerAccts)-1]
			}
			accounts = append(accounts, TranslatedAccount{
				IndexOfAccount:      instructionAcct.IndexInCaller,
				CallerAccount:       c,
				UpdateCallerAccount: instructionAcct.IsWritable,
				UpdateCallerRegion:  instructionAcct.IsWritable || mustUpdateCaller || syscallParameterAddressRestrictions,
			})
			break
		}
		calleeAcct.Drop()
		if !found {
			return nil, InstrErrMissingAccount
		}
	}

	if syscallParameterAddressRestrictions {
		for accountIdx := range accounts {
			account := &accounts[accountIdx]
			if account.CallerAccount == nil {
				continue
			}

			calleeAcct, err := ixCtx.BorrowInstructionAccount(txCtx, account.IndexOfAccount)
			if err != nil {
				return nil, err
			}
			mustUpdateCaller, err := updateCalleeAccount(vm, execCtx, *account.CallerAccount, calleeAcct)
			calleeAcct.Drop()
			if err != nil {
				return nil, err
			}
			account.UpdateCallerRegion = account.UpdateCallerAccount || mustUpdateCaller
		}
	}

	return accounts, nil
}

func translateAndUpdateAccountsRust(vm sbpf.VM, instructionAccts []InstructionAccount, programIndices []uint64, accountInfoKeys []solana.PublicKey, accountInfos []SolAccountInfoRust, accountInfosAddr uint64, isLoaderDeprecated bool) (TranslatedAccounts, error) {
	execCtx := executionCtx(vm)
	txCtx := execCtx.TransactionContext
	syscallParameterAddressRestrictions := cpiAccountInfoValidationActive(execCtx)

	ixCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return nil, err
	}

	accounts := make(TranslatedAccounts, 0, len(instructionAccts)+1)

	idx := len(programIndices) - 1
	if idx < 0 {
		return nil, InstrErrMissingAccount
	}
	programAcctIdx := programIndices[idx]
	accounts = append(accounts, TranslatedAccount{IndexOfAccount: programAcctIdx, CallerAccount: nil})

	callerAccts := make([]CallerAccount, 0, len(instructionAccts))
	for instructionAcctIdx, instructionAcct := range instructionAccts {
		if uint64(instructionAcctIdx) != instructionAcct.IndexInCallee {
			continue
		}

		calleeAcct, err := ixCtx.BorrowInstructionAccount(txCtx, instructionAcct.IndexInCaller)
		if err != nil {
			return nil, err
		}

		accountKey, err := txCtx.KeyOfAccountAtIndex(instructionAcct.IndexInTransaction)
		if err != nil {
			calleeAcct.Drop()
			return nil, err
		}

		if calleeAcct.IsExecutable() {
			cost := uint64(len(calleeAcct.Data()) / cu.CUCpiBytesPerUnit)
			err = execCtx.ComputeMeter.Consume(cost)
			calleeAcct.Drop()
			if err != nil {
				return nil, InstrErrComputationalBudgetExceeded
			}
			accounts = append(accounts, TranslatedAccount{IndexOfAccount: instructionAcct.IndexInCaller, CallerAccount: nil})
			continue
		}

		found := false
		for index, accountInfoKey := range accountInfoKeys {
			if accountKey != accountInfoKey {
				continue
			}
			found = true

			accountInfo := accountInfos[index]
			callerAcct, err := callerAccountFromAccountInfoRust(vm, execCtx, instructionAcct.IndexInCaller, accountInfo, isLoaderDeprecated)
			if err != nil {
				calleeAcct.Drop()
				return nil, err
			}

			mustUpdateCaller := false
			if !syscallParameterAddressRestrictions {
				mustUpdateCaller, err = updateCalleeAccount(vm, execCtx, callerAcct, calleeAcct)
				if err != nil {
					calleeAcct.Drop()
					return nil, err
				}
			}

			var c *CallerAccount
			if instructionAcct.IsWritable || syscallParameterAddressRestrictions {
				callerAccts = append(callerAccts, callerAcct)
				c = &callerAccts[len(callerAccts)-1]
			}
			accounts = append(accounts, TranslatedAccount{
				IndexOfAccount:      instructionAcct.IndexInCaller,
				CallerAccount:       c,
				UpdateCallerAccount: instructionAcct.IsWritable,
				UpdateCallerRegion:  instructionAcct.IsWritable || mustUpdateCaller || syscallParameterAddressRestrictions,
			})
			break
		}
		calleeAcct.Drop()
		if !found {
			return nil, InstrErrMissingAccount
		}
	}

	if syscallParameterAddressRestrictions {
		for accountIdx := range accounts {
			account := &accounts[accountIdx]
			if account.CallerAccount == nil {
				continue
			}

			calleeAcct, err := ixCtx.BorrowInstructionAccount(txCtx, account.IndexOfAccount)
			if err != nil {
				return nil, err
			}
			mustUpdateCaller, err := updateCalleeAccount(vm, execCtx, *account.CallerAccount, calleeAcct)
			calleeAcct.Drop()
			if err != nil {
				return nil, err
			}
			account.UpdateCallerRegion = account.UpdateCallerAccount || mustUpdateCaller
		}
	}

	return accounts, nil
}

type cpiInfosScratch struct {
	infosC    []SolAccountInfoC
	infosRust []SolAccountInfoRust
	keys      []solana.PublicKey
}

var cpiInfosPool = sync.Pool{
	New: func() any {
		return &cpiInfosScratch{
			infosC:    make([]SolAccountInfoC, 0, 64),
			infosRust: make([]SolAccountInfoRust, 0, 64),
			keys:      make([]solana.PublicKey, 0, 64),
		}
	},
}

func translateAccountsC(vm sbpf.VM, instructionAccts []InstructionAccount, programIndices []uint64, accountInfosAddr uint64, accountInfosLen uint64, isLoaderDeprecated bool) (TranslatedAccounts, error) {
	sc := cpiInfosPool.Get().(*cpiInfosScratch)
	accountInfos, accountInfoKeys, err := translateAccountInfosCInto(vm, accountInfosAddr, accountInfosLen, sc.infosC[:0], sc.keys[:0])
	if err != nil {
		cpiInfosPool.Put(sc)
		return nil, err
	}
	if cap(accountInfos) > cap(sc.infosC) {
		sc.infosC = accountInfos[:0]
	}
	if cap(accountInfoKeys) > cap(sc.keys) {
		sc.keys = accountInfoKeys[:0]
	}
	out, err := translateAndUpdateAccountsC(vm, instructionAccts, programIndices, accountInfoKeys, accountInfos, accountInfosAddr, isLoaderDeprecated)
	cpiInfosPool.Put(sc)
	return out, err
}

func translateAccountsRust(vm sbpf.VM, instructionAccts []InstructionAccount, programIndices []uint64, accountInfosAddr uint64, accountInfosLen uint64, isLoaderDeprecated bool) (TranslatedAccounts, error) {
	sc := cpiInfosPool.Get().(*cpiInfosScratch)
	accountInfos, accountInfoKeys, err := translateAccountInfosRustInto(vm, accountInfosAddr, accountInfosLen, sc.infosRust[:0], sc.keys[:0])
	if err != nil {
		cpiInfosPool.Put(sc)
		return nil, err
	}
	if cap(accountInfos) > cap(sc.infosRust) {
		sc.infosRust = accountInfos[:0]
	}
	if cap(accountInfoKeys) > cap(sc.keys) {
		sc.keys = accountInfoKeys[:0]
	}
	out, err := translateAndUpdateAccountsRust(vm, instructionAccts, programIndices, accountInfoKeys, accountInfos, accountInfosAddr, isLoaderDeprecated)
	cpiInfosPool.Put(sc)
	return out, err
}

// SyscallInvokeSignedCImpl is an implementation of the sol_invoke_signed_c syscall
func SyscallInvokeSignedCImpl(vm sbpf.VM, instructionAddr, accountInfosAddr, accountInfosLen, signerSeedsAddr, signerSeedsLen uint64) (uint64, error) {
	execCtx := executionCtx(vm)
	err := execCtx.ComputeMeter.Consume(cpiInvokeUnits(&execCtx.Features))
	if err != nil {
		return syscallCuErr()
	}

	// translate instruction
	ix, err := translateInstructionC(vm, instructionAddr)
	if err != nil {
		return syscallErr(err)
	}

	txCtx := transactionCtx(vm)
	instructionCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return syscallErr(err)
	}

	callerProgramId, err := instructionCtx.LastProgramKey(txCtx)

	// translate signers
	signers, err := translateSigners(vm, callerProgramId, signerSeedsAddr, signerSeedsLen)
	if err != nil {
		return syscallErr(err)
	}

	var isLoaderDeprecated bool
	lastProgramAcct, err := instructionCtx.BorrowLastProgramAccount(txCtx)
	if err != nil {
		return syscallErr(err)
	}
	if lastProgramAcct.Owner() == a.BpfLoaderDeprecatedAddr {
		isLoaderDeprecated = true
	}
	lastProgramAcct.Drop()

	err = checkAuthorizedProgram(execCtx, ix.ProgramId, ix.Data)
	if err != nil {
		return syscallErr(err)
	}

	instructionAccts, programIndices, err := execCtx.PrepareInstruction(ix, signers)
	if err != nil {
		return syscallErr(err)
	}

	accounts, err := translateAccountsC(vm, instructionAccts, programIndices, accountInfosAddr, accountInfosLen, isLoaderDeprecated)
	if err != nil {
		return syscallErr(err)
	}

	err = execCtx.ProcessInstruction(ix.Data, instructionAccts, programIndices)
	if err != nil {
		return syscallErr(err)
	}

	for _, acct := range accounts {
		if acct.CallerAccount != nil && acct.UpdateCallerAccount {
			var calleeAcct *BorrowedAccount
			calleeAcct, err = instructionCtx.BorrowInstructionAccount(txCtx, acct.IndexOfAccount)
			if err != nil {
				return syscallErr(err)
			}
			err = updateCallerAccount(vm, acct.CallerAccount, calleeAcct, isLoaderDeprecated)
			calleeAcct.Drop()
			if err != nil {
				return syscallErr(err)
			}
		}
	}

	if execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments) {
		for _, acct := range accounts {
			if acct.CallerAccount == nil || !acct.UpdateCallerRegion {
				continue
			}
			var calleeAcct *BorrowedAccount
			calleeAcct, err = instructionCtx.BorrowInstructionAccount(txCtx, acct.IndexOfAccount)
			if err != nil {
				return syscallErr(err)
			}
			err = updateCallerAccountRegion(vm, execCtx, acct.CallerAccount, calleeAcct, isLoaderDeprecated)
			calleeAcct.Drop()
			if err != nil {
				return syscallErr(err)
			}
		}
	}

	return syscallSuccess(0)
}

// SyscallInvokeSignedRustImpl is an implementation of the sol_invoke_signed_rust syscall
func SyscallInvokeSignedRustImpl(vm sbpf.VM, instructionAddr, accountInfosAddr, accountInfosLen, signerSeedsAddr, signerSeedsLen uint64) (uint64, error) {
	//mlog.Log.Debugf("SyscallInvokeSignedRust")

	execCtx := executionCtx(vm)
	err := execCtx.ComputeMeter.Consume(cpiInvokeUnits(&execCtx.Features))
	if err != nil {
		return syscallCuErr()
	}

	// translate instruction
	ix, err := translateInstructionRust(vm, instructionAddr)
	if err != nil {
		return syscallErr(err)
	}

	txCtx := transactionCtx(vm)
	instructionCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return syscallErr(err)
	}

	callerProgramId, err := instructionCtx.LastProgramKey(txCtx)

	// translate signers
	signers, err := translateSigners(vm, callerProgramId, signerSeedsAddr, signerSeedsLen)
	if err != nil {
		return syscallErr(err)
	}

	var isLoaderDeprecated bool
	lastProgramAcct, err := instructionCtx.BorrowLastProgramAccount(txCtx)
	if err != nil {
		return syscallErr(err)
	}
	if lastProgramAcct.Owner() == a.BpfLoaderDeprecatedAddr {
		isLoaderDeprecated = true
	}
	lastProgramAcct.Drop()

	err = checkAuthorizedProgram(execCtx, ix.ProgramId, ix.Data)
	if err != nil {
		return syscallErr(err)
	}

	instructionAccts, programIndices, err := execCtx.PrepareInstruction(ix, signers)
	if err != nil {
		return syscallErr(err)
	}

	accounts, err := translateAccountsRust(vm, instructionAccts, programIndices, accountInfosAddr, accountInfosLen, isLoaderDeprecated)
	if err != nil {
		return syscallErr(err)
	}

	err = execCtx.ProcessInstruction(ix.Data, instructionAccts, programIndices)
	if err != nil {
		return syscallErr(err)
	}

	for _, acct := range accounts {
		if acct.CallerAccount != nil && acct.UpdateCallerAccount {
			var calleeAcct *BorrowedAccount
			calleeAcct, err = instructionCtx.BorrowInstructionAccount(txCtx, acct.IndexOfAccount)
			if err != nil {
				return syscallErr(err)
			}
			err = updateCallerAccount(vm, acct.CallerAccount, calleeAcct, isLoaderDeprecated)
			calleeAcct.Drop()
			if err != nil {
				return syscallErr(err)
			}
		}
	}

	if execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments) {
		for _, acct := range accounts {
			if acct.CallerAccount == nil || !acct.UpdateCallerRegion {
				continue
			}
			var calleeAcct *BorrowedAccount
			calleeAcct, err = instructionCtx.BorrowInstructionAccount(txCtx, acct.IndexOfAccount)
			if err != nil {
				return syscallErr(err)
			}
			err = updateCallerAccountRegion(vm, execCtx, acct.CallerAccount, calleeAcct, isLoaderDeprecated)
			calleeAcct.Drop()
			if err != nil {
				return syscallErr(err)
			}
		}
	}

	return syscallSuccess(0)
}
