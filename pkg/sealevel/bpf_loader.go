package sealevel

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/metrics"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/safemath"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	"github.com/Overclock-Validator/mithril/pkg/sbpf/loader"
	"github.com/Overclock-Validator/mithril/pkg/sbpf/sbpfver"
	"github.com/Overclock-Validator/mithril/pkg/util"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

const (
	UpgradeableLoaderInstrTypeInitializeBuffer = iota
	UpgradeableLoaderInstrTypeWrite
	UpgradeableLoaderInstrTypeDeployWithMaxDataLen
	UpgradeableLoaderInstrTypeUpgrade
	UpgradeableLoaderInstrTypeSetAuthority
	UpgradeableLoaderInstrTypeClose
	UpgradeableLoaderInstrTypeExtendProgram
	UpgradeableLoaderInstrTypeSetAuthorityChecked
)

const (
	UpgradeableLoaderStateTypeUninitialized = iota
	UpgradeableLoaderStateTypeBuffer
	UpgradeableLoaderStateTypeProgram
	UpgradeableLoaderStateTypeProgramData
)

// instructions
type UpgradeableLoaderInstrWrite struct {
	Offset uint32
	Bytes  []byte
}

type UpgradeableLoaderInstrDeployWithMaxDataLen struct {
	MaxDataLen uint64
}

type UpgradeableLoaderInstrExtendProgram struct {
	AdditionalBytes uint32
}

// upgradeable loader account states
type UpgradeableLoaderStateBuffer struct {
	AuthorityAddress *solana.PublicKey
}

type UpgradeableLoaderStateProgram struct {
	ProgramDataAddress solana.PublicKey
}

type UpgradeableLoaderStateProgramData struct {
	Slot                    uint64
	UpgradeAuthorityAddress *solana.PublicKey
}

type UpgradeableLoaderState struct {
	Type        uint32
	Buffer      UpgradeableLoaderStateBuffer
	Program     UpgradeableLoaderStateProgram
	ProgramData UpgradeableLoaderStateProgramData
}

const upgradeableLoaderSizeOfBufferMetaData = 37
const upgradeableLoaderSizeOfProgram = 36
const upgradeableLoaderSizeOfProgramDataMetaData = 45
const upgradeableLoaderSizeOfUninitialized = 4
const minimumExtendProgramBytes = 10 * 1024

func upgradeableLoaderSizeOfProgramData(programLen uint64) uint64 {
	return safemath.SaturatingAddU64(upgradeableLoaderSizeOfProgramDataMetaData, programLen)
}

func upgradeableLoaderSizeOfBuffer(programLen uint64) uint64 {
	return safemath.SaturatingAddU64(upgradeableLoaderSizeOfBufferMetaData, programLen)
}

func (write *UpgradeableLoaderInstrWrite) UnmarshalWithDecoder(decoder *bin.Decoder) error {
	var err error
	write.Offset, err = decoder.ReadUint32(bin.LE)
	if err != nil {
		return err
	}

	bytesLen, err := decoder.ReadUint64(bin.LE)
	if err != nil {
		return err
	}

	// Agave's limited_deserialize counts the enum tag, offset and vector
	// length against PACKET_DATA_SIZE, but permits unconsumed trailing bytes.
	// V1 transactions can carry more than 1232 bytes; loader instructions still
	// retain this decoding limit. Check before converting an untrusted length.
	if decoder.Position() > instructionDeserializationLimit || bytesLen > uint64(instructionDeserializationLimit-decoder.Position()) {
		return InstrErrInvalidInstructionData
	}

	bytes, err := decoder.ReadBytes(int(bytesLen))
	if err != nil {
		return err
	}

	write.Bytes = bytes
	return nil
}

func (write *UpgradeableLoaderInstrWrite) MarshalWithEncoder(encoder *bin.Encoder) error {
	var err error

	err = encoder.WriteUint32(UpgradeableLoaderInstrTypeWrite, bin.LE)
	if err != nil {
		return err
	}

	err = encoder.WriteUint32(write.Offset, bin.LE)
	if err != nil {
		return err
	}

	// UpgradeableLoaderInstruction uses bincode's fixed-width u64 vector length.
	if err = encoder.WriteUint64(uint64(len(write.Bytes)), bin.LE); err != nil {
		return err
	}
	err = encoder.WriteBytes(write.Bytes, false)
	return err
}

func (deploy *UpgradeableLoaderInstrDeployWithMaxDataLen) UnmarshalWithDecoder(decoder *bin.Decoder) error {
	var err error
	deploy.MaxDataLen, err = decoder.ReadUint64(bin.LE)
	return err
}

func (deploy *UpgradeableLoaderInstrDeployWithMaxDataLen) MarshalWithEncoder(encoder *bin.Encoder) error {
	var err error

	err = encoder.WriteUint32(UpgradeableLoaderInstrTypeDeployWithMaxDataLen, bin.LE)
	if err != nil {
		return err
	}

	err = encoder.WriteUint64(deploy.MaxDataLen, bin.LE)
	return err
}

func (extendProgram *UpgradeableLoaderInstrExtendProgram) UnmarshalWithDecoder(decoder *bin.Decoder) error {
	var err error
	extendProgram.AdditionalBytes, err = decoder.ReadUint32(bin.LE)
	return err
}

func (extendProgram *UpgradeableLoaderInstrExtendProgram) MarshalWithEncoder(encoder *bin.Encoder) error {
	var err error

	err = encoder.WriteUint32(UpgradeableLoaderInstrTypeExtendProgram, bin.LE)
	if err != nil {
		return err
	}

	err = encoder.WriteUint32(extendProgram.AdditionalBytes, bin.LE)
	return err
}

func (buffer *UpgradeableLoaderStateBuffer) UnmarshalWithDecoder(decoder *bin.Decoder) error {
	hasPubkey, err := ReadBool(decoder)
	if err != nil {
		return err
	}

	if hasPubkey {
		pkBytes, err := decoder.ReadBytes(solana.PublicKeyLength)
		if err != nil {
			return err
		}
		pk := solana.PublicKeyFromBytes(pkBytes)
		buffer.AuthorityAddress = pk.ToPointer()
	}
	return nil
}

func (buffer *UpgradeableLoaderStateBuffer) MarshalWithEncoder(encoder *bin.Encoder) error {
	var err error

	if buffer.AuthorityAddress != nil {
		err = encoder.WriteBool(true)
		if err != nil {
			return err
		}

		authAddr := *buffer.AuthorityAddress
		err = encoder.WriteBytes(authAddr.Bytes(), false)
	} else {
		err = encoder.WriteBool(false)
	}

	return err
}

func (program *UpgradeableLoaderStateProgram) UnmarshalWithDecoder(decoder *bin.Decoder) error {
	pkBytes, err := decoder.ReadBytes(solana.PublicKeyLength)
	if err != nil {
		return err
	}
	copy(program.ProgramDataAddress[:], pkBytes)

	return nil
}

func (program *UpgradeableLoaderStateProgram) MarshalWithEncoder(encoder *bin.Encoder) error {
	err := encoder.WriteBytes(program.ProgramDataAddress[:], false)
	return err
}

func (programData *UpgradeableLoaderStateProgramData) UnmarshalWithDecoder(decoder *bin.Decoder) error {
	var err error
	programData.Slot, err = decoder.ReadUint64(bin.LE)
	if err != nil {
		return err
	}

	hasPubkey, err := ReadBool(decoder)
	if err != nil {
		return err
	}

	if hasPubkey {
		pkBytes, err := decoder.ReadBytes(solana.PublicKeyLength)
		if err != nil {
			return err
		}
		pk := solana.PublicKeyFromBytes(pkBytes)
		programData.UpgradeAuthorityAddress = pk.ToPointer()
	}

	return nil
}

func (programData *UpgradeableLoaderStateProgramData) MarshalWithEncoder(encoder *bin.Encoder) error {
	var err error
	err = encoder.WriteUint64(programData.Slot, bin.LE)
	if err != nil {
		return err
	}

	if programData.UpgradeAuthorityAddress != nil {
		err = encoder.WriteBool(true)
		if err != nil {
			return err
		}
		upgradeAuthAddr := *programData.UpgradeAuthorityAddress
		err = encoder.WriteBytes(upgradeAuthAddr.Bytes(), false)
	} else {
		err = encoder.WriteBool(false)
	}

	return err
}

func (state *UpgradeableLoaderState) UnmarshalWithDecoder(decoder *bin.Decoder) error {
	var err error

	state.Type, err = decoder.ReadUint32(bin.LE)
	if err != nil {
		return err
	}

	switch state.Type {
	case UpgradeableLoaderStateTypeUninitialized:
		{
			// nothing to deserialize
		}

	case UpgradeableLoaderStateTypeBuffer:
		{
			err = state.Buffer.UnmarshalWithDecoder(decoder)
		}

	case UpgradeableLoaderStateTypeProgram:
		{
			err = state.Program.UnmarshalWithDecoder(decoder)
		}

	case UpgradeableLoaderStateTypeProgramData:
		{
			err = state.ProgramData.UnmarshalWithDecoder(decoder)
		}

	default:
		{
			err = InstrErrInvalidAccountData
		}
	}

	return err
}

func (state *UpgradeableLoaderState) MarshalWithEncoder(encoder *bin.Encoder) error {
	err := encoder.WriteUint32(state.Type, bin.LE)
	if err != nil {
		return err
	}

	switch state.Type {
	case UpgradeableLoaderStateTypeUninitialized:
		{
			// nothing to serialize
		}

	case UpgradeableLoaderStateTypeBuffer:
		{
			err = state.Buffer.MarshalWithEncoder(encoder)
		}

	case UpgradeableLoaderStateTypeProgram:
		{
			err = state.Program.MarshalWithEncoder(encoder)
		}

	case UpgradeableLoaderStateTypeProgramData:
		{
			err = state.ProgramData.MarshalWithEncoder(encoder)
		}

	default:
		{
			panic("attempting to serialize up invalid upgradeable loader state - programming error")
		}
	}
	return err
}

func UnmarshalUpgradeableLoaderState(data []byte) (*UpgradeableLoaderState, error) {
	state := new(UpgradeableLoaderState)
	decoder := bin.NewBinDecoder(data)

	err := state.UnmarshalWithDecoder(decoder)
	if err != nil {
		return nil, InstrErrInvalidAccountData
	} else {
		return state, nil
	}
}

func marshalUpgradeableLoaderState(state *UpgradeableLoaderState) ([]byte, error) {
	buffer := new(bytes.Buffer)
	encoder := bin.NewBinEncoder(buffer)

	err := state.MarshalWithEncoder(encoder)
	if err != nil {
		return nil, err
	} else {
		return buffer.Bytes(), nil
	}
}

func setUpgradeableLoaderAccountState(acct *BorrowedAccount, state *UpgradeableLoaderState, f features.Features) error {
	acctStateBytes, err := marshalUpgradeableLoaderState(state)
	if err != nil {
		return err
	}

	newStateBytes := make([]byte, len(acct.Data()))
	copy(newStateBytes, acct.Data())
	copy(newStateBytes, acctStateBytes)

	err = acct.SetState(f, newStateBytes)
	return err
}

func writeProgramData(execCtx *ExecutionCtx, programDataOffset uint64, bytes []byte) error {
	txCtx := execCtx.TransactionContext
	instrCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return err
	}

	program, err := instrCtx.BorrowInstructionAccount(txCtx, 0)
	if err != nil {
		return err
	}
	defer program.Drop()

	writeEnd := safemath.SaturatingAddU64(programDataOffset, uint64(len(bytes)))
	if uint64(len(program.Data())) < writeEnd {
		//mlog.Log.Debugf("write overflow. acct data len = %d, writeOffset = %d", len(program.Data()), writeEnd)
		return InstrErrAccountDataTooSmall
	}

	data, err := program.DataMutable(execCtx.Features)
	if err != nil {
		return err
	}

	copy(data[programDataOffset:writeEnd], bytes)
	return nil
}

func validateUpgradeableLoaderProgram(programData []byte, f *features.Features) (*sbpf.Program, error) {
	syscallRegistry := sbpf.SyscallRegistry(func(u uint32) (sbpf.Syscall, bool) {
		return Syscalls(f, true, u)
	})

	loader, err := loader.NewLoaderWithSyscalls(programData, syscallRegistry, true, f)
	if err != nil {
		//mlog.Log.Debugf("failed to create loader: %s", err)
		return nil, err
	}

	program, err := loader.Load()
	if err != nil {
		//mlog.Log.Debugf("failed to load program: %s", err)
		return nil, err
	}

	err = program.Verify()
	if err != nil {
		mlog.Log.Errorf("failed to verify program: %s", err)
		return nil, err
	}

	return program, nil
}

func ValidateUpgradeableLoaderProgram(programData []byte, f *features.Features) error {
	_, err := validateUpgradeableLoaderProgram(programData, f)
	return err
}

func deployProgram(execCtx *ExecutionCtx, programData []byte) (*sbpf.Program, error) {
	return validateUpgradeableLoaderProgram(programData, &execCtx.Features)
}

func checkUpgradeableLoaderDeploymentVersion(program []byte, f *features.Features) error {
	if f.IsActive(features.DisableSbpfV0V1V2Deployment) {
		if version, ok := loader.ReadSbpfVersion(program); ok && version < sbpfver.SbpfVersionV3 {
			return InstrErrInvalidAccountData
		}
	}
	return nil
}

// The version floor applies to Loader V3 deploys and upgrades. Extend and
// core migrations use the ordinary deployment verifier for existing programs.
func deployUpgradeableLoaderProgram(execCtx *ExecutionCtx, program []byte) (*sbpf.Program, error) {
	if err := checkUpgradeableLoaderDeploymentVersion(program, &execCtx.Features); err != nil {
		return nil, err
	}
	return deployProgram(execCtx, program)
}

const (
	kibibyte   uint64 = 1024
	pageSizeKB uint64 = 32
)

func calculateHeapCost(heapSize uint32, heapCost uint64) uint64 {
	roundedHeapSize := uint64(heapSize)
	roundedHeapSize += pageSizeKB*kibibyte - 1

	divisor := pageSizeKB * kibibyte
	if divisor == 0 {
		panic("programming error - PAGE_SIZE_KB * KIBIBYTE must be > 0. should be impossible.")
	}

	// any heap size <= default heap size has zero cost
	roundedHeapSize = roundedHeapSize / divisor
	if roundedHeapSize == 0 {
		return 0
	}

	roundedHeapSize -= 1
	return roundedHeapSize * heapCost
}

const MaxInstructionAccounts = 255
const MaxPermittedDataIncrease = 1024 * 10

type serializeAcct struct {
	isDuplicate bool
	indexOfAcct uint64
	acct        *BorrowedAccount
	localAcct   BorrowedAccount
}

type serializedAcctMetadata struct {
	originalDataLen uint64
	vmDataAddr      uint64
	vmKeyAddr       uint64
	vmLamportsAddr  uint64
	vmOwnerAddr     uint64
}

const bpfAlignOfU128 = 8

func appendVasaMetadataRegion(regions *[]sbpf.InputRegion, vmStart, vmEnd, hostStart uint64) {
	if vmEnd <= vmStart {
		return
	}
	*regions = append(*regions, sbpf.InputRegion{
		Offset:               vmStart,
		HostOffset:           hostStart,
		RegionSize:           vmEnd - vmStart,
		AddressSpaceReserved: vmEnd - vmStart,
		Writable:             true,
		AccountIndex:         -1,
	})
}

func appendVasaAccountDataRegion(regions *[]sbpf.InputRegion, offset, hostOffset, regionSize, reserved uint64, writable bool, accountIndex int, data []byte, onWrite func(*sbpf.InputRegion, uint64) error) {
	if reserved == 0 {
		return
	}
	*regions = append(*regions, sbpf.InputRegion{
		Offset:               offset,
		HostOffset:           hostOffset,
		RegionSize:           regionSize,
		AddressSpaceReserved: reserved,
		Writable:             writable,
		AccountIndex:         accountIndex,
		Data:                 data,
		OnWrite:              onWrite,
	})
}

func accountDataRegionWritable(acct *BorrowedAccount, f features.Features) bool {
	return acct.DataCanBeChanged(f) == nil
}

func accountDataDirectMappingActive(execCtx *ExecutionCtx) bool {
	return execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments) &&
		execCtx.Features.IsActive(features.AccountDataDirectMapping)
}

// A VASA write can expose the reserved growth area before the program updates
// AccountInfo.data_len. The permitted length also depends on growth by earlier
// accounts in this transaction, not just on this account's reserved space.
func maxAccountDataLengthForWrite(txCtx *TransactionCtx, oldLen, reserved uint64) uint64 {
	remaining := safemath.SaturatingSubI64(maxAccountDataGrowthPerTransaction, txCtx.AccountsResizeDelta)
	remaining = max(remaining, 0)
	return min(reserved, MaxPermittedDataLength, safemath.SaturatingAddU64(oldLen, uint64(remaining)))
}

// Copied VASA regions keep their VM backing in the serialized input. On a
// growth write, Agave nevertheless resizes the runtime account immediately,
// and charges the transaction's growth budget before allowing the store.
func copiedAccountDataOnWrite(execCtx *ExecutionCtx, acct *BorrowedAccount, reserved uint64) func(*sbpf.InputRegion, uint64) error {
	if !accountDataRegionWritable(acct, execCtx.Features) {
		return nil
	}
	// The callback runs while the program does. By then acct was dropped, and
	// its record, which belongs to a pool, may name another account.
	txCtx, txAcctIdx := acct.TxCtx, acct.IndexInTransaction
	return func(region *sbpf.InputRegion, requestedLen uint64) error {
		touchedAcct, err := txCtx.Accounts.Touch(txAcctIdx)
		if err != nil {
			return err
		}
		oldLen := uint64(len(touchedAcct.Data))
		if requestedLen > region.RegionSize {
			newLen := maxAccountDataLengthForWrite(txCtx, oldLen, reserved)
			if newLen > oldLen {
				txCtx.AccountsResizeDelta += int64(newLen) - int64(oldLen)
				touchedAcct.Resize(newLen, 0)
			}
			region.RegionSize = newLen
		}
		if requestedLen > region.RegionSize {
			return InstrErrInvalidRealloc
		}
		return nil
	}
}

// directMappedInputOnWrite is a static (zero-closure) callback installed on
// VMOpts.InputOnWrite for executeLoadedProgram so serializeParametersAligned
// does not allocate a per-account onWrite closure on the heap.
func directMappedInputOnWrite(vmCtx any, region *sbpf.InputRegion, requestedLen uint64) error {
	if !region.CanWrite {
		return InstrErrReadonlyDataModified
	}
	if requestedLen > region.AddressSpaceReserved {
		return InstrErrInvalidRealloc
	}

	execCtx := vmCtx.(*ExecutionCtx)
	txCtx := execCtx.TransactionContext
	touchedAcct, err := txCtx.Accounts.Touch(region.TxAccountIdx)
	if err != nil {
		return err
	}

	oldLen := uint64(len(touchedAcct.Data))
	if requestedLen > oldLen {
		newLen := maxAccountDataLengthForWrite(txCtx, oldLen, region.AddressSpaceReserved)
		txCtx.AccountsResizeDelta = (txCtx.AccountsResizeDelta + int64(newLen)) - int64(oldLen)
		touchedAcct.Resize(newLen, 0)
	}

	region.Data = touchedAcct.Data
	region.RegionSize = uint64(len(touchedAcct.Data))
	region.Writable = true
	if requestedLen > region.RegionSize {
		return InstrErrInvalidRealloc
	}
	return nil
}

func directMappedAccountDataFast(execCtx *ExecutionCtx, acct *BorrowedAccount) ([]byte, bool, bool, error) {
	data := acct.Data()
	if acct.DataCanBeChanged(execCtx.Features) != nil {
		return data, false, false, nil
	}
	writable := false
	if acct.TxCtx != nil && int(acct.IndexInTransaction) < len(acct.TxCtx.Accounts.Shared) && !acct.TxCtx.Accounts.Shared[acct.IndexInTransaction] {
		touchedAcct, err := acct.TxCtx.Accounts.Touch(acct.IndexInTransaction)
		if err != nil {
			return nil, false, false, err
		}
		acct.Account = touchedAcct
		data = touchedAcct.Data
		writable = true
	}
	return data, writable, true, nil
}

func directMappedAccountData(execCtx *ExecutionCtx, acct *BorrowedAccount, reserved uint64) ([]byte, bool, func(*sbpf.InputRegion, uint64) error, error) {
	data := acct.Data()
	if acct.DataCanBeChanged(execCtx.Features) != nil {
		return data, false, nil, nil
	}
	writable := false

	// As in copiedAccountDataOnWrite, the callback outlives acct.
	txCtx, txAcctIdx := acct.TxCtx, acct.IndexInTransaction
	onWrite := func(region *sbpf.InputRegion, requestedLen uint64) error {
		if requestedLen > reserved {
			return InstrErrInvalidRealloc
		}

		touchedAcct, err := txCtx.Accounts.Touch(txAcctIdx)
		if err != nil {
			return err
		}

		oldLen := uint64(len(touchedAcct.Data))
		if requestedLen > oldLen {
			newLen := maxAccountDataLengthForWrite(txCtx, oldLen, reserved)
			txCtx.AccountsResizeDelta += int64(newLen) - int64(oldLen)
			touchedAcct.Resize(newLen, 0)
		}

		region.Data = touchedAcct.Data
		region.RegionSize = uint64(len(touchedAcct.Data))
		region.Writable = true
		if requestedLen > region.RegionSize {
			return InstrErrInvalidRealloc
		}
		return nil
	}

	if acct.TxCtx != nil && int(acct.IndexInTransaction) < len(acct.TxCtx.Accounts.Shared) && !acct.TxCtx.Accounts.Shared[acct.IndexInTransaction] {
		touchedAcct, err := acct.TxCtx.Accounts.Touch(acct.IndexInTransaction)
		if err != nil {
			return nil, false, nil, err
		}
		acct.Account = touchedAcct
		data = touchedAcct.Data
		writable = true
	}
	return data, writable, onWrite, nil
}

func dropSerializeAccts(accts []serializeAcct) {
	for i := range accts {
		if accts[i].acct != nil {
			accts[i].acct.Drop()
			accts[i].acct = nil
			accts[i].localAcct.Account = nil
			accts[i].localAcct.TxCtx = nil
			accts[i].localAcct.InstrCtx = nil
		}
	}
}

type vmExecScratch struct {
	interpreter sbpf.Interpreter
	opts        sbpf.VMOpts
	accts       []serializeAcct
	metas       []serializedAcctMetadata
	regions     []sbpf.InputRegion
}

var vmExecPool = sync.Pool{
	New: func() any {
		return &vmExecScratch{
			accts:   make([]serializeAcct, 0, 64),
			metas:   make([]serializedAcctMetadata, 0, 64),
			regions: make([]sbpf.InputRegion, 0, 129),
		}
	},
}

func releaseVMExecScratch(execCtx *ExecutionCtx, sc *vmExecScratch, inputRegions []sbpf.InputRegion) {
	execCtx.serializedAccountMetadataStack = execCtx.serializedAccountMetadataStack[:len(execCtx.serializedAccountMetadataStack)-1]
	for i := range inputRegions {
		inputRegions[i].Data = nil
		inputRegions[i].OnWrite = nil
	}
	sc.opts.Input = nil
	sc.opts.Syscalls = nil
	sc.opts.ComputeMeter = nil
	sc.opts.Context = nil
	sc.opts.InputRegions = nil
	sc.opts.InputOnWrite = nil
	sc.opts.Cancel = nil
	sc.opts.Tracer = nil
	sc.interpreter = sbpf.Interpreter{}
	vmExecPool.Put(sc)
}

func serializeParametersAligned(execCtx *ExecutionCtx) ([]byte, uint64, []serializedAcctMetadata, []sbpf.InputRegion, error) {
	return serializeParametersAlignedInto(execCtx, nil, nil, nil, false)
}

func serializeParametersAlignedInto(execCtx *ExecutionCtx, acctsBuf []serializeAcct, metaBuf []serializedAcctMetadata, regionsBuf []sbpf.InputRegion, useSharedOnWrite bool) ([]byte, uint64, []serializedAcctMetadata, []sbpf.InputRegion, error) {
	txCtx := execCtx.TransactionContext
	instrCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return nil, 0, nil, nil, err
	}

	numIxAccts := instrCtx.NumberOfInstructionAccounts()
	if numIxAccts > MaxInstructionAccounts {
		return nil, 0, nil, nil, InstrErrMaxAccountsExceeded
	}

	programAcctIdx := safemath.SaturatingSubU64(instrCtx.NumberOfProgramAccounts(), 1)
	progTxIdx, err := instrCtx.IndexOfProgramAccountInTransaction(programAcctIdx)
	if err != nil {
		return nil, 0, nil, nil, err
	}
	if progTxIdx >= uint64(len(txCtx.Accounts.Accounts)) || txCtx.Accounts.Locked[progTxIdx] {
		programAcct, err := instrCtx.BorrowLastProgramAccount(txCtx)
		if err != nil {
			return nil, 0, nil, nil, err
		}
		programAcct.Drop()
	}
	programId := txCtx.Accounts.Accounts[progTxIdx].Key

	instrData := instrCtx.Data

	var accts []serializeAcct
	if cap(acctsBuf) >= int(numIxAccts) {
		accts = acctsBuf[:numIxAccts]
	} else {
		accts = make([]serializeAcct, numIxAccts)
	}
	for instrAcctIdx := uint64(0); instrAcctIdx < numIxAccts; instrAcctIdx++ {
		isDupe, idxInCallee, err := instrCtx.IsInstructionAccountDuplicate(instrAcctIdx)
		if err != nil {
			dropSerializeAccts(accts[:instrAcctIdx])
			return nil, 0, nil, nil, err
		}
		if isDupe {
			accts[int(instrAcctIdx)] = serializeAcct{isDuplicate: true, indexOfAcct: idxInCallee}
		} else {
			idxInTx, err := instrCtx.IndexOfInstructionAccountInTransaction(instrAcctIdx)
			if err != nil {
				dropSerializeAccts(accts[:instrAcctIdx])
				return nil, 0, nil, nil, err
			}
			rawAcct, err := txCtx.Accounts.GetAccount(idxInTx)
			if err != nil {
				dropSerializeAccts(accts[:instrAcctIdx])
				return nil, 0, nil, nil, err
			}
			idxInInstr := safemath.SaturatingAddU64(instrCtx.NumberOfProgramAccounts(), instrAcctIdx)
			sa := &accts[int(instrAcctIdx)]
			sa.isDuplicate = false
			sa.indexOfAcct = instrAcctIdx
			sa.localAcct = BorrowedAccount{Account: rawAcct, TxCtx: txCtx, InstrCtx: instrCtx, IndexInTransaction: idxInTx, IndexInInstruction: idxInInstr}
			sa.acct = &sa.localAcct
		}
	}

	vasa := execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments)
	directMapping := accountDataDirectMappingActive(execCtx)

	size := uint64(8)

	for _, acct := range accts {
		size += 1 // dup

		if acct.isDuplicate {
			size += 7 // padding to 64-bit aligned
		} else {
			dataLen := uint64(len(acct.acct.Data()))
			alignmentMask := uint64(7) // (alignment - 1)
			alignedDataLen := dataLen + (-dataLen & alignmentMask)
			size += 1                      // is_signer
			size += 1                      // is_writable
			size += 1                      // executable
			size += 4                      // original_data_len
			size += solana.PublicKeyLength // key
			size += solana.PublicKeyLength // owner
			size += 8                      // lamports
			size += 8                      // data len
			if directMapping {
				size += bpfAlignOfU128
			} else {
				size += MaxPermittedDataIncrease
				size += alignedDataLen
			}
			size += 8 // rent epoch
		}
	}

	size += 8 + uint64(len(instrData)) // data len
	size += solana.PublicKeyLength     // program id

	// SIMD-0449: after the program id, pad to 8-byte alignment and append the VM
	// address of each instruction account's serialized header (duplicates point
	// at the account they duplicate), mirroring Agave serialize_parameters_for_abiv1.
	directAccountPointers := execCtx.Features.IsActive(features.DirectAccountPointersInProgramInput)
	var accountPointersPadding uint64
	if directAccountPointers {
		accountPointersPadding = util.AlignUp(size, 8) - size
		size += accountPointersPadding + 8*uint64(len(accts))
	}

	var serializedData []byte
	if !execCtx.PrivateParameters && execCtx.SlotCtx.SerializedParameterArena != nil {
		arenaData, _ := execCtx.SlotCtx.SerializedParameterArena.AllocN(size)
		serializedData = arenaData[:0]
	} else {
		serializedData = make([]byte, 0, size) // No arena configured
	}
	serializedData = binary.LittleEndian.AppendUint64(serializedData, uint64(len(accts)))

	var accountMetadatas []serializedAcctMetadata
	if cap(metaBuf) >= len(accts) {
		accountMetadatas = metaBuf[:len(accts)]
	} else {
		accountMetadatas = make([]serializedAcctMetadata, len(accts))
	}
	maskRentEpoch := execCtx.Features.IsActive(features.MaskOutRentEpochInVmSerialization)
	var inputRegions []sbpf.InputRegion
	if vasa {
		// At most one metadata and one data region per account, plus the tail.
		need := 2*len(accts) + 1
		if cap(regionsBuf) >= need {
			inputRegions = regionsBuf[:0]
		} else {
			inputRegions = make([]sbpf.InputRegion, 0, need)
		}
	}
	var regionStart uint64
	var hostRegionStart uint64
	virtualOffset := uint64(8)
	for i, acct := range accts {
		borrowedAcct := acct.acct
		l := len(serializedData)
		vmAcctOffset := virtualOffset
		if acct.isDuplicate { // duplicate
			serializedData = serializedData[:l+8]
			position := acct.indexOfAcct
			serializedData[l] = byte(position)
			accountMetadatas[i] = accountMetadatas[position]
			virtualOffset += 8
		} else { // not a duplicate
			dataLen := uint64(len(borrowedAcct.Data()))
			alignmentOffset := util.AlignUp(dataLen, 8) - dataLen
			reserved := safemath.SaturatingAddU64(dataLen, MaxPermittedDataIncrease)
			payloadLen := dataLen + MaxPermittedDataIncrease + alignmentOffset
			if directMapping {
				payloadLen = bpfAlignOfU128
			}
			serializedData = serializedData[:l+
				8+ /*not duplicate, signer, writable, executable, 4 bytes padding*/
				32+ /*account pubkey*/
				32+ /*owner pubkey*/
				8+ /*lamports*/
				8+ /*acct data len*/
				int(payloadLen)+
				8 /*rent epoch*/]
			serializedData[l] = 0xff
			if borrowedAcct.IsSigner() {
				serializedData[l+1] = 1
			} else {
				serializedData[l+1] = 0
			}

			if borrowedAcct.IsWritable() {
				serializedData[l+2] = 1
			} else {
				serializedData[l+2] = 0
			}

			if borrowedAcct.IsExecutable() {
				serializedData[l+3] = 1
			} else {
				serializedData[l+3] = 0
			}

			// original_data_len, u32, filled with 0's
			clear(serializedData[l+4 : l+8])

			{
				acctKey := [32]byte(borrowedAcct.Key())
				copy(serializedData[l+8:l+40], acctKey[:])
				owner := [32]byte(borrowedAcct.Owner())
				copy(serializedData[l+40:l+72], owner[:])
			}

			// lamports
			binary.LittleEndian.PutUint64(serializedData[l+72:l+80], borrowedAcct.Lamports())

			// acct data len
			binary.LittleEndian.PutUint64(serializedData[l+80:l+88], dataLen)
			accountMetadatas[i] = serializedAcctMetadata{
				originalDataLen: dataLen,
				vmDataAddr:      sbpf.VaddrInput + vmAcctOffset + 88,
				vmKeyAddr:       sbpf.VaddrInput + vmAcctOffset + 8,
				vmLamportsAddr:  sbpf.VaddrInput + vmAcctOffset + 72,
				vmOwnerAddr:     sbpf.VaddrInput + vmAcctOffset + 40,
			}

			if vasa {
				dataStart := vmAcctOffset + 88
				appendVasaMetadataRegion(&inputRegions, regionStart, dataStart, hostRegionStart)
				if directMapping {
					if useSharedOnWrite {
						data, writable, canWrite, err := directMappedAccountDataFast(execCtx, borrowedAcct)
						if err != nil {
							dropSerializeAccts(accts)
							return nil, 0, nil, nil, err
						}
						if reserved != 0 {
							inputRegions = append(inputRegions, sbpf.InputRegion{
								Offset:               dataStart,
								HostOffset:           0,
								RegionSize:           dataLen,
								AddressSpaceReserved: reserved,
								Writable:             writable,
								AccountIndex:         int(acct.indexOfAcct),
								Data:                 data,
								TxAccountIdx:         borrowedAcct.IndexInTransaction,
								CanWrite:             canWrite,
							})
						}
					} else {
						data, writable, onWrite, err := directMappedAccountData(execCtx, borrowedAcct, reserved)
						if err != nil {
							dropSerializeAccts(accts)
							return nil, 0, nil, nil, err
						}
						appendVasaAccountDataRegion(&inputRegions, dataStart, 0, dataLen, reserved, writable, int(acct.indexOfAcct), data, onWrite)
					}
					hostRegionStart = uint64(l) + 88 + (bpfAlignOfU128 - alignmentOffset)
				} else {
					appendVasaAccountDataRegion(&inputRegions, dataStart, uint64(l)+88, dataLen, reserved, accountDataRegionWritable(borrowedAcct, execCtx.Features), int(acct.indexOfAcct), nil, copiedAccountDataOnWrite(execCtx, borrowedAcct, reserved))
					hostRegionStart = uint64(l) + 88 + reserved
				}
				regionStart = safemath.SaturatingAddU64(dataStart, reserved)
			}

			if directMapping {
				clear(serializedData[l+88 : l+88+bpfAlignOfU128])
			} else {
				// data in account
				copy(serializedData[l+88:l+88+len(borrowedAcct.Data())], borrowedAcct.Data())

				// Growth space and alignment padding are already zero: make returns
				// zeroed storage, and the arena clears used storage on Reset.
			}

			// rent epoch
			var rentEpoch uint64
			if maskRentEpoch {
				rentEpoch = math.MaxUint64
			} else {
				rentEpoch = borrowedAcct.RentEpoch()
			}
			binary.LittleEndian.PutUint64(serializedData[len(serializedData)-8:], rentEpoch)
			virtualOffset += 88 + reserved + alignmentOffset + 8
		}
	}

	l := len(serializedData)
	instructionDataOffset := virtualOffset + 8 // offset of actual instruction data bytes (past length prefix)
	serializedData = serializedData[:len(serializedData)+
		8+ /*instr data len*/
		len(instrData)+ /*instr data*/
		32 /*program key*/]

	binary.LittleEndian.PutUint64(serializedData[l:l+8], uint64(len(instrData)))
	copy(serializedData[l+8:l+8+len(instrData)], instrData)
	copy(serializedData[len(serializedData)-32:], programId[:])
	virtualOffset += 8 + uint64(len(instrData)) + solana.PublicKeyLength

	if directAccountPointers {
		l := len(serializedData)
		pointers := l + int(accountPointersPadding)
		serializedData = serializedData[:pointers+8*len(accts)]
		clear(serializedData[l:pointers])
		for i := range accts {
			// vmKeyAddr follows the 8-byte dup/signer/writable/executable/padding header.
			binary.LittleEndian.PutUint64(serializedData[pointers+8*i:], accountMetadatas[i].vmKeyAddr-8)
		}
		virtualOffset += accountPointersPadding + 8*uint64(len(accts))
	}

	if vasa {
		appendVasaMetadataRegion(&inputRegions, regionStart, virtualOffset, hostRegionStart)
	}

	dropSerializeAccts(accts)

	// sanity check for expected len vs. serialized data size
	if uint64(len(serializedData)) != size {
		panic(fmt.Sprintf("mismatch between serialized data and expected length: len(serializedData) = %d, expected size = %d", uint64(len(serializedData)), size))
	}

	return serializedData, instructionDataOffset, accountMetadatas, inputRegions, nil
}

func deserializeParametersAligned(execCtx *ExecutionCtx, parameterBytes []byte, accountMetadatas []serializedAcctMetadata) error {
	txCtx := execCtx.TransactionContext
	instrCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return err
	}
	vasa := execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments)
	directMapping := accountDataDirectMappingActive(execCtx)

	var off uint64

	off += 8 // number of accounts
	for instrAcctIdx := uint64(0); instrAcctIdx < instrCtx.NumberOfInstructionAccounts(); instrAcctIdx++ {
		preLen := accountMetadatas[instrAcctIdx].originalDataLen

		isDupe, _, err := instrCtx.IsInstructionAccountDuplicate(instrAcctIdx)
		if err != nil {
			return err
		}
		off += 1 // position
		if isDupe {
			off += 7 // padding to 64-bit aligned
		} else {
			if directMapping && instrAcctIdx < uint64(len(instrCtx.InstructionAccounts)) {
				txIdx := instrCtx.InstructionAccounts[instrAcctIdx].IndexInTransaction
				if txIdx < uint64(len(txCtx.Accounts.Accounts)) && !txCtx.Accounts.Locked[txIdx] {
					// Layout after dup byte: 1+1+1+4+32(key)+32(owner)+8(lamports)+8(dataLen)+bpfAlignOfU128+8(rentEpoch)
					const directAcctBytes = 87 + bpfAlignOfU128 + 8
					if uint64(len(parameterBytes)) >= off+directAcctBytes {
						ownerOff := off + 39
						lamports := binary.LittleEndian.Uint64(parameterBytes[off+71:])
						postLen := binary.LittleEndian.Uint64(parameterBytes[off+79:])
						acct := txCtx.Accounts.Accounts[txIdx]
						if acct.Lamports == lamports &&
							uint64(len(acct.Data)) == postLen &&
							[32]byte(parameterBytes[ownerOff:ownerOff+32]) == acct.Owner &&
							safemath.SaturatingSubU64(postLen, preLen) <= MaxPermittedDataIncrease &&
							postLen <= MaxPermittedDataLength {
							off += directAcctBytes
							continue
						}
					}
				}
			}
			borrowedAcct, err := instrCtx.BorrowInstructionAccount(txCtx, instrAcctIdx)
			if err != nil {
				return err
			}

			off += 1                      // is_signer
			off += 1                      // is_writable
			off += 1                      // executable
			off += 4                      // original_data_len
			off += solana.PublicKeyLength // key

			if uint64(len(parameterBytes)) < (off + solana.PublicKeyLength) {
				borrowedAcct.Drop()
				return InstrErrInvalidArgument
			}

			owner := parameterBytes[off : off+solana.PublicKeyLength]
			off += solana.PublicKeyLength // owner

			if uint64(len(parameterBytes)) < (off + 8) {
				borrowedAcct.Drop()
				return InstrErrInvalidArgument
			}
			lamports := binary.LittleEndian.Uint64(parameterBytes[off:])

			if borrowedAcct.Lamports() != lamports {
				err = borrowedAcct.SetLamports(lamports, execCtx.Features)
				if err != nil {
					borrowedAcct.Drop()
					return err
				}
			}
			off += 8 // lamports

			if uint64(len(parameterBytes)) < (off + 8) {
				borrowedAcct.Drop()
				return InstrErrInvalidArgument
			}
			postLen := binary.LittleEndian.Uint64(parameterBytes[off:])
			off += 8 // data length

			if safemath.SaturatingSubU64(postLen, preLen) > MaxPermittedDataIncrease ||
				postLen > MaxPermittedDataLength {
				borrowedAcct.Drop()
				return InstrErrInvalidRealloc
			}

			alignmentOffset := util.AlignUp(preLen, 8) - preLen

			var data []byte
			if !directMapping {
				if uint64(len(parameterBytes)) < (off + postLen) {
					borrowedAcct.Drop()
					return InstrErrInvalidArgument
				}
				data = parameterBytes[off : off+postLen]
			}

			if !vasa {
				resizeErr := borrowedAcct.CanDataBeResized(postLen, execCtx.Features)
				changedErr := borrowedAcct.DataCanBeChanged(execCtx.Features)

				if resizeErr != nil || changedErr != nil {
					acctBytes := borrowedAcct.Data()
					if !bytes.Equal(acctBytes, data) {
						borrowedAcct.Drop()
						return fmt.Errorf("data cannot be changed, but did anyway")
					}
				} else {
					err = borrowedAcct.SetData(execCtx.Features, data)
					if err != nil {
						borrowedAcct.Drop()
						return err
					}
				}
			} else if directMapping {
				if uint64(len(borrowedAcct.Data())) != postLen {
					err = borrowedAcct.SetDataLength(postLen, execCtx.Features)
					if err != nil {
						borrowedAcct.Drop()
						return err
					}
				}
			} else if borrowedAcct.DataCanBeChanged(execCtx.Features) == nil {
				err = borrowedAcct.SetData(execCtx.Features, data)
				if err != nil {
					borrowedAcct.Drop()
					return err
				}
			} else if uint64(len(borrowedAcct.Data())) != postLen {
				err = borrowedAcct.SetDataLength(postLen, execCtx.Features)
				if err != nil {
					borrowedAcct.Drop()
					return err
				}
			}

			if directMapping {
				off += bpfAlignOfU128
			} else {
				off += preLen
				off += MaxPermittedDataIncrease
				off += alignmentOffset
			}
			off += 8 // rent epoch

			ownerPk := solana.PublicKeyFromBytes(owner)
			if borrowedAcct.Owner() != ownerPk {
				err = borrowedAcct.SetOwner(execCtx.Features, ownerPk)
				if err != nil {
					borrowedAcct.Drop()
					return err
				}
			}
			borrowedAcct.Drop()
		}
	}

	return nil
}

func serializeParametersUnaligned(execCtx *ExecutionCtx) ([]byte, uint64, []serializedAcctMetadata, []sbpf.InputRegion, error) {
	txCtx := execCtx.TransactionContext
	instrCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return nil, 0, nil, nil, err
	}

	numIxAccts := instrCtx.NumberOfInstructionAccounts()
	if numIxAccts > MaxInstructionAccounts {
		return nil, 0, nil, nil, InstrErrMaxAccountsExceeded
	}

	programAcct, err := instrCtx.BorrowLastProgramAccount(txCtx)
	if err != nil {
		return nil, 0, nil, nil, err
	}
	programId := programAcct.Key()
	programAcct.Drop()

	instrData := instrCtx.Data

	accts := make([]serializeAcct, 0, instrCtx.NumberOfInstructionAccounts())
	for instrAcctIdx := uint64(0); instrAcctIdx < instrCtx.NumberOfInstructionAccounts(); instrAcctIdx++ {
		isDupe, idxInCallee, err := instrCtx.IsInstructionAccountDuplicate(instrAcctIdx)
		if err != nil {
			return nil, 0, nil, nil, err
		}
		if isDupe {
			sa := serializeAcct{isDuplicate: true, indexOfAcct: idxInCallee}
			accts = append(accts, sa)
		} else {
			acct, err := instrCtx.BorrowInstructionAccount(txCtx, instrAcctIdx)
			if err != nil {
				return nil, 0, nil, nil, err
			}
			defer acct.Drop()

			sa := serializeAcct{indexOfAcct: instrAcctIdx, acct: acct}
			accts = append(accts, sa)
		}
	}

	vasa := execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments)
	directMapping := accountDataDirectMappingActive(execCtx)

	size := uint64(8)

	for _, acct := range accts {
		size += 1 // dup

		if !acct.isDuplicate {
			dataLen := uint64(len(acct.acct.Data()))

			size += 1                      // is_signer
			size += 1                      // is_writable
			size += solana.PublicKeyLength // key
			size += 8                      // lamports
			size += 8                      // data len
			size += solana.PublicKeyLength // owner
			size += 1                      // executable
			size += 8                      // rent epoch
			if !directMapping {
				size += dataLen
			}
		}
	}

	size += 8 + uint64(len(instrData)) // data len
	size += solana.PublicKeyLength     // program id

	var serializedData []byte
	if !execCtx.PrivateParameters && execCtx.SlotCtx.SerializedParameterArena != nil {
		arenaData, _ := execCtx.SlotCtx.SerializedParameterArena.AllocN(size)
		serializedData = arenaData[:0] // Use arena slice with zero length but full capacity
	} else {
		serializedData = make([]byte, 0, size) // No arena configured
	}
	serializedData = binary.LittleEndian.AppendUint64(serializedData, uint64(len(accts)))
	accountMetadatas := make([]serializedAcctMetadata, 0, len(accts))
	var inputRegions []sbpf.InputRegion
	if vasa {
		// At most one metadata and one data region per account, plus the tail.
		inputRegions = make([]sbpf.InputRegion, 0, 2*len(accts)+1)
	}
	var regionStart uint64
	var hostRegionStart uint64
	virtualOffset := uint64(8)

	for _, acct := range accts {
		borrowedAcct := acct.acct
		l := len(serializedData)
		vmAcctOffset := virtualOffset
		if acct.isDuplicate { // duplicate
			position := acct.indexOfAcct
			serializedData = append(serializedData, byte(position))
			accountMetadatas = append(accountMetadatas, accountMetadatas[position])
			virtualOffset++
		} else { // not a duplicate
			serializedData = append(serializedData, 0xff)

			if borrowedAcct.IsSigner() {
				serializedData = append(serializedData, 1)
			} else {
				serializedData = append(serializedData, 0)
			}

			if borrowedAcct.IsWritable() {
				serializedData = append(serializedData, 1)
			} else {
				serializedData = append(serializedData, 0)
			}

			// acct key
			acctKey := [32]byte(borrowedAcct.Key())
			acctKeySlice := acctKey[:]
			serializedData = append(serializedData, acctKeySlice...)

			// lamports
			serializedData = binary.LittleEndian.AppendUint64(serializedData, borrowedAcct.Lamports())

			// acct data len
			dataLen := uint64(len(borrowedAcct.Data()))
			serializedData = binary.LittleEndian.AppendUint64(serializedData, dataLen)
			accountMetadatas = append(accountMetadatas, serializedAcctMetadata{
				originalDataLen: dataLen,
				vmDataAddr:      sbpf.VaddrInput + vmAcctOffset + 51,
				vmKeyAddr:       sbpf.VaddrInput + vmAcctOffset + 3,
				vmLamportsAddr:  sbpf.VaddrInput + vmAcctOffset + 35,
				vmOwnerAddr:     sbpf.VaddrInput + vmAcctOffset + 51 + dataLen,
			})

			if vasa {
				dataStart := vmAcctOffset + 51
				appendVasaMetadataRegion(&inputRegions, regionStart, dataStart, hostRegionStart)
				if directMapping {
					data, writable, onWrite, err := directMappedAccountData(execCtx, borrowedAcct, dataLen)
					if err != nil {
						return nil, 0, nil, nil, err
					}
					appendVasaAccountDataRegion(&inputRegions, dataStart, 0, dataLen, dataLen, writable, int(acct.indexOfAcct), data, onWrite)
					hostRegionStart = uint64(l) + 51
				} else {
					appendVasaAccountDataRegion(&inputRegions, dataStart, uint64(l)+51, dataLen, dataLen, accountDataRegionWritable(borrowedAcct, execCtx.Features), int(acct.indexOfAcct), nil, nil)
					hostRegionStart = uint64(l) + 51 + dataLen
				}
				regionStart = safemath.SaturatingAddU64(dataStart, dataLen)
			}

			if !directMapping {
				// data in account
				serializedData = append(serializedData, borrowedAcct.Data()...)
			}

			// owner
			owner := [32]byte(borrowedAcct.Owner())
			ownerSlice := owner[:]
			serializedData = append(serializedData, ownerSlice...)

			if borrowedAcct.IsExecutable() {
				serializedData = append(serializedData, 1)
			} else {
				serializedData = append(serializedData, 0)
			}

			// rent epoch
			var rentEpoch uint64
			if execCtx.Features.IsActive(features.MaskOutRentEpochInVmSerialization) {
				rentEpoch = math.MaxUint64
			} else {
				rentEpoch = borrowedAcct.RentEpoch()
			}
			serializedData = binary.LittleEndian.AppendUint64(serializedData, rentEpoch)
			virtualOffset += 51 + dataLen + solana.PublicKeyLength + 1 + 8
		}
	}

	// instr data len
	instructionDataOffset := virtualOffset + 8 // offset of actual instruction data bytes (past length prefix)
	serializedData = binary.LittleEndian.AppendUint64(serializedData, uint64(len(instrData)))

	// instr data
	serializedData = append(serializedData, instrData...)

	// program id
	programIdSlice := programId[:]
	serializedData = append(serializedData, programIdSlice...)
	virtualOffset += 8 + uint64(len(instrData)) + solana.PublicKeyLength

	if vasa {
		appendVasaMetadataRegion(&inputRegions, regionStart, virtualOffset, hostRegionStart)
	}

	// sanity check for expected len vs. serialized data size
	if uint64(len(serializedData)) != size {
		panic("mismatch between serialized data and expected length")
	}

	return serializedData, instructionDataOffset, accountMetadatas, inputRegions, nil
}

func deserializeParametersUnaligned(execCtx *ExecutionCtx, parameterBytes []byte, accountMetadatas []serializedAcctMetadata) error {
	txCtx := execCtx.TransactionContext
	instrCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return err
	}
	vasa := execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments)
	directMapping := accountDataDirectMappingActive(execCtx)

	var off uint64

	off += 8 // number of accounts
	for instrAcctIdx := uint64(0); instrAcctIdx < instrCtx.NumberOfInstructionAccounts(); instrAcctIdx++ {
		preLen := accountMetadatas[instrAcctIdx].originalDataLen

		isDupe, _, err := instrCtx.IsInstructionAccountDuplicate(instrAcctIdx)
		if err != nil {
			return err
		}
		off += 1 // position
		if !isDupe {
			borrowedAcct, err := instrCtx.BorrowInstructionAccount(txCtx, instrAcctIdx)
			if err != nil {
				return err
			}
			defer borrowedAcct.Drop()

			off += 1                      // is_signer
			off += 1                      // is_writable
			off += solana.PublicKeyLength // key

			lamports := binary.LittleEndian.Uint64(parameterBytes[off:])

			if borrowedAcct.Lamports() != lamports {
				err = borrowedAcct.SetLamports(lamports, execCtx.Features)
				if err != nil {
					return err
				}
			}
			off += 8 // lamports

			off += 8 // data length

			var data []byte
			if !directMapping {
				if uint64(len(parameterBytes)) < (off + preLen) {
					return InstrErrInvalidArgument
				}
				data = parameterBytes[off : off+preLen]
			}

			if !vasa {
				resizeErr := borrowedAcct.CanDataBeResized(uint64(len(data)), execCtx.Features)
				changedErr := borrowedAcct.DataCanBeChanged(execCtx.Features)

				if resizeErr != nil || changedErr != nil {
					acctBytes := borrowedAcct.Data()
					if len(acctBytes) != len(data) {
						return fmt.Errorf("data cannot be changed, but did anyway")
					}
					for count := range acctBytes {
						if acctBytes[count] != data[count] {
							return fmt.Errorf("data cannot be changed, but did anyway")
						}
					}
				} else {
					err = borrowedAcct.SetData(execCtx.Features, data)
					if err != nil {
						return err
					}
				}
			} else if directMapping {
				if uint64(len(borrowedAcct.Data())) != preLen {
					err = borrowedAcct.SetDataLength(preLen, execCtx.Features)
					if err != nil {
						return err
					}
				}
			} else if borrowedAcct.DataCanBeChanged(execCtx.Features) == nil {
				err = borrowedAcct.SetData(execCtx.Features, data)
				if err != nil {
					return err
				}
			} else if uint64(len(borrowedAcct.Data())) != preLen {
				err = borrowedAcct.SetDataLength(preLen, execCtx.Features)
				if err != nil {
					return err
				}
			}

			if !directMapping {
				off += preLen
			}

			off += solana.PublicKeyLength // owner
			off += 1                      // executable
			off += 8                      // rent epoch
		}
	}

	return nil
}

// executionSyscalls returns the registry every program executes with: the
// syscalls execCtx's feature set enables. Its answers depend on that set alone.
func executionSyscalls(execCtx *ExecutionCtx) sbpf.SyscallRegistry {
	return func(u uint32) (sbpf.Syscall, bool) {
		return Syscalls(&execCtx.Features, false, u)
	}
}

// executeLoadedProgram runs program. syscallRegistry must be
// executionSyscalls(execCtx): the VM is told the registry's identity is that
// of execCtx's feature set.
func executeLoadedProgram(execCtx *ExecutionCtx, program *sbpf.Program, syscallRegistry sbpf.SyscallRegistry) error {
	txCtx := execCtx.TransactionContext
	instrCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return err
	}

	programAcct, err := instrCtx.BorrowLastProgramAccount(txCtx)
	if err != nil {
		return err
	}
	programId := programAcct.Key()
	isLoaderDeprecated := programAcct.Owner() == a.BpfLoaderDeprecatedAddr

	programAcct.Drop()

	// The "consumed N of M" log line reports M as the budget before the heap
	// cost is charged.
	budgetBeforeHeap := execCtx.ComputeMeter.Remaining()
	heapSize := execCtx.TransactionContext.ComputeBudgetLimits.UpdatedHeapBytes
	heapCostResult := calculateHeapCost(heapSize, cu.CUHeapCostDefault)
	err = execCtx.ComputeMeter.Consume(heapCostResult)
	if err != nil {
		return err
	}

	sc := vmExecPool.Get().(*vmExecScratch)
	var parameterBytes []byte
	var instrDataOffset uint64
	var accountMetadatas []serializedAcctMetadata
	var inputRegions []sbpf.InputRegion

	if isLoaderDeprecated {
		parameterBytes, instrDataOffset, accountMetadatas, inputRegions, err = serializeParametersUnaligned(execCtx)
		if err != nil {
			vmExecPool.Put(sc)
			return err
		}
	} else {
		parameterBytes, instrDataOffset, accountMetadatas, inputRegions, err = serializeParametersAlignedInto(execCtx, sc.accts[:0], sc.metas[:0], sc.regions[:0], true)
		if err != nil {
			vmExecPool.Put(sc)
			return err
		}
		if cap(accountMetadatas) > cap(sc.metas) {
			sc.metas = accountMetadatas[:0]
		}
		if cap(inputRegions) > cap(sc.regions) {
			sc.regions = inputRegions[:0]
		}
	}

	execCtx.serializedAccountMetadataStack = append(execCtx.serializedAccountMetadataStack, accountMetadatas)

	var inputDataVaddr uint64
	if execCtx.Features.IsActive(features.ProvideInstructionDataOffsetInVmR2) {
		inputDataVaddr = sbpf.VaddrInput + instrDataOffset
	}

	sc.opts = sbpf.VMOpts{
		HeapMax:        int(heapSize),
		Input:          parameterBytes,
		InputDataVaddr: inputDataVaddr,
		Syscalls:       syscallRegistry,
		// The registry answers from the feature set alone, so the set (and
		// the count of in-place feature changes, as for cached programs)
		// identifies it.
		SyscallsID:   execCtx.Features.ContentID(),
		SyscallsGen:  features.Mutations(),
		MaxCU:        int(execCtx.ComputeMeter.Remaining()),
		ComputeMeter: &execCtx.ComputeMeter,
		Context:      execCtx,
		TxSignature:  execCtx.TransactionContext.Signature,
		ProgramId:    programId,
		InputRegions: inputRegions,
		InputOnWrite: directMappedInputOnWrite,
		DisableStackFrameGaps: execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments) ||
			!program.SbpfVersion.StackFrameGaps(),
	}
	start := time.Now()
	if execCtx.Speculative {
		sc.opts.Cancel = execCtx.SpeculativeCancel
	}
	sc.interpreter.Init(program, &sc.opts)
	execCtx.TimingRecorder.AddTimingSince(metrics.TransactionSbpfInterpreterNew, start)
	start = time.Now()
	available := execCtx.ComputeMeter.Remaining()
	ret, _, runErr := sc.interpreter.Run()
	sc.interpreter.Finish()
	execCtx.TimingRecorder.AddTimingSince(metrics.TransactionSbpfInterpreterRun, start)
	if execCtx.Log != nil && !execCtx.SkipStableLogs {
		execCtx.logConsumed(programId, available-execCtx.ComputeMeter.Remaining(), budgetBeforeHeap)
		execCtx.logReturn(programId)
	}

	// Agave depletes the remaining transaction compute budget when the VM
	// itself fails, including an access violation. A syscall error already
	// accounts for its own compute use and must keep the remaining balance.
	if runErr != nil && !errors.Is(runErr, sbpf.ErrCancelled) {
		var syscallErr sbpf.ExcSyscallError
		if !errors.As(runErr, &syscallErr) {
			_ = execCtx.ComputeMeter.Consume(execCtx.ComputeMeter.Remaining())
			if !execCtx.SkipStableLogs && (errors.Is(runErr, sbpf.ExcOutOfCU) || errors.Is(runErr, cu.ErrComputeExceeded)) {
				execCtx.vmFailure = vmFailureOutOfCompute
			}
		}
	}

	if execCtx.Features.IsActive(features.VirtualAddressSpaceAdjustments) {
		runErr = mapVirtualAddressSpaceRunErr(execCtx, runErr, inputRegions)
	}

	if runErr != nil {
		//mlog.Log.Debugf("program execution result: %s", runErr)
	} else if ret != 0 {
		runErr = instrErrFromProgramStatus(ret)
	}

	// deserialize data
	if runErr == nil {
		if isLoaderDeprecated {
			err = deserializeParametersUnaligned(execCtx, parameterBytes, accountMetadatas)
			if err != nil {
				releaseVMExecScratch(execCtx, sc, inputRegions)
				if _, ok := solanaErrCode(err); ok {
					return err
				}
				return InstrErrInvalidArgument
			}
		} else {
			err = deserializeParametersAligned(execCtx, parameterBytes, accountMetadatas)
			if err != nil {
				releaseVMExecScratch(execCtx, sc, inputRegions)
				if _, ok := solanaErrCode(err); ok {
					return err
				}
				return InstrErrInvalidArgument
			}
		}
	}

	releaseVMExecScratch(execCtx, sc, inputRegions)
	return normalizeProgramRunErr(runErr)
}

func executeProgramFromBytes(execCtx *ExecutionCtx, programAddr solana.PublicKey, programData []byte) error {
	return executeProgramFromSource(execCtx, programAddr, programData, false)
}

func executeProgramFromSource(execCtx *ExecutionCtx, programAddr solana.PublicKey, programData []byte, immutable bool) error {
	start := time.Now()
	syscallRegistry := executionSyscalls(execCtx)
	// The caller has already validated the bank-visible loader metadata. Never
	// let a global cache hit bypass that validation or select a different fork.
	compileReason := "miss"
	if entry, ok := execCtx.SlotCtx.AccountsDb.MaybeGetProgramFromCache(programAddr); ok && !execCtx.PrivatePrograms {
		var matches bool
		if immutable {
			matches = entry.MatchesImmutableSource(programData, &execCtx.Features)
		} else {
			matches = entry.MatchesSource(programData, &execCtx.Features)
		}
		if matches {
			return executeLoadedProgram(execCtx, entry.Program, syscallRegistry)
		}
		compileReason = "stale"
	} else if ok {
		compileReason = "private"
	}

	loader, err := loader.NewLoaderWithSyscalls(programData, syscallRegistry, false, &execCtx.Features)
	if err != nil {
		return InstrErrUnsupportedProgramId
	}

	program, err := loader.Load()
	if err != nil {
		return InstrErrUnsupportedProgramId
	}
	if err := program.Verify(); err != nil {
		return InstrErrUnsupportedProgramId
	}

	entry := &accountsdb.ProgramCacheEntry{Program: program}
	entry.BindSource(programData, &execCtx.Features)
	addProgramToCache(execCtx, programAddr, entry)

	metrics.GlobalBlockReplay.AddProgramToCache.AddTimingSince(start)
	if programCompileLog {
		mlog.Log.Infof("program compile slot %d cache-key %s reason %s depth %d speculative %t bytes %d us %d",
			execCtx.SlotCtx.Slot, programAddr, compileReason, execCtx.StackHeight(), execCtx.Speculative, len(programData), time.Since(start).Microseconds())
	}

	return executeLoadedProgram(execCtx, program, syscallRegistry)
}

// MITHRIL_PROGRAM_COMPILE_LOG=1 (diagnostic): log every program compiled
// during execution with why the cache did not serve it (miss, stale entry, or
// private loads), its instruction depth (1 = top level, more = invoked by
// another program) and whether the execution was speculative.
var programCompileLog = os.Getenv("MITHRIL_PROGRAM_COMPILE_LOG") == "1"

// PreloadProgram loads, verifies and caches the executable for a program's
// source under cacheKey (the programdata address for upgradeable programs, the
// program address otherwise) unless the cache already holds an entry for that
// key, and reports whether it loaded one. Replay's
// account prefetch calls it outside any transaction for programs a queued
// block will invoke. Execution still validates the bank-visible loader
// metadata and matches the cached entry against the exact source and feature
// set on every use, so a preload from state a later transaction upgrades, or
// from an abandoned fork, is only a cache miss. source must be immutable: a
// shared parent account's data that no one mutates.
func PreloadProgram(db *accountsdb.AccountsDb, cacheKey solana.PublicKey, source []byte, f *features.Features) bool {
	if db == nil || f == nil {
		return false
	}
	// Any cached entry is left alone: checking it against source would mean
	// comparing the whole program on every queued block. Execution matches
	// the entry before use and reloads one that went stale, as without
	// preloading; only a program upgraded since it was cached misses out.
	if _, ok := db.MaybeGetProgramFromCache(cacheKey); ok {
		return false
	}
	syscallRegistry := sbpf.SyscallRegistry(func(u uint32) (sbpf.Syscall, bool) {
		return Syscalls(f, false, u)
	})
	l, err := loader.NewLoaderWithSyscalls(source, syscallRegistry, false, f)
	if err != nil {
		return false
	}
	program, err := l.Load()
	if err != nil || program.Verify() != nil {
		return false
	}
	entry := &accountsdb.ProgramCacheEntry{Program: program}
	entry.BindSource(source, f)
	db.AddProgramToCache(cacheKey, entry)
	return true
}

// PreloadSource returns the cache key and executable source a program account
// names, as BpfLoaderProgramExecute would resolve them for slot: the
// programdata account for upgradeable programs (via readProgramData), the
// program account itself for the v2 and deprecated loaders. ok is false for
// anything else, including programdata deployed at or after slot.
func PreloadSource(programKey solana.PublicKey, program *accounts.Account, slot uint64, readProgramData func(solana.PublicKey) *accounts.Account) (cacheKey solana.PublicKey, source []byte, ok bool) {
	if program == nil || program.Lamports == 0 || !program.Executable {
		return solana.PublicKey{}, nil, false
	}
	switch solana.PublicKeyFromBytes(program.Owner[:]) {
	case a.BpfLoader2Addr, a.BpfLoaderDeprecatedAddr:
		if len(program.Data) == 0 {
			return solana.PublicKey{}, nil, false
		}
		return programKey, program.Data, true
	case a.BpfLoaderUpgradeableAddr:
		state, err := UnmarshalUpgradeableLoaderState(program.Data)
		if err != nil || state.Type != UpgradeableLoaderStateTypeProgram {
			return solana.PublicKey{}, nil, false
		}
		dataKey := state.Program.ProgramDataAddress
		programData := readProgramData(dataKey)
		if programData == nil || len(programData.Data) < upgradeableLoaderSizeOfProgramDataMetaData {
			return solana.PublicKey{}, nil, false
		}
		dataState, err := UnmarshalUpgradeableLoaderState(programData.Data)
		if err != nil || dataState.Type != UpgradeableLoaderStateTypeProgramData || dataState.ProgramData.Slot >= slot {
			return solana.PublicKey{}, nil, false
		}
		return dataKey, programData.Data[upgradeableLoaderSizeOfProgramDataMetaData:], true
	}
	return solana.PublicKey{}, nil, false
}

// removeProgramFromCache drops a closed program from the shared cache. A
// speculative execution publishes nothing (loader instructions are never
// executed early; this does not rely on that). Nor does a private replay: it
// runs on an earlier bank, and a program closed there may be deployed again
// and in use by the node's own replay, which would have to compile it again.
func removeProgramFromCache(execCtx *ExecutionCtx, key solana.PublicKey) {
	if execCtx.Speculative || execCtx.SlotCtx == nil || execCtx.SlotCtx.AccountsDb == nil || execCtx.SlotCtx.PrivateReplay {
		return
	}
	execCtx.SlotCtx.AccountsDb.RemoveProgramFromCache(key)
}

// All loader cache insertions must pass through this helper. A speculative
// stream records replacements for eviction on discard; the previous program is
// then reloaded from authoritative account data, never retained from that stream.
// Replay must discard its stream before executing a different bank.
func addProgramToCache(execCtx *ExecutionCtx, programAddr solana.PublicKey, entry *accountsdb.ProgramCacheEntry) {
	if execCtx.Speculative || execCtx.SlotCtx == nil || execCtx.SlotCtx.AccountsDb == nil {
		return
	}
	// A private replay runs on an earlier bank, where a program may be an
	// older version than the node's own replay is using. It may fill an
	// empty slot of the shared cache, but never replaces an entry: that
	// would make the node's replay compile its version again.
	if execCtx.SlotCtx.PrivateReplay {
		if execCtx.SlotCtx.AccountsDb.AddProgramToCacheIfAbsent(programAddr, entry) {
			execCtx.SlotCtx.RecordProgramCacheAdd(programAddr)
		}
		return
	}
	execCtx.SlotCtx.AccountsDb.AddProgramToCache(programAddr, entry)
	execCtx.SlotCtx.RecordProgramCacheAdd(programAddr)
}

func mapVirtualAddressSpaceRunErr(execCtx *ExecutionCtx, err error, inputRegions []sbpf.InputRegion) error {
	if err == nil {
		return nil
	}

	var badAccess sbpf.ExcBadAccess
	if !errors.As(err, &badAccess) {
		return err
	}

	for _, region := range inputRegions {
		if region.AccountIndex < 0 {
			continue
		}

		regionStart := sbpf.VaddrInput + region.Offset
		regionEnd := safemath.SaturatingAddU64(regionStart, region.AddressSpaceReserved)
		if badAccess.Addr < regionStart || badAccess.Addr >= regionEnd {
			continue
		}
		accessEnd := safemath.SaturatingAddU64(badAccess.Addr, badAccess.Size)
		if accessEnd > regionEnd {
			return err
		}

		txCtx := execCtx.TransactionContext
		instrCtx, borrowErr := txCtx.CurrentInstructionCtx()
		if borrowErr != nil {
			return borrowErr
		}
		account, borrowErr := instrCtx.BorrowInstructionAccount(txCtx, uint64(region.AccountIndex))
		if borrowErr != nil {
			return borrowErr
		}
		changeErr := account.DataCanBeChanged(execCtx.Features)
		account.Drop()

		if badAccess.Write {
			if changeErr != nil {
				return changeErr
			}
			return InstrErrInvalidRealloc
		}
		if changeErr != nil {
			return InstrErrAccountDataTooSmall
		}
		return InstrErrInvalidRealloc
	}

	return err
}

// vmFailureOutOfCompute is the VM's message when a program runs out of
// compute units between syscalls.
const vmFailureOutOfCompute = "exceeded CUs meter at BPF instruction"

// normalizeProgramRunErr maps a program's exit to an instruction error. A
// failed cross-program call reaches here wrapped, and reports the callee's
// custom code. This chooses the reported error only: the
// instruction fails either way.
func normalizeProgramRunErr(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := solanaErrCode(err); ok {
		return err
	}
	// A syscall that could not pay for its work fails with the budget error.
	// The VM running out between syscalls stays "failed to complete" below.
	var syscallErr sbpf.ExcSyscallError
	if errors.As(err, &syscallErr) && errors.Is(syscallErr.Err, cu.ErrComputeExceeded) {
		return InstrErrComputationalBudgetExceeded
	}
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		if IsCustomErr(cause) {
			return cause
		}
	}
	return InstrErrProgramFailedToComplete
}

func BpfLoaderProgramExecute(execCtx *ExecutionCtx) error {
	//mlog.Log.Debugf("BpfLoaderProgramExecute")

	txCtx := execCtx.TransactionContext
	instrCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return err
	}

	programAcct, err := instrCtx.BorrowLastProgramAccount(txCtx)
	if err != nil {
		return err
	}
	defer programAcct.Drop()

	if programAcct.Owner() == a.NativeLoaderAddr {
		programId, err := instrCtx.LastProgramKey(txCtx)
		if err != nil {
			return err
		}
		if programId == a.BpfLoaderUpgradeableAddr {
			err = execCtx.ComputeMeter.Consume(cu.CUUpgradeableLoaderComputeUnits)
			if err != nil {
				return err
			}
			err = ProcessUpgradeableLoaderInstruction(execCtx)
			return err
		} else if programId == a.BpfLoader2Addr {
			err = execCtx.ComputeMeter.Consume(cu.CUDefaultLoaderComputeUnits)
			if err != nil {
				return err
			}
			//mlog.Log.Debugf("BPF loader 2 mgmt no longer supported")
			return InstrErrUnsupportedProgramId
		} else if programId == a.BpfLoaderDeprecatedAddr {
			err = execCtx.ComputeMeter.Consume(cu.CUDeprecatedLoaderComputeUnits)
			if err != nil {
				return err
			}
			return InstrErrUnsupportedProgramId
		} else {
			return InstrErrUnsupportedProgramId
		}
	}

	if !programAcct.IsExecutable() {
		return InstrErrUnsupportedProgramId
	}
	// Before DisableAccountLoaderSpecialCase activates, the account loader
	// passes a program that no instruction names as a metadata-only stub with
	// zero lamports, having validated the real account itself.
	if programAcct.Lamports() == 0 && !programAcct.Account.IsDummy {
		return InstrErrUnsupportedProgramId
	}

	var programBytes []byte
	var immutableProgramBytes bool
	var programAcctKey solana.PublicKey

	programOwner := programAcct.Owner()

	if programOwner == a.BpfLoader2Addr || programOwner == a.BpfLoaderDeprecatedAddr {
		programAcctKey = programAcct.Key()
		if len(programAcct.Data()) == 0 {
			var paTmp *accounts.Account
			paTmp, immutableProgramBytes, err = execCtx.SlotCtx.GetAccountSharedWithOrigin(programAcctKey)
			if err != nil {
				paTmp, immutableProgramBytes, err = execCtx.SlotCtx.getProgramAccountSource(programAcctKey)
				if err != nil {
					return InstrErrUnsupportedProgramId
				}
			}
			programBytes = paTmp.Data
		} else {
			programBytes = programAcct.Data()
			if int(programAcct.IndexInTransaction) < len(txCtx.Accounts.Shared) && txCtx.Accounts.Shared[programAcct.IndexInTransaction] {
				if ov, ok := execCtx.SlotCtx.Accounts.(*accounts.OverlayAccounts); ok && ov.IsParentImmutable(programAcctKey) {
					immutableProgramBytes = true
				}
			}
		}
	} else if programOwner == a.BpfLoaderUpgradeableAddr {
		var programDataAddr solana.PublicKey
		var progData []byte
		if len(programAcct.Data()) == 0 {
			start := time.Now()
			var paTmp *accounts.Account
			paTmp, err = execCtx.SlotCtx.GetAccountShared(programAcct.Key())
			if err != nil {
				paTmp, err = execCtx.SlotCtx.GetAccountFromAccountsDb(programAcct.Key())
				if err != nil {
					return InstrErrUnsupportedProgramId
				}
			}
			progData = paTmp.Data
			execCtx.TimingRecorder.AddTimingSince(metrics.TransactionGetProgramAccount, start)
		} else {
			progData = programAcct.Data()
		}
		if len(progData) >= 36 && binary.LittleEndian.Uint32(progData[0:4]) == UpgradeableLoaderStateTypeProgram {
			programDataAddr = solana.PublicKey(progData[4:36])
		} else {
			programAcctState, uerr := UnmarshalUpgradeableLoaderState(progData)
			if uerr != nil {
				return uerr
			}
			programDataAddr = programAcctState.Program.ProgramDataAddress
		}

		start := time.Now()
		programDataAcct := transactionProgramData(txCtx, programDataAddr)
		if programDataAcct == nil {
			programDataAcct, immutableProgramBytes, err = execCtx.SlotCtx.GetAccountSharedWithOrigin(programDataAddr)
			if err != nil {
				programDataAcct, immutableProgramBytes, err = execCtx.SlotCtx.getProgramAccountSource(programDataAddr)
				if err != nil {
					return InstrErrUnsupportedProgramId
				}
				execCtx.TimingRecorder.AddTimingSince(metrics.TransactionGetProgramDataUncachedAccountsDb, start)
			} else {
				execCtx.TimingRecorder.AddTimingSince(metrics.TransactionGetProgramDataUncachedAccounts, start)
			}
		}

		start = time.Now()
		pdata := programDataAcct.Data
		var programDataSlot uint64
		if len(pdata) >= 13 && binary.LittleEndian.Uint32(pdata[0:4]) == UpgradeableLoaderStateTypeProgramData &&
			(pdata[12] == 0 || (pdata[12] == 1 && len(pdata) >= 45)) {
			programDataSlot = binary.LittleEndian.Uint64(pdata[4:12])
		} else {
			programDataAcctState, uerr := UnmarshalUpgradeableLoaderState(pdata)
			if uerr != nil {
				return uerr
			}
			if programDataAcctState.Type != UpgradeableLoaderStateTypeProgramData {
				return InstrErrUnsupportedProgramId
			}
			programDataSlot = programDataAcctState.ProgramData.Slot
		}

		if programDataSlot >= execCtx.SlotCtx.Slot {
			return InstrErrUnsupportedProgramId
		}

		if len(pdata) < upgradeableLoaderSizeOfProgramDataMetaData {
			return InstrErrUnsupportedProgramId
		}
		programAcctKey = programDataAddr
		programBytes = pdata[upgradeableLoaderSizeOfProgramDataMetaData:]
		execCtx.TimingRecorder.AddTimingSince(metrics.TransactionGetProgramDataUncachedMarshal, start)
	} else {
		return InstrErrUnsupportedProgramId
	}

	programAcct.Drop()

	err = executeProgramFromSource(execCtx, programAcctKey, programBytes, immutableProgramBytes)

	return err
}

// transactionProgramData returns the programdata account if the transaction
// holds it, or nil if the transaction does not. this is required for later instructions
// if a prior Upgrade, Close or Extend in the transaction have modified the program
func transactionProgramData(txCtx *TransactionCtx, programDataAddr solana.PublicKey) *accounts.Account {
	idx, err := txCtx.IndexOfAccount(programDataAddr)
	if err != nil {
		return nil
	}
	acct, err := txCtx.AccountAtIndex(idx)
	if err != nil || acct.IsDummy {
		return nil
	}
	return acct
}

func UpgradeableLoaderInitializeBuffer(execCtx *ExecutionCtx, txCtx *TransactionCtx, instrCtx *InstructionCtx) error {
	//mlog.Log.Debugf("InitializeBuffer instr")
	err := instrCtx.CheckNumOfInstructionAccounts(2)
	if err != nil {
		return err
	}

	buffer, err := instrCtx.BorrowInstructionAccount(txCtx, 0)
	if err != nil {
		return err
	}
	defer buffer.Drop()

	state, err := UnmarshalUpgradeableLoaderState(buffer.Data())
	if err != nil {
		return err
	}

	if state.Type != UpgradeableLoaderStateTypeUninitialized {
		//mlog.Log.Debugf("Buffer account already initialized")
		return InstrErrAccountAlreadyInitialized
	}

	authorityKeyIdx, err := instrCtx.IndexOfInstructionAccountInTransaction(1)
	if err != nil {
		return err
	}

	authorityKey, err := txCtx.KeyOfAccountAtIndex(authorityKeyIdx)
	if err != nil {
		return err
	}

	state.Type = UpgradeableLoaderStateTypeBuffer
	state.Buffer.AuthorityAddress = authorityKey.ToPointer()

	err = setUpgradeableLoaderAccountState(buffer, state, execCtx.Features)

	return err
}

func UpgradeableLoaderWrite(execCtx *ExecutionCtx, txCtx *TransactionCtx, instrCtx *InstructionCtx, write UpgradeableLoaderInstrWrite) error {
	//mlog.Log.Debugf("Write instr")

	err := instrCtx.CheckNumOfInstructionAccounts(2)
	if err != nil {
		return err
	}

	buffer, err := instrCtx.BorrowInstructionAccount(txCtx, 0)
	if err != nil {
		return err
	}
	defer buffer.Drop()

	state, err := UnmarshalUpgradeableLoaderState(buffer.Data())
	if err != nil {
		return err
	}

	if state.Type == UpgradeableLoaderStateTypeBuffer {
		if state.Buffer.AuthorityAddress == nil {
			//mlog.Log.Debugf("Buffer is immutable")
			return InstrErrImmutable
		}

		authorityKeyIdx, err := instrCtx.IndexOfInstructionAccountInTransaction(1)
		if err != nil {
			return err
		}
		authorityKey, err := txCtx.KeyOfAccountAtIndex(authorityKeyIdx)
		if err != nil {
			return err
		}
		if *state.Buffer.AuthorityAddress != authorityKey {
			//mlog.Log.Debugf("Incorrect buffer authority provided")
			return InstrErrIncorrectAuthority
		}

		isSigner, err := instrCtx.IsInstructionAccountSigner(1)
		if err != nil {
			//mlog.Log.Debugf("Buffer authority did not sign")
			return err
		}

		if !isSigner {
			return InstrErrMissingRequiredSignature
		}
	} else {
		//mlog.Log.Debugf("Invalid buffer account")
		return InstrErrInvalidAccountData
	}

	buffer.Drop()

	err = writeProgramData(execCtx, upgradeableLoaderSizeOfBufferMetaData+uint64(write.Offset), write.Bytes)
	return err
}

func UpgradeableLoaderDeployWithMaxDataLen(execCtx *ExecutionCtx, txCtx *TransactionCtx, instrCtx *InstructionCtx, deploy UpgradeableLoaderInstrDeployWithMaxDataLen) error {
	err := instrCtx.CheckNumOfInstructionAccounts(4)
	if err != nil {
		return err
	}

	payerKeyIdx, err := instrCtx.IndexOfInstructionAccountInTransaction(0)
	if err != nil {
		return err
	}
	payerKey, err := txCtx.KeyOfAccountAtIndex(payerKeyIdx)
	if err != nil {
		return err
	}

	programDataKeyIdx, err := instrCtx.IndexOfInstructionAccountInTransaction(1)
	if err != nil {
		return err
	}
	programDataKey, err := txCtx.KeyOfAccountAtIndex(programDataKeyIdx)
	if err != nil {
		return err
	}

	err = checkAcctForRentSysvar(txCtx, instrCtx, 4)
	if err != nil {
		return err
	}

	rent, err := ReadRentSysvar(execCtx)
	if err != nil {
		return err
	}

	err = checkAcctForClockSysvar(txCtx, instrCtx, 5)
	if err != nil {
		return err
	}

	clock, err := ReadClockSysvar(execCtx)
	if err != nil {
		return err
	}

	err = instrCtx.CheckNumOfInstructionAccounts(8)
	if err != nil {
		return err
	}

	var authorityKey *solana.PublicKey
	authorityIdx, err := instrCtx.IndexOfInstructionAccountInTransaction(7)
	if err == nil {
		k, err := txCtx.KeyOfAccountAtIndex(authorityIdx)
		if err != nil {
			return err
		}
		authorityKey = k.ToPointer()
	}

	// validate program account
	program, err := instrCtx.BorrowInstructionAccount(txCtx, 2)
	if err != nil {
		return err
	}
	defer program.Drop()

	programAcctState, err := UnmarshalUpgradeableLoaderState(program.Data())
	if err != nil {
		return err
	}

	if programAcctState.Type != UpgradeableLoaderStateTypeUninitialized {
		return InstrErrAccountAlreadyInitialized
	}

	if len(program.Data()) < upgradeableLoaderSizeOfProgram {
		return InstrErrAccountDataTooSmall
	}

	if program.Lamports() < rent.MinimumBalance(uint64(len(program.Data()))) {
		return InstrErrExecutableAccountNotRentExempt
	}

	newProgramId := program.Key()
	program.Drop()

	// validate buffer account
	buffer, err := instrCtx.BorrowInstructionAccount(txCtx, 3)
	if err != nil {
		return err
	}
	defer buffer.Drop()

	if !buffer.IsWritable() {
		return InstrErrInvalidArgument
	}

	programId, err := instrCtx.LastProgramKey(txCtx)
	if err != nil {
		return err
	}
	if buffer.Owner() != programId {
		return InstrErrIncorrectProgramId
	}

	bufferAcctState, err := UnmarshalUpgradeableLoaderState(buffer.Data())
	if err != nil {
		return err
	}

	if bufferAcctState.Type != UpgradeableLoaderStateTypeBuffer {
		return InstrErrInvalidArgument
	}

	if (bufferAcctState.Buffer.AuthorityAddress == nil) != (authorityKey == nil) ||
		(bufferAcctState.Buffer.AuthorityAddress != nil && *bufferAcctState.Buffer.AuthorityAddress != *authorityKey) {
		return InstrErrIncorrectAuthority
	}

	isSigner, err := instrCtx.IsInstructionAccountSigner(7)
	if err != nil {
		return err
	}
	if !isSigner {
		return InstrErrMissingRequiredSignature
	}

	bufferKey := buffer.Key()
	bufferDataOffset := uint64(upgradeableLoaderSizeOfBufferMetaData)
	bufferDataLen := safemath.SaturatingSubU64(uint64(len(buffer.Data())), bufferDataOffset)
	programDataDataOffset := uint64(upgradeableLoaderSizeOfProgramDataMetaData)
	programDataLen := upgradeableLoaderSizeOfProgramData(deploy.MaxDataLen)

	if uint64(len(buffer.Account.Data)) < upgradeableLoaderSizeOfBufferMetaData || bufferDataLen == 0 {
		return InstrErrInvalidAccountData
	}

	buffer.Drop()

	if deploy.MaxDataLen < bufferDataLen {
		return InstrErrAccountDataTooSmall
	}

	if programDataLen > MaxPermittedDataLength {
		return InstrErrInvalidArgument
	}

	seed := make([][]byte, 1)
	seed[0] = make([]byte, solana.PublicKeyLength)
	copy(seed[0], newProgramId[:])

	derivedAddr, bumpSeed, _ := solana.FindProgramAddress(seed, programId)
	if derivedAddr != programDataKey {
		return InstrErrInvalidArgument
	}

	buffer, err = instrCtx.BorrowInstructionAccount(txCtx, 3)
	if err != nil {
		return err
	}

	payer, err := instrCtx.BorrowInstructionAccount(txCtx, 0)
	if err != nil {
		return err
	}
	defer payer.Drop()

	err = payer.CheckedAddLamports(buffer.Lamports(), execCtx.Features)
	if err != nil {
		return err
	}
	err = buffer.SetLamports(0, execCtx.Features)
	if err != nil {
		return err
	}

	buffer.Drop()
	payer.Drop()

	//ownerId := programId

	var lamports uint64
	minBalance := rent.MinimumBalance(programDataLen)
	lamports = max(minBalance, 1)
	createAcctInstr := newCreateAccountInstruction(payerKey, programDataKey, lamports, programDataLen, programId)
	createAcctInstr.Accounts = append(createAcctInstr.Accounts, AccountMeta{Pubkey: bufferKey, IsSigner: false, IsWritable: true})

	callerProgramId, err := instrCtx.LastProgramKey(txCtx)
	if err != nil {
		return err
	}

	var seeds [][]byte
	seeds = append(seeds, newProgramId[:])
	seeds = append(seeds, []byte{bumpSeed})

	signer, err := solana.CreateProgramAddress(seeds, callerProgramId)
	if err != nil {
		return PubkeyErrInvalidSeeds
	}

	var signers []solana.PublicKey
	signers = append(signers, signer)

	err = execCtx.NativeInvoke(*createAcctInstr, signers)
	if err != nil {
		return err
	}

	bufferData := buffer.Data()
	if uint64(len(bufferData)) < bufferDataOffset {
		return InstrErrAccountDataTooSmall
	}

	buffer, err = instrCtx.BorrowInstructionAccount(txCtx, 3)
	if err != nil {
		return err
	}

	loadedProgram, err := deployUpgradeableLoaderProgram(execCtx, bufferData[bufferDataOffset:])
	if err != nil {
		return InstrErrInvalidAccountData
	}

	buffer.Drop()

	programData, err := instrCtx.BorrowInstructionAccount(txCtx, 1)
	if err != nil {
		return err
	}
	defer programData.Drop()

	programDataState := &UpgradeableLoaderState{Type: UpgradeableLoaderStateTypeProgramData,
		ProgramData: UpgradeableLoaderStateProgramData{Slot: clock.Slot, UpgradeAuthorityAddress: authorityKey}}

	err = setUpgradeableLoaderAccountState(programData, programDataState, execCtx.Features)
	if err != nil {
		return err
	}

	dstEnd := safemath.SaturatingAddU64(programDataDataOffset, bufferDataLen)
	if uint64(len(programData.Data())) < dstEnd {
		return InstrErrAccountDataTooSmall
	}
	if uint64(len(programData.Data())) < bufferDataOffset {
		return InstrErrAccountDataTooSmall
	}

	dstSlice, err := programData.DataMutable(execCtx.Features)
	if err != nil {
		return err
	}

	buffer, err = instrCtx.BorrowInstructionAccount(txCtx, 3)
	if err != nil {
		return err
	}

	srcSlice := buffer.Account.Data[bufferDataOffset:]
	copy(dstSlice[programDataDataOffset:dstEnd], srcSlice)

	err = buffer.SetDataLength(upgradeableLoaderSizeOfBuffer(0), execCtx.Features)
	if err != nil {
		return err
	}

	buffer.Drop()
	programData.Drop()

	programState := &UpgradeableLoaderState{Type: UpgradeableLoaderStateTypeProgram,
		Program: UpgradeableLoaderStateProgram{ProgramDataAddress: programDataKey}}

	program, err = instrCtx.BorrowInstructionAccount(txCtx, 2)
	if err != nil {
		return err
	}

	err = setUpgradeableLoaderAccountState(program, programState, execCtx.Features)
	if err != nil {
		return err
	}

	if !execCtx.Features.IsActive(features.DeprecateExecutableMetaUpdateInBpfLoader) {
		err = program.SetExecutable(execCtx.Features, true)
		if err != nil {
			return err
		}
	}

	//mlog.Log.Debugf("deployed program: %s", newProgramId)

	entry := &accountsdb.ProgramCacheEntry{Program: loadedProgram, DeploymentSlot: clock.Slot}
	addProgramToCache(execCtx, programDataKey, entry)

	return nil
}

func UpgradeableLoaderUpgrade(execCtx *ExecutionCtx, txCtx *TransactionCtx, instrCtx *InstructionCtx) error {
	//mlog.Log.Debugf("UpgradeableLoaderUpgrade")

	err := instrCtx.CheckNumOfInstructionAccounts(3)
	if err != nil {
		return err
	}

	programDataKeyIdx, err := instrCtx.IndexOfInstructionAccountInTransaction(0)
	if err != nil {
		return err
	}
	programDataKey, err := txCtx.KeyOfAccountAtIndex(programDataKeyIdx)
	if err != nil {
		return err
	}

	err = checkAcctForRentSysvar(txCtx, instrCtx, 4)
	if err != nil {
		return err
	}

	rent, err := ReadRentSysvar(execCtx)
	if err != nil {
		return err
	}

	err = checkAcctForClockSysvar(txCtx, instrCtx, 5)
	if err != nil {
		return err
	}

	clock, err := ReadClockSysvar(execCtx)
	if err != nil {
		return err
	}

	err = instrCtx.CheckNumOfInstructionAccounts(7)
	if err != nil {
		return err
	}

	authorityKeyIdx, err := instrCtx.IndexOfInstructionAccountInTransaction(6)
	if err != nil {
		return err
	}
	authorityKey, err := txCtx.KeyOfAccountAtIndex(authorityKeyIdx)
	if err != nil {
		return err
	}

	program, err := instrCtx.BorrowInstructionAccount(txCtx, 1)
	if err != nil {
		return err
	}
	defer program.Drop()

	if !program.IsExecutable() {
		return InstrErrAccountNotExecutable
	}

	if !program.IsWritable() {
		return InstrErrInvalidArgument
	}

	programId, err := instrCtx.LastProgramKey(txCtx)
	if err != nil {
		return err
	}
	if program.Owner() != programId {
		return InstrErrIncorrectProgramId
	}

	programState, err := UnmarshalUpgradeableLoaderState(program.Data())
	if err != nil {
		return err
	}

	if programState.Type == UpgradeableLoaderStateTypeProgram {
		if programState.Program.ProgramDataAddress != programDataKey {
			return InstrErrInvalidArgument
		}
	} else {
		return InstrErrInvalidAccountData
	}

	program.Drop()

	buffer, err := instrCtx.BorrowInstructionAccount(txCtx, 2)
	if err != nil {
		return err
	}
	defer buffer.Drop()

	if !buffer.IsWritable() {
		return InstrErrInvalidArgument
	}

	if buffer.Owner() != programId {
		return InstrErrIncorrectProgramId
	}

	bufferState, err := UnmarshalUpgradeableLoaderState(buffer.Data())
	if err != nil {
		return err
	}

	if bufferState.Type == UpgradeableLoaderStateTypeBuffer {
		if bufferState.Buffer.AuthorityAddress == nil || *bufferState.Buffer.AuthorityAddress != authorityKey {
			return InstrErrIncorrectAuthority
		}
		isSigner, err := instrCtx.IsInstructionAccountSigner(6)
		if err != nil {
			return err
		}
		if !isSigner {
			return InstrErrMissingRequiredSignature
		}
	} else {
		return InstrErrInvalidArgument
	}

	bufferLamports := buffer.Lamports()
	bufferDataOffset := uint64(upgradeableLoaderSizeOfBufferMetaData)
	bufferDataLen := safemath.SaturatingSubU64(uint64(len(buffer.Data())), bufferDataOffset)
	if len(buffer.Data()) < upgradeableLoaderSizeOfBufferMetaData || bufferDataLen == 0 {
		return InstrErrInvalidAccountData
	}

	buffer.Drop()

	programData, err := instrCtx.BorrowInstructionAccount(txCtx, 0)
	if err != nil {
		return err
	}
	defer programData.Drop()

	resizeProgramData := execCtx.Features.IsActive(features.LoaderV3SetProgramDataToELFLength)
	programDataLen := uint64(len(programData.Data()))
	dstEnd := upgradeableLoaderSizeOfProgramData(bufferDataLen)
	if resizeProgramData {
		programDataLen = dstEnd
		if programDataLen > MaxPermittedDataLength {
			return InstrErrInvalidAccountData
		}
	} else if programDataLen < dstEnd {
		return InstrErrAccountDataTooSmall
	}

	programDataBalanceRequired := max(rent.MinimumBalance(programDataLen), 1)
	if safemath.SaturatingAddU64(programData.Lamports(), bufferLamports) < programDataBalanceRequired {
		return InstrErrInsufficientFunds
	}

	programDataState, err := UnmarshalUpgradeableLoaderState(programData.Data())
	if err != nil {
		return err
	}

	if programDataState.Type == UpgradeableLoaderStateTypeProgramData {
		if clock.Slot == programDataState.ProgramData.Slot {
			return InstrErrInvalidArgument
		}
		if programDataState.ProgramData.UpgradeAuthorityAddress == nil {
			return InstrErrImmutable
		}
		if *programDataState.ProgramData.UpgradeAuthorityAddress != authorityKey {
			return InstrErrIncorrectAuthority
		}
		isSigner, err := instrCtx.IsInstructionAccountSigner(6)
		if err != nil {
			return err
		}
		if !isSigner {
			return InstrErrMissingRequiredSignature
		}
	} else {
		return InstrErrInvalidAccountData
	}
	programData.Drop()

	buffer, err = instrCtx.BorrowInstructionAccount(txCtx, 2)
	if err != nil {
		return err
	}

	bufferData := buffer.Data()
	if uint64(len(bufferData)) < bufferDataOffset {
		return InstrErrAccountDataTooSmall
	}
	loadedProgram, err := deployUpgradeableLoaderProgram(execCtx, bufferData[bufferDataOffset:])
	if err != nil {
		return InstrErrInvalidAccountData
	}
	buffer.Drop()

	programData, err = instrCtx.BorrowInstructionAccount(txCtx, 0)
	if err != nil {
		return err
	}

	if resizeProgramData {
		if err := programData.SetDataLength(programDataLen, execCtx.Features); err != nil {
			return err
		}
	}

	programDataNewState := &UpgradeableLoaderState{Type: UpgradeableLoaderStateTypeProgramData, ProgramData: UpgradeableLoaderStateProgramData{Slot: clock.Slot, UpgradeAuthorityAddress: &authorityKey}}
	err = setUpgradeableLoaderAccountState(programData, programDataNewState, execCtx.Features)
	if err != nil {
		return err
	}

	programDataDataOffset := uint64(upgradeableLoaderSizeOfProgramDataMetaData)
	if uint64(len(programData.Data())) < dstEnd {
		return InstrErrAccountDataTooSmall
	}
	if uint64(len(programData.Data())) < bufferDataOffset {
		return InstrErrAccountDataTooSmall
	}

	buffer, err = instrCtx.BorrowInstructionAccount(txCtx, 2)
	if err != nil {
		return err
	}

	dstSlice, err := programData.DataMutable(execCtx.Features)
	if err != nil {
		return err
	}

	copy(dstSlice[programDataDataOffset:dstEnd], buffer.Account.Data[bufferDataOffset:])
	for idx := dstEnd; idx < uint64(len(programData.Account.Data)); idx++ {
		programData.Account.Data[idx] = 0
	}

	spill, err := instrCtx.BorrowInstructionAccount(txCtx, 3)
	if err != nil {
		return err
	}
	defer spill.Drop()

	spillLamports := safemath.SaturatingSubU64(safemath.SaturatingAddU64(programData.Lamports(), bufferLamports), programDataBalanceRequired)
	err = spill.CheckedAddLamports(spillLamports, execCtx.Features)
	if err != nil {
		return err
	}

	err = buffer.SetLamports(0, execCtx.Features)
	if err != nil {
		return err
	}
	err = programData.SetLamports(programDataBalanceRequired, execCtx.Features)
	if err != nil {
		return err
	}

	err = buffer.SetDataLength(upgradeableLoaderSizeOfBuffer(0), execCtx.Features)
	if err != nil {
		return err
	}

	//mlog.Log.Debugf("upgraded program %s", program.Key())

	entry := &accountsdb.ProgramCacheEntry{Program: loadedProgram, DeploymentSlot: clock.Slot}
	addProgramToCache(execCtx, programData.Key(), entry)

	return nil
}

func UpgradeableLoaderSetAuthority(execCtx *ExecutionCtx, txCtx *TransactionCtx, instrCtx *InstructionCtx) error {
	//mlog.Log.Debugf("SetAuthority instr")

	err := instrCtx.CheckNumOfInstructionAccounts(2)
	if err != nil {
		return err
	}

	account, err := instrCtx.BorrowInstructionAccount(txCtx, 0)
	if err != nil {
		return err
	}
	defer account.Drop()

	presentAuthorityKeyIdx, err := instrCtx.IndexOfInstructionAccountInTransaction(1)
	if err != nil {
		return err
	}

	presentAuthorityKey, err := txCtx.KeyOfAccountAtIndex(presentAuthorityKeyIdx)
	if err != nil {
		return err
	}

	var newAuthority *solana.PublicKey
	newAuthorityIdx, err := instrCtx.IndexOfInstructionAccountInTransaction(2)
	if err == nil {
		pk, err := txCtx.KeyOfAccountAtIndex(newAuthorityIdx)
		if err == nil {
			newAuthority = &pk
		}
	}

	accountState, err := UnmarshalUpgradeableLoaderState(account.Data())
	if err != nil {
		return err
	}

	switch accountState.Type {
	case UpgradeableLoaderStateTypeBuffer:
		{
			//mlog.Log.Debugf("buffer account")
			if newAuthority == nil {
				//mlog.Log.Debugf("buffer authority not optional")
				return InstrErrIncorrectAuthority
			}

			if accountState.Buffer.AuthorityAddress == nil {
				//mlog.Log.Debugf("buffer is immutable")
				return InstrErrImmutable
			}

			if *accountState.Buffer.AuthorityAddress != presentAuthorityKey {
				//mlog.Log.Debugf("incorrect buffer authority provided")
				return InstrErrIncorrectAuthority
			}

			isSigner, err := instrCtx.IsInstructionAccountSigner(1)
			if err != nil {
				return err
			}

			if !isSigner {
				//mlog.Log.Debugf("upgrade authority did not sign")
				return InstrErrMissingRequiredSignature
			}

			accountState.Buffer.AuthorityAddress = newAuthority
			err = setUpgradeableLoaderAccountState(account, accountState, execCtx.Features)
			if err != nil {
				return err
			}
		}

	case UpgradeableLoaderStateTypeProgramData:
		{
			//mlog.Log.Debugf("ProgramData account")
			if accountState.ProgramData.UpgradeAuthorityAddress == nil {
				//mlog.Log.Debugf("program not upgradeable")
				return InstrErrImmutable
			}

			if *accountState.ProgramData.UpgradeAuthorityAddress != presentAuthorityKey {
				//mlog.Log.Debugf("incorrect upgrade authority provided")
				return InstrErrIncorrectAuthority
			}

			isSigner, err := instrCtx.IsInstructionAccountSigner(1)
			if err != nil {
				return err
			}

			if !isSigner {
				//mlog.Log.Debugf("upgrade authority did not sign")
				return InstrErrMissingRequiredSignature
			}

			if data := account.Data(); newAuthority == nil && len(data) >= upgradeableLoaderSizeOfProgramDataMetaData {
				if err := checkUpgradeableLoaderDeploymentVersion(data[upgradeableLoaderSizeOfProgramDataMetaData:], &execCtx.Features); err != nil {
					return err
				}
			}
			accountState.ProgramData.UpgradeAuthorityAddress = newAuthority
			err = setUpgradeableLoaderAccountState(account, accountState, execCtx.Features)
			if err != nil {
				return err
			}
		}

	default:
		{
			//mlog.Log.Debugf("account does not support authorities")
			return InstrErrInvalidArgument
		}
	}

	/*	var na string
		if newAuthority != nil {
			na = newAuthority.String()
		} else {
			na = "nil"
		}
		mlog.Log.Debugf("new authority: %s", na)*/

	return nil
}

func UpgradeableLoaderSetAuthorityChecked(execCtx *ExecutionCtx, txCtx *TransactionCtx, instrCtx *InstructionCtx) error {
	//mlog.Log.Debugf("SetAuthorityChecked instr")

	if !execCtx.Features.IsActive(features.EnableBpfLoaderSetAuthorityCheckedIx) {
		return InstrErrInvalidInstructionData
	}

	err := instrCtx.CheckNumOfInstructionAccounts(3)
	if err != nil {
		return err
	}

	account, err := instrCtx.BorrowInstructionAccount(txCtx, 0)
	if err != nil {
		return err
	}
	defer account.Drop()

	presentAuthorityKeyIdx, err := instrCtx.IndexOfInstructionAccountInTransaction(1)
	if err != nil {
		return err
	}

	presentAuthorityKey, err := txCtx.KeyOfAccountAtIndex(presentAuthorityKeyIdx)
	if err != nil {
		return err
	}

	newAuthorityIdx, err := instrCtx.IndexOfInstructionAccountInTransaction(2)
	if err != nil {
		return err
	}

	newAuthority, err := txCtx.KeyOfAccountAtIndex(newAuthorityIdx)
	if err != nil {
		return err
	}

	accountState, err := UnmarshalUpgradeableLoaderState(account.Data())
	if err != nil {
		return err
	}

	switch accountState.Type {
	case UpgradeableLoaderStateTypeBuffer:
		{
			if accountState.Buffer.AuthorityAddress == nil {
				//mlog.Log.Debugf("buffer is immutable")
				return InstrErrImmutable
			}

			if *accountState.Buffer.AuthorityAddress != presentAuthorityKey {
				//mlog.Log.Debugf("incorrect buffer authority provided")
				return InstrErrIncorrectAuthority
			}

			isSigner, err := instrCtx.IsInstructionAccountSigner(1)
			if err != nil {
				return err
			}

			if !isSigner {
				//mlog.Log.Debugf("buffer authority did not sign")
				return InstrErrMissingRequiredSignature
			}

			isSigner, err = instrCtx.IsInstructionAccountSigner(2)
			if err != nil {
				return err
			}

			if !isSigner {
				//mlog.Log.Debugf("new authority did not sign")
				return InstrErrMissingRequiredSignature
			}

			accountState.Buffer.AuthorityAddress = &newAuthority
			err = setUpgradeableLoaderAccountState(account, accountState, execCtx.Features)
			if err != nil {
				return err
			}
		}

	case UpgradeableLoaderStateTypeProgramData:
		{
			if accountState.ProgramData.UpgradeAuthorityAddress == nil {
				//mlog.Log.Debugf("program not upgradeable")
				return InstrErrImmutable
			}

			if *accountState.ProgramData.UpgradeAuthorityAddress != presentAuthorityKey {
				//mlog.Log.Debugf("incorrect upgrade authority provided")
				return InstrErrIncorrectAuthority
			}

			isSigner, err := instrCtx.IsInstructionAccountSigner(1)
			if err != nil {
				return err
			}

			if !isSigner {
				//mlog.Log.Debugf("buffer authority did not sign")
				return InstrErrMissingRequiredSignature
			}

			isSigner, err = instrCtx.IsInstructionAccountSigner(2)
			if err != nil {
				return err
			}

			if !isSigner {
				//mlog.Log.Debugf("new authority did not sign")
				return InstrErrMissingRequiredSignature
			}

			accountState.ProgramData.UpgradeAuthorityAddress = &newAuthority
			err = setUpgradeableLoaderAccountState(account, accountState, execCtx.Features)
			if err != nil {
				return err
			}
		}

	default:
		{
			//mlog.Log.Debugf("account does not support authorities")
			return InstrErrInvalidArgument
		}
	}

	//mlog.Log.Debugf("new authority: %s", newAuthority)

	return nil
}

func closeAcctCommon(authorityAddr *solana.PublicKey, txCtx *TransactionCtx, instrCtx *InstructionCtx, f features.Features) error {
	if authorityAddr == nil {
		//mlog.Log.Debugf("Account is immutable")
		return InstrErrImmutable
	}

	idxInTx, err := instrCtx.IndexOfInstructionAccountInTransaction(2)
	if err != nil {
		return err
	}

	auth, err := txCtx.KeyOfAccountAtIndex(idxInTx)
	if err != nil {
		return err
	}

	if *authorityAddr != auth {
		//mlog.Log.Debugf("Incorrect authority provided")
		return InstrErrIncorrectAuthority
	}

	isSigner, err := instrCtx.IsInstructionAccountSigner(2)
	if err != nil {
		return err
	}

	if !isSigner {
		//mlog.Log.Debugf("Authority did not sign")
		return InstrErrMissingRequiredSignature
	}

	closeAcct, err := instrCtx.BorrowInstructionAccount(txCtx, 0)
	if err != nil {
		return err
	}
	defer closeAcct.Drop()

	recipientAcct, err := instrCtx.BorrowInstructionAccount(txCtx, 1)
	if err != nil {
		return err
	}
	defer recipientAcct.Drop()

	err = recipientAcct.CheckedAddLamports(closeAcct.Lamports(), f)
	if err != nil {
		return err
	}

	err = closeAcct.SetLamports(0, f)
	if err != nil {
		return err
	}

	newUninitialized := &UpgradeableLoaderState{Type: UpgradeableLoaderStateTypeUninitialized}
	err = setUpgradeableLoaderAccountState(closeAcct, newUninitialized, f)

	return err
}

func UpgradeableLoaderClose(execCtx *ExecutionCtx, txCtx *TransactionCtx, instrCtx *InstructionCtx) error {
	//mlog.Log.Debugf("Close instr")

	err := instrCtx.CheckNumOfInstructionAccounts(2)
	if err != nil {
		return err
	}

	idx1, err1 := instrCtx.IndexOfInstructionAccountInTransaction(0)
	if err1 != nil {
		return err1
	}

	idx2, err2 := instrCtx.IndexOfInstructionAccountInTransaction(1)
	if err2 != nil {
		return err2
	}

	if idx1 == idx2 {
		//mlog.Log.Debugf("recipient is the same as the account being closed")
		return InstrErrInvalidArgument
	}

	closeAcct, err := instrCtx.BorrowInstructionAccount(txCtx, 0)
	if err != nil {
		return err
	}
	defer closeAcct.Drop()

	closeKey := closeAcct.Key()

	closeAcctState, err := UnmarshalUpgradeableLoaderState(closeAcct.Data())
	if err != nil {
		return err
	}

	err = closeAcct.SetDataLength(upgradeableLoaderSizeOfUninitialized, execCtx.Features)
	if err != nil {
		return err
	}

	switch closeAcctState.Type {
	case UpgradeableLoaderStateTypeUninitialized:
		{
			recipientAcct, err := instrCtx.BorrowInstructionAccount(txCtx, 1)
			if err != nil {
				return err
			}
			defer recipientAcct.Drop()

			err = recipientAcct.CheckedAddLamports(closeAcct.Lamports(), execCtx.Features)
			if err != nil {
				return err
			}

			err = closeAcct.SetLamports(0, execCtx.Features)
			if err != nil {
				return err
			}

			//mlog.Log.Debugf("closed uninitialized %s", closeKey)
		}

	case UpgradeableLoaderStateTypeBuffer:
		{
			err = instrCtx.CheckNumOfInstructionAccounts(3)
			if err != nil {
				//mlog.Log.Debugf("(buffer) not enough instruction accounts (%d)", instrCtx.NumberOfInstructionAccounts())
				return err
			}

			closeAcct.Drop()

			err = closeAcctCommon(closeAcctState.Buffer.AuthorityAddress, txCtx, instrCtx, execCtx.Features)
			if err != nil {
				return err
			}

			//mlog.Log.Debugf("closed buffer %s", closeKey)
		}

	case UpgradeableLoaderStateTypeProgramData:
		{
			err = instrCtx.CheckNumOfInstructionAccounts(4)
			if err != nil {
				//mlog.Log.Debugf("(ProgramData) not enough instruction accounts (%d)", instrCtx.NumberOfInstructionAccounts())
				return err
			}

			closeAcct.Drop()

			programAcct, err := instrCtx.BorrowInstructionAccount(txCtx, 3)
			if err != nil {
				return err
			}
			defer programAcct.Drop()

			//programKey := programAcct.Key()

			if !programAcct.IsWritable() {
				//mlog.Log.Debugf("program account is not writable")
				return InstrErrInvalidArgument
			}

			programId, err := instrCtx.LastProgramKey(txCtx)
			if err != nil {
				return err
			}

			if programAcct.Owner() != programId {
				//mlog.Log.Debugf("program account not owned by loader")
				return InstrErrIncorrectProgramId
			}

			clock, err := ReadClockSysvar(execCtx)
			if err != nil {
				return err
			}

			if clock.Slot == closeAcctState.ProgramData.Slot {
				//mlog.Log.Debugf("program was deployed in this block already")
				return InstrErrInvalidArgument
			}

			programAcctState, err := UnmarshalUpgradeableLoaderState(programAcct.Data())
			if err != nil {
				return err
			}

			switch programAcctState.Type {
			case UpgradeableLoaderStateTypeProgram:
				{
					if programAcctState.Program.ProgramDataAddress != closeKey {
						//mlog.Log.Debugf("ProgramData account does not match ProgramData account")
						return InstrErrInvalidArgument
					}

					programAcct.Drop()

					err = closeAcctCommon(closeAcctState.ProgramData.UpgradeAuthorityAddress, txCtx, instrCtx, execCtx.Features)
					if err != nil {
						return err
					}
					removeProgramFromCache(execCtx, closeKey)
				}

			default:
				{
					//mlog.Log.Debugf("Invalid Program account")
					return InstrErrInvalidArgument
				}
			}

			//mlog.Log.Debugf("Closed program %s", programKey)
		}

	default:
		{
			//mlog.Log.Debugf("Account does not support closing")
			return InstrErrInvalidArgument
		}
	}

	return nil
}

func UpgradeableLoaderExtendProgram(execCtx *ExecutionCtx, txCtx *TransactionCtx, instrCtx *InstructionCtx, additionalBytes uint32) error {
	//mlog.Log.Debugf("ExtendProgram instr")

	if additionalBytes == 0 {
		//mlog.Log.Debugf("Additional bytes must be greater than 0")
		return InstrErrInvalidInstructionData
	}

	programDataAcctIdx := uint64(0)
	programAcctIdx := uint64(1)
	optionalPayerAcctIdx := uint64(3)

	programDataAcct, err := instrCtx.BorrowInstructionAccount(txCtx, programDataAcctIdx)
	if err != nil {
		return err
	}
	defer programDataAcct.Drop()

	programDataKey := programDataAcct.Key()

	programId, err := instrCtx.LastProgramKey(txCtx)
	if err != nil {
		return err
	}

	if programId != programDataAcct.Owner() {
		//mlog.Log.Debugf("ProgramData owner is invalid")
		return InstrErrInvalidAccountOwner
	}

	if !programDataAcct.IsWritable() {
		//mlog.Log.Debugf("ProgramData is not writable")
		return InstrErrInvalidArgument
	}

	programAcct, err := instrCtx.BorrowInstructionAccount(txCtx, programAcctIdx)
	if err != nil {
		return err
	}
	defer programAcct.Drop()

	if !programAcct.IsWritable() {
		//mlog.Log.Debugf("Program account is not writable")
		return InstrErrInvalidArgument
	}

	if programAcct.Owner() != programId {
		//mlog.Log.Debugf("Program account is not owned by the loader")
		return InstrErrInvalidAccountOwner
	}

	programAcctState, err := UnmarshalUpgradeableLoaderState(programAcct.Data())
	if err != nil {
		return err
	}

	switch programAcctState.Type {
	case UpgradeableLoaderStateTypeProgram:
		{
			if programAcctState.Program.ProgramDataAddress != programDataKey {
				//mlog.Log.Debugf("Program account does not match ProgramData account")
				return InstrErrInvalidArgument
			}
		}
	default:
		{
			//mlog.Log.Debugf("Invalid Program account")
			return InstrErrInvalidAccountData
		}
	}

	programAcct.Drop()

	oldLen := uint64(len(programDataAcct.Data()))
	newLen := safemath.SaturatingAddU64(oldLen, uint64(additionalBytes))
	if newLen > MaxPermittedDataLength {
		//mlog.Log.Debugf("Extended ProgramData length of %d bytes exceeds max account data length of %d bytes", newLen, MaxPermittedDataLength)
		return InstrErrInvalidRealloc
	}

	if execCtx.Features.IsActive(features.LoaderV3MinimumExtendProgramSize) {
		// SIMD-0431: Agave requires at least 10 KiB, except when a smaller
		// extension fills all remaining space up to the account size limit.
		// Keep this after the size-limit check and before reading Clock so
		// invalid instructions return the same error as Agave.
		headroom := safemath.SaturatingSubU64(MaxPermittedDataLength, oldLen)
		if additionalBytes < minimumExtendProgramBytes && uint64(additionalBytes) != headroom {
			return InstrErrInvalidArgument
		}
	}

	clock, err := ReadClockSysvar(execCtx)
	if err != nil {
		return err
	}

	clockSlot := clock.Slot

	programDataAcctState, err := UnmarshalUpgradeableLoaderState(programDataAcct.Data())
	if err != nil {
		return err
	}

	if programDataAcctState.Type == UpgradeableLoaderStateTypeProgramData {
		if clockSlot == programDataAcctState.ProgramData.Slot {
			//mlog.Log.Debugf("Program was extended in this block already")
			return InstrErrInvalidArgument
		}

		if programDataAcctState.ProgramData.UpgradeAuthorityAddress == nil {
			//mlog.Log.Debugf("Cannot extend ProgramData accounts that are not upgradeable")
			return InstrErrImmutable
		}
	} else {
		//mlog.Log.Debugf("ProgramData state is invalid")
		return InstrErrInvalidAccountData
	}

	rent, err := ReadRentSysvar(execCtx)
	if err != nil {
		return err
	}

	balance := programDataAcct.Lamports()
	minBalance := max(rent.MinimumBalance(newLen), 1)
	requiredPayment := safemath.SaturatingSubU64(minBalance, balance)

	programDataAcct.Drop()

	if requiredPayment > 0 {
		payerKeyIdx, err := instrCtx.IndexOfInstructionAccountInTransaction(optionalPayerAcctIdx)
		if err != nil {
			return err
		}
		payerKey, err := txCtx.KeyOfAccountAtIndex(payerKeyIdx)
		if err != nil {
			return err
		}

		txInstr := newTransferInstruction(payerKey, programDataKey, requiredPayment)
		err = execCtx.NativeInvoke(*txInstr, nil)
		if err != nil {
			return err
		}
	}

	programDataAcct, err = instrCtx.BorrowInstructionAccount(txCtx, programDataAcctIdx)
	if err != nil {
		return err
	}

	err = programDataAcct.SetDataLength(newLen, execCtx.Features)
	if err != nil {
		return err
	}

	programBytes := programDataAcct.Data()
	if uint64(len(programBytes)) < upgradeableLoaderSizeOfProgramDataMetaData {
		return InstrErrAccountDataTooSmall
	}
	loadedProgram, err := deployProgram(execCtx, programBytes[upgradeableLoaderSizeOfProgramDataMetaData:])
	if err != nil {
		//mlog.Log.Debugf("deploy program failed")
		return InstrErrInvalidAccountData
	}

	programDataAcctState.ProgramData.Slot = clockSlot
	err = setUpgradeableLoaderAccountState(programDataAcct, programDataAcctState, execCtx.Features)
	if err != nil {
		return err
	}

	//mlog.Log.Debugf("Extended ProgramData account by %d bytes", additionalBytes)

	entry := &accountsdb.ProgramCacheEntry{Program: loadedProgram, DeploymentSlot: clock.Slot}
	addProgramToCache(execCtx, programDataAcct.Key(), entry)

	return nil
}

func ProcessUpgradeableLoaderInstruction(execCtx *ExecutionCtx) error {
	//mlog.Log.Debugf("BPF loader program mgmt")

	txCtx := execCtx.TransactionContext
	instrCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return err
	}

	instrData := instrCtx.Data

	_, err = instrCtx.LastProgramKey(txCtx)
	if err != nil {
		return err
	}

	decoder := bin.NewBinDecoder(instrData)

	instrType, err := decoder.ReadUint32(bin.LE)
	if err != nil {
		return InstrErrInvalidInstructionData
	}

	switch instrType {
	case UpgradeableLoaderInstrTypeInitializeBuffer:
		{
			err = UpgradeableLoaderInitializeBuffer(execCtx, txCtx, instrCtx)
		}

	case UpgradeableLoaderInstrTypeWrite:
		{
			var write UpgradeableLoaderInstrWrite
			err = write.UnmarshalWithDecoder(decoder)
			if err != nil {
				return InstrErrInvalidInstructionData
			}

			err = UpgradeableLoaderWrite(execCtx, txCtx, instrCtx, write)
		}

	case UpgradeableLoaderInstrTypeDeployWithMaxDataLen:
		{
			var deploy UpgradeableLoaderInstrDeployWithMaxDataLen
			err = deploy.UnmarshalWithDecoder(decoder)
			if err != nil {
				return InstrErrInvalidInstructionData
			}

			err = UpgradeableLoaderDeployWithMaxDataLen(execCtx, txCtx, instrCtx, deploy)
		}

	case UpgradeableLoaderInstrTypeUpgrade:
		{
			err = UpgradeableLoaderUpgrade(execCtx, txCtx, instrCtx)
		}

	case UpgradeableLoaderInstrTypeSetAuthority:
		{
			err = UpgradeableLoaderSetAuthority(execCtx, txCtx, instrCtx)
		}

	case UpgradeableLoaderInstrTypeSetAuthorityChecked:
		{
			err = UpgradeableLoaderSetAuthorityChecked(execCtx, txCtx, instrCtx)
		}

	case UpgradeableLoaderInstrTypeClose:
		{
			err = UpgradeableLoaderClose(execCtx, txCtx, instrCtx)
		}

	case UpgradeableLoaderInstrTypeExtendProgram:
		{
			var extend UpgradeableLoaderInstrExtendProgram
			err = extend.UnmarshalWithDecoder(decoder)
			if err != nil {
				return InstrErrInvalidInstructionData
			}

			err = UpgradeableLoaderExtendProgram(execCtx, txCtx, instrCtx, extend.AdditionalBytes)
		}
	default:
		{
			err = InstrErrInvalidInstructionData
		}
	}

	return err
}
