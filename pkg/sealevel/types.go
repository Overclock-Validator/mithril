package sealevel

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"

	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

const SolInstructionCStructSize = 40

type SolInstructionC struct {
	ProgramIdAddr uint64
	AccountsAddr  uint64
	AccountsLen   uint64
	DataAddr      uint64
	DataLen       uint64
}

const SolInstructionRustStructSize = 80

type SolInstructionRust struct {
	Accounts VectorDescrRust
	Data     VectorDescrRust
	Pubkey   solana.PublicKey
}

type Instruction struct {
	Accounts  []AccountMeta
	Data      []byte
	ProgramId solana.PublicKey
}

const AccountMetaSize = 34

type AccountMeta struct {
	Pubkey     solana.PublicKey
	IsSigner   bool
	IsWritable bool
}

const SolAccountMetaCSize = 16

type SolAccountMetaC struct {
	PubkeyAddr uint64
	IsWritable byte
	IsSigner   byte
}

const SolAccountMetaRustSize = 34

type SolAccountMetaRust struct {
	Pubkey     solana.PublicKey
	IsSigner   byte
	IsWritable byte
}

const SolSignerSeedsCSize = 16

type VectorDescrC struct {
	Addr uint64
	Len  uint64
}

type VectorDescrRust struct {
	Addr uint64
	Cap  uint64
	Len  uint64
}

type InstructionAccount struct {
	IndexInTransaction uint64
	IndexInCaller      uint64
	IndexInCallee      uint64
	IsSigner           bool
	IsWritable         bool
}

const SolAccountInfoCSize = 56

type SolAccountInfoC struct {
	KeyAddr      uint64
	LamportsAddr uint64
	DataLen      uint64
	DataAddr     uint64
	OwnerAddr    uint64
	RentEpoch    uint64
	IsSigner     bool
	IsWritable   bool
	Executable   bool
}

const SolAccountInfoRustSize = 48

type SolAccountInfoRust struct {
	PubkeyAddr      uint64 // points to uchar[32]
	LamportsBoxAddr uint64 // points to Rc with embedded RefCell which points to u64
	DataBoxAddr     uint64 // points to Rc with embedded RefCell which contains slice which points to bytes
	OwnerAddr       uint64 // points to uchar[32]
	RentEpoch       uint64
	IsSigner        byte
	IsWritable      byte
	Executable      byte
}

const RefCellRustSize = 32

type RefCellRust struct {
	Strong uint64
	Weak   uint64
	Borrow uint64
	Addr   uint64
}

const RefCellVecRustSize = 40

type RefCellVecRust struct {
	Strong uint64
	Weak   uint64
	Borrow uint64
	Addr   uint64
	Len    uint64
}

type TranslatedAccounts []TranslatedAccount

type TranslatedAccount struct {
	IndexOfAccount      uint64
	CallerAccount       *CallerAccount
	UpdateCallerAccount bool
	UpdateCallerRegion  bool
}

type CallerAccount struct {
	Lamports        []byte
	Owner           []byte
	OriginalDataLen uint64
	SerializedData  []byte
	VmDataAddr      uint64
	RefToLenInVm    []byte
}

const ProcessedSiblingInstructionSize = 16

type ProcessedSiblingInstruction struct {
	DataLen     uint64
	AccountsLen uint64
}

func (accountMeta *AccountMeta) Unmarshal(buf io.Reader) error {
	var accountMetaBytes [AccountMetaSize]byte

	_, err := buf.Read(accountMetaBytes[:])
	if err != nil {
		return err
	}

	copy(accountMeta.Pubkey[:], accountMetaBytes[:32])
	if accountMetaBytes[32] > 1 || accountMetaBytes[33] > 1 {
		return InstrErrInvalidArgument
	}
	accountMeta.IsSigner = accountMetaBytes[32] != 0
	accountMeta.IsWritable = accountMetaBytes[33] != 0

	return nil
}

func (accountMeta *AccountMeta) Marshal() []byte {
	var acctMetaBytes [AccountMetaSize]byte
	copy(acctMetaBytes[:32], accountMeta.Pubkey[:])

	if accountMeta.IsSigner {
		acctMetaBytes[32] = 1
	}

	if accountMeta.IsWritable {
		acctMetaBytes[33] = 1
	}

	return acctMetaBytes[:]
}

func (accountMeta *SolAccountMetaC) Unmarshal(buf io.Reader) error {
	var acctMetaBytes [SolAccountMetaCSize]byte

	_, err := buf.Read(acctMetaBytes[:])
	if err != nil {
		return err
	}

	accountMeta.PubkeyAddr = binary.LittleEndian.Uint64(acctMetaBytes[:8])
	accountMeta.IsWritable = acctMetaBytes[8]
	accountMeta.IsSigner = acctMetaBytes[9]

	return err
}

// just for testing
func (accountMeta *SolAccountMetaC) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)

	var err error
	err = binary.Write(buf, binary.LittleEndian, accountMeta.PubkeyAddr)
	if err != nil {
		return nil, err
	}

	err = binary.Write(buf, binary.LittleEndian, accountMeta.IsWritable)
	if err != nil {
		return nil, err
	}

	err = binary.Write(buf, binary.LittleEndian, accountMeta.IsSigner)
	if err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (solInstr *SolInstructionC) Unmarshal(buf io.Reader) error {
	var instrBytes [SolInstructionCStructSize]byte

	_, err := buf.Read(instrBytes[:])
	if err != nil {
		return err
	}

	solInstr.decode(instrBytes[:])
	return nil
}

func (solInstr *SolInstructionC) decode(b []byte) {
	_ = b[SolInstructionCStructSize-1]
	solInstr.ProgramIdAddr = binary.LittleEndian.Uint64(b[:8])
	solInstr.AccountsAddr = binary.LittleEndian.Uint64(b[8:16])
	solInstr.AccountsLen = binary.LittleEndian.Uint64(b[16:24])
	solInstr.DataAddr = binary.LittleEndian.Uint64(b[24:32])
	solInstr.DataLen = binary.LittleEndian.Uint64(b[32:40])
}

// just for testing
func (solInstr *SolInstructionC) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)

	err := binary.Write(buf, binary.LittleEndian, solInstr.ProgramIdAddr)
	if err != nil {
		return nil, err
	}

	err = binary.Write(buf, binary.LittleEndian, solInstr.AccountsAddr)
	if err != nil {
		return nil, err
	}

	err = binary.Write(buf, binary.LittleEndian, solInstr.AccountsLen)
	if err != nil {
		return nil, err
	}

	err = binary.Write(buf, binary.LittleEndian, solInstr.DataAddr)
	if err != nil {
		return nil, err
	}

	err = binary.Write(buf, binary.LittleEndian, solInstr.DataLen)
	if err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

func (solInstr *SolInstructionRust) decode(b []byte) {
	_ = b[SolInstructionRustStructSize-1]
	solInstr.Accounts.decode(b[:24])
	solInstr.Data.decode(b[24:48])
	copy(solInstr.Pubkey[:], b[48:80])
}

func (solInstr *SolInstructionRust) Unmarshal(buf io.Reader) error {
	err := solInstr.Accounts.Unmarshal(buf)
	if err != nil {
		return err
	}

	err = solInstr.Data.Unmarshal(buf)
	if err != nil {
		return err
	}

	_, err = buf.Read(solInstr.Pubkey[:])
	return err
}

func (vectorDescr *VectorDescrC) Unmarshal(buf io.Reader) error {
	var vectorBytes [16]byte
	_, err := buf.Read(vectorBytes[:])
	if err != nil {
		return err
	}

	vectorDescr.decode(vectorBytes[:])
	return nil
}

func (vectorDescr *VectorDescrC) decode(b []byte) {
	_ = b[15]
	vectorDescr.Addr = binary.LittleEndian.Uint64(b[:8])
	vectorDescr.Len = binary.LittleEndian.Uint64(b[8:16])
}

// just for testing
func (vectorDescr *VectorDescrC) Marshal() ([]byte, error) {
	buf := new(bytes.Buffer)

	err := binary.Write(buf, binary.LittleEndian, vectorDescr.Addr)
	if err != nil {
		return nil, err
	}

	err = binary.Write(buf, binary.LittleEndian, vectorDescr.Len)
	if err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

func (vectorDescr *VectorDescrRust) Unmarshal(buf io.Reader) error {
	var vectorBytes [24]byte
	_, err := buf.Read(vectorBytes[:])
	if err != nil {
		return err
	}

	vectorDescr.decode(vectorBytes[:])
	return nil
}

func (vectorDescr *VectorDescrRust) decode(b []byte) {
	_ = b[23]
	vectorDescr.Addr = binary.LittleEndian.Uint64(b[:8])
	vectorDescr.Cap = binary.LittleEndian.Uint64(b[8:16])
	vectorDescr.Len = binary.LittleEndian.Uint64(b[16:24])
}

func (accountInfo *SolAccountInfoC) Unmarshal(buf io.Reader) error {
	var acctInfoBytes [SolAccountInfoCSize]byte
	_, err := buf.Read(acctInfoBytes[:])
	if err != nil {
		return err
	}

	accountInfo.decode(acctInfoBytes[:])
	return nil
}

// decode reads the record from b, which must hold at least SolAccountInfoCSize
// bytes.
func (accountInfo *SolAccountInfoC) decode(b []byte) {
	_ = b[SolAccountInfoCSize-1]
	accountInfo.KeyAddr = binary.LittleEndian.Uint64(b[:8])
	accountInfo.LamportsAddr = binary.LittleEndian.Uint64(b[8:16])
	accountInfo.DataLen = binary.LittleEndian.Uint64(b[16:24])
	accountInfo.DataAddr = binary.LittleEndian.Uint64(b[24:32])
	accountInfo.OwnerAddr = binary.LittleEndian.Uint64(b[32:40])
	accountInfo.RentEpoch = binary.LittleEndian.Uint64(b[40:48])
	accountInfo.IsSigner = b[48] != 0
	accountInfo.IsWritable = b[49] != 0
	accountInfo.Executable = b[50] != 0
}

func (accountInfo *SolAccountInfoRust) Unmarshal(buf io.Reader) error {
	var err error
	var accountInfoBytes [SolAccountInfoRustSize]byte

	_, err = buf.Read(accountInfoBytes[:])
	if err != nil {
		return err
	}

	accountInfo.decode(accountInfoBytes[:])
	return nil
}

// decode reads the record from b, which must hold at least
// SolAccountInfoRustSize bytes.
func (accountInfo *SolAccountInfoRust) decode(b []byte) {
	_ = b[SolAccountInfoRustSize-1]
	accountInfo.PubkeyAddr = binary.LittleEndian.Uint64(b[:8])
	accountInfo.LamportsBoxAddr = binary.LittleEndian.Uint64(b[8:16])
	accountInfo.DataBoxAddr = binary.LittleEndian.Uint64(b[16:24])
	accountInfo.OwnerAddr = binary.LittleEndian.Uint64(b[24:32])
	accountInfo.RentEpoch = binary.LittleEndian.Uint64(b[32:40])
	accountInfo.IsSigner = b[40]
	accountInfo.IsWritable = b[41]
	accountInfo.Executable = b[42]
}

func (refCell *RefCellRust) Unmarshal(buf io.Reader) error {
	var refCellBytes [RefCellRustSize]byte

	_, err := buf.Read(refCellBytes[:])
	if err != nil {
		return err
	}

	refCell.decode(refCellBytes[:])
	return nil
}

// decode reads the record from b, which must hold at least RefCellRustSize
// bytes.
func (refCell *RefCellRust) decode(b []byte) {
	_ = b[RefCellRustSize-1]
	refCell.Strong = binary.LittleEndian.Uint64(b[:8])
	refCell.Weak = binary.LittleEndian.Uint64(b[8:16])
	refCell.Borrow = binary.LittleEndian.Uint64(b[16:24])
	refCell.Addr = binary.LittleEndian.Uint64(b[24:32])
}

func (refCellVec *RefCellVecRust) Unmarshal(buf io.Reader) error {
	var err error
	var refCellVecBytes [RefCellVecRustSize]byte

	_, err = buf.Read(refCellVecBytes[:])
	if err != nil {
		return err
	}

	refCellVec.decode(refCellVecBytes[:])
	return nil
}

// decode reads the record from b, which must hold at least RefCellVecRustSize
// bytes.
func (refCellVec *RefCellVecRust) decode(b []byte) {
	_ = b[RefCellVecRustSize-1]
	refCellVec.Strong = binary.LittleEndian.Uint64(b[:8])
	refCellVec.Weak = binary.LittleEndian.Uint64(b[8:16])
	refCellVec.Borrow = binary.LittleEndian.Uint64(b[16:24])
	refCellVec.Addr = binary.LittleEndian.Uint64(b[24:32])
	refCellVec.Len = binary.LittleEndian.Uint64(b[32:40])
}

func (psi *ProcessedSiblingInstruction) Unmarshal(buf io.Reader) error {
	var psiBytes [ProcessedSiblingInstructionSize]byte

	_, err := buf.Read(psiBytes[:])
	if err != nil {
		return err
	}

	psi.DataLen = binary.LittleEndian.Uint64(psiBytes[:8])
	psi.AccountsLen = binary.LittleEndian.Uint64(psiBytes[8:16])

	return nil
}

func (psi *ProcessedSiblingInstruction) Marshal() []byte {
	var psiBytes [ProcessedSiblingInstructionSize]byte

	binary.LittleEndian.PutUint64(psiBytes[:8], psi.DataLen)
	binary.LittleEndian.PutUint64(psiBytes[8:16], psi.AccountsLen)

	return psiBytes[:]
}

func ReadBool(decoder *bin.Decoder) (bool, error) {
	if decoder.Remaining() < 1 {
		return false, fmt.Errorf("fewer than 1 byte remaining")
	}

	b, err := decoder.ReadByte()
	if err != nil {
		err = fmt.Errorf("readBool, %s", err)
	}

	if b != 0 && b != 1 {
		return false, fmt.Errorf("malformed bool")
	}

	return b != 0, nil
}

func (accountMeta *AccountMeta) decode(accountMetaBytes []byte) error {
	copy(accountMeta.Pubkey[:], accountMetaBytes[:32])
	if accountMetaBytes[32] > 1 || accountMetaBytes[33] > 1 {
		return InstrErrInvalidArgument
	}
	accountMeta.IsSigner = accountMetaBytes[32] != 0
	accountMeta.IsWritable = accountMetaBytes[33] != 0

	return nil
}

func (accountMeta *SolAccountMetaC) decode(acctMetaBytes []byte) {
	accountMeta.PubkeyAddr = binary.LittleEndian.Uint64(acctMetaBytes[:8])
	accountMeta.IsWritable = acctMetaBytes[8]
	accountMeta.IsSigner = acctMetaBytes[9]
}
