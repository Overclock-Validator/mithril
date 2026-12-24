package transactionhistory

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/Overclock-Validator/mithril/pkg/wincode"
	"github.com/gagliardetto/solana-go"
)

const (
	MaxMetadataBytes   = 1 << 20
	metadataAccounts   = 256
	metadataCPIEntries = 64
	// This optional-history ceiling matches the bounded execution collector.
	metadataCPIDataBytes = 10 << 10
	metadataErrorBytes   = 2048
	metadataReturnBytes  = 1024
	tokenBalanceBytes    = 107
	// The bounded recorder may append one truncation marker outside its budget.
	maxLogEntries        = 10_001
	maxLogBytes          = 9_999 + len("Log truncated")
	traceVersion  uint32 = 2
)

// Metadata contains committed execution facts, not an RPC response or a finality
// claim. Version-1 records omit trace logs and measured cost. A captured
// empty trace is distinct from a missing one.
type Metadata struct {
	AccountKeys                         []solana.PublicKey
	Fee                                 uint64
	Error                               json.RawMessage
	PreBalances, PostBalances           []uint64
	InnerInstructions                   []InnerInstructionGroup
	ComputeUnitsConsumed                uint64
	CostUnits                           *uint64
	LogMessages                         []string
	ReturnData                          *ReturnData
	PreTokenBalances, PostTokenBalances []TokenBalance
}

type InnerInstructionGroup struct {
	Index        uint8
	Instructions []InnerInstruction
}

type InnerInstruction struct {
	ProgramIDIndex uint8
	Accounts       []uint8
	Data           []byte
	StackHeight    uint32
}

type ReturnData struct {
	ProgramID solana.PublicKey
	Data      []byte
}

// TokenBalance preserves raw units and the mint decimals at this transaction's
// position. Historical balances do not apply Token-2022 live-account UI scaling.
type TokenBalance struct {
	AccountIndex           uint16
	Mint, Owner, ProgramID solana.PublicKey
	Amount                 uint64
	Decimals               uint8
}

var errMetadata = errors.New("invalid transaction history metadata")

func (m *Metadata) encodedSize() (int, error) {
	if m == nil || len(m.AccountKeys) == 0 || len(m.AccountKeys) > metadataAccounts ||
		len(m.PreBalances) != len(m.AccountKeys) || len(m.PostBalances) != len(m.AccountKeys) ||
		len(m.Error) > metadataErrorBytes || !json.Valid(m.Error) {
		return 0, errMetadata
	}
	status := bytes.TrimSpace(m.Error)
	if !bytes.Equal(status, []byte("null")) && status[0] != '"' && status[0] != '{' {
		return 0, errMetadata
	}
	size := 4 + 8 + 8 + 8 + len(m.Error) + 2 + 48*len(m.AccountKeys) + 2 + 1
	if len(m.InnerInstructions) > metadataCPIEntries {
		return 0, errMetadata
	}
	entries := 0
	for i, group := range m.InnerInstructions {
		if len(group.Instructions) == 0 || len(group.Instructions) > metadataCPIEntries-entries ||
			(i > 0 && group.Index <= m.InnerInstructions[i-1].Index) {
			return 0, errMetadata
		}
		entries += len(group.Instructions)
		size += 3
		for _, instruction := range group.Instructions {
			if int(instruction.ProgramIDIndex) >= len(m.AccountKeys) || len(instruction.Accounts) > 255 || len(instruction.Data) > metadataCPIDataBytes {
				return 0, errMetadata
			}
			for _, index := range instruction.Accounts {
				if int(index) >= len(m.AccountKeys) {
					return 0, errMetadata
				}
			}
			size += 21 + len(instruction.Accounts) + len(instruction.Data)
		}
	}
	for _, balances := range [][]TokenBalance{m.PreTokenBalances, m.PostTokenBalances} {
		if len(balances) > len(m.AccountKeys) {
			return 0, errMetadata
		}
		for i, balance := range balances {
			if int(balance.AccountIndex) >= len(m.AccountKeys) || (i > 0 && balance.AccountIndex <= balances[i-1].AccountIndex) {
				return 0, errMetadata
			}
		}
		size += 2 + tokenBalanceBytes*len(balances)
	}
	if m.ReturnData != nil {
		if len(m.ReturnData.Data) > metadataReturnBytes {
			return 0, errMetadata
		}
		size += 40 + len(m.ReturnData.Data)
	}
	if m.CostUnits != nil || m.LogMessages != nil {
		if len(m.LogMessages) > maxLogEntries {
			return 0, errMetadata
		}
		size++ // presence flags
		if m.CostUnits != nil {
			size += 8
		}
		if m.LogMessages != nil {
			size += 2
			remaining := maxLogBytes
			for _, line := range m.LogMessages {
				if len(line) > remaining || !utf8.ValidString(line) {
					return 0, errMetadata
				}
				remaining -= len(line)
				size += 2 + len(line)
			}
		}
	}
	if size > MaxMetadataBytes {
		return 0, errMetadata
	}
	return size, nil
}

// MarshalBinary validates counts and the complete size before allocating the
// owned encoding. The record version is independent of the block envelope.
func (m *Metadata) MarshalBinary() ([]byte, error) {
	size, err := m.encodedSize()
	if err != nil {
		return nil, err
	}
	w := wincode.NewWriter(size)
	var flags uint8
	if m.CostUnits != nil {
		flags |= 1
	}
	if m.LogMessages != nil {
		flags |= 2
	}
	if flags == 0 {
		w.WriteU32(1)
	} else {
		w.WriteU32(traceVersion)
	}
	w.WriteU64(m.Fee)
	w.WriteU64(m.ComputeUnitsConsumed)
	w.WriteByteVec(m.Error)
	w.WriteU16(uint16(len(m.AccountKeys)))
	for i, key := range m.AccountKeys {
		w.WriteBytes(key[:])
		w.WriteU64(m.PreBalances[i])
		w.WriteU64(m.PostBalances[i])
	}
	w.WriteU16(uint16(len(m.InnerInstructions)))
	for _, group := range m.InnerInstructions {
		w.WriteU8(group.Index)
		w.WriteU16(uint16(len(group.Instructions)))
		for _, instruction := range group.Instructions {
			w.WriteU8(instruction.ProgramIDIndex)
			w.WriteU32(instruction.StackHeight)
			w.WriteByteVec(instruction.Accounts)
			w.WriteByteVec(instruction.Data)
		}
	}
	for _, balances := range [][]TokenBalance{m.PreTokenBalances, m.PostTokenBalances} {
		w.WriteU16(uint16(len(balances)))
		for _, balance := range balances {
			w.WriteU16(balance.AccountIndex)
			w.WriteBytes(balance.Mint[:])
			w.WriteBytes(balance.Owner[:])
			w.WriteBytes(balance.ProgramID[:])
			w.WriteU64(balance.Amount)
			w.WriteU8(balance.Decimals)
		}
	}
	if m.ReturnData == nil {
		w.WriteU8(0)
	} else {
		w.WriteU8(1)
		w.WriteBytes(m.ReturnData.ProgramID[:])
		w.WriteByteVec(m.ReturnData.Data)
	}
	if flags != 0 {
		w.WriteU8(flags)
		if m.CostUnits != nil {
			w.WriteU64(*m.CostUnits)
		}
		if m.LogMessages != nil {
			w.WriteU16(uint16(len(m.LogMessages)))
			for _, line := range m.LogMessages {
				w.WriteU16(uint16(len(line)))
				w.WriteBytes([]byte(line))
			}
		}
	}
	return w.Bytes(), nil
}

// UnmarshalMetadata checks every length before allocating and returns owned
// slices. A malformed or unsupported record cannot become a partial receipt.
func UnmarshalMetadata(data []byte) (*Metadata, error) {
	if len(data) > MaxMetadataBytes {
		return nil, errMetadata
	}
	r := wincode.NewReader(data)
	version, err := r.ReadU32()
	if err != nil || (version != 1 && version != traceVersion) {
		return nil, errMetadata
	}
	m := &Metadata{}
	if m.Fee, err = r.ReadU64(); err != nil {
		return nil, err
	}
	if m.ComputeUnitsConsumed, err = r.ReadU64(); err != nil {
		return nil, err
	}
	if m.Error, err = r.ReadByteVec(metadataErrorBytes); err != nil {
		return nil, err
	}
	count, err := metadataCount(r, metadataAccounts, 48)
	if err != nil {
		return nil, err
	}
	rows, err := r.ReadView(count * 48)
	if err != nil {
		return nil, err
	}
	m.AccountKeys = make([]solana.PublicKey, count)
	m.PreBalances, m.PostBalances = make([]uint64, count), make([]uint64, count)
	for i := range m.AccountKeys {
		row := rows[i*48 : (i+1)*48]
		copy(m.AccountKeys[i][:], row[:32])
		m.PreBalances[i] = binary.LittleEndian.Uint64(row[32:40])
		m.PostBalances[i] = binary.LittleEndian.Uint64(row[40:48])
	}
	count, err = metadataCount(r, metadataCPIEntries, 3)
	if err != nil {
		return nil, err
	}
	m.InnerInstructions = make([]InnerInstructionGroup, count)
	remaining := metadataCPIEntries
	for i := range m.InnerInstructions {
		group := &m.InnerInstructions[i]
		if group.Index, err = r.ReadU8(); err != nil {
			return nil, err
		}
		count, err = metadataCount(r, remaining, 21)
		if err != nil {
			return nil, err
		}
		remaining -= count
		group.Instructions = make([]InnerInstruction, count)
		for j := range group.Instructions {
			instruction := &group.Instructions[j]
			if instruction.ProgramIDIndex, err = r.ReadU8(); err != nil {
				return nil, err
			}
			if instruction.StackHeight, err = r.ReadU32(); err != nil {
				return nil, err
			}
			if instruction.Accounts, err = r.ReadByteVec(255); err != nil {
				return nil, err
			}
			if instruction.Data, err = r.ReadByteVec(metadataCPIDataBytes); err != nil {
				return nil, err
			}
		}
	}
	if m.PreTokenBalances, err = readTokenBalances(r); err != nil {
		return nil, err
	}
	if m.PostTokenBalances, err = readTokenBalances(r); err != nil {
		return nil, err
	}
	present, err := r.ReadU8()
	if err != nil || present > 1 {
		return nil, errMetadata
	}
	if present == 1 {
		program, err := r.ReadView(32)
		if err != nil {
			return nil, err
		}
		value, err := r.ReadByteVec(metadataReturnBytes)
		if err != nil {
			return nil, err
		}
		m.ReturnData = &ReturnData{Data: value}
		copy(m.ReturnData.ProgramID[:], program)
	}
	if version == traceVersion {
		flags, err := r.ReadU8()
		if err != nil || flags == 0 || flags > 3 {
			return nil, errMetadata
		}
		if flags&1 != 0 {
			cost, err := r.ReadU64()
			if err != nil {
				return nil, err
			}
			m.CostUnits = &cost
		}
		if flags&2 != 0 {
			n, err := metadataCount(r, maxLogEntries, 2)
			if err != nil {
				return nil, err
			}
			m.LogMessages = make([]string, n)
			remaining := maxLogBytes
			for i := range m.LogMessages {
				size, err := metadataCount(r, remaining, 1)
				if err != nil {
					return nil, err
				}
				line, err := r.ReadView(size)
				if err != nil {
					return nil, err
				}
				m.LogMessages[i] = string(line)
				remaining -= size
			}
		}
	}
	if err := r.EnsureEOF(); err != nil {
		return nil, err
	}
	if _, err := m.encodedSize(); err != nil {
		return nil, err
	}
	return m, nil
}

// ValidateAndExtractMetadataError validates every field and structural invariant
// of an encoded Metadata payload without allocating decoded slices or log strings.
// It returns nil for a JSON null error, or an owned copy of a non-null error.
func ValidateAndExtractMetadataError(data []byte) (json.RawMessage, error) {
	if len(data) > MaxMetadataBytes {
		return nil, errMetadata
	}
	r := wincode.NewReader(data)
	version, err := r.ReadU32()
	if err != nil || (version != 1 && version != traceVersion) {
		return nil, errMetadata
	}
	if _, err = r.ReadU64(); err != nil {
		return nil, err
	}
	if _, err = r.ReadU64(); err != nil {
		return nil, err
	}
	errView, err := readByteVecView(r, metadataErrorBytes)
	if err != nil {
		return nil, err
	}
	if !json.Valid(errView) {
		return nil, errMetadata
	}
	trimmedErr := bytes.TrimSpace(errView)
	isNullErr := bytes.Equal(trimmedErr, []byte("null"))
	if !isNullErr && (len(trimmedErr) == 0 || (trimmedErr[0] != '"' && trimmedErr[0] != '{')) {
		return nil, errMetadata
	}
	accountCount, err := metadataCount(r, metadataAccounts, 48)
	if err != nil || accountCount == 0 {
		return nil, errMetadata
	}
	if _, err = r.ReadView(accountCount * 48); err != nil {
		return nil, err
	}
	groupCount, err := metadataCount(r, metadataCPIEntries, 3)
	if err != nil {
		return nil, err
	}
	remainingCPI := metadataCPIEntries
	var prevGroupIndex uint8
	for i := range groupCount {
		groupIndex, err := r.ReadU8()
		if err != nil {
			return nil, err
		}
		if i > 0 && groupIndex <= prevGroupIndex {
			return nil, errMetadata
		}
		prevGroupIndex = groupIndex
		instrCount, err := metadataCount(r, remainingCPI, 21)
		if err != nil || instrCount == 0 {
			return nil, errMetadata
		}
		remainingCPI -= instrCount
		for range instrCount {
			programIDIndex, err := r.ReadU8()
			if err != nil || int(programIDIndex) >= accountCount {
				return nil, errMetadata
			}
			if _, err = r.ReadU32(); err != nil {
				return nil, err
			}
			acctIndices, err := readByteVecView(r, 255)
			if err != nil {
				return nil, err
			}
			for _, idx := range acctIndices {
				if int(idx) >= accountCount {
					return nil, errMetadata
				}
			}
			if _, err = readByteVecView(r, metadataCPIDataBytes); err != nil {
				return nil, err
			}
		}
	}
	for range 2 {
		if err := validateTokenBalancesView(r, accountCount); err != nil {
			return nil, err
		}
	}
	present, err := r.ReadU8()
	if err != nil || present > 1 {
		return nil, errMetadata
	}
	if present == 1 {
		if _, err = r.ReadView(32); err != nil {
			return nil, err
		}
		if _, err = readByteVecView(r, metadataReturnBytes); err != nil {
			return nil, err
		}
	}
	if version == traceVersion {
		flags, err := r.ReadU8()
		if err != nil || flags == 0 || flags > 3 {
			return nil, errMetadata
		}
		if flags&1 != 0 {
			if _, err = r.ReadU64(); err != nil {
				return nil, err
			}
		}
		if flags&2 != 0 {
			n, err := metadataCount(r, maxLogEntries, 2)
			if err != nil {
				return nil, err
			}
			remaining := maxLogBytes
			for range n {
				size, err := metadataCount(r, remaining, 1)
				if err != nil {
					return nil, err
				}
				line, err := r.ReadView(size)
				if err != nil || !utf8.Valid(line) {
					return nil, errMetadata
				}
				remaining -= size
			}
		}
	}
	if err := r.EnsureEOF(); err != nil {
		return nil, err
	}
	if isNullErr {
		return nil, nil
	}
	return bytes.Clone(errView), nil
}

func readByteVecView(r *wincode.Reader, maxLen int) ([]byte, error) {
	n, err := r.ReadU64()
	if err != nil || n > uint64(maxLen) {
		return nil, errMetadata
	}
	return r.ReadView(int(n))
}

func validateTokenBalancesView(r *wincode.Reader, accountCount int) error {
	count, err := metadataCount(r, accountCount, tokenBalanceBytes)
	if err != nil {
		return err
	}
	rows, err := r.ReadView(count * tokenBalanceBytes)
	if err != nil {
		return err
	}
	var prev uint16
	for i := range count {
		idx := binary.LittleEndian.Uint16(rows[i*tokenBalanceBytes : i*tokenBalanceBytes+2])
		if int(idx) >= accountCount || (i > 0 && idx <= prev) {
			return errMetadata
		}
		prev = idx
	}
	return nil
}

func metadataCount(r *wincode.Reader, maxCount, minimumWidth int) (int, error) {
	count, err := r.ReadU16()
	if err != nil {
		return 0, err
	}
	if int(count) > maxCount || int(count)*minimumWidth > r.Remaining() {
		return 0, fmt.Errorf("%w: count %d", errMetadata, count)
	}
	return int(count), nil
}

func readTokenBalances(r *wincode.Reader) ([]TokenBalance, error) {
	count, err := metadataCount(r, metadataAccounts, tokenBalanceBytes)
	if err != nil {
		return nil, err
	}
	rows, err := r.ReadView(count * tokenBalanceBytes)
	if err != nil {
		return nil, err
	}
	balances := make([]TokenBalance, count)
	for i := range balances {
		row := rows[i*tokenBalanceBytes : (i+1)*tokenBalanceBytes]
		balance := &balances[i]
		balance.AccountIndex = binary.LittleEndian.Uint16(row[:2])
		copy(balance.Mint[:], row[2:34])
		copy(balance.Owner[:], row[34:66])
		copy(balance.ProgramID[:], row[66:98])
		balance.Amount = binary.LittleEndian.Uint64(row[98:106])
		balance.Decimals = row[106]
	}
	return balances, nil
}
