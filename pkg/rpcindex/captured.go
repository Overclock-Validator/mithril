// Package rpcindex turns replayed blocks into the wallet RPC indexes.
//
// Replay records full metadata only for transactions the watch filter
// matches (Captured) and hands each completed block to the Indexer, which
// keeps unfinalized blocks in memory and writes finalized ones to rpcdb.
package rpcindex

import (
	"encoding/binary"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

var (
	// SPLTokenProgram and Token2022Program own token accounts and mints.
	SPLTokenProgram  = solana.TokenProgramID
	Token2022Program = solana.Token2022ProgramID
)

// InnerInstruction is one CPI, with indices into the transaction's keys.
type InnerInstruction struct {
	ProgramIDIndex uint8
	Accounts       []uint8
	Data           []byte
	StackHeight    uint32
}

// InnerInstructions groups the CPIs made by one top-level instruction.
type InnerInstructions struct {
	Index        uint8
	Instructions []InnerInstruction
}

// TokenBalance is a token account's state before or after a transaction.
type TokenBalance struct {
	AccountIndex uint8
	Mint         solana.PublicKey
	Owner        solana.PublicKey
	ProgramID    solana.PublicKey
	Amount       uint64
	Decimals     uint8
}

// TokenAccountChange is a token account of a watched wallet that a block
// created or changed (Closed false), or closed or reassigned (Closed true).
type TokenAccountChange struct {
	Owner   solana.PublicKey
	Mint    solana.PublicKey
	Account solana.PublicKey
	Program solana.PublicKey
	Closed  bool
}

// Captured is the metadata replay recorded for one watched transaction.
type Captured struct {
	Signature solana.Signature
	// Keys are the transaction's account keys, static keys first, then keys
	// loaded from address lookup tables.
	Keys []solana.PublicKey
	// Err is the transaction error, nil on success.
	Err error
	// ErrJSON is the error in RPC wire form, such as
	// {"InstructionError":[0,{"Custom":1}]}; nil on success.
	ErrJSON      []byte
	Fee          uint64
	ComputeUnits uint64
	PreBalances  []uint64
	PostBalances []uint64
	PreTokens    []TokenBalance
	PostTokens   []TokenBalance
	Logs         []string
	Inner        []InnerInstructions
}

// TokenAccountState decodes an initialized SPL Token or Token-2022 account.
func TokenAccountState(a *accounts.Account) (mint, owner solana.PublicKey, amount uint64, program solana.PublicKey, ok bool) {
	if a == nil {
		return mint, owner, 0, program, false
	}
	program = solana.PublicKey(a.Owner)
	mint, owner, amount, ok = TokenAccountFields(program, a.Lamports, a.Data)
	return mint, owner, amount, program, ok
}

// TokenAccountFields decodes an initialized token account from its owning
// program, lamports and data.
func TokenAccountFields(program solana.PublicKey, lamports uint64, data []byte) (mint, owner solana.PublicKey, amount uint64, ok bool) {
	if !sealevel.IsInitializedTokenAccountData(program, lamports, data) || data[108] > 2 {
		return mint, owner, 0, false
	}
	// Delegate, native reserve and close authority have four-byte option tags.
	if binary.LittleEndian.Uint32(data[72:]) > 1 || binary.LittleEndian.Uint32(data[109:]) > 1 || binary.LittleEndian.Uint32(data[129:]) > 1 {
		return mint, owner, 0, false
	}
	copy(mint[:], data[0:32])
	copy(owner[:], data[32:64])
	return mint, owner, binary.LittleEndian.Uint64(data[64:72]), true
}

// MintDecimals decodes a mint account's decimals.
func MintDecimals(a *accounts.Account) (uint8, bool) {
	if !sealevel.IsInitializedTokenMint(a) || a.Data[45] != 1 {
		return 0, false
	}
	// Both authorities must have valid option tags, and the space before
	// the extended mint's type byte is reserved as zero padding.
	if binary.LittleEndian.Uint32(a.Data) > 1 || binary.LittleEndian.Uint32(a.Data[46:]) > 1 {
		return 0, false
	}
	if len(a.Data) > 165 && [83]byte(a.Data[82:165]) != [83]byte{} {
		return 0, false
	}
	return a.Data[44], true
}
