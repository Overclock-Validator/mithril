package rpcserver

import (
	"encoding/binary"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/programs/token"
	token2022 "github.com/gagliardetto/solana-go/programs/token-2022"
)

type parsedInstructionGroup struct {
	Index        uint8               `json:"index"`
	Instructions []parsedInstruction `json:"instructions"`
}

type parsedInstruction struct {
	ProgramID   string   `json:"programId"`
	StackHeight *uint32  `json:"stackHeight"`
	Program     string   `json:"program,omitempty"`
	Parsed      any      `json:"parsed,omitempty"`
	Accounts    []string `json:"accounts,omitzero"`
	Data        *string  `json:"data,omitempty"`
}

// Both the wire indices and CPI indices have been validated against this
// receipt's keys. Do not resolve a historic lookup against the current lookup table.
func (msg *historyJSONMessage) parseInstructions(tx *solana.Message, m *transactionhistory.Metadata) []parsedInstructionGroup {
	keys := transactionAccountList(tx, m.AccountKeys)
	msg.AccountKeys = keys
	outer := make([]parsedInstruction, len(tx.Instructions))
	for i, ix := range tx.Instructions {
		outer[i] = parseHistoryInstruction(keys, m.AccountKeys, ix.ProgramIDIndex, ix.Accounts, ix.Data, 1)
	}
	msg.Instructions = outer
	inner := make([]parsedInstructionGroup, len(m.InnerInstructions))
	for i, group := range m.InnerInstructions {
		instructions := make([]parsedInstruction, len(group.Instructions))
		for j, ix := range group.Instructions {
			instructions[j] = parseHistoryInstruction(keys, m.AccountKeys, ix.ProgramIDIndex, ix.Accounts, ix.Data, ix.StackHeight)
		}
		inner[i] = parsedInstructionGroup{group.Index, instructions}
	}
	return inner
}

func parseHistoryInstruction[I uint8 | uint16](keys []parsedAccountEntry, addresses []solana.PublicKey, program I, indexes []I, data []byte, height uint32) parsedInstruction {
	accounts := make([]string, len(indexes))
	for i, index := range indexes {
		accounts[i] = keys[index].Pubkey
	}
	out := parsedInstruction{ProgramID: keys[program].Pubkey}
	if height != 0 {
		out.StackHeight = &height
	}
	out.Program, out.Parsed = parseProgramData(addresses[program], accounts, data)
	if out.Parsed == nil {
		encoded := historyBase58Encode(data)
		out.Accounts, out.Data = accounts, &encoded
	}
	return out
}

type instructionInfo struct {
	Type string         `json:"type"`
	Info map[string]any `json:"info"`
}

func parseProgramData(program solana.PublicKey, accounts []string, data []byte) (string, any) {
	le := binary.LittleEndian
	switch program {
	case solana.MemoProgramID, solana.MemoProgramIDV1, memoProgramV4:
		if utf8.Valid(data) {
			return "spl-memo", string(data)
		}
	case solana.SystemProgramID:
		if len(data) < 4 || len(accounts) == 0 {
			break
		}
		op := le.Uint32(data)
		switch {
		case op == sealevel.SystemProgramInstrTypeTransfer && len(data) >= 12 && len(accounts) >= 2:
			return "system", instructionInfo{"transfer", map[string]any{
				"source": accounts[0], "destination": accounts[1], "lamports": le.Uint64(data[4:])}}
		case op == sealevel.SystemProgramInstrTypeAllocate && len(data) >= 12:
			return "system", instructionInfo{"allocate", map[string]any{"account": accounts[0], "space": le.Uint64(data[4:])}}
		case op == sealevel.SystemProgramInstrTypeAssign && len(data) >= 36:
			return "system", instructionInfo{"assign", map[string]any{"account": accounts[0], "owner": solana.PublicKey(data[4:]).String()}}
		case op == sealevel.SystemProgramInstrTypeCreateAccount && len(data) >= 52 && len(accounts) >= 2:
			return "system", instructionInfo{"createAccount", map[string]any{
				"source": accounts[0], "newAccount": accounts[1], "lamports": le.Uint64(data[4:]), "space": le.Uint64(data[12:]), "owner": solana.PublicKey(data[20:]).String()}}
		}
	case solana.TokenProgramID, solana.Token2022ProgramID:
		var tx instructionInfo
		var auth int
		switch {
		case len(data) == 33 && data[0] == token.Instruction_InitializeAccount3 && len(accounts) >= 2:
			return "spl-token", instructionInfo{"initializeAccount3", map[string]any{
				"account": accounts[0], "mint": accounts[1], "owner": solana.PublicKey(data[1:]).String()}}
		case len(data) == 1 && data[0] == token2022.Instruction_InitializeImmutableOwner && len(accounts) >= 1:
			return "spl-token", instructionInfo{"initializeImmutableOwner", map[string]any{"account": accounts[0]}}
		case len(data)%2 == 1 && data[0] == token2022.Instruction_GetAccountDataSize && len(accounts) >= 1:
			info := map[string]any{"mint": accounts[0]}
			if len(data) > 1 {
				extensions := make([]string, len(data)/2)
				for i := range extensions {
					name := token2022.ExtensionType(le.Uint16(data[1+2*i:])).String()
					if strings.HasPrefix(name, "ExtensionType(") {
						return "", nil
					}
					extensions[i] = strings.ToLower(name[:1]) + name[1:]
				}
				info["extensionTypes"] = extensions
			}
			return "spl-token", instructionInfo{"getAccountDataSize", info}
		case len(data) >= 9 && data[0] == token.Instruction_Transfer && len(accounts) >= 3:
			auth = 2
			tx = instructionInfo{"transfer", map[string]any{"source": accounts[0], "destination": accounts[1], "amount": strconv.FormatUint(le.Uint64(data[1:]), 10)}}
		case len(data) >= 10 && data[0] == token.Instruction_TransferChecked && len(accounts) >= 4:
			auth = 3
			tx = instructionInfo{"transferChecked", map[string]any{"source": accounts[0], "mint": accounts[1], "destination": accounts[2], "tokenAmount": uiTokenAmount(le.Uint64(data[1:]), data[9])}}
		default:
			return "", nil
		}
		if len(accounts) > auth+1 {
			tx.Info["multisigAuthority"], tx.Info["signers"] = accounts[auth], accounts[auth+1:]
		} else {
			tx.Info["authority"] = accounts[auth]
		}
		return "spl-token", tx
	}
	return "", nil
}
