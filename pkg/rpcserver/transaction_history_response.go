package rpcserver

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"

	"github.com/Overclock-Validator/mithril/pkg/base58"
	"github.com/Overclock-Validator/mithril/pkg/tpu/wire"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
	mrbase58 "github.com/mr-tron/base58"
)

type transactionStatusField struct {
	OK  json.RawMessage `json:"Ok,omitempty"`
	Err json.RawMessage `json:"Err,omitempty"`
}

type fullTransactionResponse struct {
	Transaction any                 `json:"transaction"`
	Meta        fullTransactionMeta `json:"meta"`
	Version     any                 `json:"version,omitempty"`
}

// fullTransactionMeta matches historyTransactionMeta without MarshalJSON,
// avoiding nested json.Marshal buffers when encoding full blocks.
type fullTransactionMeta struct {
	Error                json.RawMessage         `json:"err"`
	Status               transactionStatusField  `json:"status"`
	Fee                  uint64                  `json:"fee"`
	PreBalances          []uint64                `json:"preBalances"`
	PostBalances         []uint64                `json:"postBalances"`
	InnerInstructions    any                     `json:"innerInstructions"`
	LogMessages          []string                `json:"logMessages"`
	PreTokenBalances     []TokenBalancePayload   `json:"preTokenBalances"`
	PostTokenBalances    []TokenBalancePayload   `json:"postTokenBalances"`
	Rewards              []json.RawMessage       `json:"rewards"`
	LoadedAddresses      *LoadedAddressesPayload `json:"loadedAddresses,omitempty"`
	ReturnData           *ReturnDataPayload      `json:"returnData,omitempty"`
	ComputeUnitsConsumed uint64                  `json:"computeUnitsConsumed"`
	CostUnits            *uint64                 `json:"costUnits,omitempty"`

	simple, showRewards bool
}

type historyTransactionResponse struct {
	Transaction any                    `json:"transaction"`
	Meta        historyTransactionMeta `json:"meta"`
	Version     any                    `json:"version,omitempty"`
}

type historyTransactionMeta struct {
	Error                json.RawMessage         `json:"err"`
	Status               transactionStatusField  `json:"status"`
	Fee                  uint64                  `json:"fee"`
	PreBalances          []uint64                `json:"preBalances"`
	PostBalances         []uint64                `json:"postBalances"`
	InnerInstructions    any                     `json:"innerInstructions"`
	LogMessages          []string                `json:"logMessages"`
	PreTokenBalances     []TokenBalancePayload   `json:"preTokenBalances"`
	PostTokenBalances    []TokenBalancePayload   `json:"postTokenBalances"`
	Rewards              []json.RawMessage       `json:"rewards"`
	LoadedAddresses      *LoadedAddressesPayload `json:"loadedAddresses,omitempty"`
	ReturnData           *ReturnDataPayload      `json:"returnData,omitempty"`
	ComputeUnitsConsumed uint64                  `json:"computeUnitsConsumed"`
	CostUnits            *uint64                 `json:"costUnits,omitempty"`

	// simple leaves out what transactionDetails "accounts" does not carry.
	simple, showRewards bool
}

func (meta historyTransactionMeta) MarshalJSON() ([]byte, error) {
	if !meta.simple {
		return json.Marshal(fullTransactionMeta(meta))
	}
	out := struct {
		Error             json.RawMessage        `json:"err"`
		Status            transactionStatusField `json:"status"`
		Fee               uint64                 `json:"fee"`
		PreBalances       []uint64               `json:"preBalances"`
		PostBalances      []uint64               `json:"postBalances"`
		PreTokenBalances  []TokenBalancePayload  `json:"preTokenBalances"`
		PostTokenBalances []TokenBalancePayload  `json:"postTokenBalances"`
		Rewards           *[]json.RawMessage     `json:"rewards,omitempty"`
	}{meta.Error, meta.Status, meta.Fee, meta.PreBalances, meta.PostBalances, meta.PreTokenBalances, meta.PostTokenBalances, nil}
	if meta.showRewards {
		out.Rewards = &meta.Rewards
	}
	return json.Marshal(out)
}

type historyJSONTransaction struct {
	Signatures []string           `json:"signatures"`
	Message    historyJSONMessage `json:"message"`
}

type historyJSONMessage struct {
	AccountKeys         any                                    `json:"accountKeys"`
	Header              *solana.MessageHeader                  `json:"header,omitempty"`
	RecentBlockhash     solana.Hash                            `json:"recentBlockhash"`
	Instructions        any                                    `json:"instructions"`
	AddressTableLookups *solana.MessageAddressTableLookupSlice `json:"addressTableLookups,omitempty"`
	TransactionConfig   *solana.TransactionConfig              `json:"transactionConfig,omitempty"`
}

type historyUnsupportedVersionError struct {
	Version uint8
	message string
}

func (e *historyUnsupportedVersionError) Error() string {
	if e.message != "" {
		return e.message
	}
	return fmt.Sprintf("Transaction version (%d) is not supported by the requesting client. Please try the request again with the following configuration parameter: \"maxSupportedTransactionVersion\": %d", e.Version, e.Version)
}

func (e *historyUnsupportedVersionError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{Code: -32015, Message: e.Error()}, nil
}

func (e *historyUnsupportedVersionError) FromJSONRPCError(rpcErr jsonrpc.JSONRPCError) error {
	if rpcErr.Code != -32015 {
		return fmt.Errorf("unexpected code %d for unsupported transaction version", rpcErr.Code)
	}
	e.message = rpcErr.Message
	return nil
}

func validateHistoryEncoding(encoding string, maxVersion *uint8) error {
	switch encoding {
	case "json", "jsonParsed", "base64":
	case "base58", "binary":
		if maxVersion != nil && *maxVersion >= 1 {
			return &InvalidParamsError{Message: "base58 encoding is not supported with maxSupportedTransactionVersion >= 1"}
		}
	default:
		return &InvalidParamsError{Message: "invalid encoding"}
	}
	return nil
}

// encodeHistoryTransaction renders one retained or replayed receipt.
// The caller must first establish canonical eligibility; encoding proves none.
func encodeHistoryTransaction(record transactionhistory.Record, encoding string, maxVersion *uint8) (historyTransactionResponse, error) {
	return encodeBlockReceipt(record, blockHistoryConfig{encoding: encoding, maxVersion: maxVersion, rewards: true})
}

func encodeBlockReceipt(record transactionhistory.Record, config blockHistoryConfig) (historyTransactionResponse, error) {
	var result historyTransactionResponse
	encoding, maxVersion := config.encoding, config.maxVersion
	if encoding == "" || config.details == "accounts" {
		encoding = "json"
	}
	if err := validateHistoryEncoding(encoding, maxVersion); err != nil {
		return result, err
	}
	view, err := wire.Sanitize(record.Transaction)
	if err != nil || !bytes.Equal(view.FirstSignature(), record.FirstSignature[:]) {
		return result, transactionhistory.ErrUnavailable
	}
	// Sanitize wire counts before the SDK allocates decoded instruction vectors.
	tx, err := solana.TransactionFromBytes(record.Transaction)
	if err != nil {
		return result, transactionhistory.ErrUnavailable
	}
	version := tx.Message.GetVersion()
	if version == solana.MessageVersionLegacy {
		if maxVersion != nil {
			result.Version = "legacy"
		}
	} else {
		number := uint8(version - solana.MessageVersionV0)
		if maxVersion == nil || number > *maxVersion {
			return result, &historyUnsupportedVersionError{Version: number}
		}
		result.Version = number
	}
	metadata, err := transactionhistory.UnmarshalMetadata(record.Metadata)
	if err != nil {
		return historyTransactionResponse{}, transactionhistory.ErrUnavailable
	}
	static := len(tx.Message.AccountKeys)
	if len(metadata.AccountKeys) != static+tx.Message.NumLookups() ||
		!slices.Equal(tx.Message.AccountKeys, metadata.AccountKeys[:static]) {
		return historyTransactionResponse{}, transactionhistory.ErrUnavailable
	}
	for _, group := range metadata.InnerInstructions {
		if int(group.Index) >= len(tx.Message.Instructions) {
			return historyTransactionResponse{}, transactionhistory.ErrUnavailable
		}
	}
	var statusField transactionStatusField
	if bytes.Equal(bytes.TrimSpace(metadata.Error), jsonNullRaw) {
		statusField.OK = metadata.Error
	} else {
		statusField.Err = metadata.Error
	}
	result.Meta = historyTransactionMeta{
		Error: metadata.Error, Status: statusField, Fee: metadata.Fee,
		PreBalances: metadata.PreBalances, PostBalances: metadata.PostBalances,
		PreTokenBalances:  historyTokenPayloads(metadata.PreTokenBalances),
		PostTokenBalances: historyTokenPayloads(metadata.PostTokenBalances),
	}
	if config.rewards {
		result.Meta.Rewards = []json.RawMessage{}
	}
	var signatures []string
	if encoding == "json" || encoding == "jsonParsed" {
		signatures = make([]string, len(tx.Signatures))
		for i, signature := range tx.Signatures {
			signatures[i] = signature.String()
		}
	}
	if config.details == "accounts" {
		result.Transaction = accountsListTransaction{Signatures: signatures, AccountKeys: transactionAccountList(&tx.Message, metadata.AccountKeys)}
		result.Meta.simple, result.Meta.showRewards = true, config.rewards
		return result, nil
	}
	switch encoding {
	case "binary":
		result.Transaction = historyBase58Encode(record.Transaction)
	case "base58":
		result.Transaction = [2]string{historyBase58Encode(record.Transaction), encoding}
	case "base64":
		result.Transaction = [2]string{base64.StdEncoding.EncodeToString(record.Transaction), encoding}
	case "json", "jsonParsed":
		message := historyJSONMessage{RecentBlockhash: tx.Message.RecentBlockhash}
		if encoding == "jsonParsed" {
			result.Meta.InnerInstructions = message.parseInstructions(&tx.Message, metadata)
		} else {
			message.AccountKeys, message.Header = tx.Message.AccountKeys, &tx.Message.Header
			instructions := make([]InnerInstruction, len(tx.Message.Instructions))
			height := uint32(1)
			for i, ix := range tx.Message.Instructions {
				instructions[i] = InnerInstruction{
					ProgramIdIndex: uint8(ix.ProgramIDIndex), Accounts: orEmpty(ix.Accounts),
					Data: historyBase58Encode(ix.Data), StackHeight: &height,
				}
			}
			message.Instructions = instructions
		}
		switch version {
		case solana.MessageVersionV0:
			lookups := tx.Message.AddressTableLookups
			if lookups == nil {
				lookups = solana.MessageAddressTableLookupSlice{}
			}
			message.AddressTableLookups = &lookups
		case solana.MessageVersionV1:
			message.TransactionConfig = &tx.Message.TransactionConfig
		}
		result.Transaction = historyJSONTransaction{Signatures: signatures, Message: message}
	}
	if encoding != "jsonParsed" {
		// Only the retained resolution is valid for this bank.
		tx.Message.AccountKeys = metadata.AccountKeys
		result.Meta.LoadedAddresses = loadedAddressesFromTx(tx)
		result.Meta.InnerInstructions = rawInnerInstructions(metadata)
	}
	result.Meta.ComputeUnitsConsumed = metadata.ComputeUnitsConsumed
	result.Meta.LogMessages = metadata.LogMessages
	result.Meta.CostUnits = metadata.CostUnits
	if metadata.ReturnData != nil {
		result.Meta.ReturnData = &ReturnDataPayload{ProgramId: base58.Encode(metadata.ReturnData.ProgramID[:]),
			Data: []string{base64.StdEncoding.EncodeToString(metadata.ReturnData.Data), "base64"}}
	}
	return result, nil
}

func rawInnerInstructions(metadata *transactionhistory.Metadata) []InnerInstructionGroup {
	groups := make([]InnerInstructionGroup, len(metadata.InnerInstructions))
	for i, group := range metadata.InnerInstructions {
		out := InnerInstructionGroup{Index: group.Index, Instructions: make([]InnerInstruction, len(group.Instructions))}
		for j, instruction := range group.Instructions {
			accounts := make([]uint16, len(instruction.Accounts))
			for k, index := range instruction.Accounts {
				accounts[k] = uint16(index)
			}
			out.Instructions[j] = InnerInstruction{ProgramIdIndex: instruction.ProgramIDIndex,
				Accounts: accounts, Data: historyBase58Encode(instruction.Data)}
			if instruction.StackHeight != 0 {
				height := instruction.StackHeight
				out.Instructions[j].StackHeight = &height
			}
		}
		groups[i] = out
	}
	return groups
}

func historyTokenPayloads(balances []transactionhistory.TokenBalance) []TokenBalancePayload {
	out := make([]TokenBalancePayload, len(balances))
	for i, balance := range balances {
		// Ledger receipts represent zero with a null uiAmount and exact "0" strings.
		var uiAmount *float64
		if balance.Amount != 0 {
			uiAmount = uiAmountForRaw(balance.Amount, balance.Decimals)
		}
		out[i] = TokenBalancePayload{
			AccountIndex: uint8(balance.AccountIndex), Mint: base58.Encode(balance.Mint[:]),
			Owner: base58.Encode(balance.Owner[:]), ProgramId: base58.Encode(balance.ProgramID[:]),
			UiTokenAmount: UiTokenAmountPayload{
				Amount: strconv.FormatUint(balance.Amount, 10), Decimals: balance.Decimals,
				UiAmount:       uiAmount,
				UiAmountString: uiAmountStringForRaw(balance.Amount, balance.Decimals),
			},
		}
	}
	return out
}

func historyBase58Encode(data []byte) string {
	return mrbase58.Encode(data)
}
