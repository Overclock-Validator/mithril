package rpcserver

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/metrics"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/sysvar"
	"github.com/mr-tron/base58"
)

type SimulateTransactionResp struct {
	Context SimulateTransactionRespContext `json:"context"`
	Value   SimulateTransactionRespValue   `json:"value"`
}

type SimulateTransactionRespContext struct {
	ApiVersion string `json:"apiVersion"`
	Slot       uint64 `json:"slot"`
}

// SimulateTransactionRespValue matches the JSON-RPC simulateTransaction result
// field-for-field. Every field is emitted unconditionally as either a real
// value or null; no omitempty. Pointer types represent optional fields so
// nil -> JSON null and a populated value -> the value.
//
// `Err` is intentionally left as interface{}: it is a true sum type
// (nil | string | *replay.TransactionError), and *replay.TransactionError
// carries a custom MarshalJSON. Wrapping it in a concrete struct would
// only force a custom MarshalJSON without adding type safety.
type SimulateTransactionRespValue struct {
	Err                    interface{}                  `json:"err"`
	Logs                   *[]string                    `json:"logs"`
	Accounts               *[]*AccountInfoPayload       `json:"accounts"`
	UnitsConsumed          *uint64                      `json:"unitsConsumed"`
	ReturnData             *ReturnDataPayload           `json:"returnData"`
	InnerInstructions      any                          `json:"innerInstructions"` // compiled or parsed instruction groups
	ReplacementBlockhash   *ReplacementBlockhashPayload `json:"replacementBlockhash"`
	LoadedAccountsDataSize *uint32                      `json:"loadedAccountsDataSize"`
	Fee                    *uint64                      `json:"fee"`
	PreBalances            *[]uint64                    `json:"preBalances"`
	PostBalances           *[]uint64                    `json:"postBalances"`
	PreTokenBalances       *[]TokenBalancePayload       `json:"preTokenBalances"`
	PostTokenBalances      *[]TokenBalancePayload       `json:"postTokenBalances"`
	LoadedAddresses        *LoadedAddressesPayload      `json:"loadedAddresses"`
}

type AccountInfoPayload struct {
	Data       interface{} `json:"data"`
	Executable bool        `json:"executable"`
	Lamports   uint64      `json:"lamports"`
	Owner      string      `json:"owner"`
	RentEpoch  uint64      `json:"rentEpoch"`
	Space      int         `json:"space"`
}

type ReturnDataPayload struct {
	ProgramId string   `json:"programId"`
	Data      []string `json:"data"`
}

type InnerInstructionGroup struct {
	Index        uint8              `json:"index"`
	Instructions []InnerInstruction `json:"instructions"`
}

// InnerInstruction encodes a compiled inner instruction. `Data` is
// base58-encoded; `StackHeight` is nil when not tracked and *uint32 when known
// so the JSON number range matches the RPC spec. Accounts uses a non-byte slice
// so encoding/json emits numbers rather than base64.
type InnerInstruction struct {
	ProgramIdIndex uint8    `json:"programIdIndex"`
	Accounts       []uint16 `json:"accounts"`
	Data           string   `json:"data"`
	StackHeight    *uint32  `json:"stackHeight"`
}

type ReplacementBlockhashPayload struct {
	Blockhash            string `json:"blockhash"`
	LastValidBlockHeight uint64 `json:"lastValidBlockHeight"`
}

type LoadedAddressesPayload struct {
	Readonly []string `json:"readonly"`
	Writable []string `json:"writable"`
}

type TokenBalancePayload struct {
	AccountIndex  uint8                `json:"accountIndex"`
	Mint          string               `json:"mint"`
	Owner         string               `json:"owner,omitempty"`
	ProgramId     string               `json:"programId,omitempty"`
	UiTokenAmount UiTokenAmountPayload `json:"uiTokenAmount"`
}

type UiTokenAmountPayload struct {
	Amount         string   `json:"amount"`
	Decimals       uint8    `json:"decimals"`
	UiAmount       *float64 `json:"uiAmount"`
	UiAmountString string   `json:"uiAmountString"`
}

type simulateTransactionConfig struct {
	sigVerify              bool
	replaceRecentBlockhash bool
	innerInstructions      bool
	compiledInner          bool
	encoding               string
	commitment             string
	minContextSlot         *uint64
	accounts               *simulateAccountsConfig
	// continueOnError, for simulateTransactions only, keeps a sequence going
	// past a transaction that fails.
	continueOnError bool
	// past, when set, simulates on the state after a folded slot (the slot,
	// accountOverrides and frozenClock options, which are this node's own
	// extensions). The simulation then runs as a transaction of the block
	// after that slot would: the response's context slot is that block's.
	//
	// With position as well, slot names a block to simulate inside: the
	// transaction runs as if it stood at that index of the block, after the
	// block's first position transactions and before the rest, on the bank
	// they ran on. Position 0 is the block's start; the number of
	// transactions in the block is after its last one. The response's
	// context slot is slot.
	past *simulatePast
	// maxResponseBytes bounds renderRequestedAccounts when set (> 0), letting
	// simulateTransactions share one 64 MiB response budget across transactions.
	maxResponseBytes int
	// renderedAccountBytes receives the charged byte count of rendered accounts
	// when non-nil so simulateTransactions tracks exact parsed/base64 size.
	renderedAccountBytes *int
}

// maxSimulationPosition bounds the position option: far more transactions
// than a block can hold.
const maxSimulationPosition = 1 << 20

// Limits on a past-slot simulation's account overrides.
const (
	maxSimulationOverrides    = 64
	maxSimulationOverrideData = 10 << 20
)

type simulateAccountsConfig struct {
	addresses []string
	encoding  string
}

func (rpcServer *RpcServer) SimulateTransaction(ctx context.Context, p jsonrpc.RawParams) (response SimulateTransactionResp, responseErr error) {
	metrics.GlobalSimulate.TotalCalls.Inc()
	defer metrics.GlobalSimulate.HandlerLatency.AddTimingSince(time.Now())

	params, err := decodeBoundedParams(p, 0, 2)
	if err != nil {
		return SimulateTransactionResp{}, &InvalidParamsError{Message: fmt.Sprintf("decoding params: %s", boundedErrorText(err.Error(), 128))}
	}

	if len(params) < 1 || len(params) > 2 {
		return SimulateTransactionResp{}, &InvalidParamsError{Message: "simulateTransaction requires a transaction string as first parameter"}
	}

	var transaction *string
	if err := json.Unmarshal(params[0], &transaction); err != nil || transaction == nil {
		return SimulateTransactionResp{}, &InvalidParamsError{Message: "simulateTransaction requires a transaction string as first parameter"}
	}

	txStr := *transaction
	conf, err := parseSimulateConfig(params)
	if err != nil {
		return SimulateTransactionResp{}, err
	}

	if conf.continueOnError {
		return SimulateTransactionResp{}, &InvalidParamsError{Message: "continueOnError is an option of simulateTransactions"}
	}
	tx, err := decodeSimulationTransaction(txStr, conf)
	if err != nil {
		return SimulateTransactionResp{}, err
	}
	if err := checkSimulateConfig(conf); err != nil {
		return SimulateTransactionResp{}, err
	}
	if err := acquireTransportQueryResponse(ctx); err != nil {
		return SimulateTransactionResp{}, err
	}
	release, err := rpcServer.acquireSimulation(ctx)
	if err != nil {
		return SimulateTransactionResp{}, err
	}
	defer release()
	err = rpcServer.outsideRecoveryGate(func() error {
		response, _, responseErr = rpcServer.simulateDecoded(ctx, tx, conf, nil)
		return responseErr
	})
	if err != nil {
		return SimulateTransactionResp{}, err
	}
	return response, nil
}

// decodeSimulationTransaction enforces RPC size limits before decoding.
func decodeSimulationTransaction(txStr string, conf simulateTransactionConfig) (*solana.Transaction, error) {
	var err error
	// Validate the encoding name BEFORE attempting tx decode so a bad
	// encoding surfaces as "unsupported encoding: …" not "failed to decode".
	if conf.encoding != "base58" && conf.encoding != "base64" {
		return nil, &InvalidParamsError{
			Message: fmt.Sprintf("unsupported encoding: %s", boundedErrorText(conf.encoding, 64)),
		}
	}

	// Reject oversized encoded inputs BEFORE decode using version-sensitive limits.
	maxEncodedSize := maxBase58TxSize
	maxRawSize := legacyTransactionSize
	if conf.encoding == "base58" {
		if len(txStr) > maxEncodedSize {
			return nil, &InvalidParamsError{
				Message: fmt.Sprintf("base58 encoded solana_transaction too large: %d bytes (max: encoded/raw %d/%d)", len(txStr), maxEncodedSize, maxRawSize),
			}
		}
	} else {
		maxEncodedSize, maxRawSize = base64TransactionSizeLimits(txStr)
		if len(txStr) > maxEncodedSize {
			return nil, &InvalidParamsError{
				Message: fmt.Sprintf("base64 encoded solana_transaction too large: %d bytes (max: encoded/raw %d/%d)", len(txStr), maxEncodedSize, maxRawSize),
			}
		}
	}

	var wire []byte
	if conf.encoding == "base58" {
		wire, err = base58.Decode(txStr)
	} else {
		wire, err = base64.StdEncoding.DecodeString(txStr)
	}
	if err != nil {
		return nil, &InvalidParamsError{Message: fmt.Sprintf("failed to decode transaction: %v", err)}
	}
	if len(wire) > maxRawSize {
		return nil, &InvalidParamsError{
			Message: fmt.Sprintf("decoded solana_transaction too large: %d bytes (max: %d bytes)", len(wire), maxRawSize),
		}
	}
	tx, err := decodeTransactionExact(wire)
	if err != nil {
		return nil, &InvalidParamsError{Message: fmt.Sprintf("failed to decode transaction: %v", err)}
	}

	return tx, nil
}

// maxSimulateAccountAddresses caps accounts.addresses before any per-key
// parsing or bank capture. Solana transactions can reference at most 256 keys.
const maxSimulateAccountAddresses = 256

// checkSimulateConfig rejects incompatible simulation options.
func checkSimulateConfig(conf simulateTransactionConfig) error {
	// Conflict check runs after decode so a bad tx surfaces as "failed to
	// decode" rather than masking the underlying issue.
	if conf.sigVerify && conf.replaceRecentBlockhash {
		return &InvalidParamsError{
			Message: "sigVerify may not be used with replaceRecentBlockhash",
		}
	}

	if conf.accounts != nil {
		if len(conf.accounts.addresses) > maxSimulateAccountAddresses {
			return &InvalidParamsError{
				Message: fmt.Sprintf("Too many accounts provided; max %d", maxSimulateAccountAddresses),
			}
		}
		for _, address := range conf.accounts.addresses {
			if _, err := parseRPCPubkey(address); err != nil {
				return &InvalidParamsError{Message: "invalid account address"}
			}
		}
	}
	if conf.accounts != nil && conf.accounts.encoding != "" {
		switch conf.accounts.encoding {
		case "base58", "binary":
			return &InvalidParamsError{
				Message: "base58 encoding not supported",
			}
		}
		// An unknown name is a bad request, not base64 by default.
		if _, err := parseGetAcctDataEncodingType(conf.accounts.encoding); err != nil {
			return &InvalidParamsError{Message: fmt.Sprintf("unsupported accounts encoding: %s", boundedErrorText(conf.accounts.encoding, 64))}
		}
	}

	return nil
}

// simulateDecoded simulates one decoded transaction. carried holds the
// accounts earlier transactions of the same request left behind; the second
// result is what this one leaves for the next: nil unless it succeeded.
// The caller holds a simulation slot (acquireSimulation).
func (rpcServer *RpcServer) simulateDecoded(ctx context.Context, tx *solana.Transaction, conf simulateTransactionConfig, carried map[solana.PublicKey]accountOverride) (response SimulateTransactionResp, left []*accounts.Account, responseErr error) {
	var err error
	var responseKeys []solana.PublicKey
	if conf.accounts != nil {
		for _, address := range conf.accounts.addresses {
			if key, err := parseRPCPubkey(address); err == nil {
				responseKeys = append(responseKeys, key)
			}
		}
	}
	slotCtx, resolved, view, bank, lookupErr, err := rpcServer.prepareSimulation(ctx, tx, conf.commitment, conf.minContextSlot, responseKeys, true, conf.sigVerify, conf.past, carried)
	if err != nil {
		return SimulateTransactionResp{}, nil, simulationViewError(err)
	}
	defer func() {
		if view.err != nil {
			response, left, responseErr = SimulateTransactionResp{}, nil, simulationViewError(view.err)
		} else if err := ctx.Err(); err != nil {
			response, left, responseErr = SimulateTransactionResp{}, nil, err
		}
	}()

	var replacementBlockhash *ReplacementBlockhashPayload
	if conf.replaceRecentBlockhash {
		if bank.Slot > 0 && bank.BlockHeight == 0 {
			return SimulateTransactionResp{}, nil, fmt.Errorf("simulation blockhash context is not available for slot %d", slotCtx.Slot)
		}
		if bank.BlockHeight > ^uint64(0)-sysvar.MaxProcessingAge {
			return SimulateTransactionResp{}, nil, fmt.Errorf("blockhash expiry height overflows at slot %d", slotCtx.Slot)
		}
		tx.Message.RecentBlockhash = bank.LastBlockhash
		if resolved != nil {
			resolved.Message.RecentBlockhash = bank.LastBlockhash
		}
		replacementBlockhash = &ReplacementBlockhashPayload{
			Blockhash:            bank.LastBlockhash.String(),
			LastValidBlockHeight: bank.BlockHeight + sysvar.MaxProcessingAge,
		}
	}

	// ALT resolve runs before sigVerify so the failure response carries the
	// resolved loadedAddresses, not empty arrays.
	if lookupErr != nil {
		metrics.GlobalSimulate.AddressLookupFails.Inc()
		return earlyFailResponse(lookupErr, replacementBlockhash, conf, tx, slotCtx.Slot), nil, nil
	}
	tx = resolved

	// Sanitize unconditionally after ALT resolution so malformed transactions
	// are rejected as invalid params before replay applies any transaction-
	// version feature gate. This must not depend on sigVerify.
	if err := txverify.SanitizeTransaction(tx); err != nil {
		metrics.GlobalSimulate.SanitizeFailures.Inc()
		return SimulateTransactionResp{}, nil, errInvalidSanitizedTransaction
	}

	// Cap uses post-ALT-resolve key count; pre-resolve would reject valid
	// requests for versioned txs.
	if conf.accounts != nil && len(conf.accounts.addresses) > len(tx.Message.AccountKeys) {
		return SimulateTransactionResp{}, nil, &InvalidParamsError{
			Message: fmt.Sprintf("Too many accounts provided; max %d", len(tx.Message.AccountKeys)),
		}
	}

	// Verify signatures if requested. Runs AFTER ALT resolve (sanitize ->
	// verify) so the failure response reports the fully-resolved
	// loadedAddresses, not empty arrays.
	// The check itself ran in prepareSimulation, before the transaction's
	// accounts were read.
	if conf.sigVerify {
		if view.signatureFailed {
			return earlyFailResponse("SignatureFailure", replacementBlockhash, conf, tx, slotCtx.Slot), nil, nil
		}
	}

	output := replay.LoadAndExecuteTransaction(replay.LoadAndExecuteTransactionInput{
		SlotCtx:                 slotCtx,
		Transaction:             tx,
		TxMeta:                  nil,
		IsSimulation:            true,
		RecordInnerInstructions: conf.innerInstructions,
	})
	preAccountSnapshots, postAccountSnapshots := simulationAccountSnapshotsForOutput(slotCtx, tx, output)
	preBalances := balancesFromAccountSnapshots(preAccountSnapshots)
	if preBalances == nil {
		preBalances = output.PreBalances
	}
	var postBalances []uint64
	if output.ExecCtx != nil {
		postBalances = balancesFromAccountSnapshots(postAccountSnapshots)
	}
	if postBalances == nil {
		postBalances = nonExecutedSimulationPostBalances(output, preBalances)
	}

	// A transaction that fails after its fee is charged still leaves its fee
	// payer poorer. (A nonce it advanced is not carried.)
	defer func() {
		if responseErr != nil || response.Value.Err == nil || response.Value.Fee == nil || len(preAccountSnapshots) == 0 || preAccountSnapshots[0] == nil || len(postBalances) == 0 {
			return
		}
		payer := preAccountSnapshots[0].Clone()
		payer.Key = tx.Message.AccountKeys[0]
		payer.Lamports = postBalances[0]
		left = []*accounts.Account{payer}
	}()

	// Default to empty slice so JSON marshals "logs":[] not null when the
	// simulator ran.
	logs := []string{}
	if output.ExecCtx != nil {
		if logRecorder, ok := output.ExecCtx.Log.(*sealevel.LogRecorder); ok && logRecorder != nil && logRecorder.Logs != nil {
			logs = logRecorder.Logs
		}
	}
	logs = clampLogs(logs)

	resp := SimulateTransactionResp{
		Context: SimulateTransactionRespContext{
			ApiVersion: apiVersion(),
			Slot:       slotCtx.Slot,
		},
		Value: SimulateTransactionRespValue{
			Logs:                 ptrSlice(logs),
			ReplacementBlockhash: replacementBlockhash,
			InnerInstructions:    nil,
			PreBalances:          ptrSlice(preBalances),
			PostBalances:         ptrSlice(postBalances),
			PreTokenBalances:     ptrSliceTokenBalance(tokenBalancesFromAccounts(preAccountSnapshots, view, slotCtx.Slot)),
			PostTokenBalances:    ptrSliceTokenBalance(tokenBalancesFromAccounts(postAccountSnapshots, view, slotCtx.Slot)),
			LoadedAddresses:      loadedAddressesFromTx(tx),
		},
	}
	if processingOutputChargesFee(output) {
		fee := output.FeeInfo.TotalFee
		resp.Value.Fee = &fee
	}

	if output.ProcessingResult.TransactionError != nil {
		txErr := output.ProcessingResult.TransactionError
		resp.Value.Err = txErr

		// InstructionError / InsufficientFundsForRent reach this path AFTER
		// execution started, so execCtx carries real CU/data-size/logs/CPIs.
		// SIMD-0290 no-ops are dropped from simulation, so the externally visible
		// result is the original fee-payer error with nil fee and zero resource
		// usage. Replay still retains the requested maxima for block accounting.
		executionRan := output.ExecCtx != nil &&
			(txErr.ErrorType == replay.TransactionErrorInstructionError ||
				txErr.ErrorType == replay.TransactionErrorInsufficientFundsForRent)

		if output.ProcessedAsNoOp {
			zeroUnits := uint64(0)
			zeroSize := uint32(0)
			resp.Value.UnitsConsumed = &zeroUnits
			resp.Value.LoadedAccountsDataSize = &zeroSize
		} else if executionRan {
			units := output.ExecCtx.ComputeMeter.Used()
			resp.Value.UnitsConsumed = &units
			dataSize := output.LoadedAccountsDataSize
			resp.Value.LoadedAccountsDataSize = &dataSize
			if logRecorder, ok := output.ExecCtx.Log.(*sealevel.LogRecorder); ok && logRecorder != nil && logRecorder.Logs != nil {
				clamped := clampLogs(logRecorder.Logs)
				resp.Value.Logs = &clamped
			}
		} else {
			zeroUnits := uint64(0)
			resp.Value.UnitsConsumed = &zeroUnits
			dataSize := failureLoadedAccountsDataSize(output)
			resp.Value.LoadedAccountsDataSize = &dataSize
		}

		if conf.innerInstructions && executionRan {
			resp.Value.InnerInstructions, err = conf.simulationInstructions(replay.AssembleInnerInstructions(output.ExecCtx), tx.Message.AccountKeys)
			if err != nil {
				return SimulateTransactionResp{}, nil, err
			}
		}

		// On result.is_err() the post-state isn't meaningful — return
		// a null-filled array of the requested length.
		if conf.accounts != nil {
			nullAccounts := make([]*AccountInfoPayload, len(conf.accounts.addresses))
			resp.Value.Accounts = &nullAccounts
		}
		switch txErr.ErrorType {
		case replay.TransactionErrorSanitizeFailure:
			metrics.GlobalSimulate.SanitizeFailures.Inc()
		default:
			metrics.GlobalSimulate.Errors.Inc()
		}
		return resp, nil, nil
	}

	if output.ProcessingResult.ProcessedTransaction == nil {
		// Defensive: pure-execution returned neither error nor processed tx.
		// If accounts.addresses was provided, emit nulls.
		if conf.accounts != nil {
			nullAccounts := make([]*AccountInfoPayload, len(conf.accounts.addresses))
			resp.Value.Accounts = &nullAccounts
		}
		return resp, nil, nil
	}

	processedTx := output.ProcessingResult.ProcessedTransaction

	if processedTx.TransactionType == replay.ProcessedTransactionTypeExecuted && processedTx.Executed != nil {
		executed := processedTx.Executed
		units := executed.ExecutionDetails.ExecutedUnits
		resp.Value.UnitsConsumed = &units
		dataSize := executed.LoadedTransaction.LoadedAccountsDataSize
		resp.Value.LoadedAccountsDataSize = &dataSize

		if executed.ExecutionDetails.ReturnData != nil {
			rd := executed.ExecutionDetails.ReturnData
			clamped := clampReturnData(rd.Data)
			resp.Value.ReturnData = &ReturnDataPayload{
				ProgramId: base58.Encode(rd.ProgramId[:]),
				Data:      []string{base64.StdEncoding.EncodeToString(clamped), "base64"},
			}
		}

		if conf.innerInstructions {
			resp.Value.InnerInstructions, err = conf.simulationInstructions(executed.ExecutionDetails.InnerInstructions, tx.Message.AccountKeys)
			if err != nil {
				return SimulateTransactionResp{}, nil, err
			}
		}

		// Pass the structured Status through; its MarshalJSON renders the
		// tuple shape (e.g. {"InstructionError":[idx,{"Custom":N}]}). A
		// Go-stringified form would break clients.
		if executed.ExecutionDetails.Status != nil {
			resp.Value.Err = executed.ExecutionDetails.Status
			metrics.GlobalSimulate.Errors.Inc()
		} else {
			metrics.GlobalSimulate.Successes.Inc()
		}
	}

	// In-band InstructionError (Status != nil on an executed tx) is still
	// result.is_err(), so accounts must be null-filled.
	if conf.accounts != nil {
		processedTx := output.ProcessingResult.ProcessedTransaction
		execErr := processedTx != nil && processedTx.Executed != nil &&
			processedTx.Executed.ExecutionDetails.Status != nil
		if execErr {
			nullAccounts := make([]*AccountInfoPayload, len(conf.accounts.addresses))
			resp.Value.Accounts = &nullAccounts
		} else {
			accountsResp, acctBytes, renderErr := renderRequestedAccounts(conf, output.ExecCtx, view, slotCtx.Slot)
			if renderErr != nil {
				return SimulateTransactionResp{}, nil, renderErr
			}
			if conf.renderedAccountBytes != nil {
				*conf.renderedAccountBytes = acctBytes
			}
			resp.Value.Accounts = accountsResp
		}
	}

	if resp.Value.Err == nil {
		// What a later transaction of the same request starts from.
		for _, acct := range postExecAccounts(output.ExecCtx) {
			if acct == nil {
				continue
			}
			if writable, err := tx.IsWritable(solana.PublicKey(acct.Key)); err == nil && writable {
				left = append(left, acct.Clone())
			}
		}
	}
	return resp, left, nil
}

type simulateOverrideInput struct {
	Lamports   *uint64 `json:"lamports"`
	Data       *string `json:"data"`
	Owner      *string `json:"owner"`
	Executable *bool   `json:"executable"`
}

type boundedSimulateAddresses []string

func (a *boundedSimulateAddresses) UnmarshalJSON(data []byte) error {
	list, over, err := decodeBoundedStringArray(data, maxSimulateAccountAddresses)
	if over {
		return &InvalidParamsError{Message: fmt.Sprintf("Too many accounts provided; max %d", maxSimulateAccountAddresses)}
	}
	if err != nil {
		return err
	}
	*a = list
	return nil
}

type boundedSimulateOverrides map[string]simulateOverrideInput

func (m *boundedSimulateOverrides) UnmarshalJSON(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if tok == nil {
		if _, err := dec.Token(); err != io.EOF {
			return fmt.Errorf("expected single JSON value")
		}
		*m = nil
		return nil
	}
	if tok != json.Delim('{') {
		return fmt.Errorf("accountOverrides must be a JSON object")
	}
	out := make(map[string]simulateOverrideInput)
	entries := 0
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := keyTok.(string)
		if !ok {
			return fmt.Errorf("invalid accountOverrides key")
		}
		entries++
		if entries > maxSimulationOverrides {
			return &InvalidParamsError{Message: fmt.Sprintf("too many accountOverrides; max %d", maxSimulationOverrides)}
		}
		var rawVal json.RawMessage
		if err := dec.Decode(&rawVal); err != nil {
			return err
		}
		var entry simulateOverrideInput
		valDec := json.NewDecoder(bytes.NewReader(rawVal))
		valDec.DisallowUnknownFields()
		if err := valDec.Decode(&entry); err != nil {
			return err
		}
		if err := valDec.Decode(new(any)); err != io.EOF {
			return fmt.Errorf("invalid accountOverrides entry")
		}
		out[key] = entry
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') {
		return fmt.Errorf("invalid accountOverrides object")
	}
	if _, err := dec.Token(); err != io.EOF {
		return fmt.Errorf("expected single JSON value")
	}
	*m = out
	return nil
}

func parseSimulateConfig(params []json.RawMessage) (simulateTransactionConfig, error) {
	conf := simulateTransactionConfig{
		encoding: "base58",
	}

	if len(params) < 2 {
		return conf, nil
	}

	var options struct {
		SigVerify              *bool   `json:"sigVerify"`
		ReplaceRecentBlockhash *bool   `json:"replaceRecentBlockhash"`
		Encoding               *string `json:"encoding"`
		Commitment             *string `json:"commitment"`
		MinContextSlot         *uint64 `json:"minContextSlot"`
		InnerInstructions      *bool   `json:"innerInstructions"`
		InnerEncoding          *string `json:"innerInstructionsEncoding"`
		Accounts               *struct {
			Addresses boundedSimulateAddresses `json:"addresses"`
			Encoding  string                   `json:"encoding"`
		} `json:"accounts"`
		Slot             *uint64                  `json:"slot"`
		Position         *uint64                  `json:"position"`
		ContinueOnError  *bool                    `json:"continueOnError"`
		FrozenClock      *bool                    `json:"frozenClock"`
		AccountOverrides boundedSimulateOverrides `json:"accountOverrides"`
	}
	// Unknown fields are rejected. This
	// node adds options that change which state a simulation runs on (slot,
	// accountOverrides): a misspelt one must not silently mean "simulate on
	// the present state".
	decoder := json.NewDecoder(bytes.NewReader(params[1]))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&options); err != nil {
		var invalid *InvalidParamsError
		if errors.As(err, &invalid) {
			return conf, invalid
		}
		return conf, &InvalidParamsError{Message: fmt.Sprintf("invalid simulateTransaction config: %s", boundedErrorText(err.Error(), 128))}
	}

	if options.SigVerify != nil {
		conf.sigVerify = *options.SigVerify
	}
	if options.ReplaceRecentBlockhash != nil {
		conf.replaceRecentBlockhash = *options.ReplaceRecentBlockhash
	}
	if options.Encoding != nil {
		conf.encoding = *options.Encoding
	}
	if options.Commitment != nil {
		if err := validateTransactionCommitment(*options.Commitment); err != nil {
			return conf, err
		}
		conf.commitment = *options.Commitment
	}
	conf.minContextSlot = options.MinContextSlot
	if options.InnerInstructions != nil {
		conf.innerInstructions = *options.InnerInstructions
	}
	if encoding := options.InnerEncoding; encoding != nil {
		if *encoding != "json" && *encoding != "jsonParsed" {
			return conf, &InvalidParamsError{Message: "innerInstructionsEncoding must be json or jsonParsed"}
		}
		conf.compiledInner = *encoding == "json"
	}
	if options.Accounts != nil {
		conf.accounts = &simulateAccountsConfig{
			addresses: []string(options.Accounts.Addresses),
			encoding:  options.Accounts.Encoding,
		}
	}
	conf.continueOnError = options.ContinueOnError != nil && *options.ContinueOnError
	if options.Slot == nil {
		if len(options.AccountOverrides) > 0 {
			return conf, &InvalidParamsError{Message: "accountOverrides needs slot"}
		}
		if options.FrozenClock != nil {
			return conf, &InvalidParamsError{Message: "frozenClock needs slot"}
		}
		if options.Position != nil {
			return conf, &InvalidParamsError{Message: "position needs slot"}
		}
		return conf, nil
	}
	if options.Position != nil {
		// With position the transaction runs inside the block at slot, on
		// that block's own clock: there is no other clock to freeze.
		if options.FrozenClock != nil {
			return conf, &InvalidParamsError{Message: "frozenClock may not be used with position"}
		}
		if *options.Position > maxSimulationPosition {
			return conf, &InvalidParamsError{Message: fmt.Sprintf("position may be at most %d", maxSimulationPosition)}
		}
	}
	if options.MinContextSlot != nil {
		return conf, &InvalidParamsError{Message: "minContextSlot may not be used with slot"}
	}
	if len(options.AccountOverrides) > maxSimulationOverrides {
		return conf, &InvalidParamsError{Message: fmt.Sprintf("too many accountOverrides; max %d", maxSimulationOverrides)}
	}
	conf.past = &simulatePast{slot: *options.Slot, overrides: make(map[solana.PublicKey]accountOverride, len(options.AccountOverrides)),
		frozenClock: options.FrozenClock != nil && *options.FrozenClock}
	if options.Position != nil {
		position := int(*options.Position)
		conf.past.position = &position
	}
	for address, fields := range options.AccountOverrides {
		key, err := parseRPCPubkey(address)
		if err != nil {
			return conf, &InvalidParamsError{Message: "invalid accountOverrides address"}
		}
		// The instructions sysvar is built for each transaction and is not
		// an account of the bank; an override of it would do nothing.
		if sealevel.IsBankSysvarAccount(key) || key == solana.PublicKey(sealevel.SysvarInstructionsAddr) {
			return conf, &InvalidParamsError{Message: fmt.Sprintf("accountOverrides cannot replace the sysvar %s", key)}
		}
		change := accountOverride{lamports: fields.Lamports, executable: fields.Executable}
		if fields.Data != nil {
			if len(*fields.Data) > base64.StdEncoding.EncodedLen(maxSimulationOverrideData) {
				return conf, &InvalidParamsError{Message: fmt.Sprintf("accountOverrides data of %s must be base64, at most %d bytes", key, maxSimulationOverrideData)}
			}
			data, err := base64.StdEncoding.DecodeString(*fields.Data)
			if err != nil || len(data) > maxSimulationOverrideData {
				return conf, &InvalidParamsError{Message: fmt.Sprintf("accountOverrides data of %s must be base64, at most %d bytes", key, maxSimulationOverrideData)}
			}
			change.data, change.hasData = data, true
		}
		if fields.Owner != nil {
			owner, err := parseRPCPubkey(*fields.Owner)
			if err != nil {
				return conf, &InvalidParamsError{Message: fmt.Sprintf("invalid accountOverrides owner for %s", key)}
			}
			change.owner = &owner
		}
		conf.past.overrides[key] = change
	}
	return conf, nil
}

// postBalancesFromExecCtx returns the lamport balance of every account key
// in the transaction's order after execution. Returns nil when the
// execution context is unavailable (e.g. early sanitize/load failure).
func postBalancesFromExecCtx(execCtx *sealevel.ExecutionCtx) []uint64 {
	if execCtx == nil {
		return nil
	}
	accts := execCtx.TransactionContext.Accounts.Accounts
	out := make([]uint64, len(accts))
	for i, acct := range accts {
		out[i] = acct.Lamports
	}
	return out
}

// simulationAccountSnapshots captures transaction account balances around
// processing when an early return prevented execution from loading accounts;
// absent accounts remain nil entries.
func simulationAccountSnapshots(slotCtx *sealevel.SlotCtx, tx *solana.Transaction) []*accounts.Account {
	if slotCtx == nil || tx == nil {
		return nil
	}
	snapshots := make([]*accounts.Account, len(tx.Message.AccountKeys))
	for i, key := range tx.Message.AccountKeys {
		acct, err := slotCtx.GetAccount(key)
		if err != nil && (slotCtx.UnrootedRead != nil || slotCtx.AccountsDb != nil) {
			acct, err = slotCtx.GetAccountFromAccountsDb(key)
		}
		if err == nil && acct != nil {
			snapshots[i] = acct
		}
	}
	return snapshots
}

func balancesFromAccountSnapshots(snapshots []*accounts.Account) []uint64 {
	if snapshots == nil {
		return nil
	}
	balances := make([]uint64, len(snapshots))
	for i, acct := range snapshots {
		if acct != nil {
			balances[i] = acct.Lamports
		}
	}
	return balances
}

// simulationAccountSnapshotsForOutput selects pre- and post-execution account
// views around processing. Early no-op, fee-payer, and fees-only results have
// no ExecutionCtx, but their token accounts are still observed unchanged.
func simulationAccountSnapshotsForOutput(
	slotCtx *sealevel.SlotCtx,
	tx *solana.Transaction,
	output replay.LoadAndExecuteTransactionOutput,
) (pre []*accounts.Account, post []*accounts.Account) {
	pre = output.PreAccountSnapshots
	if pre == nil {
		pre = simulationAccountSnapshots(slotCtx, tx)
	}
	post = postExecAccounts(output.ExecCtx)
	if post == nil {
		post = pre
	}
	// The legacy loader can substitute metadata-only program accounts. Those
	// are execution details, not the account balances observed in this bank.
	restorePrograms := func(snapshot []*accounts.Account) []*accounts.Account {
		result := append([]*accounts.Account(nil), snapshot...)
		for i, acct := range result {
			if acct != nil && acct.IsDummy {
				if original, err := slotCtx.GetAccountShared(acct.Key); err == nil {
					result[i] = original
				}
			}
		}
		return result
	}
	pre, post = restorePrograms(pre), restorePrograms(post)
	return pre, post
}

// processingOutputChargesFee reports whether this result represents a
// committed Executed or FeesOnly transaction. Validation failures (including
// dropped SIMD-0290 no-ops) expose a null fee even if calculation completed.
func processingOutputChargesFee(output replay.LoadAndExecuteTransactionOutput) bool {
	if output.FeeInfo == nil || output.ProcessedAsNoOp {
		return false
	}
	if output.ProcessingResult.TransactionError == nil || output.ExecCtx != nil {
		return true
	}
	switch output.ProcessingResult.TransactionError.ErrorType {
	case replay.TransactionErrorMaxLoadedAccountsDataSizeExceeded,
		replay.TransactionErrorInvalidProgramForExecution,
		replay.TransactionErrorProgramAccountNotFound:
		return true
	default:
		return false
	}
}

// nonExecutedSimulationPostBalances derives the observable rollback state for
// results that never produced an ExecutionCtx. No-ops and unprocessable
// failures leave balances unchanged. Processable fees-only load failures debit
// the payer; advancing a durable nonce does not change any lamport balance.
func nonExecutedSimulationPostBalances(output replay.LoadAndExecuteTransactionOutput, pre []uint64) []uint64 {
	post := append([]uint64(nil), pre...)
	if output.ProcessedAsNoOp || output.FeeInfo == nil || output.ProcessingResult.TransactionError == nil || len(post) == 0 {
		return post
	}
	switch output.ProcessingResult.TransactionError.ErrorType {
	case replay.TransactionErrorMaxLoadedAccountsDataSizeExceeded,
		replay.TransactionErrorInvalidProgramForExecution,
		replay.TransactionErrorProgramAccountNotFound:
		if post[0] >= output.FeeInfo.TotalFee {
			post[0] -= output.FeeInfo.TotalFee
		}
	}
	return post
}

func failureLoadedAccountsDataSize(output replay.LoadAndExecuteTransactionOutput) uint32 {
	if output.ExecCtx != nil {
		return output.LoadedAccountsDataSize
	}
	if output.ProcessingResult.TransactionError == nil {
		return 0
	}
	switch output.ProcessingResult.TransactionError.ErrorType {
	case replay.TransactionErrorMaxLoadedAccountsDataSizeExceeded,
		replay.TransactionErrorInvalidProgramForExecution,
		replay.TransactionErrorProgramAccountNotFound:
		// The loader has already selected the feature-correct value: rollback
		// account data before the amendment, or the partial SIMD-0186
		// accumulator after it.
		return output.LoadedAccountsDataSize
	default:
		return 0
	}
}

// postExecAccounts returns the live post-execution transaction accounts
// (or nil when the execution context never came up). Used to feed the
// token-balance extractor without requiring callers to pierce the
// execCtx struct themselves.
func postExecAccounts(execCtx *sealevel.ExecutionCtx) []*accounts.Account {
	if execCtx == nil {
		return nil
	}
	return execCtx.TransactionContext.Accounts.Accounts
}

// Response clamps applied to simulateTransaction payloads so large outputs do
// not bloat RPC responses.
const (
	maxSimulateLogBytes        = 10 * 1024
	maxSimulateReturnDataBytes = 1024
)

// clampLogs truncates a log slice so the total byte size of all
// concatenated log lines stays under maxSimulateLogBytes. When the cap
// is hit, a synthetic "Log truncated" line is appended.
func clampLogs(logs []string) []string {
	if logs == nil {
		return logs
	}
	total := 0
	for i, l := range logs {
		total += len(l)
		if total > maxSimulateLogBytes {
			out := make([]string, 0, i+1)
			out = append(out, logs[:i]...)
			out = append(out, "Log truncated")
			return out
		}
	}
	return logs
}

// clampReturnData truncates raw return-data bytes to the spec limit.
// Programs may emit larger blobs at run time, but the wire format never
// exceeds 1024 bytes.
func clampReturnData(data []byte) []byte {
	if len(data) <= maxSimulateReturnDataBytes {
		return data
	}
	out := make([]byte, maxSimulateReturnDataBytes)
	copy(out, data[:maxSimulateReturnDataBytes])
	return out
}

// earlyFailResponse builds a response for paths that fail before the
// simulator runs (sigVerify failure, ALT not found). Every required field is
// present, balances are null, and logs and loadedAddresses are populated as
// empty containers. No instructions ran, so innerInstructions remains null even
// if recording was requested.
//
// `tx` is consulted only for loadedAddresses: when ALT resolution has
// completed (sigVerify-fail path), the resolved writable/readonly arrays
// are emitted. For pre-ALT failures (ALT-not-found), tx may be nil or
// not-yet-resolved, in which case loadedAddresses is the empty payload.
func earlyFailResponse(errStr any, replacementBlockhash *ReplacementBlockhashPayload, conf simulateTransactionConfig, tx *solana.Transaction, slot uint64) SimulateTransactionResp {
	zeroUnits := uint64(0)
	zeroSize := uint32(0)
	emptyLogs := []string{}
	loaded := &LoadedAddressesPayload{Readonly: []string{}, Writable: []string{}}
	if tx != nil {
		loaded = loadedAddressesFromTx(tx)
	}
	resp := SimulateTransactionResp{
		Context: SimulateTransactionRespContext{
			ApiVersion: apiVersion(),
			Slot:       slot,
		},
		Value: SimulateTransactionRespValue{
			Err:                    errStr,
			Logs:                   &emptyLogs,
			UnitsConsumed:          &zeroUnits,
			LoadedAccountsDataSize: &zeroSize,
			ReplacementBlockhash:   replacementBlockhash,
			LoadedAddresses:        loaded,
		},
	}
	if conf.accounts != nil {
		nullAccounts := make([]*AccountInfoPayload, len(conf.accounts.addresses))
		resp.Value.Accounts = &nullAccounts
	}
	return resp
}

// ptrSlice returns a pointer to its argument so nil serializes as JSON null
// and a non-nil slice serializes as a JSON array.
func ptrSlice[T any](s []T) *[]T {
	if s == nil {
		return nil
	}
	return &s
}

func ptrSliceTokenBalance(s []TokenBalancePayload) *[]TokenBalancePayload {
	if s == nil {
		return nil
	}
	return &s
}

// renderRequestedAccounts builds the response slice for `accounts.addresses`
// in caller-specified order. Lookup precedence:
//  1. post-execution transaction context (most up-to-date for tx accounts)
//  2. captured bank accounts (for addresses NOT touched by the tx)
//
// Each entry is nil (JSON null) when the address can't be resolved or has zero
// lamports. Always returns a slice of length len(conf.accounts.addresses) so
// clients can index by request order.
func renderRequestedAccounts(conf simulateTransactionConfig, execCtx *sealevel.ExecutionCtx, reader sealevel.AccountReader, slot uint64) (*[]*AccountInfoPayload, int, error) {
	accts := make([]*AccountInfoPayload, len(conf.accounts.addresses))
	encodingType := GetAccountEncodingBase64
	if conf.accounts.encoding != "" {
		encodingType, _ = parseGetAcctDataEncodingType(conf.accounts.encoding)
	}
	acctConf := &GetAccountInfoConfig{EncodingType: &encodingType}
	limitBytes := maxSimulateResponseBytes
	if conf.maxResponseBytes > 0 && conf.maxResponseBytes < limitBytes {
		limitBytes = conf.maxResponseBytes
	}
	var renderedBytes int

	for i, addrStr := range conf.accounts.addresses {
		pk, err := parseRPCPubkey(addrStr)
		if err != nil {
			continue
		}

		var resolved *accounts.Account
		if execCtx != nil {
			for idx, acct := range execCtx.TransactionContext.Accounts.Accounts {
				if acct.Key == pk && !acct.IsDummy {
					resolved = execCtx.TransactionContext.Accounts.Accounts[idx]
					break
				}
			}
		}
		if resolved == nil && reader != nil {
			if dbAcct, dbErr := reader.GetAccount(slot, pk); dbErr == nil {
				resolved = dbAcct
			}
		}
		if resolved == nil || resolved.Lamports == 0 {
			continue
		}

		// Bound cumulative encoded output before allocating base64/JSON so
		// repeating a large account key across accounts.addresses cannot OOM.
		entryBytes := base64.StdEncoding.EncodedLen(len(resolved.Data)) + 160
		if renderedBytes+entryBytes > limitBytes {
			return nil, 0, &InvalidParamsError{
				Message: fmt.Sprintf("simulated accounts response exceeds %d MiB limit", maxSimulateResponseBytes>>20),
			}
		}

		var encodedData any
		var encErr error
		parsed := false
		if encodingType == GetAccountEncodingJson && resolved.Owner == addresses.VoteProgramAddr {
			encodedData, encErr = parsedVoteAccountData(resolved.Data, resolved.Key)
			if encodedData != nil && encErr == nil {
				parsed = true
			}
		}
		if !parsed {
			encodedData, encErr = encodeAcctDataWithConfig(resolved.Data, acctConf)
		}
		if encErr != nil {
			continue
		}
		if parsed {
			// Parsed JSON can expand significantly beyond raw/base64 size
			// (for example vote accounts with many lockouts); charge exact JSON bytes.
			rawJSON, marshalErr := json.Marshal(encodedData)
			if marshalErr != nil {
				return nil, 0, marshalErr
			}
			entryBytes = len(rawJSON) + 160
			if renderedBytes+entryBytes > limitBytes {
				return nil, 0, &InvalidParamsError{
					Message: fmt.Sprintf("simulated accounts response exceeds %d MiB limit", maxSimulateResponseBytes>>20),
				}
			}
		}
		renderedBytes += entryBytes
		accts[i] = &AccountInfoPayload{
			Data:       encodedData,
			Executable: resolved.Executable,
			Lamports:   resolved.Lamports,
			Owner:      base58.Encode(resolved.Owner[:]),
			RentEpoch:  resolved.RentEpoch,
			Space:      len(resolved.Data),
		}
	}
	return &accts, renderedBytes, nil
}

// Use the simulation's resolved keys, including any loaded addresses.
func (conf simulateTransactionConfig) simulationInstructions(lists []replay.InnerInstructionsList, addresses []solana.PublicKey) (any, error) {
	if conf.compiledInner || len(lists) == 0 {
		return renderInnerInstructions(lists), nil
	}
	keys := make([]parsedAccountEntry, len(addresses))
	for i, address := range addresses {
		keys[i].Pubkey = address.String()
	}
	groups := make([]parsedInstructionGroup, len(lists))
	for i, group := range lists {
		instructions := make([]parsedInstruction, len(group.Instructions))
		for j, ix := range group.Instructions {
			if int(ix.ProgramIdIndex) >= len(keys) {
				return nil, fmt.Errorf("simulation inner program index out of bounds")
			}
			for _, index := range ix.Accounts {
				if int(index) >= len(keys) {
					return nil, fmt.Errorf("simulation inner account index out of bounds")
				}
			}
			instructions[j] = parseHistoryInstruction(keys, addresses, ix.ProgramIdIndex, ix.Accounts, ix.Data, uint32(ix.StackHeight))
		}
		groups[i] = parsedInstructionGroup{Index: group.Index, Instructions: instructions}
	}
	return groups, nil
}

// renderInnerInstructions converts replay's inner-instruction shape into
// the typed payload clients expect:
//   - data: base58 (not base64)
//   - stackHeight: nil when not tracked, *uint32 when known
func renderInnerInstructions(lists []replay.InnerInstructionsList) []InnerInstructionGroup {
	if len(lists) == 0 {
		return []InnerInstructionGroup{}
	}
	out := make([]InnerInstructionGroup, 0, len(lists))
	for _, l := range lists {
		instrs := make([]InnerInstruction, 0, len(l.Instructions))
		for _, ix := range l.Instructions {
			accts := make([]uint16, len(ix.Accounts))
			for i, index := range ix.Accounts {
				accts[i] = uint16(index)
			}
			entry := InnerInstruction{
				ProgramIdIndex: ix.ProgramIdIndex,
				Accounts:       accts,
				Data:           base58.Encode(ix.Data),
			}
			if ix.StackHeight > 0 {
				h := uint32(ix.StackHeight)
				entry.StackHeight = &h
			}
			instrs = append(instrs, entry)
		}
		out = append(out, InnerInstructionGroup{
			Index:        l.Index,
			Instructions: instrs,
		})
	}
	return out
}

// loadedAddressesFromTx splits the ALT-resolved keys into writable and
// readonly groups using solana-go's post-resolve ordering:
//
//	[static] + [writable from each lookup, in order] + [readonly from each lookup, in order]
//
// Returns an empty payload (rather than nil) for legacy or no-lookup txs
// to keep the response shape stable for clients.
func loadedAddressesFromTx(tx *solana.Transaction) *LoadedAddressesPayload {
	out := &LoadedAddressesPayload{Readonly: []string{}, Writable: []string{}}
	if tx.Message.GetVersion() != solana.MessageVersionV0 || tx.Message.AddressTableLookups.NumLookups() == 0 {
		return out
	}

	totalLookups := tx.Message.AddressTableLookups.NumLookups()
	writableCount := tx.Message.AddressTableLookups.NumWritableLookups()
	if len(tx.Message.AccountKeys) < totalLookups {
		return out // not yet resolved; return empty rather than panic
	}

	staticEnd := len(tx.Message.AccountKeys) - totalLookups
	writableEnd := staticEnd + writableCount

	for i := staticEnd; i < writableEnd; i++ {
		out.Writable = append(out.Writable, tx.Message.AccountKeys[i].String())
	}
	for i := writableEnd; i < len(tx.Message.AccountKeys); i++ {
		out.Readonly = append(out.Readonly, tx.Message.AccountKeys[i].String())
	}
	return out
}
