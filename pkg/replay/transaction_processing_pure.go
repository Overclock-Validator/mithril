package replay

import (
	"errors"
	"math"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/arena"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/fees"
	"github.com/Overclock-Validator/mithril/pkg/metrics"
	"github.com/Overclock-Validator/mithril/pkg/migration"
	"github.com/Overclock-Validator/mithril/pkg/rent"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
)

func overrideFor(overrides map[solana.PublicKey]*accounts.Account, tx *solana.Transaction) (*accounts.Account, bool) {
	if len(overrides) == 0 || len(tx.Message.AccountKeys) == 0 {
		return nil, false
	}
	acct, ok := overrides[tx.Message.AccountKeys[0]]
	return acct, ok
}

// LoadAndExecuteTransactionInput contains all the input state needed for pure transaction processing
type LoadAndExecuteTransactionInput struct {
	// SlotCtx provides access to accounts and slot state (used read-only)
	SlotCtx *sealevel.SlotCtx
	// Transaction is the transaction to process
	Transaction *solana.Transaction
	// Arena for borrowed accounts (optional)
	Arena *arena.Arena[sealevel.BorrowedAccount]
	// TxMeta is the on-chain transaction metadata (optional, used for fee calculation)
	TxMeta *rpc.TransactionMeta
	// IsSimulation marks an RPC simulation. It executes as Speculative with
	// PrivateParameters, so it shares the early-execution rules for publishing
	// nothing. Beyond that it only shapes what is reported: account snapshots
	// for the response, and read-only accounts returned as loaded.
	IsSimulation bool
	// Speculative and PrivateParameters set the ExecutionCtx fields (see there).
	SpeculativeCancel *atomic.Bool
	Speculative       bool
	PrivateParameters bool
	// PrivateAccounts gives the execution deep copies of every loaded account
	// instead of shared committed objects (diagnostic).
	PrivateAccounts bool
	// PrivatePrograms sets ExecutionCtx.PrivatePrograms (diagnostic).
	PrivatePrograms bool
	// AccountOverrides replaces the bank's state of these accounts for this
	// execution (an early execution's predicted state): the fee-payer check,
	// the account loaders and execution all read them, never slot state.
	// Overrides are treated as shared: a write clones them, so the caller's
	// objects stay unchanged.
	AccountOverrides map[solana.PublicKey]*accounts.Account
	// RecordInnerInstructions enables CPI recording. The simulate handler
	// sets this when the RPC request asks for innerInstructions.
	RecordInnerInstructions bool
	// LeanResult skips response-only result materialization. Validator replay
	// and block production consume ExecCtx and FeeInfo directly. ADH-disabled
	// banks also skip writable-account result materialization; RPC simulation
	// leaves this false to retain the rich result.
	LeanResult bool
	// SkipTimingMetrics omits the detailed transaction and instruction-dispatch
	// timings for leader execution. Replay retains them unless SkipPhaseTimers
	// is set; program-specific instrumentation is independent.
	SkipTimingMetrics bool
	// TimingRecorder is owned by the calling worker, never retained in a result.
	TimingRecorder *metrics.TransactionTimings
	// CapturePreBalances retains pre-fee balances in lean mode. Rich mode
	// always captures them for RPC compatibility.
	CapturePreBalances bool
	// CapturePreAccounts snapshots every transaction account before fee
	// deduction, as simulation does, for RPC capture of token balances.
	CapturePreAccounts bool

	// RecordLogs retains execution logs in lean mode. Rich mode always records
	// them for RPC compatibility.
	RecordLogs       bool
	boundedMetadata  bool
	subscriptionLogs bool
}

// LoadAndExecuteTransaction is a pure function that loads and executes a transaction.
// It takes all required state as input and returns all state changes as output without
// modifying the input SlotCtx. This function can be used for both actual execution
// and simulation.
// sanitizeFailureOutput returns the canonical SanitizeFailure response.
// InstructionError is left nil so the RPC renderer falls back to
// ErrorType.String() and emits Agave-format "SanitizeFailure".
func sanitizeFailureOutput() LoadAndExecuteTransactionOutput {
	return LoadAndExecuteTransactionOutput{
		ProcessingResult: TransactionProcessingResult{
			TransactionError: &TransactionError{
				ErrorType: TransactionErrorSanitizeFailure,
			},
		},
	}
}

func feePayerTransactionError(err error) (TransactionErrorType, *uint8) {
	errType := TransactionErrorInsufficientFundsForFee
	var accountIndex *uint8
	switch {
	case errors.Is(err, fees.ErrFeePayerNotFound):
		errType = TransactionErrorAccountNotFound
	case errors.Is(err, fees.ErrInvalidAccountForFee):
		errType = TransactionErrorInvalidAccountForFee
	case errors.Is(err, fees.ErrInsufficientFundsForRent):
		errType = TransactionErrorInsufficientFundsForRent
		zero := uint8(0)
		accountIndex = &zero
	}
	return errType, accountIndex
}

// feeOnlyRollbackAccountsDataSize reproduces the pre-amendment SIMD-0186
// accounting for a fees-only transaction: the raw data lengths of the
// rollback fee payer and, for a distinct durable nonce, the nonce account.
func feeOnlyRollbackAccountsDataSize(slotCtx *sealevel.SlotCtx, tx *solana.Transaction, instrs []sealevel.Instruction, overrides map[solana.PublicKey]*accounts.Account) uint32 {
	if slotCtx == nil || tx == nil || len(tx.Message.AccountKeys) == 0 {
		return 0
	}

	load := func(key solana.PublicKey) *accounts.Account {
		acct, err := sharedAccount(slotCtx, overrides, key)
		if err == nil {
			return acct
		}
		if slotCtx.UnrootedRead == nil && slotCtx.AccountsDb == nil {
			return nil
		}
		acct, _ = slotCtx.GetAccountFromAccountsDb(key)
		return acct
	}

	var total uint64
	add := func(acct *accounts.Account) {
		if acct == nil {
			return
		}
		total += uint64(len(acct.Data))
		if total > math.MaxUint32 {
			total = math.MaxUint32
		}
	}

	payerKey := tx.Message.AccountKeys[0]
	add(load(payerKey))
	if sealevel.IsRecentBlockhashTransaction(tx, slotCtx) || len(instrs) == 0 || !sealevel.IsNonceInstr(instrs[0]) {
		return uint32(total)
	}
	nonceKey := instrs[0].Accounts[0].Pubkey
	if nonceKey != payerKey {
		add(load(nonceKey))
	}
	return uint32(total)
}

func LoadAndExecuteTransaction(input LoadAndExecuteTransactionInput) LoadAndExecuteTransactionOutput {
	return loadAndExecuteTransaction(input, nil)
}

func loadAndExecuteTransaction(input LoadAndExecuteTransactionInput, prepared *PreparedTransaction) LoadAndExecuteTransactionOutput {
	tx := input.Transaction
	slotCtx := input.SlotCtx

	if input.Arena != nil {
		input.Arena.Reset()
	}

	var instrs []sealevel.Instruction
	var instructionAcctsPerInstr [][]sealevel.InstructionAccount
	var txAcctMetas []*solana.AccountMeta
	var computeBudgetLimits *sealevel.ComputeBudgetLimits
	var err error
	start := metrics.StartTiming(false)
	if prepared != nil {
		instrs, instructionAcctsPerInstr, txAcctMetas = prepared.instrs, prepared.instructionAccts, prepared.accountMetas
		computeBudgetLimits = prepared.limits
	} else {
		if tx == nil || slotCtx == nil || slotCtx.Features == nil {
			return sanitizeFailureOutput()
		}

		// Match Agave's Bank verification order: once a transaction has decoded as
		// v1, the feature gate is checked before structural sanitization.
		if tx.Message.GetVersion() == solana.MessageVersionV1 && !slotCtx.Features.IsActive(features.EnableTxV1) {
			return LoadAndExecuteTransactionOutput{
				ProcessingResult: TransactionProcessingResult{
					TransactionError: &TransactionError{
						ErrorType:        TransactionErrorUnsupportedVersion,
						InstructionError: TxErrUnsupportedVersion,
					},
				},
			}
		}
		// Reject malformed transactions before account-indexed code can observe
		// them. The helper also handles Mithril's already-resolved v0 messages.
		if err := txverify.SanitizeTransaction(tx); err != nil {
			return sanitizeFailureOutput()
		}
		// Mirror block-replay's StaticInstructionLimit cap so pre-activation
		// clusters fail mid-execution like Agave instead of SanitizeFailure.
		if slotCtx.Features.IsActive(features.StaticInstructionLimit) &&
			len(tx.Message.Instructions) > maxInstrTraceCapacity {
			return sanitizeFailureOutput()
		}

		// Parse instructions and account metas
		start = metrics.StartTiming(!input.SkipTimingMetrics)
		instrs, instructionAcctsPerInstr, txAcctMetas, err = instrsAndAcctMetasFromTx(tx, slotCtx.Features)
		if err != nil {
			return LoadAndExecuteTransactionOutput{
				ProcessingResult: TransactionProcessingResult{
					TransactionError: &TransactionError{
						ErrorType:        TransactionErrorSanitizeFailure,
						InstructionError: err,
					},
				},
			}
		}
		input.TimingRecorder.AddTimingSince(metrics.TransactionInstructionsAndAccountMetasFromTx, start)

		// Compute budget limits
		start = metrics.StartTiming(!input.SkipTimingMetrics)
		computeBudgetLimits, err = sealevel.ComputeBudgetLimitsForTransaction(tx, instrs, slotCtx.Features)
		if err != nil {
			txErr := &TransactionError{
				ErrorType:        TransactionErrorInstructionError,
				InstructionError: err,
			}
			if errors.Is(err, sealevel.TxErrInvalidLoadedAccountsDataSizeLimit) {
				txErr.ErrorType = TransactionErrorInvalidLoadedAccountsDataSizeLimit
			}
			return LoadAndExecuteTransactionOutput{
				ProcessingResult: TransactionProcessingResult{
					TransactionError: txErr,
				},
				Instrs: instrs,
			}
		}
		input.TimingRecorder.AddTimingSince(metrics.TransactionComputeBudgetExecutionInstructions, start)

	}

	// Validate transaction age
	if !sealevel.IsTransactionAgeValid(tx, instrs, slotCtx) {
		return LoadAndExecuteTransactionOutput{
			ProcessingResult: TransactionProcessingResult{
				TransactionError: &TransactionError{
					ErrorType: TransactionErrorBlockhashNotFound,
				},
			},
			Instrs:              instrs,
			ComputeBudgetLimits: computeBudgetLimits,
		}
	}

	// Match Agave's loader ordering: validate the fee payer before loading any
	// other transaction account. This matters for error precedence and is
	// especially visible for V1, whose omitted loaded-data limit defaults to
	// zero. Deduction still occurs on the transaction-local clone below so this
	// function remains side-effect free.
	var validatedFeeInfo *fees.TxFeeInfo
	var payerErr error
	if payer, ok := overrideFor(input.AccountOverrides, tx); ok {
		validatedFeeInfo, payerErr = fees.ValidateTransactionFeePayerAccount(slotCtx, tx, instrs, computeBudgetLimits, payer)
	} else {
		validatedFeeInfo, payerErr = fees.ValidateTransactionFeePayer(slotCtx, tx, instrs, computeBudgetLimits)
	}
	if payerErr != nil {
		errType, accountIndex := feePayerTransactionError(payerErr)
		isNoOp := slotCtx.Features.IsActive(features.RelaxFeePayerConstraint) &&
			sealevel.IsRecentBlockhashTransaction(tx, slotCtx)
		out := LoadAndExecuteTransactionOutput{
			ProcessingResult: TransactionProcessingResult{
				TransactionError: &TransactionError{
					ErrorType:        errType,
					InstructionError: payerErr,
					AccountIndex:     accountIndex,
				},
			},
			Instrs:              instrs,
			ComputeBudgetLimits: computeBudgetLimits,
			FeeInfo:             validatedFeeInfo,
			ProcessedAsNoOp:     isNoOp,
		}
		if isNoOp {
			// SIMD-0290 no-ops pay no fee but reserve their maximum requested
			// compute and loaded-data budgets, preventing cheap block stuffing.
			out.FeeInfo = &fees.TxFeeInfo{}
			out.LoadedAccountsDataSize = computeBudgetLimits.LoadedAccountBytes
		}
		return out
	}

	// Load and validate accounts
	start = metrics.StartTiming(!input.SkipTimingMetrics)
	instructionsSysvarIdx := instructionsSysvarAccountIndex(tx)
	var instrsAcct *accounts.Account
	if instructionsSysvarIdx >= 0 {
		// Keep a nil account on offset overflow. The account loader detects it
		// when it reaches the sysvar key so its partial loaded-data-size matches
		// Agave's fee-only accounting order.
		instrsAcct, _ = sealevel.MakeInstructionsSysvarAccount(instrs)
	}
	var transactionAccts *sealevel.TransactionAccounts
	var loadedAccountsDataSize uint32

	if slotCtx.Features.IsActive(features.FormalizeLoadedTransactionDataSize) {
		transactionAccts, txAcctMetas, loadedAccountsDataSize, err = loadAndValidateTxAcctsSimd186(slotCtx, txAcctMetas, tx, instrs, instrsAcct, computeBudgetLimits.LoadedAccountBytes, input.AccountOverrides)
	} else {
		transactionAccts, txAcctMetas, loadedAccountsDataSize, err = loadAndValidateTxAccts(slotCtx, txAcctMetas, tx, instrs, instrsAcct, computeBudgetLimits.LoadedAccountBytes, input.AccountOverrides)
	}
	if input.PrivateAccounts && transactionAccts != nil {
		for i, acct := range transactionAccts.Accounts {
			if transactionAccts.Shared[i] {
				transactionAccts.Accounts[i] = acct.Clone()
				transactionAccts.Shared[i] = false
			}
		}
	}

	// Base output fields for all paths after parsing
	baseFields := func(out *LoadAndExecuteTransactionOutput) {
		out.Instrs = instrs
		out.ComputeBudgetLimits = computeBudgetLimits
		out.LoadedAccountsDataSize = loadedAccountsDataSize
	}

	if err == TxErrMaxLoadedAccountsDataSizeExceeded || err == TxErrInvalidProgramForExecution || err == TxErrProgramAccountNotFound {
		if !slotCtx.Features.IsActive(features.DefineLtdsFeeOnlySemantics) {
			loadedAccountsDataSize = feeOnlyRollbackAccountsDataSize(slotCtx, tx, instrs, input.AccountOverrides)
		}
		errType := mapLoadErrorType(err)
		out := LoadAndExecuteTransactionOutput{
			ProcessingResult: TransactionProcessingResult{
				TransactionError: &TransactionError{
					ErrorType:        errType,
					InstructionError: err,
				},
			},
		}
		out.FeeInfo = validatedFeeInfo
		baseFields(&out)
		return out
	} else if err != nil {
		out := LoadAndExecuteTransactionOutput{
			ProcessingResult: TransactionProcessingResult{
				TransactionError: &TransactionError{
					ErrorType:        TransactionErrorAccountNotFound,
					InstructionError: err,
				},
			},
		}
		baseFields(&out)
		return out
	}
	input.TimingRecorder.AddTimingSince(metrics.TransactionAccountsFromTx, start)

	// Create execution context
	var logRecorder *sealevel.LogRecorder
	var logger sealevel.Logger = discardLogger{}
	if !input.LeanResult || input.RecordLogs || input.subscriptionLogs {
		if input.boundedMetadata || (input.subscriptionLogs && input.LeanResult && !input.RecordLogs) {
			logRecorder = sealevel.NewBoundedLogRecorder()
		} else {
			logRecorder = new(sealevel.LogRecorder)
		}
		logger = logRecorder
	}
	execCtx := newExecCtx(slotCtx, transactionAccts, computeBudgetLimits, logger)
	execCtx.SkipStableLogs = logRecorder == nil
	execCtx.TransactionContext.AllInstructions = instrs
	execCtx.TransactionContext.Signature = tx.Signatures[0]
	execCtx.TransactionContext.BorrowedAccountArena = input.Arena
	execCtx.Speculative = input.Speculative || input.IsSimulation
	if input.Speculative {
		execCtx.SpeculativeCancel = input.SpeculativeCancel
	}
	execCtx.PrivateParameters = input.PrivateParameters || input.IsSimulation
	execCtx.TransactionContext.Accounts.NoPooledBuffers = slotCtx.PrivateReplay || input.IsSimulation
	execCtx.PrivatePrograms = input.PrivatePrograms
	execCtx.SkipTimingMetrics = input.SkipTimingMetrics
	execCtx.TimingRecorder = input.TimingRecorder
	defer func() { execCtx.TimingRecorder = nil }()
	execCtx.RecordInnerInstructions = input.RecordInnerInstructions
	if input.RecordInnerInstructions && input.boundedMetadata {
		execCtx.EnableBoundedInnerInstructions()
	}

	// Capture pre-balance lamports (before fee deduction)
	var preBalances []uint64
	if !input.LeanResult || input.CapturePreBalances {
		preBalances = make([]uint64, len(tx.Message.AccountKeys))
		for i := range tx.Message.AccountKeys {
			acct := execCtx.TransactionContext.Accounts.Accounts[i]
			preBalances[i] = acct.Lamports
		}
	}

	// Snapshot accounts so the simulate response can decode pre-state
	// token balances. Cloning is required because execution mutates
	// transactionAccts in place. Only the simulate handler reads this;
	// block-replay callers leave it nil and ignore.
	var preAccountSnapshots []*accounts.Account
	if input.IsSimulation || input.CapturePreAccounts {
		preAccountSnapshots = make([]*accounts.Account, len(execCtx.TransactionContext.Accounts.Accounts))
		for i, acct := range execCtx.TransactionContext.Accounts.Accounts {
			if acct == nil {
				continue
			}
			preAccountSnapshots[i] = acct.Clone()
		}
	}

	// Calculate and deduct fees. RentForSlot supplies the exemption
	// minimum so a rent-exempt payer is rejected before instructions run.
	start = metrics.StartTiming(!input.SkipTimingMetrics)
	txFeeInfo, _, err := fees.CalculateAndDeductTxFees(tx, input.TxMeta, instrs, &execCtx.TransactionContext.Accounts, computeBudgetLimits, slotCtx.Features, fees.RentForSlot(slotCtx), input.IsSimulation)
	if err != nil {
		errType, accountIndex := feePayerTransactionError(err)
		out := LoadAndExecuteTransactionOutput{
			ProcessingResult: TransactionProcessingResult{
				TransactionError: &TransactionError{
					ErrorType:        errType,
					InstructionError: err,
					AccountIndex:     accountIndex,
				},
			},
			ExecCtx:             execCtx,
			PreBalances:         preBalances,
			PreAccountSnapshots: preAccountSnapshots,
			FeeInfo:             txFeeInfo,
		}
		baseFields(&out)
		return out
	}
	input.TimingRecorder.AddTimingSince(metrics.TransactionCalcAndDeductFees, start)

	// Read rent sysvar
	start = metrics.StartTiming(!input.SkipTimingMetrics)
	rentSysvar, err := sealevel.ReadRentSysvar(execCtx)
	if err != nil {
		// Rent sysvar unreadable; return cleanly so the RPC worker
		// doesn't crash on local-state corruption.
		return LoadAndExecuteTransactionOutput{
			ProcessingResult: TransactionProcessingResult{
				TransactionError: &TransactionError{
					ErrorType:        TransactionErrorAccountNotFound,
					InstructionError: err,
				},
			},
			Instrs:              instrs,
			ComputeBudgetLimits: computeBudgetLimits,
		}
	}
	input.TimingRecorder.AddTimingSince(metrics.TransactionReadRentSysvar, start)

	// Set rent-exempt rent epoch max and compute pre-tx rent states
	start = metrics.StartTiming(!input.SkipTimingMetrics)
	rent.MaybeSetRentExemptRentEpochMax(slotCtx, &rentSysvar, &execCtx.Features, &execCtx.TransactionContext.Accounts, input.IsSimulation)
	preTxRentStates := rent.NewRentStateInfo(&rentSysvar, execCtx.TransactionContext, &execCtx.Features)
	input.TimingRecorder.AddTimingSince(metrics.TransactionPreTxRentStates, start)

	// Execute all instructions
	var instrErr error
	var currentInstrIdx uint8
	start = metrics.StartTiming(!input.SkipTimingMetrics)
	if use := hintUseOf(slotCtx); use != nil && use.knownFailure(tx) {
		// This node recorded that the transaction failed. Its only effects are
		// the fee and a nonce advance, applied by the failure path below, so
		// none of its instructions run.
		instrErr = sealevel.InstrErrProgramFailedToComplete
		use.skipped.Add(1)
	}
	for instrIdx, instr := range tx.Message.Instructions {
		if instrErr != nil {
			break
		}
		currentInstrIdx = uint8(instrIdx)
		execCtx.SetCurrentTopLevelInstr(uint8(instrIdx))
		if instructionsSysvarIdx >= 0 {
			ixStart := metrics.StartTiming(!input.SkipTimingMetrics)
			err = fixupInstructionsSysvarAcct(execCtx, instructionsSysvarIdx, uint16(instrIdx))
			if err != nil {
				instrErr = err
				break
			}
			input.TimingRecorder.AddTimingSince(metrics.TransactionFixupInstructionsSysvarAccount, ixStart)
		}

		instructionAccts := instructionAcctsPerInstr[instrIdx]

		programId := tx.Message.AccountKeys[instr.ProgramIDIndex]
		migratingCus, isMigrating := migration.IsMigratingProgramAndGetCUs(programId)
		if isMigrating {
			err = execCtx.ComputeMeter.Consume(migratingCus)
			if err != nil {
				instrErr = err
				break
			}
			execCtx.ComputeMeter.Disable()
		}

		programIndices := [1]uint64{uint64(instr.ProgramIDIndex)}
		err = execCtx.ProcessInstruction(instr.Data, instructionAccts, programIndices[:])
		if err == nil {
			if isMigrating {
				execCtx.ComputeMeter.Enable()
			}
		} else {
			instrErr = err
			if depTraceDir != "" {
				depTraceFailedPrefix(tx, instructionAcctsPerInstr, instrIdx)
			}
			break
		}
	}
	input.TimingRecorder.AddTimingSince(metrics.TransactionIxLoop, start)

	// Check rent state transitions
	start = metrics.StartTiming(!input.SkipTimingMetrics)
	postTxRentStates := rent.NewRentStateInfo(&rentSysvar, execCtx.TransactionContext, &execCtx.Features)
	rentStateErr := rent.VerifyRentStateChanges(preTxRentStates, postTxRentStates, execCtx.TransactionContext)
	input.TimingRecorder.AddTimingSince(metrics.TransactionPostTxRentStates, start)

	// If there was an error, return failed transaction result
	if instrErr != nil || rentStateErr != nil {
		var relevantErr error
		var errType TransactionErrorType
		var instructionIndex *uint8
		var accountIndex *uint8
		if instrErr != nil {
			relevantErr = instrErr
			errType = TransactionErrorInstructionError
			idx := currentInstrIdx
			instructionIndex = &idx
		} else {
			relevantErr = rentStateErr
			errType = TransactionErrorInsufficientFundsForRent
			var transitionErr *rent.RentStateTransitionError
			if errors.As(rentStateErr, &transitionErr) {
				idx := transitionErr.AccountIndex
				accountIndex = &idx
			}
		}

		out := LoadAndExecuteTransactionOutput{
			ProcessingResult: TransactionProcessingResult{
				TransactionError: &TransactionError{
					ErrorType:        errType,
					InstructionIndex: instructionIndex,
					InstructionError: relevantErr,
					AccountIndex:     accountIndex,
				},
			},
			ExecCtx:             execCtx,
			PreBalances:         preBalances,
			PreAccountSnapshots: preAccountSnapshots,
			FeeInfo:             txFeeInfo,
		}
		baseFields(&out)
		return out
	}

	// ADH-disabled validator replay commits directly from the transaction
	// context's touched accounts. It does not consume the response-shaped
	// writable slice/set, so avoid materializing either on this hot path.
	// ApplySuccessfulTransaction and ProcessTransaction re-derive effective
	// writability from AcctMetas only for vote/stake cache bookkeeping, which
	// must retain the legacy all-writable semantics.
	if input.LeanResult && accountsDeltaHashRemoved(slotCtx) {
		return LoadAndExecuteTransactionOutput{
			ExecCtx:                execCtx,
			PreBalances:            preBalances,
			PreAccountSnapshots:    preAccountSnapshots,
			FeeInfo:                txFeeInfo,
			Instrs:                 instrs,
			ComputeBudgetLimits:    computeBudgetLimits,
			LoadedAccountsDataSize: loadedAccountsDataSize,
		}
	}

	// Rich results and legacy ADH-enabled lean results still need the complete
	// writable account list.
	writablePubkeys := make([]solana.PublicKey, 0, len(txAcctMetas))
	writablePubkeySet := make(map[solana.PublicKey]struct{}, len(txAcctMetas))
	for _, txAcctMeta := range txAcctMetas {
		if isWritable(txAcctMeta, &execCtx.Features) {
			if _, exists := writablePubkeySet[txAcctMeta.PublicKey]; exists {
				continue
			}
			writablePubkeys = append(writablePubkeys, txAcctMeta.PublicKey)
			writablePubkeySet[txAcctMeta.PublicKey] = struct{}{}
		}
	}

	// Add payer to writable sets
	payerAcct := execCtx.TransactionContext.Accounts.Accounts[0]
	if _, exists := writablePubkeySet[payerAcct.Key]; !exists {
		writablePubkeys = append(writablePubkeys, payerAcct.Key)
		writablePubkeySet[payerAcct.Key] = struct{}{}
	}

	// Replay and block production commit directly from ExecCtx. Avoid building
	// response-only account copies and nested processed-transaction structures.
	if input.LeanResult {
		return LoadAndExecuteTransactionOutput{
			ExecutionResult: &TransactionExecutionResult{
				WritableAccounts:   writablePubkeys,
				WritableAccountSet: writablePubkeySet,
			},
			ExecCtx:                execCtx,
			PreBalances:            preBalances,
			PreAccountSnapshots:    preAccountSnapshots,
			FeeInfo:                txFeeInfo,
			Instrs:                 instrs,
			ComputeBudgetLimits:    computeBudgetLimits,
			LoadedAccountsDataSize: loadedAccountsDataSize,
		}
	}

	// Collect modified accounts for simulation output
	accountUpdates := collectAccountUpdates(execCtx)

	// Collect modified vote accounts
	modifiedVoteAccounts := make(map[solana.PublicKey]*sealevel.VoteStateVersions)
	for pk, voteState := range execCtx.ModifiedVoteStates {
		modifiedVoteAccounts[pk] = voteState
	}

	// Collect return data
	var returnData *TransactionReturnData
	programId, data := execCtx.TransactionContext.ReturnData()
	if len(data) > 0 {
		returnData = &TransactionReturnData{
			ProgramId: programId,
			Data:      data,
		}
	}

	// Calculate accounts data len delta
	var accountsDataLenDelta int64
	for idx, acct := range execCtx.TransactionContext.Accounts.Accounts {
		if execCtx.TransactionContext.Accounts.Touched[idx] {
			originalAcct := transactionAccts.Accounts[idx]
			accountsDataLenDelta += int64(len(acct.Data)) - int64(len(originalAcct.Data))
		}
	}

	// Build compute budget
	computeBudget := SVMTransactionExecutionBudget{
		ComputeUnitLimit:          uint64(computeBudgetLimits.ComputeUnitLimit),
		MaxInstructionStackDepth:  maxStackCapacity,
		MaxInstructionTraceLength: maxInstrTraceCapacity,
		Sha256MaxSlices:           cu.CUSha256MaxSlices,
		MaxCallDepth:              64,
		StackFrameSize:            4096,
		HeapSize:                  computeBudgetLimits.UpdatedHeapBytes,
	}

	// Build loaded transaction
	loadedTransaction := LoadedTransaction{
		Accounts:               convertToKeyedAccountSharedData(transactionAccts.Accounts),
		ProgramIndices:         []uint16{},
		FeeDetails:             *txFeeInfo,
		ComputeBudget:          computeBudget,
		LoadedAccountsDataSize: loadedAccountsDataSize,
	}

	// Build execution details
	executionDetails := TransactionExecutionDetails{
		Status:               nil,
		LogMessages:          logRecorder.Logs,
		InnerInstructions:    AssembleInnerInstructions(execCtx),
		ReturnData:           returnData,
		ExecutedUnits:        execCtx.ComputeMeter.Used(),
		AccountsDataLenDelta: accountsDataLenDelta,
	}

	// Build processed transaction
	processedTx := ProcessedTransaction{
		TransactionType: ProcessedTransactionTypeExecuted,
		Executed: &ExecutedTransaction{
			LoadedTransaction: loadedTransaction,
			ExecutionDetails:  executionDetails,
			ProgramsModified:  make(map[solana.PublicKey]bool),
		},
	}

	// Build execution result
	executionResult := &TransactionExecutionResult{
		AccountUpdates:        accountUpdates,
		WritableAccounts:      writablePubkeys,
		WritableAccountSet:    writablePubkeySet,
		ModifiedVoteAccounts:  modifiedVoteAccounts,
		ModifiedStakeAccounts: []solana.PublicKey{},
	}

	out := LoadAndExecuteTransactionOutput{
		ProcessingResult: TransactionProcessingResult{
			ProcessedTransaction: &processedTx,
		},
		ExecutionResult:     executionResult,
		ExecCtx:             execCtx,
		PreBalances:         preBalances,
		PreAccountSnapshots: preAccountSnapshots,
		FeeInfo:             txFeeInfo,
	}
	baseFields(&out)
	return out
}

// mapLoadErrorType maps account loading errors to TransactionErrorType
func mapLoadErrorType(err error) TransactionErrorType {
	switch err {
	case TxErrMaxLoadedAccountsDataSizeExceeded:
		return TransactionErrorMaxLoadedAccountsDataSizeExceeded
	case TxErrInvalidProgramForExecution:
		return TransactionErrorInvalidProgramForExecution
	case TxErrProgramAccountNotFound:
		return TransactionErrorProgramAccountNotFound
	default:
		return TransactionErrorAccountNotFound
	}
}

// AssembleInnerInstructions groups captured CPIs by top-level instruction.
// It returns nil when no CPIs were recorded. Simulation and optional replay
// metadata also use it after an instruction fails.
func AssembleInnerInstructions(execCtx *sealevel.ExecutionCtx) []InnerInstructionsList {
	if len(execCtx.InnerInstrs) == 0 {
		return nil
	}

	byTopLevel := make(map[uint8][]CompiledInstruction)
	order := make([]uint8, 0)
	for _, r := range execCtx.InnerInstrs {
		if _, seen := byTopLevel[r.TopLevelIdx]; !seen {
			order = append(order, r.TopLevelIdx)
		}
		byTopLevel[r.TopLevelIdx] = append(byTopLevel[r.TopLevelIdx], CompiledInstruction{
			ProgramIdIndex: r.ProgramIdIndex,
			Accounts:       append([]uint8{}, r.Accounts...),
			Data:           append([]byte{}, r.Data...),
			StackHeight:    r.StackHeight,
		})
	}

	result := make([]InnerInstructionsList, 0, len(order))
	for _, idx := range order {
		result = append(result, InnerInstructionsList{
			Index:        idx,
			Instructions: byTopLevel[idx],
		})
	}
	return result
}

// collectAccountUpdates collects all modified accounts from the execution context
func collectAccountUpdates(execCtx *sealevel.ExecutionCtx) []AccountUpdate {
	updates := make([]AccountUpdate, 0)

	for idx, newAcctState := range execCtx.TransactionContext.Accounts.Accounts {
		if execCtx.TransactionContext.Accounts.Touched[idx] {
			acct := *newAcctState
			if acct.Lamports == 0 {
				acct = accounts.Account{Key: acct.Key, RentEpoch: math.MaxUint64}
			}

			updates = append(updates, AccountUpdate{
				Pubkey:  acct.Key,
				Account: acct,
			})
		}
	}

	return updates
}

// convertToKeyedAccountSharedData converts accounts to KeyedAccountSharedData
func convertToKeyedAccountSharedData(accts []*accounts.Account) []KeyedAccountSharedData {
	result := make([]KeyedAccountSharedData, len(accts))
	for i, acct := range accts {
		result[i] = KeyedAccountSharedData{
			Pubkey:      acct.Key,
			AccountData: accountToSharedData(acct),
		}
	}
	return result
}

// accountToSharedData converts an Account to AccountSharedData
func accountToSharedData(acct *accounts.Account) AccountSharedData {
	data := make([]byte, len(acct.Data))
	copy(data, acct.Data)
	return AccountSharedData{
		Lamports:   acct.Lamports,
		Data:       data,
		Owner:      acct.Owner,
		Executable: acct.Executable,
		RentEpoch:  acct.RentEpoch,
	}
}
