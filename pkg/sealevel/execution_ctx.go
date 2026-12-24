package sealevel

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/arena"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/metrics"
	"github.com/Overclock-Validator/mithril/pkg/spinlock"
	"github.com/gagliardetto/solana-go"
)

type ExecutionCtx struct {
	// TimingRecorder is owned by the executing worker; it is cleared before results escape.
	TimingRecorder *metrics.TransactionTimings
	// SkipTimingMetrics disables instruction-dispatch timing collection for
	// leader execution; it never changes instruction validation or CU charging.
	SkipTimingMetrics bool
	// SkipStableLogs avoids formatting messages when the caller discards logs.
	SkipStableLogs bool
	// vmFailure is the VM's own description of the fault that ended the
	// program now returning, for its failure log line; empty otherwise.
	vmFailure                string
	Log                      Logger
	Accounts                 accounts.Accounts
	TransactionContext       *TransactionCtx
	Features                 features.Features
	ComputeMeter             cu.ComputeMeter
	Blockhash                [32]byte
	PrevLamportsPerSignature uint64
	SlotCtx                  *SlotCtx
	ModifiedVoteStates       map[solana.PublicKey]*VoteStateVersions
	// Speculative marks an execution that publishes nothing: an early
	// execution whose result may be discarded, or an RPC simulation. It never
	// inserts into or removes from the shared program cache; its program cache
	// misses compile a private entry. This is the only such mode the runtime
	// knows; callers that differ in what they report do so outside it.
	Speculative bool
	// SpeculativeCancel is private to an attempt already rejected by replay.
	SpeculativeCancel *atomic.Bool
	// PrivateParameters serializes instruction parameters into heap buffers
	// instead of the bank's parameter arena.
	PrivateParameters bool
	// PrivatePrograms makes every program load bypass the shared program cache
	// (diagnostic).
	PrivatePrograms bool

	// RecordInnerInstructions enables capture of CPI instructions into
	// InnerInstrs. Off by default; the simulate handler enables it when
	// the caller requests innerInstructions in the RPC response.
	RecordInnerInstructions bool
	currentTopLevelInstrIdx uint8
	InnerInstrs             []RecordedInnerInstr
	// InnerInstructionsCaptureError marks an unavailable optional capture,
	// independently of the instruction's execution result.
	InnerInstructionsCaptureError error
	boundedInnerInstructions      bool
	innerInstructionBytes         int

	serializedAccountMetadataStack [][]serializedAcctMetadata
}

// RecordedInnerInstr is a CPI invocation captured during execution.
// Replay-layer code groups records by TopLevelIdx into the response shape.
type RecordedInnerInstr struct {
	TopLevelIdx    uint8
	StackHeight    uint8
	ProgramIdIndex uint8
	Accounts       []uint8
	Data           []byte
}

// SetCurrentTopLevelInstr is called by the replay loop before dispatching
// each top-level instruction so subsequent CPI captures know which entry
// in the response's innerInstructions array to belong to.
func (execCtx *ExecutionCtx) SetCurrentTopLevelInstr(idx uint8) {
	execCtx.currentTopLevelInstrIdx = idx
}

type SlotBank struct {
	PreviousSlot uint64
	BanksHash    [32]byte
}

// AccountReader is an optional slot-scoped read source that shadows AccountsDb.
// When set (rooted-durable mode), GetAccountFromAccountsDb resolves through it so
// execution sees confirmed-but-unrooted account versions, not rooted-only durable.
type AccountReader interface {
	GetAccount(slot uint64, pubkey solana.PublicKey) (*accounts.Account, error)
}

type SlotCtx struct {
	Accounts        accounts.Accounts
	ParentAccts     accounts.Accounts
	AccountsDb      *accountsdb.AccountsDb
	UnrootedRead    AccountReader // nil in legacy mode; shadows AccountsDb reads when set
	FeeRateGovernor *FeeRateGovernor
	Slot            uint64
	ParentSlot      uint64
	Epoch           uint64
	AcctMapsMu      *sync.Mutex // AcctMapsMu protects the next 2 maps
	ModifiedAccts   map[solana.PublicKey]bool
	WritableAccts   map[solana.PublicKey]bool
	NumSignatures   uint64 // signatures processed in this bank (resets for every child bank)
	Blockhash       [32]byte
	LastBlockhash   [32]byte
	SlotBank        SlotBank
	Features        *features.Features
	VoteTimestampMu *sync.Mutex
	// VoteTimestampsMu protects VoteTimestamps
	VoteTimestamps            map[solana.PublicKey]BlockTimestamp
	VoteAccts                 map[solana.PublicKey]uint64
	TotalEpochStake           uint64
	FinalBankhash             []byte
	AcctsLtHash               *lthash.LtHash
	PrehashedLtDeltas         map[*accounts.Account]*lthash.LtHash
	PrehashedBaseDelta        *lthash.LtHash
	PrehashedSkip             map[*accounts.Account]struct{}
	PrehashedVotePublished    map[*accounts.Account]*accounts.Account
	EpochsAcctHash            []byte
	Replay                    bool
	LamportsBurnt             uint64
	RPCSupplyUncertain        bool
	TotalComputeUnitsConsumed uint64
	EahWorkaroundBankhash     []byte
	HasEahWorkaround          bool
	LatestEvictedBlockhash    [32]byte

	SerializedParameterArena *arena.Arena[byte]
	bankSysvars              atomic.Pointer[BankSysvars]

	TraceCtx context.Context

	// ParentReadHook, when set, is told every key this context reads from the
	// parent bank directly, that is, not through Accounts (bank sysvar
	// snapshots excluded). Diagnostic: an early execution's sealed context
	// uses it to show that such reads were also seen by its recording view.
	// Never copied to a derived context.
	ParentReadHook func(solana.PublicKey)

	// Speculative execution support (streaming replay and local production). A bank executed before
	// its block is complete must not publish to process-global state until
	// the block is accepted, so a discard leaves nothing behind.
	//
	// DeferVoteCachePublication buffers vote-cache puts/deletes and stake-index
	// discoveries in bank-owned pending maps (protected by PendingVoteCacheMu).
	// Ordered replay acceptance publishes them together; discarded banks cannot
	// affect global execution state or another bank at the same slot.
	DeferVoteCachePublication bool
	// PrivateReplay marks a bank replayed on the side from an earlier
	// checkpoint (see block.Block.PrivateReplay): it publishes nothing.
	PrivateReplay bool
	// ReplayHints is owned by package replay: a recorder while the node
	// replays a block, the block's stored hints during a private replay.
	ReplayHints             any
	PendingVoteCacheMu      sync.Mutex
	PendingVoteCache        map[solana.PublicKey]*VoteStateVersions
	PendingVoteCacheDeletes map[solana.PublicKey]struct{}
	PendingStakePubkeys     map[solana.PublicKey]struct{}
	VoteStakeDirty          bool
	// TrackProgramCacheAdds records every program-cache insertion made while
	// executing this bank so a discarded bank can evict them again (eviction
	// only forces a reload from account data, so it is always safe).
	TrackProgramCacheAdds bool
	ProgramCacheAddsMu    sync.Mutex
	ProgramCacheAdds      []solana.PublicKey
}

// RecordProgramCacheAdd notes a program-cache insertion for later undo when
// TrackProgramCacheAdds is set.
func (slotCtx *SlotCtx) RecordProgramCacheAdd(key solana.PublicKey) {
	if slotCtx == nil || !slotCtx.TrackProgramCacheAdds {
		return
	}
	slotCtx.ProgramCacheAddsMu.Lock()
	slotCtx.ProgramCacheAdds = append(slotCtx.ProgramCacheAdds, key)
	slotCtx.ProgramCacheAddsMu.Unlock()
}

// TakeProgramCacheAdds returns and clears the recorded program-cache
// insertions.
func (slotCtx *SlotCtx) TakeProgramCacheAdds() []solana.PublicKey {
	if slotCtx == nil {
		return nil
	}
	slotCtx.ProgramCacheAddsMu.Lock()
	defer slotCtx.ProgramCacheAddsMu.Unlock()
	adds := slotCtx.ProgramCacheAdds
	slotCtx.ProgramCacheAdds = nil
	return adds
}

// BankSysvars returns the immutable sysvar snapshot owned by this bank.
func (slotCtx *SlotCtx) BankSysvars() *BankSysvars {
	if slotCtx == nil {
		return nil
	}
	return slotCtx.bankSysvars.Load()
}

// PublishBankSysvars atomically installs a complete sysvar generation. Bank
// construction and finalization publish only while transaction readers are
// quiescent; the atomic pointer also makes completed SlotCtx reads race-free.
func (slotCtx *SlotCtx) PublishBankSysvars(snapshot *BankSysvars) error {
	if slotCtx == nil {
		return fmt.Errorf("cannot publish bank sysvars to nil slot context")
	}
	if snapshot == nil {
		return fmt.Errorf("cannot publish nil bank sysvars for slot %d", slotCtx.Slot)
	}
	if snapshot.Slot() != slotCtx.Slot {
		return fmt.Errorf("bank sysvar slot %d does not match slot context %d", snapshot.Slot(), slotCtx.Slot)
	}
	slotCtx.bankSysvars.Store(snapshot)
	return nil
}

func (execCtx *ExecutionCtx) PrepareInstruction(ix Instruction, signers []solana.PublicKey) ([]InstructionAccount, []uint64, error) {
	txCtx := execCtx.TransactionContext

	ixCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return nil, nil, err
	}

	dedupInstructionAccounts := make([]InstructionAccount, 0, len(ix.Accounts))
	duplicateIndices := make([]uint64, 0, len(ix.Accounts))

	for instructionAcctIndex, accountMeta := range ix.Accounts {
		indexInTx, err := txCtx.IndexOfAccount(accountMeta.Pubkey)
		if err != nil {
			return nil, nil, err
		}

		duplicateIndex := -1
		for index, instrAcct := range dedupInstructionAccounts {
			if instrAcct.IndexInTransaction == indexInTx {
				duplicateIndex = index
				break
			}
		}

		if duplicateIndex != -1 {
			duplicateIndices = append(duplicateIndices, uint64(duplicateIndex))
			if duplicateIndex > len(dedupInstructionAccounts)-1 {
				return nil, nil, InstrErrNotEnoughAccountKeys
			}
			dedupInstructionAccounts[duplicateIndex].IsSigner = dedupInstructionAccounts[duplicateIndex].IsSigner || accountMeta.IsSigner
			dedupInstructionAccounts[duplicateIndex].IsWritable = dedupInstructionAccounts[duplicateIndex].IsWritable || accountMeta.IsWritable
		} else {
			indexInCaller, err := ixCtx.IndexOfInstructionAccount(txCtx, accountMeta.Pubkey)
			if err != nil {
				return nil, nil, err // InstructionError::MissingAccount
			}
			duplicateIndices = append(duplicateIndices, uint64(len(dedupInstructionAccounts)))

			instrAcct := InstructionAccount{IndexInTransaction: indexInTx,
				IndexInCaller: indexInCaller,
				IndexInCallee: uint64(instructionAcctIndex),
				IsSigner:      accountMeta.IsSigner,
				IsWritable:    accountMeta.IsWritable}

			dedupInstructionAccounts = append(dedupInstructionAccounts, instrAcct)
		}
	}

	for _, instructionAcct := range dedupInstructionAccounts {
		borrowedAcct, err := ixCtx.BorrowInstructionAccount(txCtx, instructionAcct.IndexInCaller)
		if err != nil {
			return nil, nil, err
		}

		// "Read-only in caller cannot become writable in callee"
		if instructionAcct.IsWritable && !borrowedAcct.IsWritable() {
			return nil, nil, InstrErrPrivilegeEscalation
		}

		// "To be signed in the callee,
		// it must be either signed in the caller or by the program"
		presentInSigners := false
		for _, addr := range signers {
			if addr == borrowedAcct.Key() {
				presentInSigners = true
				break
			}
		}
		if instructionAcct.IsSigner && !(borrowedAcct.IsSigner() || presentInSigners) {
			return nil, nil, InstrErrPrivilegeEscalation
		}
		borrowedAcct.Drop()
	}

	var instructionAccounts []InstructionAccount
	if len(duplicateIndices) != 0 {
		instructionAccounts = make([]InstructionAccount, 0, len(duplicateIndices))
	}
	for _, duplicateIndex := range duplicateIndices {
		if duplicateIndex > uint64(len(dedupInstructionAccounts)-1) {
			return nil, nil, InstrErrNotEnoughAccountKeys
		}
		instrAcct := dedupInstructionAccounts[duplicateIndex]
		instructionAccounts = append(instructionAccounts, instrAcct)
	}

	// "Find and validate executables / program accounts"
	calleeProgramId := ix.ProgramId
	programAcctIdx, err := ixCtx.IndexOfInstructionAccount(txCtx, calleeProgramId)
	if err != nil {
		return nil, nil, err
	}

	borrowedProgramAcct, err := ixCtx.BorrowInstructionAccount(txCtx, programAcctIdx)
	if err != nil {
		return nil, nil, err
	}
	defer borrowedProgramAcct.Drop()

	if !borrowedProgramAcct.IsExecutable() {
		return nil, nil, InstrErrAccountNotExecutable
	}

	return instructionAccounts, []uint64{borrowedProgramAcct.IndexInTransaction}, nil
}

func (execCtx *ExecutionCtx) ProcessInstruction(instrData []byte, instructionAccts []InstructionAccount, programIndices []uint64) error {
	start := metrics.StartTiming(!execCtx.SkipTimingMetrics)
	nextInstrCtx, err := execCtx.TransactionContext.NextInstructionCtx()
	if err != nil {
		return err
	}
	execCtx.TimingRecorder.AddTimingSince(metrics.TransactionGetNextIxCtx, start)

	start = metrics.StartTiming(!execCtx.SkipTimingMetrics)
	nextInstrCtx.Configure(programIndices, instructionAccts, instrData)
	execCtx.TimingRecorder.AddTimingSince(metrics.TransactionNextIxCtxConfigure, start)

	// Capture this invocation as an inner instruction when nested under
	// an active top-level frame and recording is enabled. Stack height
	// before Push reflects parent depth: 0 = top-level, >=1 = CPI.
	recordedInner := false
	if execCtx.RecordInnerInstructions && len(programIndices) > 0 && execCtx.StackHeight() >= 1 {
		recordedInner = execCtx.recordInnerInstruction(instrData, instructionAccts, uint8(programIndices[0]))
	}

	start = metrics.StartTiming(!execCtx.SkipTimingMetrics)
	err = execCtx.Push()
	if err != nil {
		// A bounded capture lists only invocations that started. The
		// unbounded simulation capture keeps its attempted entry.
		if recordedInner && execCtx.boundedInnerInstructions {
			execCtx.dropLastInnerInstruction()
		}
		return err
	}
	execCtx.TimingRecorder.AddTimingSince(metrics.TransactionIxPush, start)

	if len(programIndices) > 0 {
		programKey, keyErr := execCtx.TransactionContext.KeyOfAccountAtIndex(programIndices[len(programIndices)-1])
		if keyErr == nil {
			execCtx.TransactionContext.SetReturnData(programKey, []byte{})
		}
	}

	err1 := execCtx.ExecuteInstruction()

	start = metrics.StartTiming(!execCtx.SkipTimingMetrics)
	err2 := execCtx.Pop()
	execCtx.TimingRecorder.AddTimingSince(metrics.TransactionIxPop, start)

	if err1 != nil {
		return err1
	} else if err2 != nil {
		return err2
	}

	return nil
}

func (execCtx *ExecutionCtx) AddModifiedVoteState(pubkey solana.PublicKey, state *VoteStateVersions) {
	if execCtx.ModifiedVoteStates == nil {
		execCtx.ModifiedVoteStates = make(map[solana.PublicKey]*VoteStateVersions, 1)
	}
	execCtx.ModifiedVoteStates[pubkey] = state
}

func (execCtx *ExecutionCtx) ExecuteInstruction() error {
	start := metrics.StartTiming(!execCtx.SkipTimingMetrics)

	txCtx := execCtx.TransactionContext
	instrCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return err
	}

	borrowedRootAccount, err := instrCtx.BorrowProgramAccount(txCtx, 0)
	if err != nil {
		return InstrErrUnsupportedProgramId
	}

	ownerId := borrowedRootAccount.Owner()
	rootAcctKey := borrowedRootAccount.Key()
	borrowedRootAccount.Drop()

	var builtinId solana.PublicKey
	if ownerId == a.NativeLoaderAddr {
		builtinId = rootAcctKey
	} else if ownerId == a.BpfLoaderUpgradeableAddr ||
		ownerId == a.BpfLoader2Addr ||
		ownerId == a.BpfLoaderDeprecatedAddr ||
		ownerId == a.LoaderV4Addr {
		builtinId = ownerId
	} else {
		return InstrErrUnsupportedProgramId
	}

	nativeProgramFn, nativeProgramStr, err := resolveNativeProgramById(builtinId)
	if err != nil { // unrecognised builtin
		return err
	}
	execCtx.TimingRecorder.AddTimingSince(metrics.TransactionExecIxResolveNativeProgram, start)

	var programKey solana.PublicKey
	recordLogs := execCtx.Log != nil && !execCtx.SkipStableLogs
	if recordLogs {
		var keyErr error
		programKey, keyErr = instrCtx.LastProgramKey(txCtx)
		recordLogs = keyErr == nil && !isPrecompile(programKey) && programKey != a.Secp256r1PrecompileAddr
		if recordLogs {
			execCtx.Log.Log(fmt.Sprintf("Program %s invoke [%d]", programKey, execCtx.StackHeight()))
		}
	}
	start = metrics.StartTiming(!execCtx.SkipTimingMetrics)
	err = nativeProgramFn(execCtx)
	if recordLogs {
		if err == nil {
			execCtx.Log.Log(fmt.Sprintf("Program %s success", programKey))
		} else {
			message := instructionErrorLogMessage(err)
			// A fault of the VM itself is logged in the VM's words, though
			// the instruction's error is still "failed to complete".
			if execCtx.vmFailure != "" && errors.Is(err, InstrErrProgramFailedToComplete) {
				message = execCtx.vmFailure
			}
			execCtx.Log.Log(fmt.Sprintf("Program %s failed: %s", programKey, message))
		}
		execCtx.vmFailure = ""
	}
	switch nativeProgramStr {
	case a.SystemProgramAddrStr:
		execCtx.TimingRecorder.AddTimingSince(metrics.TransactionExecIxNativeProgramSystem, start)
	case a.StakeProgramAddrStr:
		execCtx.TimingRecorder.AddTimingSince(metrics.TransactionExecIxNativeProgramStake, start)
	case a.VoteProgramAddrStr:
		execCtx.TimingRecorder.AddTimingSince(metrics.TransactionExecIxNativeProgramVote, start)
	case a.ComputeBudgetProgramAddrStr:
		execCtx.TimingRecorder.AddTimingSince(metrics.TransactionExecIxNativeProgramComputeBudget, start)
	case a.BpfLoader2AddrStr:
		execCtx.TimingRecorder.AddTimingSince(metrics.TransactionExecIxNativeProgramBpfLoader2, start)
	case a.BpfLoaderDeprecatedAddrStr:
		execCtx.TimingRecorder.AddTimingSince(metrics.TransactionExecIxNativeProgramBpfLoaderDeprecated, start)
	case a.BpfLoaderUpgradeableAddrStr:
		execCtx.TimingRecorder.AddTimingSince(metrics.TransactionExecIxNativeProgramBpfLoaderUpgradeable, start)
	case a.ZkElgamalProofProgramAddrStr:
		execCtx.TimingRecorder.AddTimingSince(metrics.TransactionExecIxNativeProgramZkElgamalProof, start)
	case a.Ed25519PrecompileAddrStr:
		execCtx.TimingRecorder.AddTimingSince(metrics.TransactionExecIxNativeProgramEd25519Precompile, start)
	case a.Secp256kPrecompileAddrStr:
		execCtx.TimingRecorder.AddTimingSince(metrics.TransactionExecIxNativeProgramSecp256kPrecompile, start)
	}

	return err
}

func (execCtx *ExecutionCtx) Push() error {
	txCtx := execCtx.TransactionContext

	idx := txCtx.InstructionTraceLength()
	instrCtx, err := txCtx.InstructionCtxAtIndexInTrace(idx)
	if err != nil {
		return err
	}

	programId, err := instrCtx.LastProgramKey(txCtx)
	if err != nil {
		return InstrErrUnsupportedProgramId
	}

	if txCtx.InstructionCtxStackHeight() != 0 {
		var contains bool
		for level := uint64(0); level < txCtx.InstructionCtxStackHeight(); level++ {
			ic, err := txCtx.InstructionCtxAtNestingLevel(level)
			if err == nil {
				programAcct, err := ic.BorrowLastProgramAccount(txCtx)
				if err == nil {
					programAcct.Drop()
					if programAcct.Key() == programId {
						contains = true
						break
					}
				}
			}
		}

		var isLast bool
		ic, err := txCtx.CurrentInstructionCtx()
		if err != nil {
			return err
		}
		programAcct, err := ic.BorrowLastProgramAccount(txCtx)
		if err == nil {
			if programAcct.Key() == programId {
				isLast = true
			}
			programAcct.Drop()
		}

		if contains && !isLast {
			return InstrErrReentrancyNotAllowed
		}
	}

	err = txCtx.Push()
	return err
}

func (execCtx *ExecutionCtx) Pop() error {
	return execCtx.TransactionContext.Pop()
}

func (execCtx *ExecutionCtx) StackHeight() uint64 {
	return execCtx.TransactionContext.InstructionCtxStackHeight()
}

func (execCtx *ExecutionCtx) NativeInvoke(instruction Instruction, signers []solana.PublicKey) error {
	instrAccts, programIndices, err := execCtx.PrepareInstruction(instruction, signers)
	if err != nil {
		return err
	}

	err = execCtx.ProcessInstruction(instruction.Data, instrAccts, programIndices)
	return err
}

func (execCtx *ExecutionCtx) CheckAligned() bool {
	txCtx := execCtx.TransactionContext
	instrCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return true
	}

	programAcct, err := instrCtx.BorrowLastProgramAccount(txCtx)
	if err != nil {
		return true
	}
	defer programAcct.Drop()

	if programAcct.Owner() == a.BpfLoaderDeprecatedAddr {
		return false
	} else {
		return true
	}
}

func (slotCtx *SlotCtx) GetAccount(pubkey solana.PublicKey) (*accounts.Account, error) {
	pk := [32]byte(pubkey)
	acct, err := slotCtx.Accounts.GetAccount(&pk)
	if err != nil {
		return nil, err
	} else {
		return acct.Clone(), nil
	}
}

func (slotCtx *SlotCtx) GetAccountShared(pubkey solana.PublicKey) (*accounts.Account, error) {
	return accounts.GetAccountByValue(slotCtx.Accounts, pubkey)
}

func (slotCtx *SlotCtx) GetAccountSharedWithOrigin(pubkey solana.PublicKey) (*accounts.Account, bool, error) {
	if ov, ok := slotCtx.Accounts.(*accounts.OverlayAccounts); ok {
		return ov.GetAccountSharedWithOrigin(pubkey)
	}
	acct, err := accounts.GetAccountByValue(slotCtx.Accounts, pubkey)
	return acct, false, err
}

func (slotCtx *SlotCtx) GetParentAccount(pubkey solana.PublicKey) (*accounts.Account, error) {
	if slotCtx.ParentReadHook != nil {
		slotCtx.ParentReadHook(pubkey)
	}
	// Producer commits retain parent images while other admitted scratch
	// transactions may still read this shared store. Finalization joins all
	// scratch execution before mutating the frozen bank.
	key := [32]byte(pubkey)
	acct, err := slotCtx.ParentAccts.GetAccount(&key)
	if err != nil {
		return nil, err
	} else {
		return acct, nil
	}
}

func (slotCtx *SlotCtx) GetAccountFromAccountsDb(pubkey solana.PublicKey) (*accounts.Account, error) {
	if bankSysvars := slotCtx.BankSysvars(); bankSysvars != nil && IsBankSysvarAccount(pubkey) {
		if acct, ok := bankSysvars.CloneAccount(pubkey); ok {
			return acct, nil
		}
		return nil, fmt.Errorf("bank sysvar account %s is absent at slot %d", pubkey, slotCtx.Slot)
	}
	if slotCtx.ParentReadHook != nil {
		slotCtx.ParentReadHook(pubkey)
	}
	if slotCtx.UnrootedRead != nil {
		return slotCtx.UnrootedRead.GetAccount(slotCtx.Slot, pubkey)
	}
	acct, err := slotCtx.AccountsDb.GetAccount(slotCtx.Slot, pubkey)
	if err != nil {
		return nil, err
	} else {
		return acct, nil
	}
}

// getAccountFromAccountsDbReadOnly is restricted to program loading and parent
// images (ParentAccountReadOnly). The caller must not mutate the account or its
// data, or pass them to mutable execution.
// Keep bank sysvar precedence and fall back to the ordinary owned read for
// sources that do not explicitly support immutable shared accounts.
func (slotCtx *SlotCtx) getAccountFromAccountsDbReadOnly(pubkey solana.PublicKey) (*accounts.Account, error) {
	acct, _, err := slotCtx.getProgramAccountSource(pubkey)
	return acct, err
}

// ParentAccountReadOnly resolves the same parent-bank version as
// GetAccountFromAccountsDb, borrowing an immutable account only from sources
// that explicitly support shared reads. Bank sysvar snapshots retain precedence.
// Callers must not mutate the returned header or data; Clone makes a writable
// account, and copying the header permits private bookkeeping without copying
// the immutable payload. Retained parent data must never be mutated or recycled.
func (slotCtx *SlotCtx) ParentAccountReadOnly(pubkey solana.PublicKey) (*accounts.Account, error) {
	acct, err := slotCtx.getAccountFromAccountsDbReadOnly(pubkey)
	if err != nil || acct != nil {
		return acct, err
	}
	// Preserve the owning fallback if a shared-capable source has no shared
	// value but can still resolve the account through its ordinary read.
	return slotCtx.GetAccountFromAccountsDb(pubkey)
}

// The bool proves the source explicitly supports immutable shared accounts.
// Merely returning an owned account is insufficient for identity-based reuse.
func (slotCtx *SlotCtx) getProgramAccountSource(pubkey solana.PublicKey) (*accounts.Account, bool, error) {
	if slotCtx.BankSysvars() == nil || !IsBankSysvarAccount(pubkey) {
		if reader, ok := slotCtx.UnrootedRead.(interface {
			GetAccountShared(uint64, solana.PublicKey) (*accounts.Account, error)
		}); ok {
			if slotCtx.ParentReadHook != nil {
				slotCtx.ParentReadHook(pubkey)
			}
			acct, err := reader.GetAccountShared(slotCtx.Slot, pubkey)
			return acct, true, err
		}
	}
	acct, err := slotCtx.GetAccountFromAccountsDb(pubkey)
	return acct, false, err
}

// GetAccountDataLenFromAccountsDb resolves the same parent-bank version as
// GetAccountFromAccountsDb, but allows a read source to return only its length.
// No account or writable data buffer escapes this metadata-only operation.
func (slotCtx *SlotCtx) GetAccountDataLenFromAccountsDb(pubkey solana.PublicKey) (uint64, error) {
	if slotCtx.BankSysvars() == nil || !IsBankSysvarAccount(pubkey) {
		if reader, ok := slotCtx.UnrootedRead.(interface {
			GetAccountDataLen(uint64, solana.PublicKey) (uint64, error)
		}); ok {
			if slotCtx.ParentReadHook != nil {
				slotCtx.ParentReadHook(pubkey)
			}
			return reader.GetAccountDataLen(slotCtx.Slot, pubkey)
		}
	}
	acct, err := slotCtx.GetAccountFromAccountsDb(pubkey)
	if err != nil {
		return 0, err
	}
	if acct == nil {
		return 0, accountsdb.ErrNoAccount
	}
	return uint64(len(acct.Data)), nil
}

func (slotCtx *SlotCtx) SetAccount(pubkey solana.PublicKey, acct *accounts.Account) error {
	pk := [32]byte(pubkey)
	err := slotCtx.Accounts.SetAccount(&pk, acct)
	return err
}

func (slotCtx *SlotCtx) RecordModifiedAcct(pubkey solana.PublicKey) {
	slotCtx.AcctMapsMu.Lock()
	defer slotCtx.AcctMapsMu.Unlock()
	if slotCtx.Features == nil || !slotCtx.Features.IsActive(features.RemoveAccountsDeltaHash) {
		slotCtx.WritableAccts[pubkey] = true
	}
	slotCtx.ModifiedAccts[pubkey] = true
}

func (slotCtx *SlotCtx) RecordModifiedAcctsBatch(pubkeys []solana.PublicKey) {
	if len(pubkeys) == 0 {
		return
	}
	slotCtx.AcctMapsMu.Lock()
	defer slotCtx.AcctMapsMu.Unlock()
	recordWritable := slotCtx.Features == nil || !slotCtx.Features.IsActive(features.RemoveAccountsDeltaHash)
	for _, pubkey := range pubkeys {
		if recordWritable {
			slotCtx.WritableAccts[pubkey] = true
		}
		slotCtx.ModifiedAccts[pubkey] = true
	}
}

func (slotCtx *SlotCtx) RecordModifiedAccountStates(accountStates []*accounts.Account, touched []bool) {
	if len(accountStates) != len(touched) {
		panic("account states/touched length mismatch")
	}
	spinlock.Lock(slotCtx.AcctMapsMu)
	defer slotCtx.AcctMapsMu.Unlock()
	for idx, acct := range accountStates {
		if touched[idx] {
			slotCtx.ModifiedAccts[acct.Key] = true
		}
	}
}

func (slotCtx *SlotCtx) RecordWritableAcct(pubkey solana.PublicKey) {
	slotCtx.AcctMapsMu.Lock()
	defer slotCtx.AcctMapsMu.Unlock()
	slotCtx.WritableAccts[pubkey] = true
}

func (slotCtx *SlotCtx) RecordWritableAccts(pubkeys []solana.PublicKey) {
	slotCtx.AcctMapsMu.Lock()
	defer slotCtx.AcctMapsMu.Unlock()
	for _, pubkey := range pubkeys {
		slotCtx.WritableAccts[pubkey] = true
	}
}
