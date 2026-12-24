package replay

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"runtime/trace"
	"strings"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/arena"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/fees"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/metrics"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/sigverify"
	"github.com/Overclock-Validator/mithril/pkg/statsd"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	"github.com/Overclock-Validator/mithril/pkg/util"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
)

type TxErrInvalidSignature struct {
	msg string
}

func NewTxErrInvalidSignature(msg string) error {
	return &TxErrInvalidSignature{msg: msg}
}

func (err *TxErrInvalidSignature) Error() string {
	return err.msg
}

var (
	TxErrInsufficientFundsForRent          = errors.New("TxErrInsufficientFundsForRent")
	TxErrMaxLoadedAccountsDataSizeExceeded = errors.New("TxErrMaxLoadedAccountsDataSizeExceeded")
	TxErrProgramAccountNotFound            = errors.New("TxErrProgramAccountNotFound")
	TxErrInvalidProgramForExecution        = errors.New("TxErrInvalidProgramForExecution")
	TxErrInvalidBlockhash                  = errors.New("TxErrInvalidBlockhash")
	TxErrSanitizeFailure                   = errors.New("TxErrSanitizeFailure")
	TxErrUnsupportedVersion                = errors.New("TxErrUnsupportedVersion")
)

const (
	maxStackCapacity      = 5
	maxInstrTraceCapacity = 64
)

type discardLogger struct{}

func (discardLogger) Log(string) {}

// DiscardsLogs tells the log syscalls not to format lines for this logger.
func (discardLogger) DiscardsLogs() bool { return true }

func newExecCtx(slotCtx *sealevel.SlotCtx, transactionAccts *sealevel.TransactionAccounts, computeBudgetLimits *sealevel.ComputeBudgetLimits, log sealevel.Logger) *sealevel.ExecutionCtx {
	txCtx := sealevel.NewTransactionCtx(*transactionAccts, maxStackCapacity, maxInstrTraceCapacity)
	if bankSysvars := slotCtx.BankSysvars(); bankSysvars != nil {
		bankRent, ok := bankSysvars.Rent()
		if !ok {
			// Production bank construction validates the complete snapshot once
			// before entering the transaction loop. Do not silently execute with a
			// zero Rent value if an isolated caller violates that invariant.
			panic(fmt.Sprintf("bank sysvar snapshot for slot %d is missing Rent", slotCtx.Slot))
		}
		txCtx.Rent = bankRent
	} else if sealevel.SysvarCache.Rent.Sysvar != nil {
		// Compatibility for isolated legacy test/simulation contexts. Production
		// replay and leader banks always publish a complete bank snapshot.
		txCtx.Rent = *sealevel.SysvarCache.Rent.Sysvar
	}
	execCtx := &sealevel.ExecutionCtx{Log: log, TransactionContext: txCtx, ComputeMeter: cu.NewComputeMeter(uint64(computeBudgetLimits.ComputeUnitLimit)), PrevLamportsPerSignature: slotCtx.FeeRateGovernor.PrevLamportsPerSignature}

	execCtx.Features = *slotCtx.Features
	execCtx.Accounts = accounts.NewMemAccounts()
	execCtx.SlotCtx = slotCtx
	execCtx.TransactionContext.ComputeBudgetLimits = computeBudgetLimits
	return execCtx
}

type txAccountKeyInfo struct {
	firstIndex  uint64
	isProgramID bool
}

// txAccountMetaListFast mirrors tx.AccountMetaList() while allocating a single
// contiguous []solana.AccountMeta backing array instead of one heap object per
// account key. Falls back to tx.AccountMetaList() for unresolved versioned txs.
func txAccountMetaListFast(tx *solana.Transaction) ([]*solana.AccountMeta, error) {
	m := &tx.Message
	if m.IsVersioned() && len(m.AddressTableLookups) > 0 && !m.IsResolved() {
		return tx.AccountMetaList()
	}
	keys := m.AccountKeys
	n := len(keys)
	numLookups := m.AddressTableLookups.NumLookups()
	if numLookups > n {
		return tx.AccountMetaList()
	}
	numStatic := n - numLookups
	numWritableLookups := m.AddressTableLookups.NumWritableLookups()
	h := m.Header
	numSigners := int(h.NumRequiredSignatures)
	if numSigners > numStatic {
		return tx.AccountMetaList()
	}
	numWritableSigned := max(numSigners-int(h.NumReadonlySignedAccounts), 0)
	numWritableUnsigned := max(numStatic-numSigners-int(h.NumReadonlyUnsignedAccounts), 0)

	vals := make([]solana.AccountMeta, n)
	out := make([]*solana.AccountMeta, n)
	for i := 0; i < n; i++ {
		var writable bool
		if i >= numStatic {
			writable = i-numStatic < numWritableLookups
		} else if i >= numSigners {
			writable = i-numSigners < numWritableUnsigned
		} else {
			writable = i < numWritableSigned
		}
		vals[i] = solana.AccountMeta{
			PublicKey:  keys[i],
			IsSigner:   i < numSigners,
			IsWritable: writable,
		}
		out[i] = &vals[i]
	}
	return out, nil
}

// NonceInstruction returns the leading nonce instruction with the same
// signer and writability checks used during execution. Resolve lookups first.
func NonceInstruction(tx *solana.Transaction, f *features.Features) (sealevel.Instruction, bool) {
	if _, nonce, resolved := advancedNonce(tx); nonce && resolved {
		instrs, _, _, err := instrsAndAcctMetasFromTx(tx, f)
		if err == nil && len(instrs) > 0 && sealevel.IsNonceInstr(instrs[0]) {
			return instrs[0], true
		}
	}
	return sealevel.Instruction{}, false
}

func instrsAndAcctMetasFromTx(tx *solana.Transaction, f *features.Features) ([]sealevel.Instruction, [][]sealevel.InstructionAccount, []*solana.AccountMeta, error) {
	numInstrs := len(tx.Message.Instructions)
	instrs := make([]sealevel.Instruction, 0, numInstrs)
	instructionAcctsPerInstr := make([][]sealevel.InstructionAccount, 0, numInstrs)

	txAcctMetas, err := txAccountMetaListFast(tx)
	if err != nil {
		return nil, nil, nil, err
	}

	nAccts := len(txAcctMetas)
	var firstIdxStack [64]uint64
	var isProgStack [64]bool
	var writableStack [64]bool
	var firstIdx []uint64
	var isProg []bool
	var writableForAcct []bool
	if nAccts <= len(firstIdxStack) {
		firstIdx = firstIdxStack[:nAccts]
		isProg = isProgStack[:nAccts]
		writableForAcct = writableStack[:nAccts]
	} else {
		firstIdx = make([]uint64, nAccts)
		isProg = make([]bool, nAccts)
		writableForAcct = make([]bool, nAccts)
	}

	// Compute firstIndex per account slot in O(N) via stack open-addressing table.
	if nAccts <= 8 {
		for i := 0; i < nAccts; i++ {
			fi := uint64(i)
			pk := txAcctMetas[i].PublicKey
			for j := 0; j < i; j++ {
				if txAcctMetas[j].PublicKey == pk {
					fi = uint64(j)
					break
				}
			}
			firstIdx[i] = fi
		}
	} else if nAccts <= 64 {
		var tab [128]uint8 // stores firstIdx+1 (0 = empty)
		for i := 0; i < nAccts; i++ {
			pk := txAcctMetas[i].PublicKey
			h := (binary.LittleEndian.Uint64(pk[0:8]) ^ binary.LittleEndian.Uint64(pk[24:32])) * 0x9e3779b97f4a7c15
			pos := (h >> 57) & 127
			for {
				e := tab[pos]
				if e == 0 {
					tab[pos] = uint8(i + 1)
					firstIdx[i] = uint64(i)
					break
				}
				if txAcctMetas[e-1].PublicKey == pk {
					firstIdx[i] = uint64(e - 1)
					break
				}
				pos = (pos + 1) & 127
			}
		}
	} else {
		seen := make(map[solana.PublicKey]uint64, nAccts)
		for i, am := range txAcctMetas {
			if prev, ok := seen[am.PublicKey]; ok {
				firstIdx[i] = prev
			} else {
				seen[am.PublicKey] = uint64(i)
				firstIdx[i] = uint64(i)
			}
		}
	}

	// "write-demote" program IDs unless the upgradeable loader is present
	// in the transaction.
	totalInstrAccts := 0
	for _, compiledInstr := range tx.Message.Instructions {
		pidIdx := int(compiledInstr.ProgramIDIndex)
		if pidIdx >= len(tx.Message.AccountKeys) || pidIdx >= nAccts {
			return nil, nil, nil, TxErrSanitizeFailure
		}
		isProg[firstIdx[pidIdx]] = true
		totalInstrAccts += len(compiledInstr.Accounts)
	}

	upgradeableLoaderPresent := false
	for _, key := range tx.Message.AccountKeys {
		if key == a.BpfLoaderUpgradeableAddr {
			upgradeableLoaderPresent = true
			break
		}
	}
	demoteProgramIDs := !upgradeableLoaderPresent

	// Precompute effective instruction writability once per account slot.
	for i, am := range txAcctMetas {
		writableForAcct[i] = isWritableForInstr(am, isProg[firstIdx[i]], demoteProgramIDs, f)
	}

	// Batch-allocate instruction AccountMeta and InstructionAccount backing slices.
	allAcctMetas := make([]sealevel.AccountMeta, totalInstrAccts)
	allInstrAccts := make([]sealevel.InstructionAccount, totalInstrAccts)
	cursor := 0

	for _, compiledInstr := range tx.Message.Instructions {
		programId := tx.Message.AccountKeys[compiledInstr.ProgramIDIndex]

		n := len(compiledInstr.Accounts)
		acctMetas := allAcctMetas[cursor : cursor+n : cursor+n]
		instructionAccts := allInstrAccts[cursor : cursor+n : cursor+n]
		cursor += n

		for instrAcctIdx, acctIdx := range compiledInstr.Accounts {
			if int(acctIdx) >= nAccts {
				return nil, nil, nil, TxErrSanitizeFailure
			}

			am := txAcctMetas[acctIdx]
			fi := firstIdx[acctIdx]
			w := writableForAcct[acctIdx]
			acctMetas[instrAcctIdx] = sealevel.AccountMeta{
				Pubkey:     am.PublicKey,
				IsSigner:   am.IsSigner,
				IsWritable: w,
			}

			idxInCallee := uint64(instrAcctIdx)
			for previousIdx := 0; previousIdx < instrAcctIdx; previousIdx++ {
				if instructionAccts[previousIdx].IndexInTransaction == fi {
					idxInCallee = uint64(previousIdx)
					break
				}
			}
			instructionAccts[instrAcctIdx] = sealevel.InstructionAccount{
				IndexInTransaction: fi,
				IndexInCaller:      fi,
				IndexInCallee:      idxInCallee,
				IsSigner:           am.IsSigner,
				IsWritable:         w,
			}
		}

		instrs = append(instrs, sealevel.Instruction{Accounts: acctMetas, ProgramId: programId, Data: compiledInstr.Data})
		instructionAcctsPerInstr = append(instructionAcctsPerInstr, instructionAccts)
	}

	return instrs, instructionAcctsPerInstr, txAcctMetas, nil
}

func instructionsSysvarAccountIndex(tx *solana.Transaction) int {
	for idx, pubkey := range tx.Message.AccountKeys {
		if pubkey == sealevel.SysvarInstructionsAddr {
			return idx
		}
	}
	return -1
}

func fixupInstructionsSysvarAcct(execCtx *sealevel.ExecutionCtx, instructionsSysvarIdx int, instrIdx uint16) error {
	instructionsAcct, err := execCtx.TransactionContext.AccountAtIndex(uint64(instructionsSysvarIdx))
	if err != nil {
		return err
	}

	lastIndex := len(instructionsAcct.Data) - 2
	binary.LittleEndian.PutUint16(instructionsAcct.Data[lastIndex:], instrIdx)
	return nil
}

func isWritable(am *solana.AccountMeta, f *features.Features) bool {
	acctMeta := sealevel.AccountMeta{
		Pubkey:     am.PublicKey,
		IsSigner:   am.IsSigner,
		IsWritable: am.IsWritable,
	}
	return sealevel.IsWritable(&acctMeta, f)
}

func accountsDeltaHashRemoved(slotCtx *sealevel.SlotCtx) bool {
	return slotCtx != nil && slotCtx.Features != nil && slotCtx.Features.IsActive(features.RemoveAccountsDeltaHash)
}

func isWritableForInstr(am *solana.AccountMeta, isProgramID bool, demoteProgramIDs bool, f *features.Features) bool {
	// writability checks (native programs, sysvars, reserved keys, etc.)
	if !isWritable(am, f) {
		return false
	}

	if demoteProgramIDs && isProgramID {
		return false
	}

	return true
}

type transactionPublicationStats struct {
	touchedAccounts     uint64
	touchedAccountBytes uint64
}

func handleModifiedAccounts(slotCtx *sealevel.SlotCtx, execCtx *sealevel.ExecutionCtx) transactionPublicationStats {
	// update account states in slotCtx for all accounts 'touched' during the tx's execution
	transactionAccounts := &execCtx.TransactionContext.Accounts
	var stats transactionPublicationStats
	for idx, newAcctState := range transactionAccounts.Accounts {
		if transactionAccounts.Touched[idx] {
			// Track touched account stats for profiling
			stats.touchedAccounts++
			stats.touchedAccountBytes += uint64(len(newAcctState.Data))
		}
	}
	if err := accounts.SetTransactionAccounts(slotCtx.Accounts, transactionAccounts.Accounts, transactionAccounts.Touched); err != nil {
		panic(fmt.Sprintf("unable to publish transaction account states: %s", err))
	}
	transactionAccounts.ReleaseReplacedPooledBufs()
	slotCtx.RecordModifiedAccountStates(transactionAccounts.Accounts, transactionAccounts.Touched)

	// Record touched stats for clone optimization profiling
	TxAcctsTouched.Add(stats.touchedAccounts)
	TxAcctsTouchedBytes.Add(stats.touchedAccountBytes)
	return stats
}

func recordStakeDelegation(slotCtx *sealevel.SlotCtx, acct *accounts.Account) {
	isEmpty := acct.Lamports == 0
	isUninitialized := true

	if len(acct.Data) >= 4 {
		acctType := binary.LittleEndian.Uint32(acct.Data)
		isUninitialized = acctType == sealevel.StakeStateV2StatusUninitialized
	}

	if !isEmpty && !isUninitialized {
		// Slot-keyed enqueue: the entry reaches the durable index only when
		// this slot folds; an unwound wrong-fork slot drops it. Scans see it
		// from RAM meanwhile (StreamStakeAccounts merges pending entries).
		if slotCtx.DeferVoteCachePublication {
			slotCtx.PendingVoteCacheMu.Lock()
			if slotCtx.PendingStakePubkeys == nil {
				slotCtx.PendingStakePubkeys = make(map[solana.PublicKey]struct{})
			}
			slotCtx.PendingStakePubkeys[acct.Key] = struct{}{}
			slotCtx.PendingVoteCacheMu.Unlock()
		} else {
			global.EnqueuePendingStakePubkey(slotCtx.Slot, acct.Key)
		}
	}
}

func recordVoteTimestampAndSlot(slotCtx *sealevel.SlotCtx, acct *accounts.Account) bool {
	voteStateVersioned := new(sealevel.VoteStateVersions)
	decoder := bin.NewBinDecoder(acct.Data)

	err := voteStateVersioned.UnmarshalWithDecoder(decoder)
	if err != nil {
		return false
	}

	var timestamp sealevel.BlockTimestamp

	switch voteStateVersioned.Type {
	case sealevel.VoteStateVersionCurrent:
		timestamp = voteStateVersioned.Current.LastTimestamp

	case sealevel.VoteStateVersionV0_23_5:
		timestamp = voteStateVersioned.V0_23_5.LastTimestamp

	case sealevel.VoteStateVersionV1_14_11:
		timestamp = voteStateVersioned.V1_14_11.LastTimestamp

	case sealevel.VoteStateVersionV4:
		timestamp = voteStateVersioned.V4.LastTimestamp
	}

	slotCtx.VoteTimestampMu.Lock()
	defer slotCtx.VoteTimestampMu.Unlock()
	slotCtx.VoteTimestamps[acct.Key] = timestamp
	return true
}

func recordStakeAndVoteAccount(slotCtx *sealevel.SlotCtx, execCtx *sealevel.ExecutionCtx, acct *accounts.Account, modifiedVoteAccts bool) {
	if acct.Lamports == 0 || acct.Owner != a.VoteProgramAddr {
		if voteCacheHas(slotCtx, acct.Key) {
			deleteVoteCacheItem(slotCtx, acct.Key)
			markSlotVoteStakeDirty(slotCtx)
		}
	} else if modifiedVoteAccts {
		if !recordVoteTimestampAndSlot(slotCtx, acct) {
			if voteCacheHas(slotCtx, acct.Key) {
				deleteVoteCacheItem(slotCtx, acct.Key)
				markSlotVoteStakeDirty(slotCtx)
			}
		} else {
			newVersionedVoteState, wasModified := execCtx.ModifiedVoteStates[acct.Key]
			if wasModified {
				putVoteCacheItem(slotCtx, acct.Key, newVersionedVoteState)
			}
			markSlotVoteStakeDirty(slotCtx)
		}
	}

	if acct.Owner == a.StakeProgramAddr {
		recordStakeDelegation(slotCtx, acct)
		markSlotVoteStakeDirty(slotCtx)
	}
}

// The vote cache is process-global. A bank executed speculatively (streaming
// replay) defers its puts/deletes into the SlotCtx so a discard leaves the
// cache untouched; publishDeferredVoteCache applies them once the bank is
// accepted. Non-deferring banks publish immediately, exactly as before.

func voteCacheHas(slotCtx *sealevel.SlotCtx, key solana.PublicKey) bool {
	if slotCtx.DeferVoteCachePublication {
		slotCtx.PendingVoteCacheMu.Lock()
		defer slotCtx.PendingVoteCacheMu.Unlock()
		if _, deleted := slotCtx.PendingVoteCacheDeletes[key]; deleted {
			return false
		}
		if _, pending := slotCtx.PendingVoteCache[key]; pending {
			return true
		}
		// A leader can run ahead of accepted replay or across a fork switch.
		// Its pinned parent image, rather than the current global cache, tells
		// us whether closing/reassigning this account needs a deferred delete.
		if slotCtx.ParentAccts != nil {
			if parent, err := slotCtx.GetParentAccount(key); err == nil && parent != nil {
				return parent.Owner == a.VoteProgramAddr && parent.Lamports != 0
			}
		}
	}
	return global.VoteCacheItem(key) != nil
}

func putVoteCacheItem(slotCtx *sealevel.SlotCtx, key solana.PublicKey, state *sealevel.VoteStateVersions) {
	if !slotCtx.DeferVoteCachePublication {
		global.PutVoteCacheItemForSlot(slotCtx.Slot, key, state)
		return
	}
	slotCtx.PendingVoteCacheMu.Lock()
	defer slotCtx.PendingVoteCacheMu.Unlock()
	if slotCtx.PendingVoteCache == nil {
		slotCtx.PendingVoteCache = make(map[solana.PublicKey]*sealevel.VoteStateVersions)
	}
	slotCtx.PendingVoteCache[key] = state
	delete(slotCtx.PendingVoteCacheDeletes, key)
}

func deleteVoteCacheItem(slotCtx *sealevel.SlotCtx, key solana.PublicKey) {
	if !slotCtx.DeferVoteCachePublication {
		global.DeleteVoteCacheItemForSlot(slotCtx.Slot, key)
		return
	}
	slotCtx.PendingVoteCacheMu.Lock()
	defer slotCtx.PendingVoteCacheMu.Unlock()
	if slotCtx.PendingVoteCacheDeletes == nil {
		slotCtx.PendingVoteCacheDeletes = make(map[solana.PublicKey]struct{})
	}
	slotCtx.PendingVoteCacheDeletes[key] = struct{}{}
	delete(slotCtx.PendingVoteCache, key)
}

func markSlotVoteStakeDirty(slotCtx *sealevel.SlotCtx) {
	if slotCtx.DeferVoteCachePublication {
		slotCtx.PendingVoteCacheMu.Lock()
		slotCtx.VoteStakeDirty = true
		slotCtx.PendingVoteCacheMu.Unlock()
		return
	}
	// Immediate writes are journaled; stake discoveries are owned by this slot.
}

// publishDeferredVoteCache applies a speculative bank's buffered vote-cache
// changes and stake discoveries. Streaming calls it after matching the full
// block; locally produced banks call it only after ordered replay adoption.
// It is a no-op for banks that published immediately.
func publishDeferredVoteCache(slotCtx *sealevel.SlotCtx) {
	if slotCtx == nil || !slotCtx.DeferVoteCachePublication {
		return
	}
	slotCtx.PendingVoteCacheMu.Lock()
	puts := slotCtx.PendingVoteCache
	deletes := slotCtx.PendingVoteCacheDeletes
	stakeKeys := slotCtx.PendingStakePubkeys
	slotCtx.PendingVoteCache = nil
	slotCtx.PendingVoteCacheDeletes = nil
	slotCtx.PendingStakePubkeys = nil
	slotCtx.VoteStakeDirty = false
	slotCtx.DeferVoteCachePublication = false
	slotCtx.PendingVoteCacheMu.Unlock()
	for key := range deletes {
		global.DeleteVoteCacheItemForSlot(slotCtx.Slot, key)
	}
	for key, state := range puts {
		global.PutVoteCacheItemForSlot(slotCtx.Slot, key, state)
	}
	for key := range stakeKeys {
		global.EnqueuePendingStakePubkey(slotCtx.Slot, key)
	}
}

func recordStakeAndVoteAccounts(slotCtx *sealevel.SlotCtx, execCtx *sealevel.ExecutionCtx, writablePubkeySet map[solana.PublicKey]struct{}) {
	modifiedVoteAccts := execCtx.TransactionContext.ModifiedVoteAccts

	for _, acct := range execCtx.TransactionContext.Accounts.Accounts {
		if _, isWritable := writablePubkeySet[acct.Key]; !isWritable {
			continue
		}
		recordStakeAndVoteAccount(slotCtx, execCtx, acct, modifiedVoteAccts)
	}
}

// transactionAccountIsWritable reproduces the writable-set union used by the
// materialized result without allocating a map. The payer is always included,
// and duplicate pubkeys inherit writability from any matching account meta.
func transactionAccountIsWritable(execCtx *sealevel.ExecutionCtx, accountIdx int) bool {
	txAccts := &execCtx.TransactionContext.Accounts
	if accountIdx < 0 || accountIdx >= len(txAccts.Accounts) || txAccts.Accounts[accountIdx] == nil {
		return false
	}

	key := txAccts.Accounts[accountIdx].Key
	if len(txAccts.Accounts) > 0 && txAccts.Accounts[0] != nil && key == txAccts.Accounts[0].Key {
		return true
	}

	for metaIdx, meta := range txAccts.AcctMetas {
		if meta == nil || meta.Pubkey != key || metaIdx >= len(txAccts.Accounts) {
			continue
		}
		if sealevel.IsWritable(meta, &execCtx.Features) {
			return true
		}
	}
	return false
}

func recordStakeAndVoteAccountsFromMetas(slotCtx *sealevel.SlotCtx, execCtx *sealevel.ExecutionCtx) {
	modifiedVoteAccts := execCtx.TransactionContext.ModifiedVoteAccts
	for idx, acct := range execCtx.TransactionContext.Accounts.Accounts {
		if !transactionAccountIsWritable(execCtx, idx) {
			continue
		}
		recordStakeAndVoteAccount(slotCtx, execCtx, acct, modifiedVoteAccts)
	}
}

func handleFailedTx(slotCtx *sealevel.SlotCtx, tx *solana.Transaction, instrs []sealevel.Instruction, computeBudgetLimits *sealevel.ComputeBudgetLimits, instrErr error, rentStateErr error) (*fees.TxFeeInfo, error) {
	return handleFailedTxWithTimings(slotCtx, tx, instrs, computeBudgetLimits, instrErr, rentStateErr, nil)
}

func handleFailedTxWithTimings(slotCtx *sealevel.SlotCtx, tx *solana.Transaction, instrs []sealevel.Instruction, computeBudgetLimits *sealevel.ComputeBudgetLimits, instrErr error, rentStateErr error, timings *metrics.TransactionTimings) (*fees.TxFeeInfo, error) {
	recordMetrics := slotCtx != nil && slotCtx.Replay
	var totalStart time.Time
	var preparationStart time.Time
	if recordMetrics {
		totalStart = time.Now()
		preparationStart = totalStart
		defer func() {
			timings.AddTimingSince(metrics.TransactionTxFailedUpdateAccounts, totalStart)
		}()
	}

	if slotCtx == nil || tx == nil || len(tx.Message.AccountKeys) == 0 || computeBudgetLimits == nil {
		return nil, fees.ErrFeePayerNotFound
	}
	txFeeInfo := fees.CalculateTxFees(tx, instrs, computeBudgetLimits, slotCtx.Features)

	payerAcctKey := tx.Message.AccountKeys[0]
	p, err := slotCtx.GetAccount(payerAcctKey)
	if err != nil {
		if slotCtx.UnrootedRead == nil && slotCtx.AccountsDb == nil {
			if recordMetrics {
				timings.AddTimingSince(metrics.TransactionTxFailedPublicationPreparation, preparationStart)
			}
			return nil, fees.ErrFeePayerNotFound
		}
		p, err = slotCtx.GetAccountFromAccountsDb(payerAcctKey)
		if err != nil {
			if recordMetrics {
				timings.AddTimingSince(metrics.TransactionTxFailedPublicationPreparation, preparationStart)
			}
			return nil, fees.ErrFeePayerNotFound
		}
	}

	rentSysvar := fees.RentForSlot(slotCtx)
	if err := fees.ValidateFeePayerWithFeatures(p, txFeeInfo.TotalFee, rentSysvar, slotCtx.Features); err != nil {
		if recordMetrics {
			timings.AddTimingSince(metrics.TransactionTxFailedPublicationPreparation, preparationStart)
		}
		return nil, err
	}

	if recordMetrics {
		timings.AddTimingSince(metrics.TransactionTxFailedPublicationPreparation, preparationStart)
	}
	originalRentEpoch := p.RentEpoch
	if p.RentEpoch != math.MaxUint64 && rentSysvar.IsExempt(p.Lamports, uint64(len(p.Data))) {
		p.RentEpoch = math.MaxUint64
	}
	var payerStart time.Time
	if recordMetrics {
		payerStart = time.Now()
	}
	p.Lamports -= txFeeInfo.TotalFee
	// Agave's ordinary-blockhash rollback preserves the payer's originally
	// loaded rent epoch. Durable-nonce rollback intentionally keeps the
	// normalized epoch alongside the advanced nonce state.
	if sealevel.IsRecentBlockhashTransaction(tx, slotCtx) {
		p.RentEpoch = originalRentEpoch
	}
	err = slotCtx.SetAccount(payerAcctKey, p)
	if err != nil {
		panic(fmt.Sprintf("unable to set slot account to update state of payer acct after failed t: %s", err))
	}
	slotCtx.RecordModifiedAcct(payerAcctKey)
	if recordMetrics {
		timings.AddTimingSince(metrics.TransactionTxFailedPayerPublication, payerStart)
	}

	if len(instrs) >= 1 {
		instr := instrs[0]
		recordNonce := recordMetrics && sealevel.IsNonceInstr(instr)
		var nonceStart time.Time
		if recordNonce {
			nonceStart = time.Now()
		}
		noncePubkey, didAdvanceNonceAcct := sealevel.MaybeAdvanceNonceAccountForFailedTx(slotCtx, tx, instr)
		if didAdvanceNonceAcct {
			slotCtx.RecordModifiedAcct(noncePubkey)
			if recordNonce {
				timings.AddTimingSince(metrics.TransactionTxFailedNoncePublication, nonceStart)
			}
		}
	}

	var relevantErr error
	if instrErr != nil {
		relevantErr = instrErr
	} else {
		relevantErr = rentStateErr
	}

	return txFeeInfo, relevantErr
}

type sigverifySnapshot struct {
	slot             uint64
	version          solana.MessageVersion
	resolved         bool
	requiredSigs     uint8
	readonlySigned   uint8
	readonlyUnsigned uint8
	staticKeys       int
	totalKeys        int
	lookups          int
	firstKeys        []solana.PublicKey
	signers          []solana.PublicKey
	signatures       []solana.Signature
	message          []byte
}

// buildSigverifySnapshot captures what verification needs, and NOTHING
// rendered: it runs on the execution path for every transaction, and the
// base58 strings the failure diagnostics want (tx signature, signer and key
// previews) used to be built eagerly here — ~10 encodings per tx paid on
// data only ever read when a signature fails, which is a halt. They render
// lazily in diagContext now.
func buildSigverifySnapshot(tx *solana.Transaction, slot uint64) (*sigverifySnapshot, error) {
	message, err := txverify.MessageBytes(tx)
	if err != nil {
		return nil, err
	}

	numStaticKeys := len(tx.Message.AccountKeys)
	if tx.Message.IsResolved() {
		numStaticKeys -= tx.Message.AddressTableLookups.NumLookups()
	}

	signers := tx.Message.Signers()
	snapshot := &sigverifySnapshot{
		slot:             slot,
		version:          tx.Message.GetVersion(),
		resolved:         tx.Message.IsResolved(),
		requiredSigs:     tx.Message.Header.NumRequiredSignatures,
		readonlySigned:   tx.Message.Header.NumReadonlySignedAccounts,
		readonlyUnsigned: tx.Message.Header.NumReadonlyUnsignedAccounts,
		staticKeys:       numStaticKeys,
		totalKeys:        len(tx.Message.AccountKeys),
		lookups:          tx.Message.AddressTableLookups.NumLookups(),
		firstKeys:        append([]solana.PublicKey(nil), tx.Message.AccountKeys[:min(6, len(tx.Message.AccountKeys))]...),
		signers:          append([]solana.PublicKey(nil), signers...),
		signatures:       append([]solana.Signature(nil), tx.Signatures...),
		message:          message,
	}

	return snapshot, nil
}

// txSigString is the transaction's primary signature, rendered on demand
// (failure paths only).
func (s *sigverifySnapshot) txSigString() string {
	if len(s.signatures) == 0 {
		return "<missing>"
	}
	return s.signatures[0].String()
}

// diagContext renders the failure diagnostics from the raw snapshot data.
func (s *sigverifySnapshot) diagContext() string {
	firstSigners := make([]string, 0, min(4, len(s.signers)))
	for i := 0; i < min(4, len(s.signers)); i++ {
		firstSigners = append(firstSigners, s.signers[i].String())
	}
	firstKeys := make([]string, 0, len(s.firstKeys))
	for _, key := range s.firstKeys {
		firstKeys = append(firstKeys, key.String())
	}
	return fmt.Sprintf("slot=%d tx=%s version=%d resolved=%t required_sigs=%d readonly_signed=%d readonly_unsigned=%d static_keys=%d total_keys=%d lookups=%d signers=%v first_keys=%v",
		s.slot, s.txSigString(), s.version, s.resolved, s.requiredSigs, s.readonlySigned, s.readonlyUnsigned,
		s.staticKeys, s.totalKeys, s.lookups, firstSigners, firstKeys)
}

// verifySignatures verifies one snapshot. It is the single-job spelling of
// verifySignatureBatch, so the arity check, the failure diagnostics, and the
// halt semantics have exactly one implementation.
func verifySignatures(snapshot *sigverifySnapshot, sigverifyWg *sync.WaitGroup) {
	var batch sigverify.Batch
	verifySignatureBatch([]sigverifyJob{{snapshot: snapshot, wg: sigverifyWg}}, &batch)
}

// verifySignatureBatch verifies every signature across a drained group of jobs
// in one call, then attributes the result back to the transaction it came from.
//
// Grouping is what makes the vectorized backend worth having, and it is safe
// here because the backend reports a verdict PER SIGNATURE rather than a single
// batch-wide answer. The failing signer is therefore identified exactly as
// before, with no re-verification and no loss of diagnostic precision — which
// matters, because an invalid signature is a deliberate process halt and the
// panic message is the only forensic artifact.
//
// batch is caller-owned scratch so a pool worker reuses it across groups.
func verifySignatureBatch(group []sigverifyJob, batch *sigverify.Batch) {
	// Release every job's WaitGroup even if verification panics, matching the
	// deferred Done() this replaced. A panic halts the process so nothing
	// observes the difference today; the defer keeps the contract honest
	// against future edits that might recover.
	defer func() {
		for _, job := range group {
			job.wg.Done()
		}
	}()

	start := time.Now()
	batch.Reset()
	for _, job := range group {
		snapshot := job.snapshot
		if len(snapshot.signers) != len(snapshot.signatures) {
			mlog.Log.Errorf("sigverify context: %s", snapshot.diagContext())
			panic(fmt.Sprintf("error - tx %s (version = %d) had mismatched signers/signatures: got %d signers, but %d signatures",
				snapshot.txSigString(), snapshot.version, len(snapshot.signers), len(snapshot.signatures)))
		}
		for i := range snapshot.signatures {
			batch.Add((*[32]byte)(&snapshot.signers[i]), snapshot.message, snapshot.signatures[i][:])
		}
	}

	if !batch.Verify() {
		lane := 0
		for _, job := range group {
			snapshot := job.snapshot
			for i := range snapshot.signatures {
				if !batch.OK(lane) {
					mlog.Log.Errorf("sigverify context: %s", snapshot.diagContext())
					panic(fmt.Sprintf("error - tx %s (version = %d) had an invalid signature: invalid signature by %s",
						snapshot.txSigString(), snapshot.version, snapshot.signers[i]))
				}
				lane++
			}
		}
	}

	// One observation per group. SumNanoseconds keeps its documented meaning —
	// total asynchronous worker time spent verifying — while Count now counts
	// groups rather than transactions, so a mean derived from these two is a
	// mean per group. The group-width metric below carries the missing factor,
	// so the pair stays interpretable.
	elapsed := time.Since(start)
	metrics.GlobalBlockReplay.Sigverify.AddTiming(elapsed)

	// Replay sigverify had no Prometheus series at all before this. Width is
	// the one worth watching: it is the difference between paying for a vector
	// group and using it, and no backend setting can compensate for work that
	// arrives too thinly to fill one.
	_ = statsd.Duration(statsd.ReplaySigverifyGroup, elapsed, nil)
	statsd.Count(statsd.ReplaySigverifyGroupSignatures, int64(batch.Len()), nil)
}

func processTransactionComputeUnits(execCtx *sealevel.ExecutionCtx) uint64 {
	if execCtx == nil {
		return 0
	}
	return execCtx.ComputeMeter.Used()
}

func ProcessTransaction(slotCtx *sealevel.SlotCtx, sigverifyWg *sync.WaitGroup, tx *solana.Transaction, txMeta *rpc.TransactionMeta, dbgOpts *DebugOptions, arena *arena.Arena[sealevel.BorrowedAccount], shouldVerifySignatures bool) (*fees.TxFeeInfo, uint64, error) {
	return processTransactionWithResult(slotCtx, sigverifyWg, tx, txMeta, dbgOpts, arena, shouldVerifySignatures, nil, nil, nil, nil)
}

// processTransaction is ProcessTransaction. A non-nil executed output, from an
// execution of this transaction whose inputs are still the committed ones, is
// finished and published in place of executing again; every check and side
// effect outside execution runs exactly as for a fresh execution.
//
// The timings recorder belongs to the calling replay worker and is cleared
// before the execution context returns to any caller. Independent callers
// retain atomics.
func processTransaction(slotCtx *sealevel.SlotCtx, sigverifyWg *sync.WaitGroup, tx *solana.Transaction, txMeta *rpc.TransactionMeta, dbgOpts *DebugOptions, arena *arena.Arena[sealevel.BorrowedAccount], shouldVerifySignatures bool, executed *LoadAndExecuteTransactionOutput, timings *metrics.TransactionTimings) (*fees.TxFeeInfo, uint64, error) {
	return processTransactionWithResult(slotCtx, sigverifyWg, tx, txMeta, dbgOpts, arena, shouldVerifySignatures, executed, timings, nil, nil)
}

// processTransactionWithResult is processTransaction with optional history
// outputs. capture receives the transaction's status metadata and result its
// signature outcome; both are nil on the ordinary node path.
//
// An early execution records no logs or inner instructions, so a transaction
// whose metadata is being captured is always executed here, even when an
// executed output is offered.
func processTransactionWithResult(slotCtx *sealevel.SlotCtx, sigverifyWg *sync.WaitGroup, tx *solana.Transaction, txMeta *rpc.TransactionMeta, dbgOpts *DebugOptions, arena *arena.Arena[sealevel.BorrowedAccount], shouldVerifySignatures bool, executed *LoadAndExecuteTransactionOutput, timings *metrics.TransactionTimings, capture *transactionMetadataCapture, result *transactionResultCapture) (feeInfo *fees.TxFeeInfo, computeUnits uint64, executionErr error) {
	if result != nil {
		*result = transactionResultCapture{log: result.log}
	}
	if capture != nil {
		// readMints belongs to the group, set when the group began.
		*capture = transactionMetadataCapture{budget: capture.budget, readMints: capture.readMints, writes: capture.writes}
	}
	// A watched transaction is also captured for the wallet RPC index. That
	// capture reads post-state once every other step below has finished, so its
	// deferred finish is registered first and runs last.
	// A private replay publishes nothing, so it captures nothing for the index.
	var rpcCap *rpcCapture
	if !slotCtx.PrivateReplay {
		rpcCap = startRPCCapture(tx)
	}
	if rpcCap != nil {
		defer func() { rpcCap.finish(slotCtx, tx, feeInfo, computeUnits, executionErr) }()
	}
	var hintTxErr *TransactionError
	if slotCtx.ReplayHints != nil {
		defer func() { replayHintsAtOutcome(slotCtx, tx, computeUnits, executionErr != nil, hintTxErr) }()
	}
	if trace.IsEnabled() && slotCtx.TraceCtx != nil {
		regionType := "ProcessTransaction"
		if tx.IsVote() {
			regionType = "ProcessVote"
		}
		region := trace.StartRegion(slotCtx.TraceCtx, regionType)
		defer region.End()

		if len(tx.Signatures) > 0 {
			trace.Log(slotCtx.TraceCtx, "signature", tx.Signatures[0].String())
		}
		if len(tx.Message.Instructions) > 0 {
			progIdx := tx.Message.Instructions[0].ProgramIDIndex
			if int(progIdx) < len(tx.Message.AccountKeys) {
				trace.Log(slotCtx.TraceCtx, "program", tx.Message.AccountKeys[progIdx].String())
			}
		}
	}

	if slotCtx.Features.IsActive(features.StaticInstructionLimit) {
		if len(tx.Message.Instructions) > maxInstrTraceCapacity {
			return nil, 0, TxErrSanitizeFailure
		}
	}

	// A transaction that names an account twice or names more accounts than
	// the lock limit allows can never be processed, so a block containing one
	// is invalid. Replay resolves address-table lookups before this point, so
	// looked-up keys are included.
	if lockErr := ValidateAccountLocks(tx, slotCtx.Features); lockErr != nil {
		return nil, 0, lockErr.InstructionError
	}

	if shouldVerifySignatures {
		sigverifySnapshot, err := buildSigverifySnapshot(tx, slotCtx.Slot)
		if err != nil {
			return nil, 0, err
		}
		sigverifyWg.Add(1)
		enqueueSigverify(sigverifySnapshot, sigverifyWg)
	}

	debugTx := isDebugTransaction(tx, dbgOpts)
	captureTx := len(tx.Signatures) > 0 && txCaptureActive()
	if debugTx {
		mlog.Log.Infof("Turning on debug logs while executing tx %s", tx.Signatures[0])
		mlog.Log.EnableInfLogging()
		defer mlog.Log.DisableInfLogging()
	}

	var metadata *transactionMetadata
	if capture != nil {
		metadata, capture.Err = prepareTransactionMetadata(slotCtx, tx, capture.budget)
		if capture.Err == nil && capture.readMints {
			if capture.Err = metadata.preTokens.readMints(slotCtx); capture.Err != nil {
				metadata = nil
			}
		}
	}

	// Execute via pure function
	var output LoadAndExecuteTransactionOutput
	if executed != nil && metadata == nil && rpcCap == nil {
		output = *executed
	} else {
		input := transactionExecutionInput(slotCtx, tx, txMeta, arena, debugTx, captureTx)
		input.subscriptionLogs = result != nil && result.log != nil && !slotCtx.PrivateReplay
		input.TimingRecorder = timings
		if metadata != nil {
			input.RecordLogs = true
			input.boundedMetadata = true
			input.RecordInnerInstructions = true
		}
		if rpcCap != nil {
			// A watched transaction also needs inner instructions and
			// pre-fee account images not retained by early execution.
			input.CapturePreBalances = true
			input.CapturePreAccounts = true
			input.RecordLogs = true
			input.RecordInnerInstructions = true
		}
		output = LoadAndExecuteTransaction(input)
	}
	if rpcCap != nil {
		rpcCap.observe(&output)
	}
	hintTxErr = output.ProcessingResult.TransactionError
	if result != nil {
		defer func() {
			if feeInfo != nil {
				result.finish(tx, output.ProcessingResult.TransactionError)
				if l := result.log; l != nil {
					if slotCtx.PrivateReplay || hintUseOf(slotCtx) != nil {
						l.budget = nil
					} else {
						l.observe(tx, &output)
					}
				}
			}
		}()
	}
	if metadata != nil {
		defer func() {
			if feeInfo == nil {
				return
			}
			capture.Err = metadata.finish(slotCtx, tx, output, feeInfo.TotalFee, capture.budget)
			if capture.Err == nil && capture.writes != nil {
				metadata.writes = capture.writes.take(slotCtx, tx, &output)
			}
			if capture.Err == nil && capture.readMints {
				capture.Err = metadata.postTokens.readMints(slotCtx)
			}
			if capture.Err == nil {
				capture.Record = metadata
			}
		}()
	}

	execCtx := output.ExecCtx
	if execCtx != nil {
		execCtx.TimingRecorder = timings
		defer func() { execCtx.TimingRecorder = nil }()
	}
	instrs := output.Instrs
	computeBudgetLimits := output.ComputeBudgetLimits

	// Pre-balance divergence check (uses pre-fee-deduction lamports from pure function output)
	start := time.Now()
	if txMeta != nil && output.PreBalances != nil && execCtx != nil {
		for count := uint64(0); count < uint64(len(tx.Message.AccountKeys)); count++ {
			txAcct := execCtx.TransactionContext.Accounts.Accounts[count]
			if debugTx {
				// Avoid calling util.PrettyPrintAcct when not debug logging.
				////mlog.Log.Debugf("pre-balance account used in tx=%s: %s", tx.Signatures[0], util.PrettyPrintAcct(txAcct))
			}

			if !isNativeProgram(txAcct.Key) && !txAcct.IsDummy {
				if output.PreBalances[count] != txMeta.PreBalances[count] {
					mlog.Log.Errorf("[run:%s] DIVERGENCE in slot %d: tx %s pre-balance mismatch for %s: mithril=%d, onchain=%d",
						CurrentRunID, slotCtx.Slot, tx.Signatures[0], txAcct.Key, output.PreBalances[count], txMeta.PreBalances[count])
					panic(fmt.Sprintf("tx %s pre-balance divergence: lamport balance for %s was %d but onchain lamport balance was %d\n%s", tx.Signatures[0], txAcct.Key, output.PreBalances[count], txMeta.PreBalances[count], util.PrettyPrintAcct(txAcct)))
				}
			}
		}
	}
	timings.AddTimingSince(metrics.TransactionPreBalanceDivergenceCheck, start)

	// Handle transaction errors from the pure function
	if output.ProcessingResult.TransactionError != nil {
		txErr := output.ProcessingResult.TransactionError
		// Trailing-verifier capture (failed tx): fee + status + pre-balances.
		// Post-balances are never compared for failed txs (mirrors the
		// RPC-mode checks, which only compare post on success). Capture is a
		// replay-side observation; the execution context is not modified.
		if captureTx {
			var fee uint64
			if output.FeeInfo != nil {
				fee = output.FeeInfo.TotalFee
			}
			recordTxExecCapture(slotCtx.Slot, tx.Signatures[0], &txExecRecord{
				Fee:      fee,
				Failed:   true,
				Pre:      output.PreBalances,
				SkipMask: txComparabilityMask(execCtx, len(output.PreBalances)),
			})
		}
		if debugTx && execCtx != nil {
			if logRecorder, ok := execCtx.Log.(*sealevel.LogRecorder); ok {
				for _, l := range logRecorder.Logs {
					mlog.Log.Debugf("%s", l)
				}
			}
		}
		if output.ProcessedAsNoOp {
			var computeUnits uint64
			if computeBudgetLimits != nil {
				computeUnits = uint64(computeBudgetLimits.ComputeUnitLimit)
			}
			return output.FeeInfo, computeUnits, txErr.InstructionError
		}

		switch txErr.ErrorType {
		case TransactionErrorSanitizeFailure:
			if txErr.InstructionError != nil {
				return nil, processTransactionComputeUnits(execCtx), txErr.InstructionError
			}
			return nil, processTransactionComputeUnits(execCtx), TxErrSanitizeFailure

		case TransactionErrorUnsupportedVersion:
			return nil, processTransactionComputeUnits(execCtx), TxErrUnsupportedVersion

		case TransactionErrorBlockhashNotFound:
			return nil, processTransactionComputeUnits(execCtx), TxErrInvalidBlockhash

		case TransactionErrorMaxLoadedAccountsDataSizeExceeded,
			TransactionErrorInvalidProgramForExecution,
			TransactionErrorProgramAccountNotFound:
			txFeeInfo, err := handleFailedTxWithTimings(slotCtx, tx, instrs, computeBudgetLimits, txErr.InstructionError, nil, timings)
			return txFeeInfo, processTransactionComputeUnits(execCtx), err

		case TransactionErrorInsufficientFundsForFee:
			// A fee-payer validation failure is unprocessable unless SIMD-0290
			// converted it to the no-op result handled above.
			return nil, processTransactionComputeUnits(execCtx), txErr.InstructionError

		case TransactionErrorInstructionError:
			if execCtx != nil && execCtx.TransactionContext != nil {
				execCtx.TransactionContext.Accounts.ReleaseFailedPooledBufs()
			}
			txFeeInfo, err := handleFailedTxWithTimings(slotCtx, tx, instrs, computeBudgetLimits, txErr.InstructionError, nil, timings)
			return txFeeInfo, processTransactionComputeUnits(execCtx), err

		case TransactionErrorInsufficientFundsForRent:
			if execCtx != nil && execCtx.TransactionContext != nil {
				execCtx.TransactionContext.Accounts.ReleaseFailedPooledBufs()
			}
			txFeeInfo, err := handleFailedTxWithTimings(slotCtx, tx, instrs, computeBudgetLimits, nil, txErr.InstructionError, timings)
			return txFeeInfo, processTransactionComputeUnits(execCtx), err

		default:
			return nil, processTransactionComputeUnits(execCtx), txErr.InstructionError
		}
	}

	// Successful execution path
	txFeeInfo := output.FeeInfo

	// Fee divergence check
	if txMeta != nil && txFeeInfo.TotalFee != txMeta.Fee {
		mlog.Log.Errorf("[run:%s] DIVERGENCE in slot %d: tx %s fee mismatch: mithril=%d, onchain=%d",
			CurrentRunID, slotCtx.Slot, tx.Signatures[0], txFeeInfo.TotalFee, txMeta.Fee)
		panic(fmt.Sprintf("tx %s fee divergence: totalFee was %d, but onchain fee was %d", tx.Signatures[0], txFeeInfo.TotalFee, txMeta.Fee))
	}

	// Debug logging
	if debugTx && execCtx != nil {
		if logRecorder, ok := execCtx.Log.(*sealevel.LogRecorder); ok {
			for _, l := range logRecorder.Logs {
				mlog.Log.Debugf("%s", l)
			}
		}
	}

	// CU divergence check (non-failing)
	if txMeta != nil && txMeta.ComputeUnitsConsumed != nil {
		cuUsed := execCtx.ComputeMeter.Used()
		if *txMeta.ComputeUnitsConsumed != cuUsed {
			discrepancy := max(cuUsed, *txMeta.ComputeUnitsConsumed) - min(cuUsed, *txMeta.ComputeUnitsConsumed)
			var sign byte
			if cuUsed > *txMeta.ComputeUnitsConsumed {
				sign = '+'
			} else {
				sign = '-'
			}
			mlog.Log.Infof("tx %s CU divergence: used was %d but onchain CU consumed was %d (%c%d discrepancy) [non-failing]", tx.Signatures[0], cuUsed, *txMeta.ComputeUnitsConsumed, sign, discrepancy)
		}
	}

	// Post-balance divergence check (only if tx succeeded)
	start = time.Now()
	if txMeta != nil {
		var errBuf strings.Builder
		for count := uint64(0); count < uint64(len(tx.Message.AccountKeys)); count++ {
			txAcct, err := execCtx.TransactionContext.Accounts.GetAccount(count)
			if err != nil {
				panic(fmt.Sprintf("unable to get tx acct %d whilst checking for post-balances divergences", count))
			}

			if !isNativeProgram(txAcct.Key) && !txAcct.IsDummy {
				if txAcct.Lamports != txMeta.PostBalances[count] {
					errBuf.WriteString(fmt.Sprintf(
						" - lamport balance for %s was %d but onchain lamport balance was %d\n%s\n",
						txAcct.Key, txAcct.Lamports, txMeta.PostBalances[count], util.PrettyPrintAcct(txAcct)))
				}
			}
			execCtx.TransactionContext.Accounts.Unlock(count)
		}
		if errBuf.Len() > 0 {
			mlog.Log.Errorf("[run:%s] DIVERGENCE in slot %d: tx %s post-balance mismatches detected",
				CurrentRunID, slotCtx.Slot, tx.Signatures[0])
			msg := fmt.Sprintf("tx %s post-balance divergences:", tx.Signatures[0]) + errBuf.String()
			panic(msg)
		}
	}
	timings.AddTimingSince(metrics.TransactionPostBalanceDivergenceCheck, start)

	// Trailing-verifier capture (successful tx): fee + status + pre AND post
	// balances, with the native/dummy comparability mask. Read-only walk;
	// the execution context is not modified.
	if captureTx {
		n := len(tx.Message.AccountKeys)
		post := make([]uint64, n)
		for count := 0; count < n; count++ {
			txAcct, aerr := execCtx.TransactionContext.Accounts.GetAccount(uint64(count))
			if aerr != nil {
				continue
			}
			post[count] = txAcct.Lamports
			execCtx.TransactionContext.Accounts.Unlock(uint64(count))
		}
		var fee uint64
		if txFeeInfo != nil {
			fee = txFeeInfo.TotalFee
		}
		recordTxExecCapture(slotCtx.Slot, tx.Signatures[0], &txExecRecord{
			Fee:      fee,
			Failed:   false,
			Pre:      output.PreBalances,
			Post:     post,
			SkipMask: txComparabilityMask(execCtx, n),
		})
	}

	// Apply state changes to slotCtx
	if slotCtx.Replay {
		start = time.Now()
	}
	if err := applySuccessfulTransactionState(slotCtx, execCtx, output.ExecutionResult); err != nil {
		panic(fmt.Sprintf("unable to apply successful transaction %s in slot %d: %v", tx.Signatures[0], slotCtx.Slot, err))
	}
	if slotCtx.Replay {
		timings.AddTimingSince(metrics.TransactionTxUpdateAccounts, start)
	}

	return txFeeInfo, processTransactionComputeUnits(execCtx), nil
}

func isDebugTransaction(tx *solana.Transaction, dbgOpts *DebugOptions) bool {
	return len(tx.Signatures) > 0 && dbgOpts != nil && dbgOpts.IsDebugTx(tx.Signatures[0])
}

// transactionExecutionInput is the replay execution input for tx; every
// execution of a replayed transaction, early or not, must use it.
func transactionExecutionInput(slotCtx *sealevel.SlotCtx, tx *solana.Transaction, txMeta *rpc.TransactionMeta, arena *arena.Arena[sealevel.BorrowedAccount], debugTx, captureTx bool) LoadAndExecuteTransactionInput {
	return LoadAndExecuteTransactionInput{
		SlotCtx:     slotCtx,
		Transaction: tx,
		Arena:       arena,
		TxMeta:      txMeta,
		LeanResult:  true,
		// On-chain metadata and the trailing verifier are the only replay
		// consumers of pre-balances. Ordinary production transactions skip it.
		CapturePreBalances: txMeta != nil || captureTx,
		RecordLogs:         debugTx,
		SkipTimingMetrics:  SkipPhaseTimers,
	}
}

// txComparabilityMask marks account indices the trailing verifier must not
// compare: native programs (mithril models their account bodies differently)
// and dummy placeholders for accounts that did not exist. Mirrors the skip
// rules of the RPC-mode pre/post-balance divergence checks.
func txComparabilityMask(execCtx *sealevel.ExecutionCtx, numAccts int) []byte {
	mask := make([]byte, (numAccts+7)/8)
	if execCtx == nil {
		for i := range mask {
			mask[i] = 0xFF
		}
		return mask
	}
	accts := execCtx.TransactionContext.Accounts.Accounts
	for i := 0; i < numAccts; i++ {
		if i >= len(accts) || accts[i] == nil {
			setMaskBit(mask, i)
			continue
		}
		if isNativeProgram(accts[i].Key) || accts[i].IsDummy {
			setMaskBit(mask, i)
		}
	}
	return mask
}
