package replay

import (
	"encoding/binary"
	"math"
	"slices"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/safemath"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

// Account clone tracking for profiling copy-on-write optimization potential
var (
	// Per-transaction account load stats (accounts referenced by tx execution)
	TxAcctsLoaded      atomic.Uint64 // Total accounts loaded into tx contexts
	TxAcctsLoadedBytes atomic.Uint64 // Total bytes referenced by tx contexts

	// Per-transaction copy-on-write clone stats (first write in TransactionAccounts.Touch)
	TxAcctsCloned        atomic.Uint64 // Total accounts cloned on first write
	TxAcctsClonedBytes   atomic.Uint64 // Total bytes cloned on first write
	TxAcctsReplacedBytes atomic.Uint64 // Old bytes SetData replaced on first write without cloning

	// Per-transaction modification stats (touched in handleModifiedAccounts)
	TxAcctsTouched      atomic.Uint64 // Total accounts actually modified
	TxAcctsTouchedBytes atomic.Uint64 // Total bytes of modified account data

	// Transaction count for averaging
	TxCount atomic.Uint64
)

// CloneStats holds account clone/modify metrics for reporting
type CloneStats struct {
	AcctsLoaded        uint64 // Accounts loaded into tx contexts
	AcctsLoadedBytes   uint64 // Bytes referenced by tx contexts
	AcctsCloned        uint64 // Accounts loaded (cloned)
	AcctsClonedBytes   uint64 // Bytes cloned
	AcctsReplacedBytes uint64 // Old bytes replaced without cloning
	AcctsTouched       uint64 // Accounts modified
	AcctsTouchedBytes  uint64 // Bytes of modified accounts
	TxCount            uint64 // Number of transactions
}

// GetAndResetCloneStats returns current clone stats and resets counters
func GetAndResetCloneStats() CloneStats {
	return CloneStats{
		AcctsLoaded:        TxAcctsLoaded.Swap(0),
		AcctsLoadedBytes:   TxAcctsLoadedBytes.Swap(0),
		AcctsCloned:        TxAcctsCloned.Swap(0),
		AcctsClonedBytes:   TxAcctsClonedBytes.Swap(0),
		AcctsReplacedBytes: TxAcctsReplacedBytes.Swap(0),
		AcctsTouched:       TxAcctsTouched.Swap(0),
		AcctsTouchedBytes:  TxAcctsTouchedBytes.Swap(0),
		TxCount:            TxCount.Swap(0),
	}
}

func recordTxAcctCowClone(oldDataLen, copiedBytes uint64) {
	TxAcctsCloned.Add(1)
	TxAcctsClonedBytes.Add(copiedBytes)
	TxAcctsReplacedBytes.Add(oldDataLen - copiedBytes)
}

// sharedAccount is how the loaders read an account: from overrides when the
// key is there (an early execution's predicted accounts, so every check sees
// the account the execution and the turn's validation see), else from slot
// state.
func sharedAccount(slotCtx *sealevel.SlotCtx, overrides map[solana.PublicKey]*accounts.Account, key solana.PublicKey) (*accounts.Account, error) {
	if acct, ok := overrides[key]; ok {
		return acct, nil
	}
	return slotCtx.GetAccountShared(key)
}

func loadAndValidateTxAccts(slotCtx *sealevel.SlotCtx, txAcctMetas []*solana.AccountMeta, tx *solana.Transaction, instrs []sealevel.Instruction, instrsAcct *accounts.Account, loadedAcctBytesLimit uint32, overrides map[solana.PublicKey]*accounts.Account) (*sealevel.TransactionAccounts, []*solana.AccountMeta, uint32, error) {
	var loadedBytesAccumulator uint32
	if txAcctMetas == nil {
		var err error
		txAcctMetas, err = tx.AccountMetaList()
		if err != nil {
			return nil, nil, loadedBytesAccumulator, err
		}
	}

	var programIdIdxs []uint64
	instructionAcctPubkeys := make(map[solana.PublicKey]struct{}, len(tx.Message.AccountKeys))

	for instrIdx, instr := range tx.Message.Instructions {
		programIdIdxs = append(programIdIdxs, uint64(instr.ProgramIDIndex))
		ias := instrs[instrIdx].Accounts
		for _, ia := range ias {
			instructionAcctPubkeys[ia.Pubkey] = struct{}{}
		}
	}

	acctsForTx := make([]*accounts.Account, 0, len(txAcctMetas))
	acctsShared := make([]bool, 0, len(txAcctMetas))
	convertedAcctMetas := make([]*sealevel.AccountMeta, 0, len(txAcctMetas))
	// Allocate values once; every pointer remains stable for the transaction lifetime.
	convertedAcctMetaValues := make([]sealevel.AccountMeta, len(txAcctMetas))
	var loadedAcctCount uint64
	var loadedAcctBytes uint64
	var err error

	for idx, acctMeta := range txAcctMetas {
		var acct *accounts.Account
		var isInstructionsSysvarAcct bool
		var isSharedAcct bool

		_, instrContainsAcctMeta := instructionAcctPubkeys[acctMeta.PublicKey]
		if acctMeta.PublicKey == sealevel.SysvarInstructionsAddr {
			if instrsAcct == nil {
				return nil, nil, loadedBytesAccumulator, TxErrMaxLoadedAccountsDataSizeExceeded
			}
			acct = instrsAcct
			isInstructionsSysvarAcct = true
		} else if !slotCtx.Features.IsActive(features.DisableAccountLoaderSpecialCase) && slices.Contains(programIdIdxs, uint64(idx)) && !acctMeta.IsWritable && !instrContainsAcctMeta {
			tmp, err := sharedAccount(slotCtx, overrides, acctMeta.PublicKey)
			if err != nil {
				return nil, nil, loadedBytesAccumulator, err
			}
			acct = &accounts.Account{Key: acctMeta.PublicKey, Owner: tmp.Owner, Executable: true, IsDummy: true}
		} else {
			acct, err = sharedAccount(slotCtx, overrides, acctMeta.PublicKey)
			if err != nil {
				return nil, nil, loadedBytesAccumulator, err
			}
			isSharedAcct = true
		}

		if !isInstructionsSysvarAcct {
			loadedBytesAccumulator = safemath.SaturatingAddU32(loadedBytesAccumulator, uint32(len(acct.Data)))
			if loadedBytesAccumulator > loadedAcctBytesLimit {
				return nil, nil, min(loadedBytesAccumulator, loadedAcctBytesLimit), TxErrMaxLoadedAccountsDataSizeExceeded
			}
		}

		acctsForTx = append(acctsForTx, acct)
		acctsShared = append(acctsShared, isSharedAcct)
		convertedAcctMetaValues[idx] = sealevel.AccountMeta{Pubkey: acctMeta.PublicKey, IsSigner: acctMeta.IsSigner, IsWritable: acctMeta.IsWritable}
		convertedAcctMetas = append(convertedAcctMetas, &convertedAcctMetaValues[idx])
		if isSharedAcct {
			loadedAcctCount++
			loadedAcctBytes += uint64(len(acct.Data))
		}
	}

	transactionAccts := sealevel.NewTransactionAccountsFromRefs(acctsForTx, acctsShared)
	transactionAccts.AcctMetas = convertedAcctMetas
	transactionAccts.OnFirstWriteDetach = recordTxAcctCowClone
	TxAcctsLoaded.Add(loadedAcctCount)
	TxAcctsLoadedBytes.Add(loadedAcctBytes)

	removeAcctsExecutableFlagChecks := slotCtx.Features.IsActive(features.RemoveAccountsExecutableFlagChecks)
	validatedLoaders := make(map[solana.PublicKey]struct{}, 4) // Usually ≤4 loaders

	for _, instr := range instrs {
		if instr.ProgramId == addresses.NativeLoaderAddr {
			continue
		}

		programAcct, err := sharedAccount(slotCtx, overrides, instr.ProgramId)
		if err != nil {
			return nil, nil, loadedBytesAccumulator, TxErrProgramAccountNotFound
		}

		if programAcct.Lamports == 0 {
			return nil, nil, loadedBytesAccumulator, TxErrProgramAccountNotFound
		}

		if !removeAcctsExecutableFlagChecks && !programAcct.Executable {
			return nil, nil, loadedBytesAccumulator, TxErrInvalidProgramForExecution
		}

		owner := programAcct.Owner
		if owner == addresses.NativeLoaderAddr {
			continue
		}

		_, exists := validatedLoaders[owner]
		if !exists {
			var ownerAcct *accounts.Account
			ownerAcct, err = sharedAccount(slotCtx, overrides, owner)
			if err != nil {
				ownerAcct, err = slotCtx.GetAccountFromAccountsDb(owner)
				if err != nil {
					return nil, nil, loadedBytesAccumulator, TxErrInvalidProgramForExecution
				}
			}

			if ownerAcct.Owner != addresses.NativeLoaderAddr || (!removeAcctsExecutableFlagChecks && !ownerAcct.Executable) {
				return nil, nil, loadedBytesAccumulator, TxErrInvalidProgramForExecution
			}

			loadedBytesAccumulator = safemath.SaturatingAddU32(loadedBytesAccumulator, uint32(len(ownerAcct.Data)))
			if loadedBytesAccumulator > loadedAcctBytesLimit {
				return nil, nil, min(loadedBytesAccumulator, loadedAcctBytesLimit), TxErrMaxLoadedAccountsDataSizeExceeded
			}

			validatedLoaders[owner] = struct{}{}
		}
	}

	return transactionAccts, txAcctMetas, loadedBytesAccumulator, nil
}

const (
	txAcctBaseSize          = 64
	addrLookupTableBaseSize = 8248
)

type loadedAcctSizeAccumulatorSimd186 struct {
	limit                 uint64
	accumulator           uint64
	acctKeys              []solana.PublicKey
	additionalLoadedAccts []solana.PublicKey
	additionalBuf         [8]solana.PublicKey
	slotCtx               *sealevel.SlotCtx
	overrides             map[solana.PublicKey]*accounts.Account
}

func NewLoadedAcctSizeAccumulatorSimd186(
	slotCtx *sealevel.SlotCtx,
	limit uint64,
	acctKeys []solana.PublicKey) *loadedAcctSizeAccumulatorSimd186 {
	a := &loadedAcctSizeAccumulatorSimd186{
		limit:    limit,
		acctKeys: acctKeys,
		slotCtx:  slotCtx,
	}
	a.additionalLoadedAccts = a.additionalBuf[:0]
	return a
}

func (accum *loadedAcctSizeAccumulatorSimd186) wasAlreadyCounted(pubkey solana.PublicKey) bool {
	for _, addr := range accum.acctKeys {
		if addr == pubkey {
			return true
		}
	}
	for _, addr := range accum.additionalLoadedAccts {
		if addr == pubkey {
			return true
		}
	}
	return false
}

func (accum *loadedAcctSizeAccumulatorSimd186) add(amount uint64) error {
	accum.accumulator = safemath.SaturatingAddU64(accum.accumulator, amount)
	if accum.accumulator > accum.limit {
		return TxErrMaxLoadedAccountsDataSizeExceeded
	}
	return nil
}

func (accum *loadedAcctSizeAccumulatorSimd186) loadedAccountsDataSize() uint32 {
	return uint32(min(accum.accumulator, accum.limit))
}

func (accum *loadedAcctSizeAccumulatorSimd186) collectAcct(acct *accounts.Account) error {
	if acct.Key == sealevel.SysvarInstructionsAddr || acct.Lamports == 0 {
		return nil
	}

	acctLen := uint64(len(acct.Data))
	accum.accumulator = safemath.SaturatingAddU64(accum.accumulator, safemath.SaturatingAddU64(acctLen, txAcctBaseSize))
	if accum.accumulator > accum.limit {
		return TxErrMaxLoadedAccountsDataSizeExceeded
	}

	if acct.Owner == addresses.BpfLoaderUpgradeableAddr &&
		len(acct.Data) >= 36 &&
		binary.LittleEndian.Uint32(acct.Data[:4]) == sealevel.UpgradeableLoaderStateTypeProgram {
		var programDataAddr solana.PublicKey
		copy(programDataAddr[:], acct.Data[4:36])
		if !accum.wasAlreadyCounted(programDataAddr) {
			floorActive := accum.slotCtx.Features.IsActive(features.LoaderV3ProgramDataSizeFloor)
			programDataLen, exists := accum.programDataLen(programDataAddr, floorActive)
			var chargedSize uint64
			if floorActive {
				// Agave charges this minimum even for missing or closed ProgramData.
				// Explicit transaction accounts and repeated implicit references are
				// excluded by wasAlreadyCounted above.
				chargedSize = safemath.SaturatingAddU64(txAcctBaseSize,
					max(programDataLen, upgradeableLoaderProgramDataMetadataSize))
			} else if exists {
				chargedSize = safemath.SaturatingAddU64(txAcctBaseSize, programDataLen)
			}
			if err := accum.add(chargedSize); err != nil {
				return err
			}
			accum.additionalLoadedAccts = append(accum.additionalLoadedAccts, programDataAddr)
		}
	}

	return nil
}

// programDataLen preserves current-bank precedence. For the new accounting
// rule, zero-lamport accounts are absent, as in Agave's account loader. Borrow
// the immutable parent to inspect its lamports without copying program bytes.
// Keep the legacy metadata-only read unchanged before feature activation.
func (accum *loadedAcctSizeAccumulatorSimd186) programDataLen(key solana.PublicKey, floorActive bool) (uint64, bool) {
	acct, err := sharedAccount(accum.slotCtx, accum.overrides, key)
	if err != nil {
		if accum.slotCtx.UnrootedRead == nil && accum.slotCtx.AccountsDb == nil {
			return 0, false
		}
		if !floorActive {
			size, err := accum.slotCtx.GetAccountDataLenFromAccountsDb(key)
			return size, err == nil
		}
		acct, err = accum.slotCtx.ParentAccountReadOnly(key)
	}
	if err != nil || acct == nil || (floorActive && acct.Lamports == 0) {
		return 0, false
	}
	return uint64(len(acct.Data)), true
}

// isLoaderAcct includes the abandoned loader v4, as Agave's PROGRAM_OWNERS
// does: calling a program it owns fails the instruction, not the load.
func isLoaderAcct(owner solana.PublicKey) bool {
	return owner == addresses.BpfLoaderUpgradeableAddr ||
		owner == addresses.BpfLoader2Addr ||
		owner == addresses.BpfLoaderDeprecatedAddr ||
		owner == addresses.LoaderV4Addr
}

func loadAndValidateTxAcctsSimd186(slotCtx *sealevel.SlotCtx, txAcctMetas []*solana.AccountMeta, tx *solana.Transaction, instrs []sealevel.Instruction, instrsAcct *accounts.Account, loadedAcctBytesLimit uint32, overrides map[solana.PublicKey]*accounts.Account) (*sealevel.TransactionAccounts, []*solana.AccountMeta, uint32, error) {
	if txAcctMetas == nil {
		var err error
		txAcctMetas, err = tx.AccountMetaList()
		if err != nil {
			return nil, nil, 0, err
		}
	}

	acctKeys := tx.Message.AccountKeys
	accumulator := loadedAcctSizeAccumulatorSimd186{
		limit:     uint64(loadedAcctBytesLimit),
		acctKeys:  acctKeys,
		slotCtx:   slotCtx,
		overrides: overrides,
	}
	accumulator.additionalLoadedAccts = accumulator.additionalBuf[:0]

	addrTableLookupCost := safemath.SaturatingMulU64(uint64(len(tx.Message.AddressTableLookups)), addrLookupTableBaseSize)
	err := accumulator.add(addrTableLookupCost)
	if err != nil {
		return nil, nil, accumulator.loadedAccountsDataSize(), err
	}

	// Memoize accounts loaded in Pass 1
	// Use slice indexed by account position (same ordering as txAcctMetas)
	acctCache := make([]*accounts.Account, len(acctKeys))

	for i, pubkey := range acctKeys {
		var acct *accounts.Account
		if pubkey == sealevel.SysvarInstructionsAddr {
			if instrsAcct == nil {
				return nil, nil, accumulator.loadedAccountsDataSize(), TxErrMaxLoadedAccountsDataSizeExceeded
			}
			acct = instrsAcct
		} else {
			acct, err = sharedAccount(slotCtx, overrides, pubkey)
			if err != nil && slotCtx.AccountsDb != nil {
				// Fall back to full accountsdb so native programs
				// (System, BPF Loader, etc.) and other always-on
				// accounts are loaded even when the per-slot
				// MemAccounts didn't reference them.
				acct, err = slotCtx.GetAccountFromAccountsDb(pubkey)
			}
			if err != nil {
				// Empty default for genuinely absent pubkeys; matches
				// Agave load_transaction_account (rent_epoch = SIMD-0267).
				acct = &accounts.Account{
					Key:       pubkey,
					Owner:     addresses.SystemProgramAddr,
					RentEpoch: math.MaxUint64,
				}
			}
		}
		acctCache[i] = acct // Cache by index for reuse in Pass 2
		err = accumulator.collectAcct(acct)
		if err != nil {
			return nil, nil, accumulator.loadedAccountsDataSize(), err
		}
	}

	skipLegacyMap := slotCtx.Features.IsActive(features.DisableAccountLoaderSpecialCase)
	var isProgramIdx []bool
	var instructionAcctPubkeys map[solana.PublicKey]struct{}
	if !skipLegacyMap {
		isProgramIdx = make([]bool, len(acctKeys))
		instructionAcctPubkeys = make(map[solana.PublicKey]struct{}, len(acctKeys))
		for instrIdx, instr := range tx.Message.Instructions {
			i := int(instr.ProgramIDIndex)
			if i >= 0 && i < len(isProgramIdx) {
				isProgramIdx[i] = true
			}
			ias := instrs[instrIdx].Accounts
			for _, ia := range ias {
				instructionAcctPubkeys[ia.Pubkey] = struct{}{}
			}
		}
	}

	acctsForTx := make([]*accounts.Account, 0, len(txAcctMetas))
	acctsShared := make([]bool, 0, len(txAcctMetas))
	convertedAcctMetas := make([]*sealevel.AccountMeta, 0, len(txAcctMetas))
	// Allocate values once; every pointer remains stable for the transaction lifetime.
	convertedAcctMetaValues := make([]sealevel.AccountMeta, len(txAcctMetas))
	var loadedAcctCount uint64
	var loadedAcctBytes uint64

	for idx, acctMeta := range txAcctMetas {
		var acct *accounts.Account
		var isSharedAcct bool
		cached := acctCache[idx] // Reuse account from Pass 1

		var instrContainsAcctMeta bool
		if !skipLegacyMap {
			_, instrContainsAcctMeta = instructionAcctPubkeys[acctMeta.PublicKey]
		}
		if acctMeta.PublicKey == sealevel.SysvarInstructionsAddr {
			acct = instrsAcct
		} else if !skipLegacyMap && isProgramIdx[idx] && !acctMeta.IsWritable && !instrContainsAcctMeta {
			// Dummy account case - only need owner from cached account
			acct = &accounts.Account{Key: acctMeta.PublicKey, Owner: cached.Owner, Executable: true, IsDummy: true}
		} else {
			// Normal case - use cached account directly
			acct = cached
			isSharedAcct = true
		}

		acctsForTx = append(acctsForTx, acct)
		acctsShared = append(acctsShared, isSharedAcct)
		convertedAcctMetaValues[idx] = sealevel.AccountMeta{Pubkey: acctMeta.PublicKey, IsSigner: acctMeta.IsSigner, IsWritable: acctMeta.IsWritable}
		convertedAcctMetas = append(convertedAcctMetas, &convertedAcctMetaValues[idx])
		if isSharedAcct {
			loadedAcctCount++
			loadedAcctBytes += uint64(len(acct.Data))
		}
	}

	transactionAccts := sealevel.NewTransactionAccountsFromRefs(acctsForTx, acctsShared)
	transactionAccts.AcctMetas = convertedAcctMetas
	transactionAccts.OnFirstWriteDetach = recordTxAcctCowClone
	TxAcctsLoaded.Add(loadedAcctCount)
	TxAcctsLoadedBytes.Add(loadedAcctBytes)

	removeAcctsExecutableFlagChecks := slotCtx.Features.IsActive(features.RemoveAccountsExecutableFlagChecks)

	for instrIdx, instr := range instrs {
		// Use cached account via ProgramIDIndex from tx.Message
		programIdx := int(tx.Message.Instructions[instrIdx].ProgramIDIndex)
		var programAcct *accounts.Account
		if programIdx >= 0 && programIdx < len(acctCache) {
			programAcct = acctCache[programIdx]
		}

		// Fallback if not in cache or out of bounds
		if programAcct == nil {
			var err error
			programAcct, err = sharedAccount(slotCtx, overrides, instr.ProgramId)
			if err != nil {
				programAcct, err = slotCtx.GetAccountFromAccountsDb(instr.ProgramId)
				if err != nil {
					return nil, nil, accumulator.loadedAccountsDataSize(), TxErrProgramAccountNotFound
				}
			}
		}

		if programAcct.Lamports == 0 {
			return nil, nil, accumulator.loadedAccountsDataSize(), TxErrProgramAccountNotFound
		}

		if !removeAcctsExecutableFlagChecks && !programAcct.Executable {
			return nil, nil, accumulator.loadedAccountsDataSize(), TxErrInvalidProgramForExecution
		}

		owner := programAcct.Owner
		if owner != addresses.NativeLoaderAddr && !isLoaderAcct(owner) {
			return nil, nil, accumulator.loadedAccountsDataSize(), TxErrInvalidProgramForExecution
		}
	}

	TxCount.Add(1)
	return transactionAccts, txAcctMetas, accumulator.loadedAccountsDataSize(), nil
}
