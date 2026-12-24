package costmodel

import (
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

var (
	secp256kPrecompileID  solana.PublicKey = addresses.Secp256kPrecompileAddr
	ed25519PrecompileID   solana.PublicKey = addresses.Ed25519PrecompileAddr
	secp256r1PrecompileID solana.PublicKey = addresses.Secp256r1PrecompileAddr
)

// TransactionCost is the estimated block-cost budget a transaction consumes.
type TransactionCost struct {
	SignatureCost              uint64
	WriteLockCost              uint64
	DataBytesCost              uint64
	ProgramsExecutionCost      uint64
	LoadedAccountsDataSizeCost uint64
	AllocatedAccountsDataSize  uint64
	WritableAccounts           []solana.PublicKey
	WireSize                   int
}

func (c TransactionCost) Sum() uint64 {
	return c.SignatureCost +
		c.WriteLockCost +
		c.DataBytesCost +
		c.ProgramsExecutionCost +
		c.LoadedAccountsDataSizeCost
}

// WithActualUsage replaces the requested execution and loaded-accounts cost
// with what execution consumed. Recording it is the same as recording c and
// rebating it, so a check made after execution can admit on actual usage.
func (c TransactionCost) WithActualUsage(actualExec, actualLoaded uint64) TransactionCost {
	c.ProgramsExecutionCost = actualExec
	c.LoadedAccountsDataSizeCost = actualLoaded
	return c
}

// EstimateTransactionCost applies the protocol cost model to a parsed transaction.
func EstimateTransactionCost(tx *solana.Transaction, feats *features.Features) (TransactionCost, error) {
	if tx == nil {
		return TransactionCost{}, nil
	}

	instrs, _, err := replayInstrsAndAcctMetas(tx, feats)
	if err != nil {
		return TransactionCost{}, err
	}

	limits, err := sealevel.ComputeBudgetLimitsForTransaction(tx, instrs, feats)
	if err != nil {
		// A compute-budget parse failure yields zero execution cost; the transaction will not execute.
		return TransactionCost{
			SignatureCost:    signatureCost(tx, instrs, feats),
			WriteLockCost:    writeLockCost(countWriteLocks(tx)),
			DataBytesCost:    instructionDataCost(tx),
			WritableAccounts: writableAccounts(tx),
		}, nil
	}

	return EstimatePreparedTransactionCost(tx, instrs, limits, feats), nil
}

// EstimatePreparedTransactionCost reuses successfully parsed instructions and
// compute limits from the same immutable transaction and feature snapshot.
func EstimatePreparedTransactionCost(tx *solana.Transaction, instrs []sealevel.Instruction, limits *sealevel.ComputeBudgetLimits, feats *features.Features) TransactionCost {
	writable := writableAccounts(tx)
	loadedDataCost := loadedAccountsDataSizeCost(limits.LoadedAccountBytes)
	// Banking-stage admission must reserve at least one page for the fee
	// payer, including V1 transactions whose inline loaded-data limit is zero.
	// Agave applies this floor in QosService after calculating the raw cost.
	loadedDataCost = max(loadedDataCost, uint64(HeapCost))
	return TransactionCost{
		SignatureCost:              signatureCost(tx, instrs, feats),
		WriteLockCost:              writeLockCost(uint64(len(writable))),
		DataBytesCost:              instructionDataCost(tx),
		ProgramsExecutionCost:      uint64(limits.ComputeUnitLimit),
		LoadedAccountsDataSizeCost: loadedDataCost,
		AllocatedAccountsDataSize:  estimateAllocDelta(instrs, feats),
		WritableAccounts:           writable,
	}
}

// ExecutedCostUnits prices a sanitized, resolved transaction. The receipt
// charges actual usage, not the maximum reservation used for admission.
func ExecutedCostUnits(tx *solana.Transaction, instrs []sealevel.Instruction, feats *features.Features, units uint64, loaded uint32) uint64 {
	h := tx.Message.Header
	locks := len(tx.Message.AccountKeys) - int(h.NumReadonlySignedAccounts) - int(h.NumReadonlyUnsignedAccounts)
	for _, lookup := range tx.Message.AddressTableLookups {
		locks -= len(lookup.ReadonlyIndexes)
	}
	return signatureCost(tx, instrs, feats) + writeLockCost(uint64(locks)) +
		instructionDataCost(tx) + units + loadedAccountsDataSizeCost(loaded)
}

func signatureCost(tx *solana.Transaction, instrs []sealevel.Instruction, feats *features.Features) uint64 {
	cost := uint64(len(tx.Signatures)) * SignatureCost
	ed25519Cost := uint64(Ed25519VerifyCost)
	if feats != nil && feats.IsActive(features.Ed25519PrecompileVerifyStrict) {
		ed25519Cost = Ed25519VerifyStrictCost
	}
	secp256r1Enabled := feats != nil && feats.IsActive(features.EnableSecp256r1Precompile)

	for _, instr := range instrs {
		if len(instr.Data) == 0 {
			continue
		}
		numSignatures := uint64(instr.Data[0])
		switch instr.ProgramId {
		case secp256kPrecompileID:
			cost += numSignatures * Secp256k1VerifyCost
		case ed25519PrecompileID:
			cost += numSignatures * ed25519Cost
		case secp256r1PrecompileID:
			if secp256r1Enabled {
				cost += numSignatures * Secp256r1VerifyCost
			}
		}
	}
	return cost
}

func writeLockCost(num uint64) uint64 {
	return num * WriteLockUnits
}

func instructionDataCost(tx *solana.Transaction) uint64 {
	var bytes uint64
	for _, ix := range tx.Message.Instructions {
		bytes += uint64(len(ix.Data))
	}
	if InstructionDataBytesCost == 0 {
		return 0
	}
	return bytes / InstructionDataBytesCost
}

func loadedAccountsDataSizeCost(bytes uint32) uint64 {
	pages := (uint64(bytes) + AccountDataCostPageSize - 1) / AccountDataCostPageSize
	return pages * HeapCost
}

// LoadedAccountsDataSizeCost is the protocol page charge for loaded account bytes.
func LoadedAccountsDataSizeCost(bytes uint32) uint64 {
	return loadedAccountsDataSizeCost(bytes)
}

func countWriteLocks(tx *solana.Transaction) uint64 {
	return uint64(len(writableAccounts(tx)))
}

// writableAccounts returns the accounts tx write-locks. For a v0 message with
// resolved address-table lookups, the header describes only the static keys,
// and the writable looked-up addresses follow them; an unresolved message only
// contributes its static keys, so cost it after resolution.
func writableAccounts(tx *solana.Transaction) []solana.PublicKey {
	if tx == nil {
		return nil
	}
	hdr := tx.Message.Header
	numSigners := int(hdr.NumRequiredSignatures)
	numKeys := len(tx.Message.AccountKeys)
	var writableLookups []solana.PublicKey
	if tx.Message.GetVersion() == solana.MessageVersionV0 && tx.Message.IsResolved() {
		numStatic := numKeys - tx.Message.AddressTableLookups.NumLookups()
		if numStatic < 0 {
			numStatic = 0
		}
		lookupEnd := numStatic + tx.Message.AddressTableLookups.NumWritableLookups()
		if lookupEnd > numKeys {
			lookupEnd = numKeys
		}
		writableLookups = tx.Message.AccountKeys[numStatic:lookupEnd]
		numKeys = numStatic
	}
	if numKeys == 0 {
		return append([]solana.PublicKey(nil), writableLookups...)
	}
	numWritableSigners := numSigners - int(hdr.NumReadonlySignedAccounts)
	if numWritableSigners < 0 {
		numWritableSigners = 0
	}
	numWritableNonSigners := numKeys - numSigners - int(hdr.NumReadonlyUnsignedAccounts)
	if numWritableNonSigners < 0 {
		numWritableNonSigners = 0
	}
	out := make([]solana.PublicKey, 0, numWritableSigners+numWritableNonSigners+len(writableLookups))
	for i := 0; i < numWritableSigners && i < numKeys; i++ {
		out = append(out, tx.Message.AccountKeys[i])
	}
	start := numSigners
	end := numKeys - int(hdr.NumReadonlyUnsignedAccounts)
	if end < start {
		end = start
	}
	for i := start; i < end; i++ {
		out = append(out, tx.Message.AccountKeys[i])
	}
	return append(out, writableLookups...)
}

func estimateAllocDelta(instrs []sealevel.Instruction, feats *features.Features) uint64 {
	_ = instrs
	_ = feats
	return 0
}

func replayInstrsAndAcctMetas(tx *solana.Transaction, feats *features.Features) ([]sealevel.Instruction, [][]sealevel.AccountMeta, error) {
	programIDs, err := tx.GetProgramIDs()
	if err != nil {
		return nil, nil, err
	}
	programIDSet := make(map[solana.PublicKey]struct{}, len(programIDs))
	for _, pid := range programIDs {
		programIDSet[pid] = struct{}{}
	}
	upgradeableLoaderPresent := false
	for _, key := range tx.Message.AccountKeys {
		if key == addresses.BpfLoaderUpgradeableAddr {
			upgradeableLoaderPresent = true
			break
		}
	}
	demoteProgramIDs := !upgradeableLoaderPresent

	instrs := make([]sealevel.Instruction, 0, len(tx.Message.Instructions))
	acctMetasPerInstr := make([][]sealevel.AccountMeta, 0, len(tx.Message.Instructions))
	for _, compiled := range tx.Message.Instructions {
		programID, err := tx.ResolveProgramIDIndex(compiled.ProgramIDIndex)
		if err != nil {
			return nil, nil, err
		}
		ams, err := compiled.ResolveInstructionAccounts(&tx.Message)
		if err != nil {
			return nil, nil, err
		}
		metas := make([]sealevel.AccountMeta, 0, len(ams))
		for _, am := range ams {
			metas = append(metas, sealevel.AccountMeta{
				Pubkey:     am.PublicKey,
				IsSigner:   am.IsSigner,
				IsWritable: isWritableForCost(am, programIDSet, demoteProgramIDs, feats),
			})
		}
		instrs = append(instrs, sealevel.Instruction{
			Accounts:  metas,
			ProgramId: programID,
			Data:      compiled.Data,
		})
		acctMetasPerInstr = append(acctMetasPerInstr, metas)
	}
	return instrs, acctMetasPerInstr, nil
}

func isWritableForCost(am *solana.AccountMeta, programIDSet map[solana.PublicKey]struct{}, demote bool, feats *features.Features) bool {
	if !am.IsWritable {
		return false
	}
	if demote {
		if _, ok := programIDSet[am.PublicKey]; ok {
			return false
		}
	}
	_ = feats
	return true
}
