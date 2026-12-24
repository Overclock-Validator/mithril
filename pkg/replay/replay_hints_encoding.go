package replay

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/gagliardetto/solana-go"
)

// The encoded form of one block's replay hints.
//
// Records follow the block's transaction order, so no signature is stored and
// a writable account is named by its position in the transaction's resolved
// account keys. The bytes therefore only mean something next to the block they
// were recorded for, which the block hash in the header pins.
//
//	magic "MHNT", version (1 byte), block hash (32 bytes), transaction count (uvarint)
//	per transaction:
//	  flags (1 byte)
//	  if hintRecordPresent:  compute in thousands of CU plus one (uvarint)
//	  if hintRecordTouched:  count (1 byte), then that many account positions (1 byte each)
//	  if hintRecordError:    transaction error type (1 byte), index (1 byte),
//	                         inner kind (1 byte), then by kind:
//	                           custom: code (4 bytes, little endian)
//	                           coded:  instruction error number (1 byte)
//	                           text:   length (1 byte), then the name
//
// A reader must reject a version it does not know. Unknown flag bits are
// rejected too, so a later field needs a new version or a new flag that old
// readers refuse.

const (
	replayHintsMagic   = "MHNT"
	replayHintsVersion = 1

	hintRecordPresent = 1 << 0
	hintRecordFailed  = 1 << 1
	hintRecordTouched = 1 << 2
	hintRecordError   = 1 << 3
	hintRecordKnown   = hintRecordPresent | hintRecordFailed | hintRecordTouched | hintRecordError

	hintInnerNone   = 0
	hintInnerCustom = 1
	hintInnerCoded  = 2
	hintInnerText   = 3

	// maxReplayHintTransactions bounds what a decoder allocates.
	maxReplayHintTransactions = 1 << 20
)

var (
	ErrReplayHintsEncoding = errors.New("replay hints: malformed encoding")
	ErrReplayHintsBlock    = errors.New("replay hints: recorded for another block")
)

// instructionErrorNames numbers the instruction errors this encoding stores in
// one byte, in canonical InstructionError variant order. The numbering belongs to
// this format: entries are only ever appended. A name that is not listed is
// stored as text.
var instructionErrorNames = [...]string{
	"GenericError", "InvalidArgument", "InvalidInstructionData", "InvalidAccountData",
	"AccountDataTooSmall", "InsufficientFunds", "IncorrectProgramId", "MissingRequiredSignature",
	"AccountAlreadyInitialized", "UninitializedAccount", "UnbalancedInstruction", "ModifiedProgramId",
	"ExternalAccountLamportSpend", "ExternalAccountDataModified", "ReadonlyLamportChange", "ReadonlyDataModified",
	"DuplicateAccountIndex", "ExecutableModified", "RentEpochModified", "NotEnoughAccountKeys",
	"AccountDataSizeChanged", "AccountNotExecutable", "AccountBorrowFailed", "AccountBorrowOutstanding",
	"DuplicateAccountOutOfSync", "Custom", "InvalidError", "ExecutableDataModified",
	"ExecutableLamportChange", "ExecutableAccountNotRentExempt", "UnsupportedProgramId", "CallDepth",
	"MissingAccount", "ReentrancyNotAllowed", "MaxSeedLengthExceeded", "InvalidSeeds",
	"InvalidRealloc", "ComputationalBudgetExceeded", "PrivilegeEscalation", "ProgramEnvironmentSetupFailure",
	"ProgramFailedToComplete", "ProgramFailedToCompile", "Immutable", "IncorrectAuthority",
	"BorshIoError", "AccountNotRentExempt", "InvalidAccountOwner", "ArithmeticOverflow",
	"UnsupportedSysvar", "IllegalOwner", "MaxAccountsDataAllocationsExceeded", "MaxAccountsExceeded",
	"MaxInstructionTraceLengthExceeded", "BuiltinProgramsMustConsumeComputeUnits",
}

var instructionErrorCodes = func() map[string]uint8 {
	codes := make(map[string]uint8, len(instructionErrorNames))
	for code, name := range instructionErrorNames {
		codes[name] = uint8(code)
	}
	return codes
}()

// ReplayHintError is a failed transaction's error in the small form kept with
// replay hints. Its JSON is the JSON of the TransactionError it was made from.
type ReplayHintError struct {
	Type TransactionErrorType
	// Index is the instruction index of an InstructionError or a
	// DuplicateInstruction, or the account index of the errors that name an
	// account. Zero otherwise.
	Index uint8
	// Inner is set for an InstructionError.
	Inner ReplayHintInstructionError
}

// ReplayHintInstructionError is the instruction's own error: a program's
// custom code, a named error, or neither.
type ReplayHintInstructionError struct {
	IsCustom bool
	Custom   uint32
	Name     string
}

// newReplayHintError returns the small form of txErr, or nil when txErr is nil
// or cannot be serialized in Solana JSON-RPC wire format.
func newReplayHintError(txErr *TransactionError) *ReplayHintError {
	if txErr == nil || txErr.ErrorType < 0 || txErr.ErrorType > 255 {
		return nil
	}
	hintErr := &ReplayHintError{Type: txErr.ErrorType}
	switch txErr.ErrorType {
	case TransactionErrorInstructionError:
		name, err := rpcInstrErrName(txErr.InstructionError)
		if err != nil {
			return nil
		}
		switch inner := name.(type) {
		case nil:
		case string:
			if len(inner) > 255 {
				return nil
			}
			hintErr.Inner.Name = inner
		case map[string]uint32:
			hintErr.Inner.IsCustom, hintErr.Inner.Custom = true, inner["Custom"]
		default:
			return nil
		}
		if txErr.InstructionIndex != nil {
			hintErr.Index = *txErr.InstructionIndex
		}
	case TransactionErrorDuplicateInstruction:
		if txErr.InstructionIndex != nil {
			hintErr.Index = *txErr.InstructionIndex
		}
	case TransactionErrorInsufficientFundsForRent, TransactionErrorProgramExecutionTemporarilyRestricted:
		if txErr.AccountIndex != nil {
			hintErr.Index = *txErr.AccountIndex
		}
	}
	return hintErr
}

// MarshalJSON writes the error in Solana JSON-RPC wire format, as
// TransactionError.MarshalJSON does.
func (e *ReplayHintError) MarshalJSON() ([]byte, error) {
	if e == nil {
		return []byte("null"), nil
	}
	switch e.Type {
	case TransactionErrorInstructionError:
		var inner any
		switch {
		case e.Inner.IsCustom:
			inner = map[string]uint32{"Custom": e.Inner.Custom}
		case e.Inner.Name != "":
			inner = e.Inner.Name
		}
		return json.Marshal(map[string]interface{}{"InstructionError": []interface{}{e.Index, inner}})
	case TransactionErrorInsufficientFundsForRent:
		return json.Marshal(map[string]interface{}{"InsufficientFundsForRent": map[string]uint8{"account_index": e.Index}})
	case TransactionErrorProgramExecutionTemporarilyRestricted:
		return json.Marshal(map[string]interface{}{"ProgramExecutionTemporarilyRestricted": map[string]uint8{"account_index": e.Index}})
	case TransactionErrorDuplicateInstruction:
		return json.Marshal(map[string]uint8{"DuplicateInstruction": e.Index})
	default:
		return json.Marshal(e.Type.String())
	}
}

// ReplayHintRecord is one transaction's hint as decoded, by its position in
// the block.
type ReplayHintRecord struct {
	// Present is false for a transaction the node recorded nothing about.
	Present bool
	Failed  bool
	// ComputeKCU is the consumed compute in thousands of CU, plus one.
	ComputeKCU uint32
	// Touched holds the positions, in the transaction's resolved account
	// keys, of the non-payer writable accounts a successful transaction
	// changed.
	Touched []uint8
	// Error is a failed transaction's error, or nil when it was not recorded.
	Error *ReplayHintError
}

// ReplayHintSink receives a block's encoded hints when they are sealed: after
// the node's own replay computed the block's bank hash and it passed the
// block's footer check. It runs on the replay goroutine and must not block.
// The block may still lose to another fork; a durable writer keeps the bytes
// with (slot, block hash) and drops them with the block.
type ReplayHintSink func(slot uint64, blockhash [32]byte, encoded []byte)

var replayHintSink atomic.Pointer[ReplayHintSink]

// SetReplayHintSink installs the receiver of sealed hints, or removes it with
// nil. Hints are only recorded while replay hints are on (DefaultReplayHints).
func SetReplayHintSink(sink ReplayHintSink) {
	if sink == nil {
		replayHintSink.Store(nil)
		return
	}
	replayHintSink.Store(&sink)
}

// encodeReplayHints writes hints in the block's transaction order. A hint
// naming an account that is not among its transaction's keys is left out, so
// that transaction is later planned and executed as declared.
func encodeReplayHints(block *b.Block, hints *blockHints) ([]byte, error) {
	if block == nil || hints == nil || hints.blockhash != block.Blockhash {
		return nil, ErrReplayHintsBlock
	}
	if len(block.Transactions) > maxReplayHintTransactions {
		return nil, ErrReplayHintsEncoding
	}
	out := make([]byte, 0, len(replayHintsMagic)+1+32+binary.MaxVarintLen64+8*len(block.Transactions))
	out = append(out, replayHintsMagic...)
	out = append(out, replayHintsVersion)
	out = append(out, hints.blockhash[:]...)
	out = binary.AppendUvarint(out, uint64(len(block.Transactions)))
	var positions []uint8
	dropped := 0
	for _, tx := range block.Transactions {
		if tx == nil || len(tx.Signatures) == 0 {
			out = append(out, 0)
			continue
		}
		hint, known := hints.bySig[tx.Signatures[0]]
		if known {
			positions, known = touchedPositions(positions[:0], tx, hint.touched)
			if !known {
				positions, known = recordedPositions(positions[:0], tx, hint)
			}
			if !known {
				// Without its hint a later lookup of this transaction, or of
				// one that depends on it, replays the whole fold.
				dropped++
				if dropped == 1 {
					mlog.Log.FileOnlyf("replay hints: slot %d: no stored hint for %s: it changed %d accounts, not all among its %d keys (%v)", block.Slot, tx.Signatures[0], len(hint.touched), len(tx.Message.AccountKeys), missingKeys(tx, hint.touched))
				}
			}
		}
		if !known || hint.kcu < 0 {
			out = append(out, 0)
			continue
		}
		flags := byte(hintRecordPresent)
		if hint.failed {
			flags |= hintRecordFailed
			if hint.err != nil {
				flags |= hintRecordError
			}
		} else if len(positions) > 0 {
			flags |= hintRecordTouched
		}
		out = append(out, flags)
		out = binary.AppendUvarint(out, uint64(hint.kcu))
		if flags&hintRecordTouched != 0 {
			out = append(out, byte(len(positions)))
			out = append(out, positions...)
		}
		if flags&hintRecordError != 0 {
			out = appendReplayHintError(out, hint.err)
		}
	}
	return out, nil
}

// touchedPositions names each touched account by its position in the
// transaction's account keys.
func touchedPositions(positions []uint8, tx *solana.Transaction, touched []solana.PublicKey) ([]uint8, bool) {
	keys := tx.Message.AccountKeys
	if len(touched) > 255 || len(keys) > 256 {
		return positions, false
	}
	for _, key := range touched {
		found := false
		for position := range keys {
			if keys[position] == key {
				positions = append(positions, uint8(position))
				found = true
				break
			}
		}
		if !found {
			return positions, false
		}
	}
	return positions, true
}

func appendReplayHintError(out []byte, hintErr *ReplayHintError) []byte {
	out = append(out, byte(hintErr.Type), hintErr.Index)
	switch {
	case hintErr.Type != TransactionErrorInstructionError:
		return append(out, hintInnerNone)
	case hintErr.Inner.IsCustom:
		out = append(out, hintInnerCustom)
		return binary.LittleEndian.AppendUint32(out, hintErr.Inner.Custom)
	case hintErr.Inner.Name == "":
		return append(out, hintInnerNone)
	}
	if code, coded := instructionErrorCodes[hintErr.Inner.Name]; coded {
		return append(out, hintInnerCoded, code)
	}
	out = append(out, hintInnerText, byte(len(hintErr.Inner.Name)))
	return append(out, hintErr.Inner.Name...)
}

// DecodeReplayHints reads one block's encoded hints. It returns the hash of
// the block they were recorded for and one record per transaction, in block
// order.
func DecodeReplayHints(encoded []byte) (blockhash [32]byte, records []ReplayHintRecord, err error) {
	malformed := func(what string) ([32]byte, []ReplayHintRecord, error) {
		return [32]byte{}, nil, fmt.Errorf("%w: %s", ErrReplayHintsEncoding, what)
	}
	header := len(replayHintsMagic) + 1 + 32
	if len(encoded) < header || string(encoded[:len(replayHintsMagic)]) != replayHintsMagic {
		return malformed("header")
	}
	if version := encoded[len(replayHintsMagic)]; version != replayHintsVersion {
		return malformed(fmt.Sprintf("version %d", version))
	}
	copy(blockhash[:], encoded[len(replayHintsMagic)+1:header])
	rest := encoded[header:]
	count, n := binary.Uvarint(rest)
	// Every transaction takes at least its flags byte.
	if n <= 0 || count > maxReplayHintTransactions || count > uint64(len(rest)-n) {
		return malformed("transaction count")
	}
	rest = rest[n:]
	take := func(n int) ([]byte, bool) {
		if n < 0 || len(rest) < n {
			return nil, false
		}
		taken := rest[:n]
		rest = rest[n:]
		return taken, true
	}
	records = make([]ReplayHintRecord, count)
	for i := range records {
		record := &records[i]
		flagByte, ok := take(1)
		if !ok {
			return malformed("flags")
		}
		flags := flagByte[0]
		if flags&^hintRecordKnown != 0 {
			return malformed("unknown flag")
		}
		if flags&hintRecordPresent == 0 {
			if flags != 0 {
				return malformed("fields without a hint")
			}
			continue
		}
		record.Present = true
		record.Failed = flags&hintRecordFailed != 0
		if record.Failed && flags&hintRecordTouched != 0 || !record.Failed && flags&hintRecordError != 0 {
			return malformed("field does not fit the outcome")
		}
		kcu, n := binary.Uvarint(rest)
		if n <= 0 || kcu > 1<<31-1 {
			return malformed("compute")
		}
		rest = rest[n:]
		record.ComputeKCU = uint32(kcu)
		if flags&hintRecordTouched != 0 {
			countByte, ok := take(1)
			if !ok || countByte[0] == 0 {
				return malformed("touched count")
			}
			positions, ok := take(int(countByte[0]))
			if !ok {
				return malformed("touched accounts")
			}
			record.Touched = append([]uint8(nil), positions...)
		}
		if flags&hintRecordError != 0 {
			head, ok := take(3)
			if !ok {
				return malformed("error")
			}
			hintErr := &ReplayHintError{Type: TransactionErrorType(head[0]), Index: head[1]}
			if head[2] != hintInnerNone && hintErr.Type != TransactionErrorInstructionError {
				return malformed("instruction error on another error type")
			}
			switch head[2] {
			case hintInnerNone:
			case hintInnerCustom:
				code, ok := take(4)
				if !ok {
					return malformed("custom code")
				}
				hintErr.Inner.IsCustom, hintErr.Inner.Custom = true, binary.LittleEndian.Uint32(code)
			case hintInnerCoded:
				code, ok := take(1)
				if !ok || int(code[0]) >= len(instructionErrorNames) {
					return malformed("instruction error number")
				}
				hintErr.Inner.Name = instructionErrorNames[code[0]]
			case hintInnerText:
				length, ok := take(1)
				if !ok || length[0] == 0 {
					return malformed("instruction error name")
				}
				name, ok := take(int(length[0]))
				if !ok {
					return malformed("instruction error name")
				}
				hintErr.Inner.Name = string(name)
			default:
				return malformed("instruction error kind")
			}
			record.Error = hintErr
		}
	}
	if len(rest) != 0 {
		return malformed("trailing bytes")
	}
	return blockhash, records, nil
}

// hintsFromRecords rebuilds a block's hints from its decoded records.
func hintsFromRecords(block *b.Block, blockhash [32]byte, records []ReplayHintRecord) (*blockHints, error) {
	if block == nil || blockhash != block.Blockhash || blockhash == ([32]byte{}) || len(records) != len(block.Transactions) {
		return nil, ErrReplayHintsBlock
	}
	hints := &blockHints{blockhash: blockhash, bySig: make(map[solana.Signature]txHint, len(records))}
	for i, record := range records {
		if !record.Present {
			continue
		}
		tx := block.Transactions[i]
		if tx == nil || len(tx.Signatures) == 0 {
			return nil, ErrReplayHintsBlock
		}
		hint := txHint{failed: record.Failed, kcu: int32(record.ComputeKCU), err: record.Error}
		for _, position := range record.Touched {
			if int(position) >= len(tx.Message.AccountKeys) {
				return nil, ErrReplayHintsBlock
			}
			hint.touched = append(hint.touched, tx.Message.AccountKeys[position])
		}
		hints.bySig[tx.Signatures[0]] = hint
	}
	return hints, nil
}

// LoadReplayHints puts hints that were stored for block back into memory, as
// if the node had just replayed it. The block must be the one the hints were
// recorded for, with its address lookups resolved as replay resolves them.
//
// The hints are trusted no further than freshly recorded ones: a private
// replay that uses them still checks every commit and the bank hash.
func LoadReplayHints(block *b.Block, encoded []byte) error {
	blockhash, records, err := DecodeReplayHints(encoded)
	if err != nil {
		return err
	}
	hints, err := hintsFromRecords(block, blockhash, records)
	if err != nil {
		return err
	}
	replayHints.put(block.Slot, &recordedHints{blockhash: blockhash, hints: hints})
	return nil
}

// recordedPositions takes a hint's positions as recorded at execution, for a
// transaction whose lookup-table addresses are not resolved in the block
// (the node may execute a resolved copy). A position within the keys the
// transaction does carry must name the same account; one past them is
// accepted only for a transaction with unresolved lookups, within the
// number of addresses those lookups name.
func recordedPositions(positions []uint8, tx *solana.Transaction, hint txHint) ([]uint8, bool) {
	if hint.positions == nil || len(hint.positions) != len(hint.touched) {
		return positions, false
	}
	keys := tx.Message.AccountKeys
	total := len(keys)
	if tx.Message.NumLookups() > 0 && !tx.Message.IsResolved() {
		total += tx.Message.NumLookups()
	}
	for i, position := range hint.positions {
		switch {
		case int(position) < len(keys):
			if keys[position] != hint.touched[i] {
				return positions, false
			}
		case int(position) >= total:
			return positions, false
		}
	}
	return append(positions, hint.positions...), true
}

// missingKeys lists the touched accounts that are not among tx's keys.
func missingKeys(tx *solana.Transaction, touched []solana.PublicKey) []solana.PublicKey {
	var missing []solana.PublicKey
	for _, key := range touched {
		if !slices.Contains(tx.Message.AccountKeys, key) {
			missing = append(missing, key)
		}
	}
	return missing
}
