package replay

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func hintErrIndex(i uint8) *uint8 { return &i }

func hintTestErrors() []*TransactionError {
	return []*TransactionError{
		{ErrorType: TransactionErrorInstructionError, InstructionIndex: hintErrIndex(2), InstructionError: sealevel.InstrErrCustomCode{Code: 6001}},
		{ErrorType: TransactionErrorInstructionError, InstructionIndex: hintErrIndex(0), InstructionError: sealevel.InstrErrCustomCode{Code: 0}},
		{ErrorType: TransactionErrorInstructionError, InstructionIndex: hintErrIndex(255), InstructionError: sealevel.InstrErrCustomCode{Code: 1<<32 - 1}},
		{ErrorType: TransactionErrorInstructionError, InstructionIndex: hintErrIndex(3), InstructionError: sealevel.InstrErrProgramFailedToComplete},
		{ErrorType: TransactionErrorInstructionError, InstructionIndex: hintErrIndex(1), InstructionError: sealevel.InstrErrComputationalBudgetExceeded},
		{ErrorType: TransactionErrorInstructionError, InstructionIndex: hintErrIndex(1), InstructionError: fmt.Errorf("wrapped: %w", sealevel.InstrErrInvalidAccountData)},
		{ErrorType: TransactionErrorInstructionError, InstructionIndex: hintErrIndex(4), InstructionError: errors.New("an error with no listed name")},
		{ErrorType: TransactionErrorInstructionError, InstructionIndex: hintErrIndex(5)},
		{ErrorType: TransactionErrorDuplicateInstruction, InstructionIndex: hintErrIndex(7)},
		{ErrorType: TransactionErrorInsufficientFundsForRent, AccountIndex: hintErrIndex(9)},
		{ErrorType: TransactionErrorProgramExecutionTemporarilyRestricted, AccountIndex: hintErrIndex(11)},
		{ErrorType: TransactionErrorInsufficientFundsForFee},
		{ErrorType: TransactionErrorBlockhashNotFound},
		{ErrorType: TransactionErrorProgramAccountNotFound, InstructionError: sealevel.InstrErrUnsupportedProgramId},
		{ErrorType: TransactionErrorMaxLoadedAccountsDataSizeExceeded},
	}
}

// Every instruction error the runtime names is stored in one byte.
func TestReplayHintErrorNamesAreCoded(t *testing.T) {
	for _, err := range []error{
		sealevel.InstrErrProgramFailedToComplete, sealevel.InstrErrComputationalBudgetExceeded,
		sealevel.InstrErrInvalidAccountData, sealevel.InstrErrBuiltinProgramsMustConsumeComputeUnits,
		sealevel.InstrErrGenericError, sealevel.InstrErrMissingRequiredSignature,
	} {
		name, nameErr := rpcInstrErrName(err)
		require.NoError(t, nameErr)
		_, coded := instructionErrorCodes[name.(string)]
		require.True(t, coded, "%v", name)
	}
	require.Len(t, instructionErrorNames, 54)
	require.Equal(t, uint8(25), instructionErrorCodes["Custom"])
	require.Equal(t, uint8(53), instructionErrorCodes["BuiltinProgramsMustConsumeComputeUnits"])
}

func hintTestBlock(errs []*TransactionError) (*b.Block, *blockHints) {
	block := &b.Block{Slot: 77, Blockhash: [32]byte{9, 9}}
	hints := &blockHints{blockhash: block.Blockhash, bySig: make(map[solana.Signature]txHint)}
	add := func(hint *txHint, keys ...solana.PublicKey) {
		tx := hintTestTx(byte(len(block.Transactions)+1), keys...)
		block.Transactions = append(block.Transactions, tx)
		if hint != nil {
			hints.bySig[tx.Signatures[0]] = *hint
		}
	}
	payer, x, y, z := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{3}, solana.PublicKey{4}
	add(&txHint{kcu: 301, touched: []solana.PublicKey{z, x}}, payer, x, y, z)
	add(&txHint{kcu: 1}, payer, x)
	add(nil, payer, y)
	add(&txHint{failed: true, kcu: 1401}, payer, x)
	for _, txErr := range errs {
		add(&txHint{failed: true, kcu: 52, err: newReplayHintError(txErr)}, payer, x, y)
	}
	add(&txHint{kcu: 1 << 20, touched: []solana.PublicKey{y}}, payer, y)
	return block, hints
}

func TestReplayHintsEncodingRoundTrips(t *testing.T) {
	errs := hintTestErrors()
	block, hints := hintTestBlock(errs)
	encoded, err := encodeReplayHints(block, hints)
	require.NoError(t, err)

	blockhash, records, err := DecodeReplayHints(encoded)
	require.NoError(t, err)
	require.Equal(t, block.Blockhash, blockhash)
	require.Len(t, records, len(block.Transactions))
	require.Equal(t, []uint8{3, 1}, records[0].Touched)
	require.False(t, records[2].Present)
	require.True(t, records[3].Failed)
	require.Nil(t, records[3].Error)

	// A stored error reads back as the JSON the node's RPC gives for it.
	for i, txErr := range errs {
		want, err := json.Marshal(txErr)
		require.NoError(t, err)
		got, err := json.Marshal(records[4+i].Error)
		require.NoError(t, err)
		require.JSONEq(t, string(want), string(got), "error %d", i)
	}

	decoded, err := hintsFromRecords(block, blockhash, records)
	require.NoError(t, err)
	require.Equal(t, hints, decoded)

	// Small: a failure with a custom code is its flags, compute and 7 bytes.
	require.Less(t, len(encoded), 37+4+12*len(block.Transactions))
}

func TestReplayHintsLoadServesAPrivateReplay(t *testing.T) {
	block, hints := hintTestBlock(hintTestErrors())
	encoded, err := encodeReplayHints(block, hints)
	require.NoError(t, err)

	require.NoError(t, LoadReplayHints(block, encoded))
	t.Cleanup(func() { replayHints = replayHintStore{bySlot: make(map[uint64]*recordedHints)} })
	require.Equal(t, hints, hintsFor(block))

	other := &b.Block{Slot: block.Slot, Blockhash: [32]byte{1}, Transactions: block.Transactions}
	require.Nil(t, hintsFor(other))
	require.ErrorIs(t, LoadReplayHints(other, encoded), ErrReplayHintsBlock)

	shorter := &b.Block{Slot: block.Slot, Blockhash: block.Blockhash, Transactions: block.Transactions[1:]}
	require.ErrorIs(t, LoadReplayHints(shorter, encoded), ErrReplayHintsBlock)
}

// A hint naming an account its transaction does not hold is dropped, not
// stored wrongly.
func TestReplayHintsEncodingDropsAHintItCannotExpress(t *testing.T) {
	block := &b.Block{Blockhash: [32]byte{5}}
	tx := hintTestTx(1, solana.PublicKey{1}, solana.PublicKey{2})
	block.Transactions = []*solana.Transaction{tx}
	hints := &blockHints{blockhash: block.Blockhash, bySig: map[solana.Signature]txHint{
		tx.Signatures[0]: {kcu: 5, touched: []solana.PublicKey{{99}}},
	}}
	encoded, err := encodeReplayHints(block, hints)
	require.NoError(t, err)
	_, records, err := DecodeReplayHints(encoded)
	require.NoError(t, err)
	require.False(t, records[0].Present)

	_, err = encodeReplayHints(&b.Block{Blockhash: [32]byte{6}}, hints)
	require.ErrorIs(t, err, ErrReplayHintsBlock)
}

func TestReplayHintsDecodeRejectsDamage(t *testing.T) {
	block, hints := hintTestBlock(hintTestErrors())
	encoded, err := encodeReplayHints(block, hints)
	require.NoError(t, err)

	for cut := 0; cut < len(encoded); cut++ {
		_, _, err := DecodeReplayHints(encoded[:cut])
		require.ErrorIs(t, err, ErrReplayHintsEncoding, "cut at %d", cut)
	}
	_, _, err = DecodeReplayHints(append(append([]byte(nil), encoded...), 0))
	require.ErrorIs(t, err, ErrReplayHintsEncoding)

	version := append([]byte(nil), encoded...)
	version[4]++
	_, _, err = DecodeReplayHints(version)
	require.ErrorIs(t, err, ErrReplayHintsEncoding)

	// No single changed byte may panic the decoder or a rebuild from it.
	for i := range encoded {
		for _, flip := range []byte{0x01, 0x80, 0xff} {
			damaged := append([]byte(nil), encoded...)
			damaged[i] ^= flip
			if blockhash, records, err := DecodeReplayHints(damaged); err == nil {
				_, _ = hintsFromRecords(block, blockhash, records)
			}
		}
	}
}

func TestReplayHintSinkReceivesSealedHints(t *testing.T) {
	block, _ := hintTestBlock(nil)
	recorder := &hintRecorder{}
	failed := block.Transactions[3]
	recorder.outcomes = append(recorder.outcomes,
		hintOutcome{signature: block.Transactions[0].Signatures[0], kcu: 301},
		hintOutcome{signature: failed.Signatures[0], failed: true, kcu: 9, err: newReplayHintError(hintTestErrors()[0])})
	recorder.commits = append(recorder.commits, hintCommit{signature: block.Transactions[0].Signatures[0], touched: []solana.PublicKey{{4}}})

	var got []byte
	SetReplayHintSink(func(slot uint64, blockhash [32]byte, encoded []byte) {
		require.Equal(t, block.Slot, slot)
		require.Equal(t, block.Blockhash, blockhash)
		got = encoded
	})
	t.Cleanup(func() {
		SetReplayHintSink(nil)
		replayHints = replayHintStore{bySlot: make(map[uint64]*recordedHints)}
	})
	sealReplayHints(&sealevel.SlotCtx{ReplayHints: recorder}, block)

	_, records, err := DecodeReplayHints(got)
	require.NoError(t, err)
	require.Equal(t, []uint8{3}, records[0].Touched)
	require.False(t, records[1].Present)
	status, err := json.Marshal(records[3].Error)
	require.NoError(t, err)
	require.JSONEq(t, `{"InstructionError":[2,{"Custom":6001}]}`, string(status))
}
