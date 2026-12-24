package replay

import (
	"encoding/binary"
	"fmt"
	"os"
	"sync"
	"sync/atomic"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

// Replay hints: what executing a block taught this node, kept so that its own
// later replay of the same block (a private replay from a checkpoint) need not
// rediscover it.
//
// For every transaction the node records whether it failed, the compute it
// consumed, and which of its writable accounts a successful one really
// changed. A later replay of the block then
//
//   - plans on the real dependency graph: a writable account the transaction
//     did not change is planned as a read, so transactions that only declared
//     a common account run side by side;
//   - orders ready work by the compute really consumed;
//   - does not execute a transaction recorded as failed: its only effects are
//     the fee and a nonce advance, which the ordinary failure path applies.
//
// Hints are this node's own observations of a block it has already validated.
// They are never taken from another node: a claim that a transaction failed
// cannot be checked without running it. Each use is still checked:
//
//   - the hints are bound to the block's hash and are ignored for any other
//     block at the slot;
//   - at every commit the transaction's real changes are compared with its
//     hint, and a transaction that fails although its hint says it succeeded
//     is noticed (hintUse.violated);
//   - the caller compares the bank hash with the recorded one.
//
// On any disagreement the caller replays again without hints.
//
// Recording is on for a node that keeps account history, where the hints
// are stored and used, and off otherwise (DefaultReplayHints). The
// environment decides when it is set: MITHRIL_REPLAY_HINTS=1 turns
// recording on, =0 off, whatever the node would choose.
var (
	replayHintsEnv     = os.Getenv("MITHRIL_REPLAY_HINTS")
	replayHintsEnabled = replayHintsEnv == "1"
)

// ReplayHintsEnabled reports whether this node records replay hints.
func ReplayHintsEnabled() bool { return replayHintsEnabled }

// DefaultReplayHints sets whether this node records replay hints, unless
// MITHRIL_REPLAY_HINTS says 0 or 1. Call it before replay starts.
func DefaultReplayHints(on bool) {
	replayHintsEnabled = replayHintsChoice(replayHintsEnv, on)
}

func replayHintsChoice(env string, fallback bool) bool {
	switch env {
	case "1":
		return true
	case "0":
		return false
	}
	return fallback
}

// replayHintSlots bounds the hints kept in memory.
const replayHintSlots = 1024

type txHint struct {
	failed bool
	// kcu is the consumed compute in thousands of CU, plus one.
	kcu int32
	// touched lists the non-payer writable accounts a successful transaction
	// changed.
	touched []solana.PublicKey
	// positions, on a hint this node recorded, gives each touched account's
	// position among the transaction's accounts as it executed (static keys,
	// then the writable and the read-only lookup-table addresses). The
	// stored encoding names accounts this way, and the block's own
	// transaction may not have its lookups resolved when hints are stored.
	// Nil when not recorded.
	positions []uint8
	// err is a failed transaction's error as the node's replay reported it,
	// or nil when it was not recorded.
	err *ReplayHintError
}

type blockHints struct {
	blockhash [32]byte
	bySig     map[solana.Signature]txHint
	// pending holds hints read from account history that still name accounts
	// by position (replay_hints_store.go); nil otherwise.
	pending []ReplayHintRecord
}

// hintRecorder collects one block's hints while the node replays it. The
// node's replay only appends two small records per transaction; the lookup
// table is built later, by the first private replay that asks for it.
type hintRecorder struct {
	mu       sync.Mutex
	commits  []hintCommit
	outcomes []hintOutcome
}

type hintCommit struct {
	signature solana.Signature
	touched   []solana.PublicKey
	positions []uint8
}

type hintOutcome struct {
	signature solana.Signature
	failed    bool
	kcu       int32
	err       *ReplayHintError
}

// recordedHints is a sealed recorder and the hints built from it on demand.
type recordedHints struct {
	blockhash [32]byte
	recorder  *hintRecorder
	once      sync.Once
	hints     *blockHints
	// encoded is the block's encoded hints, once ready, for the fold that
	// stores them with account history.
	encoded atomic.Pointer[[]byte]
}

func (recorded *recordedHints) build() *blockHints {
	recorded.once.Do(func() {
		recorder := recorded.recorder
		if recorder == nil {
			return
		}
		recorder.mu.Lock()
		defer recorder.mu.Unlock()
		touched := make(map[solana.Signature]hintCommit, len(recorder.commits))
		for _, commit := range recorder.commits {
			touched[commit.signature] = commit
		}
		hints := &blockHints{blockhash: recorded.blockhash, bySig: make(map[solana.Signature]txHint, len(recorder.outcomes))}
		for _, outcome := range recorder.outcomes {
			hint := txHint{failed: outcome.failed, kcu: outcome.kcu, err: outcome.err}
			if !outcome.failed {
				hint.touched, hint.positions = touched[outcome.signature].touched, touched[outcome.signature].positions
			}
			hints.bySig[outcome.signature] = hint
		}
		recorded.hints = hints
		recorded.recorder = nil
	})
	return recorded.hints
}

// hintUse applies one block's hints to a private replay of it.
type hintUse struct {
	hints    *blockHints
	violated atomic.Bool
	// why is the first disagreement noticed, for the error and the log.
	why     atomic.Value
	skipped atomic.Int64
	// execute, when set, is a transaction to run even if it is a recorded
	// failure: the caller wants its real result, not just its effects.
	execute *solana.Signature
	// cone, when set, makes the block run only one transaction's cone
	// (cone_replay.go).
	cone *blockCone
	// strict also holds every executed transaction to the outcome and the
	// compute its hint recorded. A cone replay has no bank hash to fall back
	// on, so it checks all it can.
	strict bool
}

type replayHintStore struct {
	mu     sync.Mutex
	bySlot map[uint64]*recordedHints
	order  []uint64
}

var replayHints = replayHintStore{bySlot: make(map[uint64]*recordedHints)}

func (store *replayHintStore) put(slot uint64, hints *recordedHints) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if _, replaced := store.bySlot[slot]; !replaced {
		store.order = append(store.order, slot)
		if len(store.order) > replayHintSlots {
			delete(store.bySlot, store.order[0])
			store.order = store.order[1:]
		}
	}
	store.bySlot[slot] = hints
}

func (store *replayHintStore) get(slot uint64) *recordedHints {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.bySlot[slot]
}

// hintsFor returns the hints for exactly this block, or nil: the ones kept in
// memory, else the ones account history stores for it.
func hintsFor(block *b.Block) *blockHints {
	recorded := replayHints.get(block.Slot)
	if recorded == nil || recorded.blockhash != block.Blockhash || recorded.blockhash == ([32]byte{}) {
		return hintsFromStore(block)
	}
	return recorded.build()
}

func hintRecorderOf(slotCtx *sealevel.SlotCtx) *hintRecorder {
	if slotCtx == nil || slotCtx.ReplayHints == nil {
		return nil
	}
	recorder, _ := slotCtx.ReplayHints.(*hintRecorder)
	return recorder
}

func hintUseOf(slotCtx *sealevel.SlotCtx) *hintUse {
	if slotCtx == nil || slotCtx.ReplayHints == nil {
		return nil
	}
	use, _ := slotCtx.ReplayHints.(*hintUse)
	return use
}

func blockHintUse(block *b.Block) *hintUse {
	if block == nil || block.ReplayHints == nil {
		return nil
	}
	use, _ := block.ReplayHints.(*hintUse)
	return use
}

// touchedWritable lists the non-payer writable accounts the transaction
// changed, as its commit sees them.
func touchedWritable(execCtx *sealevel.ExecutionCtx, visit func(solana.PublicKey) bool) {
	touchedWritableAt(execCtx, func(_ int, key solana.PublicKey) bool { return visit(key) })
}

// touchedWritableAt is touchedWritable with each account's position among
// the transaction's accounts.
func touchedWritableAt(execCtx *sealevel.ExecutionCtx, visit func(int, solana.PublicKey) bool) {
	txCtx := execCtx.TransactionContext
	if txCtx == nil {
		return
	}
	accts := &txCtx.Accounts
	for idx := 1; idx < len(accts.Accounts); idx++ {
		if idx >= len(accts.AcctMetas) || accts.AcctMetas[idx] == nil || !accts.AcctMetas[idx].IsWritable {
			continue
		}
		if idx < len(accts.Touched) && accts.Touched[idx] {
			if !visit(idx, solana.PublicKey(accts.Accounts[idx].Key)) {
				return
			}
		}
	}
}

// replayHintsAtCommit runs at a successful commit: it records what the
// transaction changed (the node's own replay) or checks it against the hint
// (a private replay).
func replayHintsAtCommit(slotCtx *sealevel.SlotCtx, execCtx *sealevel.ExecutionCtx) {
	if slotCtx == nil || slotCtx.ReplayHints == nil || execCtx == nil || execCtx.TransactionContext == nil {
		return
	}
	signature := execCtx.TransactionContext.Signature
	switch hints := slotCtx.ReplayHints.(type) {
	case *hintRecorder:
		var touched []solana.PublicKey
		positions, placed := []uint8{}, true
		touchedWritableAt(execCtx, func(idx int, key solana.PublicKey) bool {
			touched = append(touched, key)
			placed = placed && idx <= 255
			positions = append(positions, uint8(idx))
			return true
		})
		if !placed {
			positions = nil
		}
		hints.mu.Lock()
		hints.commits = append(hints.commits, hintCommit{signature, touched, positions})
		hints.mu.Unlock()
	case *hintUse:
		hint, known := hints.hints.bySig[signature]
		if !known {
			return
		}
		if hint.failed {
			hints.violate("%s committed, recorded as failed", signature)
			return
		}
		touchedWritable(execCtx, func(key solana.PublicKey) bool {
			for _, expected := range hint.touched {
				if expected == key {
					return true
				}
			}
			hints.violate("%s changed %s, which its hint does not list", signature, key)
			return false
		})
	}
}

// replayHintsAtOutcome runs when a transaction's processing is over.
// txErr is the failure as the transaction's execution reported it, when it
// got that far.
func replayHintsAtOutcome(slotCtx *sealevel.SlotCtx, tx *solana.Transaction, computeUnits uint64, failed bool, txErr *TransactionError) {
	if len(tx.Signatures) == 0 {
		return
	}
	signature := tx.Signatures[0]
	switch hints := slotCtx.ReplayHints.(type) {
	case *hintRecorder:
		var hintErr *ReplayHintError
		if failed {
			hintErr = newReplayHintError(txErr)
		}
		hints.mu.Lock()
		hints.outcomes = append(hints.outcomes, hintOutcome{signature, failed, int32(computeUnits/1000) + 1, hintErr})
		hints.mu.Unlock()
	case *hintUse:
		hint, known := hints.hints.bySig[signature]
		if known && failed && !hint.failed {
			hints.violate("%s failed (%v), recorded as succeeded", signature, txErr)
		}
		if hints.strict && !hints.knownFailure(tx) {
			switch {
			case !known:
				hints.violate("%s has no hint", signature)
			case failed != hint.failed:
				hints.violate("%s failed=%v, recorded failed=%v", signature, failed, hint.failed)
			case hint.kcu != int32(computeUnits/1000)+1:
				hints.violate("%s consumed %d CU, recorded about %dk", signature, computeUnits, hint.kcu-1)
			}
		}
	}
}

// sealReplayHints stores a finished block's hints, once its bank hash has
// passed the block's own check. A transaction with no outcome has no hint and
// is later planned and executed as declared.
func sealReplayHints(slotCtx *sealevel.SlotCtx, block *b.Block) {
	recorder := hintRecorderOf(slotCtx)
	if recorder == nil {
		return
	}
	recorded := &recordedHints{blockhash: block.Blockhash, recorder: recorder}
	replayHints.put(block.Slot, recorded)
	recorded.encodeLater(block)
	if sink := replayHintSink.Load(); sink != nil {
		if encoded, err := encodeReplayHints(block, recorded.build()); err == nil {
			(*sink)(block.Slot, block.Blockhash, encoded)
		}
	}
}

// violate marks the replay as disagreeing with its hints and keeps the first
// reason.
func (use *hintUse) violate(format string, args ...any) {
	if use.violated.CompareAndSwap(false, true) {
		use.why.Store(fmt.Sprintf(format, args...))
	}
}

// disagreement is ErrReplayHintsDisagree for the block at slot, with the
// first reason noticed.
func (use *hintUse) disagreement(slot uint64) error {
	why, _ := use.why.Load().(string)
	return fmt.Errorf("slot %d: %w: %s", slot, ErrReplayHintsDisagree, why)
}

// knownFailure reports whether the node recorded that tx failed.
func (use *hintUse) knownFailure(tx *solana.Transaction) bool {
	if use == nil || len(tx.Signatures) == 0 {
		return false
	}
	if use.execute != nil && tx.Signatures[0] == *use.execute {
		return false
	}
	hint, known := use.hints.bySig[tx.Signatures[0]]
	return known && hint.failed
}

// advancedNonce returns the nonce account a failed transaction still
// advances, and whether the transaction is a nonce transaction at all.
// resolved is false when it is one but its nonce account cannot be named from
// the message.
func advancedNonce(tx *solana.Transaction) (nonce solana.PublicKey, isNonce, resolved bool) {
	keys := tx.Message.AccountKeys
	if len(tx.Message.Instructions) == 0 {
		return nonce, false, true
	}
	ix := tx.Message.Instructions[0]
	if int(ix.ProgramIDIndex) >= len(keys) || keys[ix.ProgramIDIndex] != solana.SystemProgramID ||
		len(ix.Data) < 4 || binary.LittleEndian.Uint32(ix.Data) != 4 {
		return nonce, false, true
	}
	if len(ix.Accounts) == 0 || int(ix.Accounts[0]) >= len(keys) {
		return nonce, true, false
	}
	return keys[ix.Accounts[0]], true, true
}

// applyGraph narrows each hinted transaction's writable accounts to the ones
// it really changes: for a failed transaction its fee payer and the nonce
// account it advances, for a successful one its fee payer and what it
// changed. Transactions without a hint keep their declared accounts.
func (use *hintUse) applyGraph(txs []*solana.Transaction, accounts []plannerTransactionAccounts) {
	for i, tx := range txs {
		if i >= len(accounts) || len(tx.Signatures) == 0 || len(tx.Message.AccountKeys) == 0 {
			continue
		}
		hint, known := use.hints.bySig[tx.Signatures[0]]
		if !known {
			continue
		}
		payer := tx.Message.AccountKeys[0]
		var nonce solana.PublicKey
		hasNonce := false
		if hint.failed {
			var resolved bool
			if nonce, hasNonce, resolved = advancedNonce(tx); !resolved {
				continue
			}
		}
		acc := accounts[i].accounts
		for j := range acc {
			if !acc[j].writable || acc[j].publicKey == payer || (hasNonce && acc[j].publicKey == nonce) {
				continue
			}
			real := false
			if !hint.failed {
				for _, key := range hint.touched {
					if key == acc[j].publicKey {
						real = true
						break
					}
				}
			}
			acc[j].writable = real
		}
		readonlyEnd := 0
		for j := range acc {
			if acc[j].writable {
				continue
			}
			acc[readonlyEnd], acc[j] = acc[j], acc[readonlyEnd]
			readonlyEnd++
		}
		accounts[i].readonlyEnd = readonlyEnd
	}
}

// schedule orders ready work by the compute each transaction really used. A
// recorded failure is not executed, so it weighs next to nothing.
func (use *hintUse) schedule(txs []*solana.Transaction, sched planSchedule) planSchedule {
	sched.priority = true
	sched.weight = func(tx int) int32 {
		if len(txs[tx].Signatures) > 0 {
			if hint, known := use.hints.bySig[txs[tx].Signatures[0]]; known && hint.kcu > 0 {
				if hint.failed {
					return 1
				}
				return hint.kcu
			}
		}
		return requestedKCU(txs[tx])
	}
	return sched
}

// hintedSchedule is sched, or the hint-weighted schedule in a private replay
// that has hints.
func hintedSchedule(slotCtx *sealevel.SlotCtx, txs []*solana.Transaction, sched planSchedule) planSchedule {
	if use := hintUseOf(slotCtx); use != nil {
		return use.schedule(txs, sched)
	}
	return sched
}
