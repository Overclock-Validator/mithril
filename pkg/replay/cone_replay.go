package replay

import (
	"bytes"
	"errors"
	"fmt"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

// Cone replay: answering for one transaction by executing only the
// transactions of its block that it depends on.
//
// A transaction's result is a function of the accounts it reads as they stand
// when it runs. Those were last written either before the block (the state
// the caller already has) or by earlier transactions of the block. The cone
// of a target is the target, the earlier transactions that wrote an account
// it reads, the ones that wrote what those read, and so on. Everything else
// in the block is left out, and so are the end-of-block phases: no fees are
// distributed, no bank hash is computed and nothing is added to the tail.
//
// What each transaction wrote comes from this node's stored hints for the
// block, so a cone exists only for a block that has them, and only for a
// target that has one. Without a bank hash to compare, the run is checked
// against what the node recorded instead:
//
//   - every executed transaction must fail or succeed as its hint says, use
//     the compute its hint says, and change no account its hint does not list
//     (hintUse.strict);
//   - every account the target wrote that no later transaction of the block
//     writes must end up byte for byte as the caller's kept state has it after
//     the block.
//
// The second check is what catches a dependency the account lists do not show
// (a program's code changed earlier in the block, for instance). On any
// disagreement the caller replays the whole block.

var (
	// errNoCone means the block or the target has no stored hint to build a
	// cone from.
	errNoCone = errors.New("no stored hints to select the transaction's cone")
	// errConeDisagrees means a cone replay did not reproduce what the node
	// recorded for the target.
	errConeDisagrees = errors.New("a cone replay did not match the recorded state")
)

// blockCone selects and afterwards checks one target's cone.
type blockCone struct {
	target solana.Signature

	// Set by choose, which runs once: asking again returns the same choice.
	chosen   bool
	mask     []bool
	index    int
	executed int // transactions executed in full, the target included
	skipped  int // recorded failures in the cone: only their fee is applied
	// loadTime and loopTime are set by the block run: loading accounts and
	// updating sysvars, and the transaction loop.
	loadTime, loopTime time.Duration
	// lookupTime is resolving the block's address lookups (and slot hashes);
	// batchTime reading batchAccounts accounts for the cone.
	lookupTime, batchTime time.Duration
	batchAccounts         int
	// final lists the accounts the target wrote that no later transaction of
	// the block writes.
	final []solana.PublicKey
	// unchecked counts the accounts of final that check left out because
	// the block may change them after its transactions.
	unchecked int
	// uncheckedDiffer lists the left-out accounts whose recorded state is
	// in fact not what the target left, each with why it was left out.
	uncheckedDiffer []string

	// prefix selects a cone without a target (block_prefix.go): the
	// transactions before position index that the accounts in seed depend
	// on. wrote is then the accounts of seed a chosen transaction writes.
	prefix bool
	seed   []solana.PublicKey
	wrote  map[solana.PublicKey]struct{}
}

// coneWrites returns the accounts a transaction really writes, by its hint.
// all is set when it must be taken to write every writable account it names.
func coneWrites(tx *solana.Transaction, hint txHint, known bool, visit func(solana.PublicKey)) (all bool) {
	keys := tx.Message.AccountKeys
	if len(keys) == 0 {
		return false
	}
	if known && hint.failed {
		nonce, isNonce, resolved := advancedNonce(tx)
		if resolved {
			visit(keys[0])
			if isNonce {
				visit(nonce)
			}
			return false
		}
	}
	if known && !hint.failed {
		visit(keys[0])
		for _, key := range hint.touched {
			visit(key)
		}
		return false
	}
	for _, access := range plannerAccountsFromMessage(&tx.Message).writable() {
		visit(access.publicKey)
	}
	return true
}

// choose marks the transactions of the block to execute for the target, or
// returns nil when there is nothing to build a cone from. txs must have their
// address lookups resolved.
func (cone *blockCone) choose(txs []*solana.Transaction, hints *blockHints) []bool {
	if !cone.chosen {
		cone.chosen = true
		cone.mask = cone.chooseFrom(txs, hints)
	}
	if len(cone.mask) != len(txs) {
		return nil
	}
	return cone.mask
}

func (cone *blockCone) chooseFrom(txs []*solana.Transaction, hints *blockHints) []bool {
	if hints == nil {
		return nil
	}
	if cone.prefix {
		return cone.choosePrefix(txs, hints)
	}
	cone.index = -1
	for i, tx := range txs {
		if tx != nil && len(tx.Signatures) > 0 && tx.Signatures[0] == cone.target {
			cone.index = i
			break
		}
	}
	if cone.index < 0 {
		return nil
	}
	target := txs[cone.index]
	targetHint, known := hints.bySig[cone.target]
	if !known || len(target.Message.AccountKeys) == 0 {
		return nil
	}

	// Accounts the target wrote that nothing later in the block writes.
	later := make(map[solana.PublicKey]struct{})
	for _, tx := range txs[cone.index+1:] {
		if tx == nil || len(tx.Signatures) == 0 {
			continue
		}
		hint, known := hints.bySig[tx.Signatures[0]]
		coneWrites(tx, hint, known, func(key solana.PublicKey) { later[key] = struct{}{} })
	}
	cone.final = cone.final[:0]
	coneWrites(target, targetHint, true, func(key solana.PublicKey) {
		if _, rewritten := later[key]; !rewritten {
			cone.final = append(cone.final, key)
		}
	})

	// Walk back from the target. need holds every account a chosen
	// transaction reads; an earlier transaction that writes one of them is
	// chosen too. A chosen transaction names every account it writes among
	// the ones it reads, so the earlier writers of those follow by the same
	// rule.
	mask := make([]bool, len(txs))
	mask[cone.index] = true
	cone.executed, cone.skipped = 1, 0
	need := make(map[solana.PublicKey]struct{}, 4*len(target.Message.AccountKeys))
	for _, key := range target.Message.AccountKeys {
		need[key] = struct{}{}
	}
	cone.walkBack(txs, hints, mask, need, nil)
	return mask
}

// walkBack chooses, among the transactions before cone.index, the ones that
// write an account in need, the ones that write what those read, and so on,
// marking them in mask. wrote, when given, sees every account a chosen
// transaction writes.
func (cone *blockCone) walkBack(txs []*solana.Transaction, hints *blockHints, mask []bool, need map[solana.PublicKey]struct{}, wrote func(solana.PublicKey)) {
	for i := cone.index - 1; i >= 0; i-- {
		tx := txs[i]
		if tx == nil || len(tx.Signatures) == 0 || len(tx.Message.AccountKeys) == 0 {
			continue
		}
		hint, known := hints.bySig[tx.Signatures[0]]
		chosen := false
		all := coneWrites(tx, hint, known, func(key solana.PublicKey) {
			if _, needed := need[key]; needed {
				chosen = true
			}
		})
		if !chosen {
			continue
		}
		mask[i] = true
		if wrote != nil {
			coneWrites(tx, hint, known, wrote)
		}
		if known && hint.failed && !all {
			// Not executed: only its fee and nonce move, so those accounts
			// are all it reads.
			cone.skipped++
			coneWrites(tx, hint, known, func(key solana.PublicKey) { need[key] = struct{}{} })
			continue
		}
		cone.executed++
		for _, key := range tx.Message.AccountKeys {
			need[key] = struct{}{}
		}
	}
}

// choosePrefix is chooseFrom for a cone without a target: the transactions
// before position cone.index that the seed accounts depend on. Nothing is
// chosen when no earlier transaction writes a seed account.
func (cone *blockCone) choosePrefix(txs []*solana.Transaction, hints *blockHints) []bool {
	if cone.index < 0 || cone.index > len(txs) {
		return nil
	}
	cone.final = cone.final[:0]
	cone.executed, cone.skipped = 0, 0
	seed := make(map[solana.PublicKey]struct{}, len(cone.seed))
	need := make(map[solana.PublicKey]struct{}, 2*len(cone.seed))
	for _, key := range cone.seed {
		seed[key] = struct{}{}
		need[key] = struct{}{}
	}
	cone.wrote = make(map[solana.PublicKey]struct{})
	mask := make([]bool, len(txs))
	cone.walkBack(txs, hints, mask, need, func(key solana.PublicKey) {
		if _, wanted := seed[key]; wanted {
			cone.wrote[key] = struct{}{}
		}
	})
	return mask
}

// sameAccountState reports whether two versions of an account hold the same
// balance, owner, flag and data. Two closed accounts are the same.
func sameAccountState(a, b *accounts.Account) bool {
	aGone, bGone := a == nil || a.Lamports == 0, b == nil || b.Lamports == 0
	if aGone || bGone {
		return aGone == bGone
	}
	return a.Lamports == b.Lamports && a.Owner == b.Owner && a.Executable == b.Executable && bytes.Equal(a.Data, b.Data)
}

// changedAfterTransactions reports whether the block may change an account
// once its transactions are done, in the end-of-block phases a cone run
// leaves out. Such an account's recorded state after the block is not what
// the target left, so it cannot be compared:
//
//   - the account the block's fees are paid to (the leader, or its vote
//     account's revenue collector) and the leader's vote account;
//   - any vote account, which the block's vote rewards may credit;
//   - the incinerator, emptied at the end of every block.
func changedAfterTransactions(block *b.Block, key solana.PublicKey, got, want *accounts.Account) (why string) {
	if key == a.IncineratorAddr {
		return "the incinerator"
	}
	if key == block.Leader {
		return "the block's leader"
	}
	if collector, vote, err := transactionFeeCollector(block); err == nil {
		if key == collector {
			return "the block's fee collector"
		}
		if key == vote {
			return "the leader's vote account"
		}
	}
	for _, acct := range []*accounts.Account{got, want} {
		if acct != nil && acct.Owner == a.VoteProgramAddr {
			return "a vote account"
		}
	}
	return ""
}

// check compares the accounts the target left with the recorded state after
// the block. recorded returns an account as the node's own replay left it at
// the end of the block (nil for a closed or absent account), and false when
// nothing is recorded for it there. An account the block may change after
// its transactions is left out and counted in cone.unchecked.
func (cone *blockCone) check(slotCtx *sealevel.SlotCtx, block *b.Block, recorded func(solana.PublicKey) (*accounts.Account, bool)) error {
	slot := block.Slot
	cone.unchecked, cone.uncheckedDiffer = 0, nil
	for _, key := range cone.final {
		want, known := recorded(key)
		got, err := slotCtx.GetAccountShared(key)
		if err != nil {
			got = nil
		}
		if why := changedAfterTransactions(block, key, got, want); why != "" {
			cone.unchecked++
			if !known || !sameAccountState(got, want) {
				cone.uncheckedDiffer = append(cone.uncheckedDiffer, fmt.Sprintf("%s (%s)", key, why))
			}
			continue
		}
		if !known {
			return fmt.Errorf("%w: %s has no recorded state at slot %d", errConeDisagrees, key, slot)
		}
		if !sameAccountState(got, want) {
			return fmt.Errorf("%w: %s at slot %d", errConeDisagrees, key, slot)
		}
	}
	return nil
}

// recordedAt reads the kept replay's state for cone.check: the version the
// block at slot wrote.
func (t *checkpointTail) recordedAt(slot uint64) func(solana.PublicKey) (*accounts.Account, bool) {
	return func(key solana.PublicKey) (*accounts.Account, bool) { return t.versionAtSlot(key, slot) }
}

// versionAtSlot returns the version the kept replay's block at slot wrote.
func (t *checkpointTail) versionAtSlot(key solana.PublicKey, slot uint64) (*accounts.Account, bool) {
	versions := t.versions[key]
	for i := len(versions) - 1; i >= 0 && versions[i].slot >= slot; i-- {
		if versions[i].slot == slot {
			return versions[i].acct, true
		}
	}
	return nil, false
}

// partial executes only the cone of one transaction of block, on top of the
// last bank, and captures the transaction. It does not advance the replay:
// the block is not finished and r stays where it was. The caller checks the
// result with cone.check.
func (r *CheckpointReplay) partial(block *b.Block, capture *blockMetadataCapture, cone *blockCone) (*sealevel.SlotCtx, error) {
	if err := r.prepareBlock(block); err != nil {
		return nil, err
	}
	hints := hintsFor(block)
	if hints == nil {
		return nil, errNoCone
	}
	use := &hintUse{hints: hints, execute: &cone.target, cone: cone, strict: true}
	if cone.prefix {
		// No target: a recorded failure in the cone only pays its fee.
		use.execute = nil
	}
	block.ReplayHints = use
	slotCtx, err := processBlock(r.db, block, r.epochSchedule, r.workers, nil, r.hashes, r.tail, r.statuses, true, r.parentSysvars, capture)
	if err != nil {
		if errors.Is(err, errNoCone) {
			return nil, errNoCone
		}
		return nil, fmt.Errorf("cone replay in slot %d: %w", block.Slot, err)
	}
	if use.violated.Load() {
		return nil, use.disagreement(block.Slot)
	}
	return slotCtx, nil
}
