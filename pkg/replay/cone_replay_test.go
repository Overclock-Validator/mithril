package replay

import (
	"encoding/binary"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func coneTestHints(hints map[byte]txHint) *blockHints {
	out := &blockHints{bySig: make(map[solana.Signature]txHint)}
	for sig, hint := range hints {
		out.bySig[solana.Signature{sig}] = hint
	}
	return out
}

func chosen(mask []bool) []int {
	var out []int
	for i, on := range mask {
		if on {
			out = append(out, i)
		}
	}
	return out
}

func TestConeFollowsRealWritesBackToTheTarget(t *testing.T) {
	pay := func(n byte) solana.PublicKey { return solana.PublicKey{100, n} }
	pool, oracle, vault, other, nonce := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{3}, solana.PublicKey{4}, solana.PublicKey{5}

	txs := []*solana.Transaction{
		hintTestTx(1, pay(1), oracle),                              // 0 writes oracle
		hintTestTx(2, pay(2), other),                               // 1 unrelated
		hintTestTx(3, pay(3), pool, oracle),                        // 2 writes pool, reads oracle
		hintTestTx(4, pay(4), pool),                                // 3 declares pool, changes nothing
		hintTestTx(5, pay(5), pool, vault),                         // 4 failed: only its fee moves
		hintTestTx(6, pay(3), other),                               // 5 same payer as 2, writes other
		hintTestTx(7, pay(7), pool, vault),                         // 6 target
		hintTestTx(8, pay(8), vault),                               // 7 later, rewrites vault
		hintTestTx(9, pay(9), nonce, pool, solana.SystemProgramID), // 8 later
	}
	hints := coneTestHints(map[byte]txHint{
		1: {kcu: 5, touched: []solana.PublicKey{oracle}},
		2: {kcu: 5, touched: []solana.PublicKey{other}},
		3: {kcu: 5, touched: []solana.PublicKey{pool}},
		4: {kcu: 5},
		5: {failed: true, kcu: 5},
		6: {kcu: 5, touched: []solana.PublicKey{other}},
		7: {kcu: 5, touched: []solana.PublicKey{pool, vault}},
		8: {kcu: 5, touched: []solana.PublicKey{vault}},
		9: {kcu: 5},
	})

	cone := &blockCone{target: solana.Signature{7}}
	mask := cone.choose(txs, hints)
	// 2 wrote the pool the target reads; 0 wrote the oracle 2 reads. 3 and 4
	// changed nothing the target reads, 1 nothing at all of interest, and 5
	// shares only a fee payer with 2, which 2 writes: so 5 is not needed
	// (it runs after 2).
	require.Equal(t, []int{0, 2, 6}, chosen(mask))
	require.Equal(t, 6, cone.index)
	require.Equal(t, 3, cone.executed)
	require.Equal(t, 0, cone.skipped)
	// The vault is rewritten later, so only the pool and the payer can be
	// compared with the state after the block.
	require.ElementsMatch(t, []solana.PublicKey{pay(7), pool}, cone.final)
}

func TestConeTakesAnEarlierUseOfTheSamePayer(t *testing.T) {
	payer, a, b := solana.PublicKey{9}, solana.PublicKey{1}, solana.PublicKey{2}
	txs := []*solana.Transaction{
		hintTestTx(1, payer, a),
		hintTestTx(2, solana.PublicKey{8}, b),
		hintTestTx(3, payer, b),
	}
	failedNonce := hintTestTx(4, solana.PublicKey{7}, a, payer, solana.SystemProgramID)
	advance := make([]byte, 4)
	binary.LittleEndian.PutUint32(advance, 4)
	// A failed nonce transaction still advances its nonce account: here the
	// account the target pays from, for the sake of the test.
	failedNonce.Message.Instructions = []solana.CompiledInstruction{{ProgramIDIndex: 3, Accounts: []uint16{2}, Data: advance}}
	txs = append([]*solana.Transaction{failedNonce}, txs...)

	hints := coneTestHints(map[byte]txHint{
		1: {kcu: 2, touched: []solana.PublicKey{a}},
		2: {kcu: 2, touched: []solana.PublicKey{b}},
		3: {kcu: 2, touched: []solana.PublicKey{b}},
		4: {failed: true, kcu: 2},
	})
	cone := &blockCone{target: solana.Signature{3}}
	mask := cone.choose(txs, hints)
	// 1 paid from the same account; 2 wrote b; the failed nonce transaction
	// wrote the payer too, and is in the cone without being executed.
	require.Equal(t, []int{0, 1, 2, 3}, chosen(mask))
	require.Equal(t, 3, cone.executed)
	require.Equal(t, 1, cone.skipped)
}

func TestConeTreatsAnUnhintedTransactionAsDeclared(t *testing.T) {
	shared := solana.PublicKey{1}
	txs := []*solana.Transaction{
		hintTestTx(1, solana.PublicKey{11}, shared),
		hintTestTx(2, solana.PublicKey{12}, shared),
	}
	hints := coneTestHints(map[byte]txHint{2: {kcu: 2}})
	cone := &blockCone{target: solana.Signature{2}}
	require.Equal(t, []int{0, 1}, chosen(cone.choose(txs, hints)))

	// No hint for the target, no target in the block, or no hints at all:
	// no cone.
	require.Nil(t, (&blockCone{target: solana.Signature{1}}).choose(txs, hints))
	missing := &blockCone{target: solana.Signature{99}}
	require.Nil(t, missing.choose(txs, hints))
	require.Equal(t, -1, missing.index)
	require.Nil(t, (&blockCone{target: solana.Signature{2}}).choose(txs, nil))
}

func TestConeCheckComparesWhatTheTargetLeft(t *testing.T) {
	key, closed := solana.PublicKey{1}, solana.PublicKey{2}
	kept := &checkpointTail{overlay: accounts.NewWorkingSet(), versions: make(map[solana.PublicKey][]accountVersion)}
	kept.Add(10, []*accounts.Account{{Key: key, Lamports: 5, Data: []byte{1}}}, nil)
	kept.Add(12, []*accounts.Account{{Key: key, Lamports: 7, Data: []byte{2}}, {Key: closed}}, nil)
	kept.Add(14, []*accounts.Account{{Key: key, Lamports: 9, Data: []byte{3}}}, nil)

	_, changed := kept.versionAtSlot(key, 11)
	require.False(t, changed)
	at12, changed := kept.versionAtSlot(key, 12)
	require.True(t, changed)
	require.Equal(t, uint64(7), at12.Lamports)

	bank := func(accts ...*accounts.Account) *sealevel.SlotCtx {
		set := accounts.NewMemAccounts()
		for _, acct := range accts {
			key := [32]byte(acct.Key)
			require.NoError(t, set.SetAccount(&key, acct))
		}
		return &sealevel.SlotCtx{Accounts: set}
	}
	cone := &blockCone{final: []solana.PublicKey{key, closed}}
	require.NoError(t, cone.check(bank(&accounts.Account{Key: key, Lamports: 7, Data: []byte{2}}), &b.Block{Slot: 12}, kept.recordedAt(12)))
	require.ErrorIs(t, cone.check(bank(&accounts.Account{Key: key, Lamports: 7, Data: []byte{9}}), &b.Block{Slot: 12}, kept.recordedAt(12)), errConeDisagrees)
	require.ErrorIs(t, cone.check(bank(&accounts.Account{Key: key, Lamports: 8, Data: []byte{2}}), &b.Block{Slot: 12}, kept.recordedAt(12)), errConeDisagrees)
	require.ErrorIs(t, cone.check(bank(&accounts.Account{Key: key, Lamports: 7, Data: []byte{2}}, &accounts.Account{Key: closed, Lamports: 1}), &b.Block{Slot: 12}, kept.recordedAt(12)), errConeDisagrees)
	// No recorded change at the slot means the hint and the kept state differ.
	require.ErrorIs(t, cone.check(bank(&accounts.Account{Key: key, Lamports: 5, Data: []byte{1}}), &b.Block{Slot: 11}, kept.recordedAt(11)), errConeDisagrees)
}

// The block pays its fees and vote rewards and empties the incinerator after
// its transactions: what is recorded for those accounts is not what the
// target left, so they are not compared.
func TestConeCheckLeavesOutAccountsTheBlockChangesAfterItsTransactions(t *testing.T) {
	leader, voter, other := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{3}
	kept := &checkpointTail{overlay: accounts.NewWorkingSet(), versions: make(map[solana.PublicKey][]accountVersion)}
	kept.Add(12, []*accounts.Account{
		{Key: leader, Lamports: 105},
		{Key: voter, Lamports: 51, Owner: a.VoteProgramAddr},
		{Key: a.IncineratorAddr},
		{Key: other, Lamports: 9},
	}, nil)
	set := accounts.NewMemAccounts()
	for _, acct := range []*accounts.Account{
		{Key: leader, Lamports: 100},
		{Key: voter, Lamports: 50, Owner: a.VoteProgramAddr},
		{Key: a.IncineratorAddr, Lamports: 3},
		{Key: other, Lamports: 9},
	} {
		key := [32]byte(acct.Key)
		require.NoError(t, set.SetAccount(&key, acct))
	}
	slotCtx := &sealevel.SlotCtx{Accounts: set}
	cone := &blockCone{final: []solana.PublicKey{leader, voter, a.IncineratorAddr, other}}
	require.NoError(t, cone.check(slotCtx, &b.Block{Slot: 12, Leader: leader}, kept.recordedAt(12)))
	require.Equal(t, 3, cone.unchecked)
	require.Equal(t, []string{leader.String() + " (the block's leader)", voter.String() + " (a vote account)", solana.PublicKey(a.IncineratorAddr).String() + " (the incinerator)"}, cone.uncheckedDiffer)
	// With another leader the fee account is compared like any other.
	require.ErrorIs(t, cone.check(slotCtx, &b.Block{Slot: 12, Leader: solana.PublicKey{9}}, kept.recordedAt(12)), errConeDisagrees)
}

// A cone replay holds every executed transaction to its recorded outcome and
// compute; a whole-block replay with hints leaves that to the bank hash.
func TestStrictHintUseChecksOutcomeAndCompute(t *testing.T) {
	tx, failedTx, unknown := hintTestTx(1, solana.PublicKey{1}), hintTestTx(2, solana.PublicKey{2}), hintTestTx(3, solana.PublicKey{3})
	hints := coneTestHints(map[byte]txHint{1: {kcu: 13}, 2: {failed: true, kcu: 4}})
	outcome := func(strict bool, execute *solana.Signature, tx *solana.Transaction, cu uint64, failed bool) bool {
		use := &hintUse{hints: hints, strict: strict, execute: execute}
		replayHintsAtOutcome(&sealevel.SlotCtx{ReplayHints: use}, tx, cu, failed, nil)
		return use.violated.Load()
	}
	require.False(t, outcome(true, nil, tx, 12_400, false))
	require.True(t, outcome(true, nil, tx, 13_400, false), "other compute")
	require.False(t, outcome(false, nil, tx, 13_400, false), "not checked outside a cone replay")
	require.True(t, outcome(true, nil, tx, 12_400, true), "failed, recorded as succeeded")
	require.True(t, outcome(true, nil, unknown, 1, false), "nothing recorded to hold it to")
	// A recorded failure is not executed, so its compute is not compared,
	// unless it is the target, which runs in full.
	require.False(t, outcome(true, nil, failedTx, 0, true))
	require.False(t, outcome(true, &failedTx.Signatures[0], failedTx, 3_100, true))
	require.True(t, outcome(true, &failedTx.Signatures[0], failedTx, 9_100, true))
	require.True(t, outcome(true, &failedTx.Signatures[0], failedTx, 3_100, false))
}

// A cone without a target: the transactions before a position that a set of
// accounts depends on, which is what a transaction simulated at that position
// needs run first.
func TestPrefixConeChoosesWhatTheSeedAccountsDependOn(t *testing.T) {
	pay := func(n byte) solana.PublicKey { return solana.PublicKey{100, n} }
	pool, oracle, vault, other := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{3}, solana.PublicKey{4}

	txs := []*solana.Transaction{
		hintTestTx(1, pay(1), oracle),       // 0 writes oracle
		hintTestTx(2, pay(2), other),        // 1 unrelated
		hintTestTx(3, pay(3), pool, oracle), // 2 writes pool, reads oracle
		hintTestTx(4, pay(4), pool),         // 3 declares pool, changes nothing
		hintTestTx(5, pay(5), pool, vault),  // 4 failed: only its fee moves
		hintTestTx(6, pay(3), other),        // 5 same payer as 2, writes other
		hintTestTx(7, pay(7), pool, vault),  // 6 writes pool and vault
		hintTestTx(8, pay(8), vault),        // 7 rewrites vault
	}
	hints := coneTestHints(map[byte]txHint{
		1: {kcu: 5, touched: []solana.PublicKey{oracle}},
		2: {kcu: 5, touched: []solana.PublicKey{other}},
		3: {kcu: 5, touched: []solana.PublicKey{pool}},
		4: {kcu: 5},
		5: {failed: true, kcu: 5},
		6: {kcu: 5, touched: []solana.PublicKey{other}},
		7: {kcu: 5, touched: []solana.PublicKey{pool, vault}},
		8: {kcu: 5, touched: []solana.PublicKey{vault}},
	})
	wrote := func(cone *blockCone) map[solana.PublicKey]struct{} { return cone.wrote }
	set := func(keys ...solana.PublicKey) map[solana.PublicKey]struct{} {
		out := make(map[solana.PublicKey]struct{})
		for _, key := range keys {
			out[key] = struct{}{}
		}
		return out
	}

	// A swap on the pool placed at position 6, where transaction 6 stood:
	// the pool's writer (2) and the oracle writer it read (0). Transaction 5
	// shares 2's payer but runs after it and writes nothing the seed needs,
	// so it is left out.
	cone := &blockCone{prefix: true, index: 6, seed: []solana.PublicKey{pay(50), pool, vault}}
	require.Equal(t, []int{0, 2}, chosen(cone.choose(txs, hints)))
	require.Equal(t, 2, cone.executed)
	require.Equal(t, 0, cone.skipped)
	require.Equal(t, set(pool), wrote(cone))
	require.Empty(t, cone.final)

	// The same accounts one position later also need transaction 6, which
	// wrote both, and through its payer nothing more.
	cone = &blockCone{prefix: true, index: 7, seed: []solana.PublicKey{pay(50), pool, vault}}
	require.Equal(t, []int{0, 2, 6}, chosen(cone.choose(txs, hints)))
	require.Equal(t, set(pool, vault), wrote(cone))

	// After the whole block the vault's last writer (7) is in too.
	cone = &blockCone{prefix: true, index: len(txs), seed: []solana.PublicKey{vault}}
	require.Equal(t, []int{0, 2, 6, 7}, chosen(cone.choose(txs, hints)))
	require.Equal(t, set(vault), wrote(cone))

	// A recorded failure's payer: only its fee is applied, nothing runs.
	cone = &blockCone{prefix: true, index: 6, seed: []solana.PublicKey{pay(5)}}
	require.Equal(t, []int{4}, chosen(cone.choose(txs, hints)))
	require.Equal(t, 0, cone.executed)
	require.Equal(t, 1, cone.skipped)
	require.Equal(t, set(pay(5)), wrote(cone))

	// A payer used twice: both uses, and what the second one's accounts need.
	cone = &blockCone{prefix: true, index: 6, seed: []solana.PublicKey{pay(3)}}
	require.Equal(t, []int{0, 1, 2, 5}, chosen(cone.choose(txs, hints)))
	require.Equal(t, set(pay(3)), wrote(cone))

	// Nothing before the position writes the accounts: an empty cone, which
	// is still an answer (the parent's state stands).
	cone = &blockCone{prefix: true, index: 6, seed: []solana.PublicKey{pay(50), vault}}
	mask := cone.choose(txs, hints)
	require.NotNil(t, mask)
	require.Empty(t, chosen(mask))
	require.Empty(t, wrote(cone))
	cone = &blockCone{prefix: true, index: 0, seed: []solana.PublicKey{pool}}
	require.Empty(t, chosen(cone.choose(txs, hints)))

	// A position past the end of the block, or a block without hints, is
	// not answered.
	cone = &blockCone{prefix: true, index: len(txs) + 1, seed: []solana.PublicKey{pool}}
	require.Nil(t, cone.choose(txs, hints))
	cone = &blockCone{prefix: true, index: 3, seed: []solana.PublicKey{pool}}
	require.Nil(t, cone.choose(txs, nil))
}
