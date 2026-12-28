package jito

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/costmodel"
	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	packetpb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/packet"
	"github.com/Overclock-Validator/mithril/pkg/tpu/txfixture"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/programs/system"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newEnv(t *testing.T, limits costmodel.Limits) *blockprod.TestEnv {
	t.Helper()
	env := blockprod.NewTestEnv(blockprod.TestEnvConfig{TPUGated: true, Limits: limits})
	t.Cleanup(env.Close)
	return env
}

func fundedKey(t *testing.T, envs ...*blockprod.TestEnv) solana.PrivateKey {
	t.Helper()
	key, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)
	for _, env := range envs {
		require.NoError(t, env.Fund(key.PublicKey(), 1_000_000_000))
	}
	return key
}

// signed is a transaction of instructions paid and signed by from.
func signed(t *testing.T, from solana.PrivateKey, blockhash solana.Hash, ixs ...solana.Instruction) *solana.Transaction {
	t.Helper()
	tx, err := solana.NewTransaction(ixs, blockhash, solana.TransactionPayer(from.PublicKey()))
	require.NoError(t, err)
	_, err = tx.Sign(func(solana.PublicKey) *solana.PrivateKey { return &from })
	require.NoError(t, err)
	return tx
}

// pay is a signed transfer of lamports from one key to another.
func pay(t *testing.T, from solana.PrivateKey, to solana.PublicKey, lamports uint64) *solana.Transaction {
	t.Helper()
	return signed(t, from, txfixture.TestBlockhash(), system.NewTransferInstruction(lamports, from.PublicKey(), to).Build())
}

func newAccount(t *testing.T) solana.PublicKey {
	t.Helper()
	key, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)
	return key.PublicKey()
}

// wireBundle is the Block Engine bundle of txs.
func wireBundle(t *testing.T, txs ...*solana.Transaction) *bundlepb.BundleUuid {
	t.Helper()
	b := &bundlepb.Bundle{}
	for _, tx := range txs {
		wire, err := tx.MarshalBinary()
		require.NoError(t, err)
		b.Packets = append(b.Packets, &packetpb.Packet{Data: wire})
	}
	return &bundlepb.BundleUuid{Bundle: b, Uuid: "test"}
}

func balance(env *blockprod.TestEnv, key solana.PublicKey) uint64 {
	acct, ok := env.Bank.ReadAccount(key)
	if !ok {
		return 0
	}
	return acct.Lamports
}

func noCrank(*blockprod.WorkingBank) ([]*solana.Transaction, error) { return nil, nil }

func add(s *Stage, bundles ...*bundlepb.BundleUuid) { s.Add(bundles) }

// run runs what the stage can run now.
func run(s *Stage) {
	for s.step() {
	}
}

func queued(s *Stage) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.queue) + len(s.retry)
}

func TestStageRunsBundlesInArrivalOrder(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	s := NewStage(StageConfig{Crank: noCrank})
	from := fundedKey(t, env)
	first, second := newAccount(t), newAccount(t)
	// Both spend most of from's lamports: the one that arrives first lands.
	add(s, wireBundle(t, pay(t, from, second, 600_000_000)))
	add(s, wireBundle(t, pay(t, from, first, 600_000_000)))
	s.Open(env.Bank, time.Time{})
	s.Close(env.Bank.Slot() + 1)
	require.NotNil(t, s.bank, "another slot's end leaves this bank open")
	run(s)
	assert.Equal(t, uint64(600_000_000), balance(env, second))
	assert.Zero(t, balance(env, first))
	assert.Zero(t, queued(s))
	assert.Zero(t, s.queuedTxs)
}

func TestStageBundleIsAllOrNothing(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	s := NewStage(StageConfig{Crank: noCrank})
	rich, poor := fundedKey(t, env), fundedKey(t, env)
	to, toPoor := newAccount(t), newAccount(t)
	add(s, wireBundle(t, pay(t, rich, to, 1_000_000), pay(t, poor, toPoor, 2_000_000_000)))
	s.Open(env.Bank, time.Time{})
	run(s)
	assert.Zero(t, balance(env, to), "the first transaction is rolled back with the second")
	assert.Zero(t, queued(s))
}

func TestParseBundleRefusals(t *testing.T) {
	from := fundedKey(t)
	tx := pay(t, from, newAccount(t), 1)
	badSig := pay(t, from, newAccount(t), 2)
	badSig.Signatures[0][0] ^= 0xff
	discarded := wireBundle(t, tx)
	discarded.Bundle.Packets[0].Meta = &packetpb.Meta{Flags: &packetpb.PacketFlags{Discard: true}}
	v1 := pay(t, from, newAccount(t), 3)
	v1.Message.SetVersion(solana.MessageVersionV1)
	_, err := v1.Sign(func(solana.PublicKey) *solana.PrivateKey { return &from })
	require.NoError(t, err)
	for name, tc := range map[string]struct {
		bundle  *bundlepb.BundleUuid
		v1      bool
		refused string
	}{
		"no bundle":     {bundle: &bundlepb.BundleUuid{}, refused: "malformed"},
		"six packets":   {bundle: wireBundle(t, tx, tx, tx, tx, tx, tx), refused: "malformed"},
		"discarded":     {bundle: discarded, refused: "malformed"},
		"garbage":       {bundle: &bundlepb.BundleUuid{Bundle: &bundlepb.Bundle{Packets: []*packetpb.Packet{{Data: []byte{1, 2, 3}}}}}, refused: "malformed"},
		"bad signature": {bundle: wireBundle(t, tx, badSig), refused: "bad_signature"},
		"v1 while off":  {bundle: wireBundle(t, v1), refused: "malformed"},
		"v1 while on":   {bundle: wireBundle(t, v1), v1: true},
		"legacy":        {bundle: wireBundle(t, tx)},
	} {
		_, refused := parseBundle(tc.bundle.GetBundle(), func() bool { return tc.v1 })
		assert.Equal(t, tc.refused, refused, name)
	}
}

// A stale blockhash, a transaction that already landed and one repeated in its
// bundle would each make the block invalid.
func TestStageLandsNoStaleOrDuplicateTransaction(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	s := NewStage(StageConfig{Crank: noCrank})
	from := fundedKey(t, env)
	landed := pay(t, from, newAccount(t), 1_000_000)
	require.Equal(t, blockprod.ForgeAccepted, env.Bank.ForgeBundle(blockprod.BundleInput{Transactions: []*solana.Transaction{landed}}).Result)
	repeated := pay(t, from, newAccount(t), 2_000_000)
	add(s,
		wireBundle(t, signed(t, from, solana.Hash{9}, system.NewTransferInstruction(1, from.PublicKey(), newAccount(t)).Build())),
		wireBundle(t, landed),
		wireBundle(t, repeated, repeated),
	)
	s.Open(env.Bank, time.Time{})
	run(s)
	assert.Len(t, env.Bank.ForgedTransactions(), 1)
	assert.Zero(t, queued(s))
}

func TestStageDropsAgedBundles(t *testing.T) {
	now := time.Now()
	s := NewStage(StageConfig{Crank: noCrank})
	s.now = func() time.Time { return now }
	from := fundedKey(t)
	add(s, wireBundle(t, pay(t, from, newAccount(t), 1)))
	now = now.Add(maxBundleAge)
	add(s, wireBundle(t, pay(t, from, newAccount(t), 2)))
	s.expireAged()
	assert.Equal(t, 2, queued(s))
	now = now.Add(time.Millisecond)
	s.expireAged()
	assert.Equal(t, 1, queued(s))
	assert.Equal(t, 1, s.queuedTxs)
}

func TestStageBoundsTheQueue(t *testing.T) {
	s := NewStage(StageConfig{Crank: noCrank})
	tx := pay(t, fundedKey(t), newAccount(t), 1)
	for range maxQueuedTransactions/5 + 1 {
		s.enqueue(&bundle{txs: []*solana.Transaction{tx, tx, tx, tx, tx}})
	}
	assert.Equal(t, maxQueuedTransactions/5, queued(s))

	// With no room a bundle is dropped before its signatures are checked.
	tx.Signatures[0][0] ^= 0xff
	const bundles = "jito_bundle_stage_bundles_total"
	full, badSig := metric(t, bundles, "queue_full"), metric(t, bundles, "bad_signature")
	add(s, wireBundle(t, tx))
	assert.Equal(t, full+1, metric(t, bundles, "queue_full"))
	assert.Equal(t, badSig, metric(t, bundles, "bad_signature"))
}

// A bundle that does not fit the block runs first in the next bank.
func TestStageRetriesABundleOverTheBlockLimitInTheNextBank(t *testing.T) {
	small := newEnv(t, costmodel.Limits{BlockCost: 100, WritableAccountCost: 100, AllocatedDataSizeDelta: 1 << 20, MaxBatchBytes: 1 << 20, MaxEntryBytes: 1 << 20})
	s := NewStage(StageConfig{Crank: noCrank})
	from := fundedKey(t, small)
	to := newAccount(t)
	retried := pay(t, from, to, 1_000_000)
	add(s, wireBundle(t, retried))
	const bundles = "jito_bundle_stage_bundles_total"
	retries, dropped := metric(t, bundles, "retried"), metric(t, bundles, "dropped_cost")
	s.Open(small.Bank, time.Time{})
	run(s)
	assert.Equal(t, retries+1, metric(t, bundles, "retried"))
	assert.Equal(t, dropped, metric(t, bundles, "dropped_cost"), "kept, not dropped")
	assert.Zero(t, balance(small, to))
	require.Equal(t, 1, queued(s))
	s.Close(small.Bank.Slot())
	small.Close()

	next := newEnv(t, costmodel.Limits{})
	require.NoError(t, next.Fund(from.PublicKey(), 1_000_000_000))
	add(s, wireBundle(t, pay(t, from, newAccount(t), 2)))
	s.Open(next.Bank, time.Time{})
	s.mu.Lock()
	head := s.queue[0].txs[0].Signatures[0]
	s.mu.Unlock()
	assert.Equal(t, retried.Signatures[0], head, "the retried bundle runs first")
	run(s)
	assert.Equal(t, uint64(1_000_000), balance(next, to))
	assert.Zero(t, queued(s))
}

// A bank can freeze between a bundle leaving the queue and its forge.
func TestStageKeepsABundleTheBankFrozeUnder(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	s := NewStage(StageConfig{Crank: noCrank})
	from := fundedKey(t, env)
	first := pay(t, from, newAccount(t), 1_000_000)
	add(s, wireBundle(t, first), wireBundle(t, pay(t, from, newAccount(t), 2_000_000)))
	s.Open(env.Bank, time.Time{})
	env.Bank.Freeze()
	run(s)
	require.Equal(t, 2, queued(s))
	assert.Equal(t, 2, s.queuedTxs)
	assert.Equal(t, first.Signatures[0], s.queue[0].txs[0].Signatures[0], "still first")
}

// Near the slot's end nothing starts: a queued bundle waits for the next bank.
func TestStageStopsBeforeTheSlotEnds(t *testing.T) {
	env, next := newEnv(t, costmodel.Limits{}), newEnv(t, costmodel.Limits{})
	from, to, late := fundedKey(t, env, next), newAccount(t), newAccount(t)
	cranks := 0
	s := NewStage(StageConfig{Crank: func(*blockprod.WorkingBank) ([]*solana.Transaction, error) {
		cranks++
		return nil, nil
	}})
	now := time.Now()
	s.now = func() time.Time { return now }
	end := now.Add(endMargin + time.Nanosecond)
	add(s, wireBundle(t, pay(t, from, to, 1_000_000)))
	hooks{stage: s}.SlotStarted(blockprod.LeaderSlotInfo{Bank: env.Bank, End: end})
	run(s)
	assert.Equal(t, uint64(1_000_000), balance(env, to), "the margin has not begun")

	now = end.Add(-endMargin)
	add(s, wireBundle(t, pay(t, from, late, 1_000_000)))
	run(s)
	assert.Zero(t, balance(env, late))
	s.Open(env.Bank, end)
	run(s)
	assert.Equal(t, 1, cranks, "a crank does not start either")

	s.Open(next.Bank, end.Add(blockprod.AlpenglowSlotDuration))
	run(s)
	assert.Equal(t, uint64(1_000_000), balance(next, late))
	assert.Zero(t, queued(s))
}

// crankRecorder is a crank that records the balance of watch each time it
// is built, and fails while failing is set.
type crankRecorder struct {
	mu      sync.Mutex
	env     *blockprod.TestEnv
	watch   solana.PublicKey
	seen    []uint64
	failing bool
}

func (c *crankRecorder) build(*blockprod.WorkingBank) ([]*solana.Transaction, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen = append(c.seen, balance(c.env, c.watch))
	if c.failing {
		return nil, errors.New("tip state unreadable")
	}
	return nil, nil
}

func (c *crankRecorder) calls() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]uint64(nil), c.seen...)
}

func TestStageCranksBeforeTheFirstBundle(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	now := time.Now()
	from := fundedKey(t, env)
	to := newAccount(t)
	crank := &crankRecorder{env: env, watch: to, failing: true}
	s := NewStage(StageConfig{Crank: crank.build})
	s.now = func() time.Time { return now }
	add(s, wireBundle(t, pay(t, from, to, 1_000_000)))
	s.Open(env.Bank, time.Time{})

	// The crank fails: no bundle runs, and it is tried again later.
	run(s)
	run(s)
	assert.Equal(t, []uint64{0}, crank.calls())
	assert.Zero(t, balance(env, to))
	now = now.Add(crankRetry)
	crank.mu.Lock()
	crank.failing = false
	crank.mu.Unlock()
	run(s)
	assert.Equal(t, []uint64{0, 0}, crank.calls(), "the crank lands before the bundle")
	assert.Equal(t, uint64(1_000_000), balance(env, to))

	// Once per bank.
	add(s, wireBundle(t, pay(t, from, newAccount(t), 1)))
	run(s)
	assert.Len(t, crank.calls(), 2)
}

// Every bank gets the crank as it opens, with no bundle queued.
func TestStageCranksWithoutBundles(t *testing.T) {
	env, next := newEnv(t, costmodel.Limits{}), newEnv(t, costmodel.Limits{})
	from := fundedKey(t, env, next)
	to := newAccount(t)
	s := NewStage(StageConfig{Crank: func(*blockprod.WorkingBank) ([]*solana.Transaction, error) {
		return []*solana.Transaction{pay(t, from, to, 1_000_000)}, nil
	}})
	timed := metric(t, "jito_bundle_execution_duration_seconds", "crank")
	s.Open(env.Bank, time.Time{})
	run(s)
	run(s)
	assert.Equal(t, timed+1, metric(t, "jito_bundle_execution_duration_seconds", "crank"))
	assert.Equal(t, uint64(1_000_000), balance(env, to))
	assert.Len(t, env.Bank.ForgedTransactions(), 1, "once per bank")

	s.Close(env.Bank.Slot())
	s.Open(next.Bank, time.Time{})
	run(s)
	assert.Equal(t, uint64(1_000_000), balance(next, to), "and in the next slot")
}

// A bank that ends while its crank is built takes nothing and is not retried.
func TestStageBankEndsDuringTheCrank(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	from := fundedKey(t, env)
	var s *Stage
	builds := 0
	s = NewStage(StageConfig{Crank: func(bank *blockprod.WorkingBank) ([]*solana.Transaction, error) {
		builds++
		s.Close(bank.Slot())
		bank.Freeze()
		return []*solana.Transaction{pay(t, from, newAccount(t), 1_000_000)}, nil
	}})
	s.Open(env.Bank, time.Time{})
	run(s)
	assert.Equal(t, 1, builds)
	assert.Empty(t, env.Bank.ForgedTransactions())
	assert.False(t, s.crankFailed, "a slot that ended is not a failed crank")
}

func TestStageRun(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	s := NewStage(StageConfig{Crank: noCrank})
	from := fundedKey(t, env)
	to := newAccount(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	s.Open(env.Bank, time.Time{})
	s.Add([]*bundlepb.BundleUuid{wireBundle(t, pay(t, from, to, 1_000_000))})
	require.Eventually(t, func() bool { return balance(env, to) == 1_000_000 }, time.Second, time.Millisecond)
}

// Only the crank moves the tips. The bank tests cover the lookup-table case.
func TestStageRefusesTheTipPaymentProgram(t *testing.T) {
	env := newEnv(t, costmodel.Limits{})
	tipProgram := newAccount(t)
	s := NewStage(StageConfig{Crank: noCrank, TipPaymentProgram: tipProgram})
	add(s, wireBundle(t, pay(t, fundedKey(t, env), tipProgram, 1_000_000)))
	s.Open(env.Bank, time.Time{})
	run(s)
	assert.Empty(t, env.Bank.ForgedTransactions())
	assert.Zero(t, queued(s), "refused, not retried")
}
