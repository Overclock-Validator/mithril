package jito

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/blockprod"
	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/statsd"
	"github.com/Overclock-Validator/mithril/pkg/tpu/sigverify"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	"github.com/gagliardetto/solana-go"
)

const (
	// maxQueuedTransactions bounds the transactions of the queued bundles; a
	// bundle past it is dropped.
	maxQueuedTransactions = 2_000
	// maxBundleAge drops a bundle queued this long.
	// shortcut: wall clock, use the leader schedule if bundles meant for a
	// later slot go missing.
	maxBundleAge = 20 * blockprod.AlpenglowSlotDuration
	// crankRetry is how soon a failed crank is tried again on the same bank.
	// Each try holds the bank lock against the TPU while it executes, so a
	// crank that cannot land is tried only a few times a slot.
	crankRetry = 50 * time.Millisecond
	// stageTick paces bundle aging and crank retries.
	stageTick = 10 * time.Millisecond
	// endMargin is how long before the slot's production cutoff the stage stops
	// starting work: a bundle cannot be interrupted, and the bank cannot freeze
	// until it finishes.
	// shortcut: a guess, tune it from jito_bundle_execution_duration_seconds.
	endMargin = 10 * time.Millisecond
)

// StageConfig configures a Stage.
type StageConfig struct {
	// Crank builds the transactions that must land in every bank before any
	// bundle: none when the tip state is already right.
	Crank harmonic.CrankBuilder
	// TipPaymentProgram: a bundle that loads it is refused, so only the crank
	// moves the tips.
	TipPaymentProgram solana.PublicKey
	TxV1Enabled       sigverify.TxV1Enabled
}

type bundle struct {
	txs     []*solana.Transaction
	arrival time.Time
}

// Stage runs Block Engine bundles in this validator's own leader slots,
// beside the TPU: in arrival order, one at a time, each all or nothing with
// WorkingBank.ForgeBundle, which holds the bank lock throughout, so a bundle
// and a TPU transaction never interleave. The tip crank lands in every bank as
// it opens, bundles or not, since TPU transactions tip too; until it does, no
// bundle runs there. A bundle that does not fit the block's limits runs first
// in the next bank.
type Stage struct {
	cfg  StageConfig
	now  func() time.Time
	wake chan struct{}

	mu sync.Mutex
	// bank is the leader bank bundles run in, or nil.
	bank *blockprod.WorkingBank
	// end is bank's production cutoff, or zero when it has none.
	end         time.Time
	cranked     bool
	crankAt     time.Time
	crankFailed bool
	queue       []*bundle
	// retry holds the bundles that did not fit the block's limits.
	retry     []*bundle
	queuedTxs int
}

func NewStage(cfg StageConfig) *Stage {
	return &Stage{cfg: cfg, now: time.Now, wake: make(chan struct{}, 1)}
}

// Add verifies a Block Engine message's bundles and queues them.
func (s *Stage) Add(bundles []*bundlepb.BundleUuid) {
	arrival := s.now()
	for _, item := range bundles {
		// Checked again when queueing; here it saves the signature checks.
		if !s.hasRoom(len(item.GetBundle().GetPackets())) {
			count(statsd.JitoBundleStageBundles, 1, "queue_full")
			continue
		}
		txs, refused := parseBundle(item.GetBundle(), s.cfg.TxV1Enabled)
		if refused != "" {
			count(statsd.JitoBundleStageBundles, 1, refused)
			continue
		}
		s.enqueue(&bundle{txs: txs, arrival: arrival})
	}
	s.signal()
}

// parseBundle returns a bundle's transactions, or why it is refused: it must
// hold one to five packets, none marked discard, that all parse and verify.
func parseBundle(wire *bundlepb.Bundle, txV1Enabled sigverify.TxV1Enabled) (txs []*solana.Transaction, refused string) {
	packets := wire.GetPackets()
	if len(packets) == 0 || len(packets) > harmonic.MaxBundleTransactions {
		return nil, "malformed"
	}
	txs = make([]*solana.Transaction, len(packets))
	for i, p := range packets {
		if p.GetMeta().GetFlags().GetDiscard() {
			return nil, "malformed"
		}
		tx, err := sigverify.ParseTx(p.GetData())
		if err != nil || (tx.Message.GetVersion() == solana.MessageVersionV1 && (txV1Enabled == nil || !txV1Enabled())) {
			return nil, "malformed"
		}
		txs[i] = tx
	}
	var verifier txverify.BatchVerifier
	errs := make([]error, len(txs))
	verifier.Verify(txs, errs)
	for _, err := range errs {
		if err != nil {
			return nil, "bad_signature"
		}
	}
	return txs, ""
}

// Open lets bundles run in bank until Close, or until endMargin before end if
// end is set. The crank lands there first.
func (s *Stage) Open(bank *blockprod.WorkingBank, end time.Time) {
	s.mu.Lock()
	s.bank, s.end = bank, end
	s.cranked, s.crankAt, s.crankFailed = false, time.Time{}, false
	s.queue = append(s.retry, s.queue...)
	s.retry = nil
	s.mu.Unlock()
	s.signal()
}

// Close ends slot's bank for bundles.
func (s *Stage) Close(slot uint64) {
	s.mu.Lock()
	if s.bank != nil && s.bank.Slot() == slot {
		s.bank = nil
	}
	s.mu.Unlock()
}

// Run runs queued bundles until ctx ends.
func (s *Stage) Run(ctx context.Context) {
	ticker := time.NewTicker(stageTick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
		case <-ticker.C:
			s.expireAged()
		}
		for ctx.Err() == nil && s.step() {
		}
	}
}

func (s *Stage) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *Stage) hasRoom(txs int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hasRoomLocked(txs)
}

func (s *Stage) hasRoomLocked(txs int) bool {
	return s.queuedTxs+txs <= maxQueuedTransactions
}

func (s *Stage) enqueue(b *bundle) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.hasRoomLocked(len(b.txs)) {
		count(statsd.JitoBundleStageBundles, 1, "queue_full")
		return
	}
	s.queuedTxs += len(b.txs)
	s.queue = append(s.queue, b)
	count(statsd.JitoBundleStageBundles, 1, "queued")
	s.reportQueuedLocked()
}

// step lands the crank or runs the next bundle, and reports whether there may
// be more to do now.
func (s *Stage) step() bool {
	s.mu.Lock()
	bank := s.bank
	if bank == nil || (!s.end.IsZero() && !s.now().Before(s.end.Add(-endMargin))) {
		s.mu.Unlock()
		return false
	}
	if !s.cranked {
		wait := s.now().Before(s.crankAt)
		s.mu.Unlock()
		return !wait && s.crank(bank)
	}
	if len(s.queue) == 0 {
		s.mu.Unlock()
		return false
	}
	b := s.queue[0]
	s.queue[0] = nil
	s.queue = s.queue[1:]
	s.mu.Unlock()

	result := forge(bank, "bundle", blockprod.BundleInput{Transactions: b.txs, Blocked: s.cfg.TipPaymentProgram}).Result
	outcome := result.String()
	s.mu.Lock()
	defer s.mu.Unlock()
	switch result {
	case blockprod.ForgeDroppedNoLeader:
		// The bank froze under it: the next bank runs it first.
		s.queue = append([]*bundle{b}, s.queue...)
		if s.bank == bank {
			s.bank = nil
		}
		return true
	case blockprod.ForgeDroppedCost:
		s.retry = append(s.retry, b)
		outcome = "retried"
	default:
		s.queuedTxs -= len(b.txs)
	}
	count(statsd.JitoBundleStageBundles, 1, outcome)
	s.reportQueuedLocked()
	return true
}

// forge runs input in bank and records how long it took.
func forge(bank *blockprod.WorkingBank, kind string, input blockprod.BundleInput) blockprod.BundleResult {
	started := time.Now()
	r := bank.ForgeBundle(input)
	_ = statsd.Duration(statsd.JitoBundleExecution, time.Since(started), []string{kind, r.Result.String()})
	return r
}

// crank lands bank's tip crank and reports whether the stage may go on. No
// bundle runs in the bank until it lands.
func (s *Stage) crank(bank *blockprod.WorkingBank) bool {
	landed, err := s.landCrank(bank)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bank != bank {
		// The slot ended meanwhile, which is not a failed crank.
		return true
	}
	if err != nil {
		count(statsd.JitoTipCranks, 1, "failed")
		s.crankAt = s.now().Add(crankRetry)
		if !s.crankFailed {
			s.crankFailed = true
			mlog.Log.Warnf("Jito slot %d: tip crank failed, no bundle runs until it lands: %v", bank.Slot(), err)
		}
		return false
	}
	if landed {
		count(statsd.JitoTipCranks, 1, "landed")
	} else {
		count(statsd.JitoTipCranks, 1, "not_needed")
	}
	s.cranked = true
	return true
}

func (s *Stage) landCrank(bank *blockprod.WorkingBank) (landed bool, err error) {
	txs, err := s.cfg.Crank(bank)
	if err != nil || len(txs) == 0 {
		return false, err
	}
	if r := forge(bank, "crank", blockprod.BundleInput{Transactions: txs}); r.Result != blockprod.ForgeAccepted {
		return false, fmt.Errorf("crank bundle: %s (transaction %d: %v)", r.Result, r.Index, r.Err)
	}
	return true, nil
}

// expireAged drops the bundles queued for maxBundleAge.
func (s *Stage) expireAged() {
	cutoff := s.now().Add(-maxBundleAge)
	s.mu.Lock()
	defer s.mu.Unlock()
	fresh := func(queue []*bundle) []*bundle {
		kept := queue[:0]
		for _, b := range queue {
			if b.arrival.Before(cutoff) {
				s.queuedTxs -= len(b.txs)
				count(statsd.JitoBundleStageBundles, 1, "aged_out")
				continue
			}
			kept = append(kept, b)
		}
		clear(queue[len(kept):])
		return kept
	}
	s.queue = fresh(s.queue)
	s.retry = fresh(s.retry)
	s.reportQueuedLocked()
}

func (s *Stage) reportQueuedLocked() {
	_ = statsd.Gauge(statsd.JitoBundleStageQueued, float64(len(s.queue)+len(s.retry)), nil)
}
