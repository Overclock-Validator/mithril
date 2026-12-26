package alpenglow

import (
	cryptorand "crypto/rand"
	"crypto/sha256"
	"fmt"
	"math/big"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/Overclock-Validator/gnark-crypto/ecc"
	bls12381 "github.com/Overclock-Validator/gnark-crypto/ecc/bls12-381"
	blsfr "github.com/Overclock-Validator/gnark-crypto/ecc/bls12-381/fr"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/gagliardetto/solana-go"
)

// Keep two signatures for one logical rank/tally before forcing verification.
// A forged first arrival therefore cannot occupy the rank until the real vote
// has passed: the second distinct candidate resolves both immediately. The
// global/per-slot pending caps still bound pre-verification memory and work.
const maxUnverifiedCandidatesPerRank = 2

// The certificate pool assembles Alpenglow certificates LOCALLY from raw
// votor votes, the way Agave's votor certificate pool does. Waiting for a
// peer's aggregated certificate costs an extra network hop and depends on
// peers' broadcast behavior; the pool instead tallies verified stake per
// (vote type, block) and emits a certificate the moment a threshold crosses.
// Footer certificates remain the guaranteed input for unstaked observers —
// the pool is the latency accelerator when raw Votor traffic is visible.
//
// TRUST BOUNDARY: raw votes are unauthenticated network input, not consensus
// facts. Ingest (AddVote) only shape-checks, bounds buffering, and parks the
// vote — it NEVER mutates dedupe, equivocation, disjointness, or tally state
// that assembly or fork choice depends on. Those mutate only AFTER the BLS
// signature verifies (verifyAndFoldTallyWithLockReleased). This prevents a bogus vote for a
// victim rank from suppressing that validator's real vote (dedupe poisoning)
// or forging equivocation evidence against an honest validator.
//
// Verification is lazy and batched: votes buffer unverified (attacker-cheap),
// and only when a tally's CANDIDATE stake first crosses its threshold does
// the pool fold the pending set. Every member receives an unpredictable scalar
// before its pubkey and signature are aggregated, so a successful pairing proves
// every member except with negligible probability. A failed batch bisects to
// isolate bad votes. This keeps steady-state pairing cost at a handful per slot
// without treating an unweighted aggregate as proof of its individual shares.

// CertPoolConfig bounds the pool's attacker-controlled surfaces. All bounds
// are enforced on ingest (slots and ranks arrive pre-authentication).
type CertPoolConfig struct {
	// MaxSlotsAhead rejects votes for slots beyond the trusted live watermark
	// (max of the finalized floor and the replay-observed slot) plus this bound.
	MaxSlotsAhead uint64
	// MaxPendingVotesPerSlot caps buffered unverified votes per slot across all
	// tallies.
	MaxPendingVotesPerSlot int
	// MaxPendingVotesPerRankSlot bounds the hashes/signatures one unauthenticated
	// rank can park in a slot before the pool forces verification.
	MaxPendingVotesPerRankSlot int
	// MaxLiveSlots caps how many distinct slots the pool retains buffers for; a
	// hard bound on pool memory independent of the slot window.
	MaxLiveSlots int
	// MaxPendingVotesTotal caps buffered unverified votes across ALL slots — the
	// global memory ceiling.
	MaxPendingVotesTotal int
	// EquivocationCap caps retained equivocation evidence entries (FIFO).
	EquivocationCap int
	// RewardVoteRetainSlots keeps recent rooted slots available for reward
	// vote verification through the leader's reward lookback. Zero disables it.
	RewardVoteRetainSlots uint64
}

// DefaultCertPoolConfig mirrors the deferred-cert bounds used elsewhere.
func DefaultCertPoolConfig() CertPoolConfig {
	return CertPoolConfig{
		MaxSlotsAhead:              512,
		MaxPendingVotesPerSlot:     8192,
		MaxPendingVotesPerRankSlot: 16,
		MaxLiveSlots:               1024,
		MaxPendingVotesTotal:       262144,
		EquivocationCap:            4096,
	}
}

// EquivocationEvidence records a rank casting conflicting VERIFIED votes —
// retained (capped) even across pruning, surfaced via Snapshot. Because it is
// recorded only after both signatures verify, it cannot be forged against an
// honest validator.
type EquivocationEvidence struct {
	Slot   uint64
	Rank   uint16
	Type   VoteType
	First  solana.Hash
	Second solana.Hash
}

// CertPoolSnapshot summarizes pool state for logs/monitoring.
type CertPoolSnapshot struct {
	Slots            int
	VotesAccepted    uint64
	VotesRejected    uint64
	VotesEquivocated uint64
	BatchesVerified  uint64
	BadSignatures    uint64
	CertsEmitted     uint64
	Floor            uint64
	HighestSlot      uint64
	LiveSlot         uint64
	PendingTotal     int
}

// tally accumulates one (vote type, block hash) target within a slot.
type tally struct {
	pending  map[uint16]map[[sha256.Size]byte]VoteMessage // unverified candidates, by rank and signature
	verified map[uint16]struct{}                          // ranks folded into the aggregate
	aggSig   bls12381.G2Jac                               // sum of verified signatures; Jacobian (zero value is infinity) so each vote avoids an inversion
	stake    uint64                                       // verified stake
}

func newTally() *tally {
	return &tally{pending: make(map[uint16]map[[sha256.Size]byte]VoteMessage), verified: make(map[uint16]struct{})}
}

func (t *tally) candidateStake(set *ValidatorSet) uint64 {
	total := t.stake
	for rank, candidates := range t.pending {
		if len(candidates) > 0 && int(rank) < len(set.Validators) {
			total += set.Validators[rank].Stake
		}
	}
	return total
}

type tallyKey struct {
	Type VoteType
	Hash solana.Hash // zero for slot-only vote types
}

type poolSlot struct {
	// One caller owns folding for a slot while other callers may buffer votes.
	// All fields, like the maps below, are protected by CertPool.mu.
	processing bool
	// Queued and active reward flushes take precedence over new arrivals/owners.
	// A count preserves priority when multiple footer builders overlap.
	flushWaiting int
	dirty        bool
	tallies      map[tallyKey]*tally
	// verifiedHash tracks the block hashes a rank has cast VERIFIED votes for,
	// per (rank, type), for equivocation/vote-budget enforcement. Populated only
	// after signature verification — never from raw ingest — so a bogus vote can
	// neither poison dedupe nor forge equivocation. Notarize-fallback legally
	// allows up to 3 distinct hashes per rank (Def. 12 vote budget); every other
	// type is single-shot.
	verifiedHash  map[voteDedupKey][]solana.Hash
	pendingCount  int
	pendingByRank map[uint16]int
}

func newPoolSlot() *poolSlot {
	return &poolSlot{
		tallies:       make(map[tallyKey]*tally),
		verifiedHash:  make(map[voteDedupKey][]solana.Hash),
		pendingByRank: make(map[uint16]int),
	}
}

type voteDedupKey struct {
	Rank uint16
	Type VoteType
}

// CertPool assembles certificates from raw votes. Emit receives fully
// stake+signature-verified certificates (identical trust to a verified wire
// cert) and must be fast (it runs after unlock, but serially).
type CertPool struct {
	cfg      CertPoolConfig
	verifier *CertificateVerifier
	emit     func(Certificate)
	// verifiedVoteSink receives each vote only after its BLS signature has
	// verified against the rank-owned key. ConsensusPool is the sole consumer
	// in the node; CertPool remains only the bounded batch-verification front
	// end and must not make downstream consensus decisions itself.
	verifiedVoteSink func(VerifiedVote)

	mu              sync.Mutex
	workCond        *sync.Cond
	verificationMu  sync.Mutex // Keep expensive batch concurrency bounded at one.
	batchesVerified atomic.Uint64
	epochGeneration uint64
	epochForSlot    func(slot uint64) uint64
	slots           map[uint64]*poolSlot
	emitted         map[CertificateKey]struct{}
	floor           uint64
	liveSlot        atomic.Uint64 // trusted replay/observed watermark (NOT advanced by raw votes)
	highestSlot     uint64        // observability only: highest vote slot seen
	totalPending    int
	equivocation    []EquivocationEvidence
	snap            CertPoolSnapshot

	publicationMu        sync.Mutex
	publicationCond      *sync.Cond
	publicationNext      uint64
	publicationDone      uint64
	publicationCompleted map[uint64]struct{}
}

// NewCertPool constructs a pool over the shared certificate verifier's
// validator sets. emit may be nil (tally-only mode).
func NewCertPool(cfg CertPoolConfig, verifier *CertificateVerifier, emit func(Certificate)) *CertPool {
	if cfg.MaxSlotsAhead == 0 {
		cfg.MaxSlotsAhead = 512
	}
	if cfg.MaxPendingVotesPerSlot <= 0 {
		cfg.MaxPendingVotesPerSlot = 8192
	}
	if cfg.MaxPendingVotesPerRankSlot <= 0 {
		cfg.MaxPendingVotesPerRankSlot = 16
	}
	if cfg.MaxLiveSlots <= 0 {
		cfg.MaxLiveSlots = 1024
	}
	if cfg.MaxPendingVotesTotal <= 0 {
		cfg.MaxPendingVotesTotal = 262144
	}
	if cfg.EquivocationCap <= 0 {
		cfg.EquivocationCap = 4096
	}
	p := &CertPool{
		cfg:                  cfg,
		verifier:             verifier,
		emit:                 emit,
		slots:                make(map[uint64]*poolSlot),
		emitted:              make(map[CertificateKey]struct{}),
		publicationCompleted: make(map[uint64]struct{}),
	}
	p.publicationCond = sync.NewCond(&p.publicationMu)
	p.workCond = sync.NewCond(&p.mu)
	return p
}

// SetVerifiedVoteSink installs the downstream verified-message authority.
// The sink runs after the pool lock is released.
func (p *CertPool) SetVerifiedVoteSink(sink func(VerifiedVote)) {
	p.mu.Lock()
	p.verifiedVoteSink = sink
	p.mu.Unlock()
}

// SetEpochLookup wires slot→epoch resolution (validator set selection).
func (p *CertPool) SetEpochLookup(fn func(slot uint64) uint64) {
	p.mu.Lock()
	p.epochForSlot = fn
	p.epochGeneration++
	p.mu.Unlock()
}

// NoteLiveSlot advances the trusted live watermark that anchors the vote window
// (from replay progress / observed finality — never from raw votes, so an
// attacker cannot slide the window forward). Monotonic.
func (p *CertPool) NoteLiveSlot(slot uint64) {
	// Replay must not wait for BLS verification under p.mu merely to announce
	// progress. Concurrent trusted updates may arrive out of order.
	for current := p.liveSlot.Load(); slot > current; current = p.liveSlot.Load() {
		if p.liveSlot.CompareAndSwap(current, slot) {
			return
		}
	}
}

// windowAnchorLocked is the trusted upper anchor of the live vote window: the
// higher of the finalized floor and the replay-observed live slot. It is NOT
// derived from raw votes, so ingest cannot advance it.
func (p *CertPool) windowAnchorLocked() uint64 {
	liveSlot := p.liveSlot.Load()
	if p.floor > liveSlot {
		return p.floor
	}
	return liveSlot
}

// setForSlotLocked resolves the validator set covering slot. Returns nil (votes
// stay buffered) when the slot→epoch map is not installed or the epoch's set is
// unknown — the pool NEVER falls back to a guessed epoch, which could assemble
// against the wrong validator set across an epoch boundary.
func (p *CertPool) setForSlotLocked(slot uint64) *ValidatorSet {
	if p.epochForSlot == nil {
		return nil
	}
	set, ok := p.verifier.ValidatorSetForEpoch(p.epochForSlot(slot))
	if !ok {
		return nil
	}
	return &set
}

// AddVote ingests one raw (unverified) votor vote. It ONLY shape-checks, bounds
// buffering, and parks the vote in its (type, hash) tally. It does NOT touch
// dedupe/equivocation/disjointness state — those mutate only after the vote's
// signature verifies (verifyAndFoldTallyWithLockReleased). A malformed vote, a vote outside the
// trusted slot window, or a vote past a memory bound is dropped.
func (p *CertPool) AddVote(msg VoteMessage) {
	if msg.Vote.ValidateBasic() != nil || len(msg.Signature) != BLSSignatureSize {
		return
	}
	slot := msg.Vote.Slot
	sigKey := sha256.Sum256(msg.Signature)

	p.mu.Lock()
	var ps *poolSlot
	for {
		if slot <= p.floor && !(msg.Vote.Type.IsRewardVote() && p.retainsRewardSlotLocked(slot)) {
			p.snap.VotesRejected++
			p.mu.Unlock()
			return
		}
		// Window anchored to the TRUSTED watermark (floor / replay-observed), not to
		// the highest vote slot seen — otherwise an attacker could slide it forward
		// vote by vote and retain arbitrarily many future slots.
		if anchor := p.windowAnchorLocked(); anchor > 0 && slot > anchor+p.cfg.MaxSlotsAhead {
			p.snap.VotesRejected++
			p.mu.Unlock()
			return
		}

		ps = p.slots[slot]
		if ps == nil {
			// Hard global bound on retained slots (independent of the window).
			if len(p.slots) >= p.cfg.MaxLiveSlots && !p.evictFartherFutureSlotLocked(slot) {
				p.snap.VotesRejected++
				p.mu.Unlock()
				return
			}
			ps = newPoolSlot()
			p.slots[slot] = ps
		}
		// Ordinary arrivals can join the bounded pending maps during BLS work.
		// Quota pressure and competing signatures still wait for authentication
		// before admission, preserving the first-packet-poisoning protections.
		// A queued reward flush also stops new arrivals from extending its drain.
		if ps.flushWaiting > 0 || (ps.processing && p.admissionNeedsFoldLocked(ps, msg, sigKey)) {
			p.workCond.Wait()
			continue
		}
		break
	}
	owner := !ps.processing
	if owner {
		ps.processing = true
	}

	tk := tallyKey{Type: msg.Vote.Type, Hash: msg.Vote.BlockHash}
	tl := ps.tallies[tk]
	if tl == nil {
		tl = newTally()
		ps.tallies[tk] = tl
	}
	// Distinct signatures for the same logical vote are retained briefly rather
	// than first-arrival-deduped. On the second candidate we verify immediately,
	// so an attacker cannot park a forged signature ahead of the validator's real
	// one. Different block hashes remain separate tallies.
	forceFold := false
	if _, done := tl.verified[msg.Rank]; !done {
		candidates := tl.pending[msg.Rank]
		_, duplicate := candidates[sigKey]
		if !duplicate && ps.pendingByRank[msg.Rank] >= p.cfg.MaxPendingVotesPerRankSlot {
			// Do not let forged hashes reserve a validator rank indefinitely. At
			// the rank quota, authenticate that rank's parked candidates and free
			// the invalid ones before deciding whether the real vote has room.
			if set := p.setForSlotLocked(slot); set != nil {
				p.foldPendingRankLocked(slot, ps, msg.Rank, set)
			}
			if p.slots[slot] != ps {
				p.finishSlotAndUnlock(slot, ps, nil)
				return
			}
			candidates = tl.pending[msg.Rank]
		}
		_, nowDone := tl.verified[msg.Rank]
		if !duplicate && !nowDone {
			rejectIncoming := ps.pendingByRank[msg.Rank] >= p.cfg.MaxPendingVotesPerRankSlot
			atCap := ps.pendingCount >= p.cfg.MaxPendingVotesPerSlot || p.totalPending >= p.cfg.MaxPendingVotesTotal
			if !rejectIncoming && atCap {
				if set := p.setForSlotLocked(slot); set != nil {
					p.foldAllPendingLocked(slot, ps, set)
				}
				if p.slots[slot] != ps {
					p.finishSlotAndUnlock(slot, ps, nil)
					return
				}
				if p.totalPending >= p.cfg.MaxPendingVotesTotal {
					p.evictFartherFutureSlotLocked(slot)
				}
				candidates = tl.pending[msg.Rank]
				_, nowDone = tl.verified[msg.Rank]
				atCap = ps.pendingCount >= p.cfg.MaxPendingVotesPerSlot || p.totalPending >= p.cfg.MaxPendingVotesTotal
			}
			if nowDone {
				atCap = false
			} else {
				if candidates == nil {
					candidates = make(map[[sha256.Size]byte]VoteMessage)
					tl.pending[msg.Rank] = candidates
				}
				// A second candidate is immediately resolved and removed below, so let
				// it exceed the cap by one while holding the lock when the validator set
				// is available. Otherwise the cap itself would recreate first-packet
				// poisoning exactly when the pool is full.
				canResolveCollision := len(candidates) > 0 && p.setForSlotLocked(slot) != nil
				if atCap && !canResolveCollision {
					rejectIncoming = true
				}
			}
			if rejectIncoming {
				p.snap.VotesRejected++
			} else if !nowDone {
				candidates[sigKey] = msg
				ps.pendingCount++
				ps.pendingByRank[msg.Rank]++
				p.totalPending++
				p.snap.VotesAccepted++
				forceFold = len(candidates) >= maxUnverifiedCandidatesPerRank
			}
		}
	}
	if slot > p.highestSlot {
		p.highestSlot = slot
	}
	if !owner {
		ps.dirty = true
		p.mu.Unlock()
		return
	}

	if forceFold {
		if set := p.setForSlotLocked(slot); set != nil {
			p.verifyAndFoldTallyWithLockReleased(slot, ps, tl, set)
		}
	}
	emits := p.drainSlotLocked(slot, ps, false)
	p.finishSlotAndUnlock(slot, ps, emits)
}

func (p *CertPool) admissionNeedsFoldLocked(ps *poolSlot, msg VoteMessage, sigKey [sha256.Size]byte) bool {
	tl := ps.tallies[tallyKey{Type: msg.Vote.Type, Hash: msg.Vote.BlockHash}]
	if tl != nil {
		if _, done := tl.verified[msg.Rank]; done {
			return false
		}
		candidates := tl.pending[msg.Rank]
		if _, duplicate := candidates[sigKey]; duplicate {
			return false
		}
		if len(candidates) > 0 {
			return true
		}
	}
	return ps.pendingByRank[msg.Rank] >= p.cfg.MaxPendingVotesPerRankSlot ||
		ps.pendingCount >= p.cfg.MaxPendingVotesPerSlot || p.totalPending >= p.cfg.MaxPendingVotesTotal
}

// waitForSlotLocked releases mu while the current owner finishes. Pruning can
// remove or replace the slot, so callers always use the returned current state.
func (p *CertPool) waitForSlotLocked(slot uint64) *poolSlot {
	for {
		ps := p.slots[slot]
		if ps == nil || (!ps.processing && ps.flushWaiting == 0) {
			return ps
		}
		p.workCond.Wait()
	}
}

// drainSlotLocked catches arrivals buffered while the owner was outside mu.
// Sub-threshold votes remain lazy except when preparing a reward footer.
// Requires and returns with p.mu held, but may release it while folding;
// ps may have been removed or replaced on return. The caller owns ps.processing.
func (p *CertPool) drainSlotLocked(slot uint64, ps *poolSlot, flush bool) []Certificate {
	var emits []Certificate
	for p.slots[slot] == ps {
		ps.dirty = false
		if flush {
			if set := p.setForSlotLocked(slot); set != nil {
				for key, tl := range ps.tallies {
					if key.Type.IsRewardVote() {
						p.verifyAndFoldTallyWithLockReleased(slot, ps, tl, set)
					}
				}
			}
		}
		if slot > p.floor {
			p.maybeFoldTriggersLocked(slot, ps)
			emits = append(emits, p.maybeAssembleLocked(slot, ps)...)
		}
		if !ps.dirty {
			break
		}
	}
	return emits
}

// finishSlotAndUnlock requires p.mu held and returns with p.mu released.
// It takes the publication barrier before making the slot available to a
// flushing caller, then unlocks and emits certificates. Callers must not defer
// an unlock across this call.
func (p *CertPool) finishSlotAndUnlock(slot uint64, ps *poolSlot, emits []Certificate) uint64 {
	if slot <= p.floor || p.slots[slot] != ps {
		emits = nil
	}
	p.snap.CertsEmitted += uint64(len(emits))
	target := p.publicationTargetLocked()
	ps.processing = false
	p.workCond.Broadcast()
	p.mu.Unlock()
	for _, cert := range emits {
		p.emitCert(cert)
	}
	return target
}

// OnValidatorSetInstalled retries assembly for buffered slots that resolve to
// the newly-installed epoch. Requires a real slot→epoch lookup; without one no
// slot can be safely attributed to the epoch, so nothing is retried.
func (p *CertPool) OnValidatorSetInstalled(epoch uint64) {
	p.mu.Lock()
	var slots []uint64
	if p.epochForSlot != nil {
		for slot := range p.slots {
			if p.epochForSlot(slot) == epoch {
				slots = append(slots, slot)
			}
		}
	}
	p.mu.Unlock()
	for _, slot := range slots {
		p.mu.Lock()
		ps := p.waitForSlotLocked(slot)
		if ps == nil || p.epochForSlot == nil || p.epochForSlot(slot) != epoch {
			p.mu.Unlock()
			continue
		}
		ps.processing = true
		emits := p.drainSlotLocked(slot, ps, false)
		p.finishSlotAndUnlock(slot, ps, emits)
	}
}

// FlushRewardVotes batch-verifies every pending plain skip/notarize vote for a
// reward slot. Normal consensus verification stays lazy, but block production
// calls this just before building the slot+8 footer so valid below-threshold
// votes are not omitted from reward certificates. Queued flushes take precedence
// over new slot owners and arrivals; an existing owner finishes first. Pruning
// can invalidate that generation, in which case the current slot is rechecked.
func (p *CertPool) FlushRewardVotes(slot uint64) {
	p.mu.Lock()
	var ps *poolSlot
	for {
		ps = p.slots[slot]
		if ps == nil {
			break
		}
		ps.flushWaiting++
		for p.slots[slot] == ps && ps.processing {
			p.workCond.Wait()
		}
		if p.slots[slot] == ps {
			break
		}
		// Pruning or a binding change replaced this generation while waiting.
		ps.flushWaiting--
		p.workCond.Broadcast()
	}
	if ps == nil {
		target := p.publicationTargetLocked()
		p.mu.Unlock()
		p.waitForPublication(target)
		return
	}
	ps.processing = true
	emits := p.drainSlotLocked(slot, ps, true)
	ps.flushWaiting--
	target := p.finishSlotAndUnlock(slot, ps, emits)
	// Includes publication by an owner that was verifying when flush arrived.
	p.waitForPublication(target)
}

// reservePublicationLocked assigns ordering while p.mu is held. Flush can then
// take a precise barrier over all verified batches produced before it.
func (p *CertPool) reservePublicationLocked(verified []VerifiedVote) uint64 {
	if len(verified) == 0 {
		return 0
	}
	p.publicationMu.Lock()
	p.publicationNext++
	sequence := p.publicationNext
	p.publicationMu.Unlock()
	return sequence
}

func (p *CertPool) publicationTargetLocked() uint64 {
	p.publicationMu.Lock()
	target := p.publicationNext
	p.publicationMu.Unlock()
	return target
}

func (p *CertPool) publishVerifiedVotes(sink func(VerifiedVote), verified []VerifiedVote, sequence uint64) {
	for _, vote := range verified {
		if sink != nil {
			sink(vote)
		}
	}
	if sequence == 0 {
		return
	}
	p.publicationMu.Lock()
	p.publicationCompleted[sequence] = struct{}{}
	for {
		next := p.publicationDone + 1
		if _, complete := p.publicationCompleted[next]; !complete {
			break
		}
		delete(p.publicationCompleted, next)
		p.publicationDone = next
	}
	p.publicationCond.Broadcast()
	p.publicationMu.Unlock()
}

func (p *CertPool) waitForPublication(target uint64) {
	if target == 0 {
		return
	}
	p.publicationMu.Lock()
	for p.publicationDone < target {
		p.publicationCond.Wait()
	}
	p.publicationMu.Unlock()
}

// ObserveFloor retires consensus at the durable root. Recent rooted slots can
// remain buffered for reward votes, under the same pending and slot caps.
func (p *CertPool) ObserveFloor(finalizedSlot uint64) {
	p.mu.Lock()
	if finalizedSlot > p.floor {
		p.floor = finalizedSlot
		for slot, ps := range p.slots {
			if slot <= finalizedSlot && !p.retainsRewardSlotLocked(slot) {
				p.totalPending -= ps.pendingCount
				delete(p.slots, slot)
			}
		}
		if p.totalPending < 0 {
			p.totalPending = 0
		}
		for key := range p.emitted {
			if key.Slot <= finalizedSlot {
				delete(p.emitted, key)
			}
		}
		p.workCond.Broadcast()
	}
	p.mu.Unlock()
}

// RetainsRewardSlot reports whether a rooted slot is still in the raw vote
// pool's reward window, including a slot that has no buffered votes yet.
func (p *CertPool) RetainsRewardSlot(slot uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.retainsRewardSlotLocked(slot)
}

func (p *CertPool) retainsRewardSlotLocked(slot uint64) bool {
	return slot != 0 && slot <= p.floor && p.floor-slot < p.cfg.RewardVoteRetainSlots
}

// EquivocationEvidence returns the retained evidence (copy).
func (p *CertPool) EquivocationEvidence() []EquivocationEvidence {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]EquivocationEvidence(nil), p.equivocation...)
}

// Snapshot returns pool counters.
func (p *CertPool) Snapshot() CertPoolSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	snap := p.snap
	snap.BatchesVerified = p.batchesVerified.Load()
	snap.Slots = len(p.slots)
	snap.Floor = p.floor
	snap.HighestSlot = p.highestSlot
	snap.LiveSlot = p.liveSlot.Load()
	snap.PendingTotal = p.totalPending
	return snap
}

func (p *CertPool) recordEquivocationLocked(ev EquivocationEvidence) {
	p.snap.VotesEquivocated++
	if len(p.equivocation) >= p.cfg.EquivocationCap {
		p.equivocation = p.equivocation[1:]
	}
	p.equivocation = append(p.equivocation, ev)
	mlog.Log.Warnf("ALPENGLOW cert pool: equivocation evidence — rank %d cast conflicting VERIFIED %s votes at slot %d (%s vs %s)",
		ev.Rank, ev.Type, ev.Slot, ev.First, ev.Second)
}

// Votor fallback-trigger thresholds, transcribed from Agave
// votor/src/common.rs (Fraction::from_percentage):
//
//	SAFE_TO_NOTAR_MIN_NOTARIZE_ONLY                 = 40
//	SAFE_TO_NOTAR_MIN_NOTARIZE_FOR_NOTARIZE_OR_SKIP = 20
//	SAFE_TO_NOTAR_MIN_NOTARIZE_AND_SKIP             = 60
//	SAFE_TO_SKIP_THRESHOLD                          = 40
//
// SafeToNotar(b): notar(b) >= 40%  OR  (notar(b) >= 20% AND notar(b)+skip >= 60%).
// SafeToSkip:     skip + (notarTotal - topNotar) >= 40%.
// Only PLAIN notarize/skip votes feed these counters (fallback votes are
// excluded — Agave slot_stake_counters.rs "not interested in other vote types").
var (
	safeToNotarMinNotarizeOnly    = FractionFromPercentage(40)
	safeToNotarMinNotarizeForMix  = FractionFromPercentage(20)
	safeToNotarMinNotarizeAndSkip = FractionFromPercentage(60)
	safeToSkipThreshold           = FractionFromPercentage(40)
)

// votorTriggerView is one slot's trigger-relevant stake, candidate (verified +
// buffered, an over-approximation) and verified, for plain notarize/skip only.
type votorTriggerView struct {
	candNotar map[solana.Hash]uint64
	verNotar  map[solana.Hash]uint64
	candSkip  uint64
	verSkip   uint64
	candTotal uint64 // sum of candNotar
	verTotal  uint64
	candTop   uint64 // max of candNotar
	verTop    uint64
}

func buildTriggerViewLocked(ps *poolSlot, set *ValidatorSet) votorTriggerView {
	v := votorTriggerView{
		candNotar: make(map[solana.Hash]uint64),
		verNotar:  make(map[solana.Hash]uint64),
	}
	for tk, tl := range ps.tallies {
		switch tk.Type {
		case VoteTypeNotarize:
			cand := tl.candidateStake(set)
			v.candNotar[tk.Hash] = cand
			v.verNotar[tk.Hash] = tl.stake
			v.candTotal += cand
			v.verTotal += tl.stake
			if cand > v.candTop {
				v.candTop = cand
			}
			if tl.stake > v.verTop {
				v.verTop = tl.stake
			}
		case VoteTypeSkip:
			v.candSkip = tl.candidateStake(set)
			v.verSkip = tl.stake
		}
	}
	return v
}

func meets(f Fraction, stake, total uint64) bool {
	met, err := f.Meets(stake, total)
	return err == nil && met
}

// maybeFoldTriggersLocked keeps verified stake fresh for Votor's fallback
// triggers: whenever a trigger predicate passes on CANDIDATE stake but not yet
// on VERIFIED stake, the involved tallies fold (batch-verify) immediately.
// Candidate stake over-approximates verified stake, so a predicate crossing is
// never observed late — the voting engine evaluating the same predicates on
// VerifiedVotorStakes sees them at the same time an eager-verification
// implementation (Agave) would. This is the ONLY fold policy: one fork-choice
// behavior for observer and voting nodes alike; sub-trigger tallies still
// cost nothing.
// Requires and returns with p.mu held, but may release it while folding;
// ps may have been removed or replaced on return. The caller owns ps.processing.
func (p *CertPool) maybeFoldTriggersLocked(slot uint64, ps *poolSlot) {
	if p.slots[slot] != ps {
		return
	}
	set := p.setForSlotLocked(slot)
	if set == nil {
		return // votes stay buffered; retried on OnValidatorSetInstalled
	}
	total := set.TotalStake
	v := buildTriggerViewLocked(ps, set)

	foldNotar := make(map[solana.Hash]bool)
	foldSkip := false
	foldAllNotar := false

	for hash, cand := range v.candNotar {
		ver := v.verNotar[hash]
		// SafeToNotar(i): notar(b) alone.
		if meets(safeToNotarMinNotarizeOnly, cand, total) && !meets(safeToNotarMinNotarizeOnly, ver, total) {
			foldNotar[hash] = true
		}
		// SafeToNotar(ii): notar(b) >= 20% AND notar(b)+skip >= 60%.
		candMix := meets(safeToNotarMinNotarizeForMix, cand, total) &&
			meets(safeToNotarMinNotarizeAndSkip, cand+v.candSkip, total)
		verMix := meets(safeToNotarMinNotarizeForMix, ver, total) &&
			meets(safeToNotarMinNotarizeAndSkip, ver+v.verSkip, total)
		if candMix && !verMix {
			foldNotar[hash] = true
			foldSkip = true
		}
	}
	// SafeToSkip: skip + (notarTotal - topNotar) >= 40%. Involves every notarize
	// tally (the total and the max), so a crossing folds them all.
	candSTS := meets(safeToSkipThreshold, v.candSkip+(v.candTotal-v.candTop), total)
	verSTS := meets(safeToSkipThreshold, v.verSkip+(v.verTotal-v.verTop), total)
	if candSTS && !verSTS {
		foldSkip = true
		foldAllNotar = true
	}

	if !foldSkip && !foldAllNotar && len(foldNotar) == 0 {
		return
	}
	for tk, tl := range ps.tallies {
		switch tk.Type {
		case VoteTypeNotarize:
			if foldAllNotar || foldNotar[tk.Hash] {
				p.verifyAndFoldTallyWithLockReleased(slot, ps, tl, set)
			}
		case VoteTypeSkip:
			if foldSkip {
				p.verifyAndFoldTallyWithLockReleased(slot, ps, tl, set)
			}
		}
	}
	return
}

// VotorStakes is the verified-stake observation Votor's fallback-trigger
// predicates consume (plain notarize/skip only, matching Agave's
// slot_stake_counters). The pool guarantees freshness: whenever a trigger
// predicate could pass, the involved stake has already been verified — a
// voting engine layered on top evaluates predicates on these numbers with no
// additional verification machinery.
type VotorStakes struct {
	Notarize      map[solana.Hash]uint64
	NotarizeTotal uint64
	TopNotarize   uint64
	Skip          uint64
	TotalStake    uint64
}

// VerifiedVotorStakes returns the slot's verified trigger stakes. ok is false
// when the slot's epoch/validator set is not resolvable yet.
func (p *CertPool) VerifiedVotorStakes(slot uint64) (VotorStakes, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ps := p.waitForSlotLocked(slot)
	set := p.setForSlotLocked(slot)
	if set == nil {
		return VotorStakes{}, false
	}
	out := VotorStakes{Notarize: make(map[solana.Hash]uint64), TotalStake: set.TotalStake}
	if ps == nil || slot <= p.floor {
		return out, true
	}
	for tk, tl := range ps.tallies {
		switch tk.Type {
		case VoteTypeNotarize:
			out.Notarize[tk.Hash] = tl.stake
			out.NotarizeTotal += tl.stake
			if tl.stake > out.TopNotarize {
				out.TopNotarize = tl.stake
			}
		case VoteTypeSkip:
			out.Skip = tl.stake
		}
	}
	return out, true
}

// certTarget describes one assemblable certificate: a base tally plus an
// optional fallback tally (base3 encoding).
type certTarget struct {
	certType CertificateType
	base     tallyKey
	fallback *tallyKey
}

func targetsForSlot(ps *poolSlot) []certTarget {
	var out []certTarget
	// Union targets (notar-fallback, skip) must be generated whether the BASE
	// tally, the FALLBACK tally, or both exist: Agave's certificate builder
	// assembles a NotarizeFallback/Skip cert from fallback votes alone (base3
	// with an empty base bitmap), and a contested slot is exactly where fallback
	// votes can dominate. Dedupe so a slot holding both tallies yields one target.
	seen := make(map[CertificateKey]struct{}, len(ps.tallies))
	add := func(t certTarget) {
		k := CertificateKey{Type: t.certType}
		if t.certType.HasBlock() {
			k.BlockHash = t.base.Hash
		}
		if _, dup := seen[k]; dup {
			return
		}
		seen[k] = struct{}{}
		out = append(out, t)
	}
	for tk := range ps.tallies {
		switch tk.Type {
		case VoteTypeNotarize:
			add(certTarget{certType: CertificateNotarize, base: tk})
			add(certTarget{certType: CertificateFinalizeFast, base: tk})
			add(certTarget{certType: CertificateNotarizeFallback, base: tk,
				fallback: &tallyKey{Type: VoteTypeNotarizeFallback, Hash: tk.Hash}})
		case VoteTypeNotarizeFallback:
			add(certTarget{certType: CertificateNotarizeFallback,
				base:     tallyKey{Type: VoteTypeNotarize, Hash: tk.Hash},
				fallback: &tallyKey{Type: VoteTypeNotarizeFallback, Hash: tk.Hash}})
		case VoteTypeFinalize:
			add(certTarget{certType: CertificateFinalize, base: tk})
		case VoteTypeSkip:
			add(certTarget{certType: CertificateSkip, base: tk,
				fallback: &tallyKey{Type: VoteTypeSkipFallback, Hash: solana.Hash{}}})
		case VoteTypeSkipFallback:
			add(certTarget{certType: CertificateSkip,
				base:     tallyKey{Type: VoteTypeSkip},
				fallback: &tallyKey{Type: VoteTypeSkipFallback, Hash: solana.Hash{}}})
		case VoteTypeGenesis:
			add(certTarget{certType: CertificateGenesis, base: tk})
		}
	}
	return out
}

// maybeAssembleLocked checks every assemblable target for the slot: folds
// pending votes (batch verification) once candidate stake crosses the
// threshold, and returns any newly assembled certificates for emission.
// Requires and returns with p.mu held, but may release it while folding;
// ps may have been removed or replaced on return. The caller owns ps.processing.
func (p *CertPool) maybeAssembleLocked(slot uint64, ps *poolSlot) []Certificate {
	if slot <= p.floor || p.slots[slot] != ps {
		return nil
	}
	set := p.setForSlotLocked(slot)
	if set == nil {
		return nil // validator set / epoch not resolvable yet; votes stay buffered
	}

	var emits []Certificate
	for _, target := range targetsForSlot(ps) {
		key := CertificateKey{Type: target.certType, Slot: slot}
		if target.certType.HasBlock() {
			key.BlockHash = target.base.Hash
		}
		if _, done := p.emitted[key]; done {
			continue
		}

		// The base tally may be absent for union targets (fallback-only
		// assembly); a nil base contributes nothing and encodes as an empty
		// base group, exactly like Agave's empty bitmap0.
		base := ps.tallies[target.base]
		var fb *tally
		if target.fallback != nil {
			fb = ps.tallies[*target.fallback]
		}
		if base == nil && fb == nil {
			continue
		}

		threshold := target.certType.RequiredThreshold()
		candidate := uint64(0)
		if base != nil {
			candidate += base.candidateStake(set)
		}
		if fb != nil {
			candidate += fb.candidateStake(set)
		}
		if met, err := threshold.Meets(candidate, set.TotalStake); err != nil || !met {
			continue
		}

		// Candidate stake crossed: fold pending votes (one pairing per tally).
		p.verifyAndFoldTallyWithLockReleased(slot, ps, base, set)
		p.verifyAndFoldTallyWithLockReleased(slot, ps, fb, set)
		if slot <= p.floor || p.slots[slot] != ps {
			return nil
		}

		verifiedStake := uint64(0)
		if base != nil {
			verifiedStake += base.stake
		}
		if fb != nil {
			verifiedStake += fb.stake
		}
		if met, err := threshold.Meets(verifiedStake, set.TotalStake); err != nil || !met {
			continue // bad signatures dropped below the bar; wait for more votes
		}

		cert, err := p.assembleLocked(slot, target, base, fb, set, verifiedStake)
		if err != nil {
			mlog.Log.Warnf("ALPENGLOW cert pool: assembly of %s@%d failed: %v", target.certType, slot, err)
			continue
		}
		p.emitted[key] = struct{}{}
		emits = append(emits, cert)
	}
	return emits
}

// verifyAndFoldTallyWithLockReleased requires p.mu held on entry and returns
// with p.mu held on every path. The caller must own ps.processing. Verification
// temporarily releases p.mu; retained slot and validator bindings are rechecked
// after reacquiring it before any verified results are installed.
//
// It batch-verifies a tally's pending votes. All sign the same
// payload, so randomized weighted pubkey/signature sums need one pairing;
// failures bisect to isolate the bad votes (dropped + counted). Only AFTER a
// vote verifies does it update the durable per-slot state — the vote-budget /
// equivocation ledger (verifiedHash) and base↔fallback disjointness — so raw
// votes can never poison those.
func (p *CertPool) verifyAndFoldTallyWithLockReleased(slot uint64, ps *poolSlot, tl *tally, set *ValidatorSet) {
	if p.slots[slot] != ps || tl == nil || len(tl.pending) == 0 {
		return
	}
	batch := make([]VoteMessage, 0, pendingCandidateCount(tl))
	// Reuse admission keys without hashing each signature again on removal.
	var keyStorage [64][sha256.Size]byte
	keys := keyStorage[:0]
	if cap(batch) > len(keyStorage) {
		keys = make([][sha256.Size]byte, 0, cap(batch))
	}
	for rank, candidates := range tl.pending {
		count := len(candidates)
		if int(rank) < len(set.Validators) {
			for key, msg := range candidates {
				batch = append(batch, msg)
				keys = append(keys, key)
			}
			continue
		} else {
			p.snap.VotesRejected += uint64(count)
		}
		delete(tl.pending, rank)
		ps.pendingCount -= count
		ps.pendingByRank[rank] -= count
		if ps.pendingByRank[rank] <= 0 {
			delete(ps.pendingByRank, rank)
		}
		p.totalPending -= count
	}
	// Keep candidates in the pending maps while verifying. Concurrent arrivals
	// can deduplicate against them, and every in-flight byte still consumes the
	// normal per-rank, per-slot and global admission budget.
	generation := p.epochGeneration
	shredVersion := p.verifier.ShredVersion()
	p.mu.Unlock()
	p.verificationMu.Lock()
	good := p.verifyBatch(batch, set)
	p.verificationMu.Unlock()
	p.mu.Lock()
	if p.slots[slot] != ps {
		return // pruning/eviction already released the pending accounting
	}
	current := p.setForSlotLocked(slot)
	if generation != p.epochGeneration || shredVersion != p.verifier.ShredVersion() || !sameInstalledValidatorSet(current, set) {
		// Do not mix an old aggregate with a new epoch/key/stake binding. Retire
		// this slot's old state; a later arrival starts afresh with the current set.
		p.totalPending -= ps.pendingCount
		delete(p.slots, slot)
		for key := range p.emitted {
			if key.Slot == slot {
				delete(p.emitted, key)
			}
		}
		p.workCond.Broadcast()
		return
	}
	for i, msg := range batch {
		candidates := tl.pending[msg.Rank]
		delete(candidates, keys[i])
		if len(candidates) == 0 {
			delete(tl.pending, msg.Rank)
		}
		ps.pendingCount--
		ps.pendingByRank[msg.Rank]--
		if ps.pendingByRank[msg.Rank] == 0 {
			delete(ps.pendingByRank, msg.Rank)
		}
		p.totalPending--
	}

	verified := make([]VerifiedVote, 0, len(good))
	rooted := slot <= p.floor
	for i := range good {
		msg := good[i].message
		if rooted && !msg.Vote.Type.IsRewardVote() {
			continue
		}
		result := VoteVerifyResult{
			Epoch:      set.Epoch,
			Rank:       msg.Rank,
			Stake:      set.Validators[msg.Rank].Stake,
			TotalStake: set.TotalStake,
		}
		result.bindVerifiedSignature(msg, good[i].sig)
		vote := VerifiedVote{
			Message: msg,
			Result:  result,
		}
		// ConsensusPool decides admission for live votes. After rooting, the
		// raw pool's verified dedupe and vote budgets gate reward delivery.
		if !rooted {
			verified = append(verified, vote)
		}
		// Reuse the exact signature point authenticated by verifyBatch.
		if !p.countVerifiedLocked(slot, ps, tl, msg, &good[i].sig, result.Stake) {
			continue
		}
		if rooted {
			verified = append(verified, vote)
		}
	}
	p.snap.BadSignatures += uint64(len(batch) - len(good))
	// Publish this batch before verifying any newly buffered work. In particular,
	// a growing slot must not hold back an already-authenticated quorum.
	sink := p.verifiedVoteSink
	publication := p.reservePublicationLocked(verified)
	p.mu.Unlock()
	p.publishVerifiedVotes(sink, verified, publication)
	p.mu.Lock()
}

// countVerifiedLocked adds one verified vote to its tally, unless the rank
// already counts there or has used its vote budget. It reports whether the vote
// was added.
func (p *CertPool) countVerifiedLocked(slot uint64, ps *poolSlot, tl *tally, msg VoteMessage, sig *bls12381.G2Affine, stake uint64) bool {
	// Vote budget + equivocation, on VERIFIED votes only. A rank may cast a
	// notarize-fallback for up to 3 distinct hashes; every other type is
	// single-shot. A conflicting VERIFIED vote beyond budget is cryptographic
	// equivocation evidence and is not counted.
	dk := voteDedupKey{Rank: msg.Rank, Type: msg.Vote.Type}
	seen := ps.verifiedHash[dk]
	for _, h := range seen {
		if h == msg.Vote.BlockHash {
			return false // already counted this exact verified vote
		}
	}
	budget := 1
	if msg.Vote.Type == VoteTypeNotarizeFallback {
		budget = 3
	}
	if len(seen) >= budget {
		p.recordEquivocationLocked(EquivocationEvidence{
			Slot: slot, Rank: msg.Rank, Type: msg.Vote.Type,
			First: seen[0], Second: msg.Vote.BlockHash,
		})
		return false
	}
	// Base↔fallback disjointness: a rank already counted in the paired tally
	// (notarize↔notarize-fallback on the same block, skip↔skip-fallback) must
	// not also count here, or the base3 bitmap would double-encode it.
	if pairKey, paired := pairedTallyKey(msg.Vote); paired {
		if pt := ps.tallies[pairKey]; pt != nil {
			if _, in := pt.verified[msg.Rank]; in {
				return false
			}
		}
	}
	tl.aggSig.AddMixed(sig)
	tl.verified[msg.Rank] = struct{}{}
	tl.stake += stake
	ps.verifiedHash[dk] = append(seen, msg.Vote.BlockHash)
	return true
}

// AddLocalVote counts this node's own vote, which the consensus pool has
// already verified and accepted. Peers' votes stay unverified until their stake
// could complete a certificate, and the node's own stake is part of that sum:
// without it, a finalize quorum that needs this node would never be verified.
// The vote is not published to the verified-vote sink a second time. It never
// waits for a slot's current owner, so the voter can call it.
func (p *CertPool) AddLocalVote(vote VerifiedVote) {
	sig, ok := vote.VerifiedSignature()
	if !ok {
		return
	}
	msg := vote.Message
	slot := msg.Vote.Slot
	p.mu.Lock()
	set := p.setForSlotLocked(slot)
	if slot <= p.floor || set == nil || set.Epoch != vote.Result.Epoch || int(msg.Rank) >= len(set.Validators) {
		p.mu.Unlock()
		return
	}
	ps := p.slots[slot]
	if ps == nil {
		if len(p.slots) >= p.cfg.MaxLiveSlots && !p.evictFartherFutureSlotLocked(slot) {
			p.mu.Unlock()
			return
		}
		ps = newPoolSlot()
		p.slots[slot] = ps
	}
	tk := tallyKey{Type: msg.Vote.Type, Hash: msg.Vote.BlockHash}
	tl := ps.tallies[tk]
	if tl == nil {
		tl = newTally()
		ps.tallies[tk] = tl
	}
	p.countVerifiedLocked(slot, ps, tl, msg, &sig, set.Validators[msg.Rank].Stake)
	if ps.processing || ps.flushWaiting > 0 {
		ps.dirty = true // the current or queued owner checks the quorums again
		p.mu.Unlock()
		return
	}
	ps.processing = true
	emits := p.drainSlotLocked(slot, ps, false)
	p.finishSlotAndUnlock(slot, ps, emits)
}

// Installed sets own immutable parsed-key arrays. Reinstallation, even for the
// same epoch and keys, gets a new array and therefore invalidates in-flight work.
func sameInstalledValidatorSet(a, b *ValidatorSet) bool {
	return a != nil && b != nil && a.Epoch == b.Epoch && len(a.parsedPubkeys) > 0 &&
		len(a.parsedPubkeys) == len(b.parsedPubkeys) && &a.parsedPubkeys[0] == &b.parsedPubkeys[0]
}

// Requires and returns with p.mu held, but may release it while folding;
// ps may have been removed or replaced on return. The caller owns ps.processing.
func (p *CertPool) foldPendingRankLocked(slot uint64, ps *poolSlot, rank uint16, set *ValidatorSet) {
	for _, tl := range ps.tallies {
		if len(tl.pending[rank]) != 0 {
			p.verifyAndFoldTallyWithLockReleased(slot, ps, tl, set)
		}
	}
	return
}

// Requires and returns with p.mu held, but may release it while folding;
// ps may have been removed or replaced on return. The caller owns ps.processing.
func (p *CertPool) foldAllPendingLocked(slot uint64, ps *poolSlot, set *ValidatorSet) {
	for _, tl := range ps.tallies {
		p.verifyAndFoldTallyWithLockReleased(slot, ps, tl, set)
	}
	return
}

func (p *CertPool) evictFartherFutureSlotLocked(incoming uint64) bool {
	anchor := p.windowAnchorLocked()
	var victim uint64
	found := false
	for slot := range p.slots {
		if slot == incoming || slot <= anchor {
			continue
		}
		// Only unverified buffering is expendable. Once a slot contains an
		// authenticated vote, eviction would discard consensus information and
		// let later unauthenticated traffic reverse the trust ordering.
		if slotHasVerifiedVotes(p.slots[slot]) {
			continue
		}
		if incoming > anchor && slot <= incoming {
			continue
		}
		if !found || slot > victim {
			victim, found = slot, true
		}
	}
	if !found {
		return false
	}
	ps := p.slots[victim]
	p.totalPending -= ps.pendingCount
	if p.totalPending < 0 {
		p.totalPending = 0
	}
	delete(p.slots, victim)
	p.workCond.Broadcast()
	return true
}

func slotHasVerifiedVotes(ps *poolSlot) bool {
	if ps == nil || len(ps.verifiedHash) == 0 {
		return false
	}
	return true
}

func pendingCandidateCount(tl *tally) int {
	count := 0
	for _, candidates := range tl.pending {
		count += len(candidates)
	}
	return count
}

type parsedBatchVote struct {
	message VoteMessage
	pubkey  bls12381.G1Affine
	sig     bls12381.G2Affine
}

// verifyBatch verifies same-payload votes with a randomized aggregate pairing
// check, bisecting on failure. Unweighted aggregation is insufficient here:
// invalid shares can cancel while the downstream pool later keeps only a subset.
// Independent random coefficients bind success to every individual member.
func (p *CertPool) verifyBatch(batch []VoteMessage, set *ValidatorSet) []parsedBatchVote {
	if len(batch) == 0 {
		return nil
	}
	payload, err := EncodeVotePayloadToSign(batch[0].Vote, p.verifier.ShredVersion())
	if err != nil {
		p.batchesVerified.Add(1)
		return nil
	}

	members := make([]parsedBatchVote, 0, len(batch))
	for _, msg := range batch {
		pub, err := validatorBLSPubkey(*set, int(msg.Rank))
		if err != nil {
			continue
		}
		var sig bls12381.G2Affine
		if _, err := sig.SetBytes(msg.Signature); err != nil || sig.IsInfinity() {
			continue
		}
		members = append(members, parsedBatchVote{message: msg, pubkey: pub, sig: sig})
	}

	return p.verifyParsedBatch(members, payload)
}

// verifyParsedBatch keeps the owned parsed points through failed-batch
// subdivision and returns only individually bound, verified members. Each
// subdivision still uses fresh random coefficients; parsing is the only work
// reused. Verification does not read or mutate the pool's slot maps.
func (p *CertPool) verifyParsedBatch(members []parsedBatchVote, payload []byte) []parsedBatchVote {
	p.batchesVerified.Add(1)
	if len(members) == 0 {
		return nil
	}
	if len(members) == 1 {
		if aggregatePairingOK(members[0].pubkey, payload, members[0].sig) {
			return members
		}
		return nil
	}
	if ok, err := randomizedAggregatePairingOK(members, payload); err == nil && ok {
		return members
	} else if err != nil {
		// Entropy failure must reduce performance, never verification strength.
		return individuallyVerifiedBatch(members, payload)
	}

	// Aggregate failed: bisect the structurally-valid subset.
	mid := len(members) / 2
	valid := p.verifyParsedBatch(members[:mid:mid], payload)
	valid = append(valid, p.verifyParsedBatch(members[mid:], payload)...)
	return valid
}

func randomizedAggregatePairingOK(members []parsedBatchVote, payload []byte) (bool, error) {
	// Bucket setup outweighs MultiExp's savings on small batches, including
	// the two-candidate collision path and failed-batch subdivisions. Its
	// internal task handoffs can also delay verification behind replay when
	// only one Go execution thread is available, despite doing less arithmetic.
	if len(members) < 16 || runtime.GOMAXPROCS(0) == 1 {
		return randomizedAggregatePairingScalarOK(members, payload)
	}
	return randomizedAggregatePairingMultiExpOK(members, payload)
}

func randomizedAggregatePairingMultiExpOK(members []parsedBatchVote, payload []byte) (bool, error) {
	pubkeys := make([]bls12381.G1Affine, len(members))
	signatures := make([]bls12381.G2Affine, len(members))
	coefficients := make([]blsfr.Element, len(members))
	for i := range members {
		coefficient, err := randomNonzeroBatchCoefficient()
		if err != nil {
			return false, err
		}
		// Keep independent, nonzero, full-field coefficients and apply the
		// same coefficient to each member's public key and signature.
		coefficients[i].SetBigInt(coefficient)
		pubkeys[i] = members[i].pubkey
		signatures[i] = members[i].sig
	}
	// MultiExp defaults to using all CPUs. Keep its arithmetic concurrency at
	// one, and run G1/G2 sequentially, to avoid competing with replay workers.
	// Pool-level verification admission remains bounded by verificationMu.
	config := ecc.MultiExpConfig{NbTasks: 1}
	var aggPub bls12381.G1Affine
	if _, err := aggPub.MultiExp(pubkeys, coefficients, config); err != nil {
		return false, err
	}
	var aggSig bls12381.G2Affine
	if _, err := aggSig.MultiExp(signatures, coefficients, config); err != nil {
		return false, err
	}
	return aggregatePairingOK(aggPub, payload, aggSig), nil
}

func randomizedAggregatePairingScalarOK(members []parsedBatchVote, payload []byte) (bool, error) {
	// Jacobian accumulators: one inversion per aggregate, not one per member.
	var accPub bls12381.G1Jac
	var accSig bls12381.G2Jac
	for i := range members {
		coefficient, err := randomNonzeroBatchCoefficient()
		if err != nil {
			return false, err
		}
		var weightedPub bls12381.G1Affine
		var weightedSig bls12381.G2Affine
		weightedPub.ScalarMultiplication(&members[i].pubkey, coefficient)
		weightedSig.ScalarMultiplication(&members[i].sig, coefficient)
		accPub.AddMixed(&weightedPub)
		accSig.AddMixed(&weightedSig)
	}
	var aggPub bls12381.G1Affine
	var aggSig bls12381.G2Affine
	aggPub.FromJacobian(&accPub)
	aggSig.FromJacobian(&accSig)
	return aggregatePairingOK(aggPub, payload, aggSig), nil
}

func randomNonzeroBatchCoefficient() (*big.Int, error) {
	for {
		coefficient, err := cryptorand.Int(cryptorand.Reader, blsfr.Modulus())
		if err != nil {
			return nil, err
		}
		if coefficient.Sign() != 0 {
			return coefficient, nil
		}
	}
}

func individuallyVerifiedBatch(members []parsedBatchVote, payload []byte) []parsedBatchVote {
	valid := make([]parsedBatchVote, 0, len(members))
	for i := range members {
		if aggregatePairingOK(members[i].pubkey, payload, members[i].sig) {
			valid = append(valid, members[i])
		}
	}
	return valid
}

func aggregatePairingOK(aggPub bls12381.G1Affine, payload []byte, aggSig bls12381.G2Affine) bool {
	if aggPub.IsInfinity() {
		return false
	}
	return verifyBLSSignature(aggPub, payload, aggSig) == nil
}

// assembleLocked builds the wire-shaped certificate: aggregate signature =
// G2 sum across contributing tallies; bitmap base2 (base votes only) or base3
// (fallback group non-empty — including a fallback-only cert with an EMPTY
// base group, mirroring Agave's empty-bitmap0 base3 encoding). Disjointness is
// guaranteed by per-rank verified-time tally membership.
func (p *CertPool) assembleLocked(slot uint64, target certTarget, base, fb *tally, set *ValidatorSet, verifiedStake uint64) (Certificate, error) {
	length := len(set.Validators)
	baseRanks := make([]bool, length)
	var aggSigJac bls12381.G2Jac
	if base != nil {
		for rank := range base.verified {
			baseRanks[int(rank)] = true
		}
		aggSigJac.AddAssign(&base.aggSig)
	}
	var bitmap []byte
	var err error
	if fb != nil && len(fb.verified) > 0 {
		fbRanks := make([]bool, length)
		for rank := range fb.verified {
			if baseRanks[int(rank)] {
				// Verified-time disjointness makes this unreachable; fail closed
				// rather than emit a non-disjoint base3 bitmap.
				return Certificate{}, fmt.Errorf("rank %d present in both base and fallback tallies", rank)
			}
			fbRanks[int(rank)] = true
		}
		aggSigJac.AddAssign(&fb.aggSig)
		bitmap, err = EncodeSignerStoreBitmap(SignerBitmap{Encoding: SignerBitmapBase3, Length: length, Base: baseRanks, Fallback: fbRanks})
	} else {
		bitmap, err = EncodeSignerStoreBitmap(SignerBitmap{Encoding: SignerBitmapBase2, Length: length, Base: baseRanks})
	}
	if err != nil {
		return Certificate{}, err
	}

	var aggSig bls12381.G2Affine
	aggSig.FromJacobian(&aggSigJac)
	raw := aggSig.RawBytes()
	cert := Certificate{
		Type:              target.certType,
		Slot:              slot,
		Signature:         raw[:],
		Bitmap:            bitmap,
		IncludedStake:     verifiedStake,
		TotalStake:        set.TotalStake,
		StakeVerified:     true,
		SignatureVerified: true,
	}
	if target.certType.HasBlock() {
		cert.BlockHash = target.base.Hash
	}
	return cert, nil
}

func (p *CertPool) emitCert(cert Certificate) {
	if p.emit == nil {
		return
	}
	mlog.Log.FileOnlyf("ALPENGLOW cert pool: assembled %s certificate for slot %d (stake %d/%d)",
		cert.Type, cert.Slot, cert.IncludedStake, cert.TotalStake)
	p.emit(cert)
}

// pairedTallyKey returns the tally whose votes share a union certificate with
// this vote's tally (notarize <-> notarize-fallback on the same block, skip
// <-> skip-fallback), for the verified-time disjointness guard.
func pairedTallyKey(v Vote) (tallyKey, bool) {
	switch v.Type {
	case VoteTypeNotarize:
		return tallyKey{Type: VoteTypeNotarizeFallback, Hash: v.BlockHash}, true
	case VoteTypeNotarizeFallback:
		return tallyKey{Type: VoteTypeNotarize, Hash: v.BlockHash}, true
	case VoteTypeSkip:
		return tallyKey{Type: VoteTypeSkipFallback}, true
	case VoteTypeSkipFallback:
		return tallyKey{Type: VoteTypeSkip}, true
	default:
		return tallyKey{}, false
	}
}
