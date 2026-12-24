package replay

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/blockstream"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/metrics"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	"github.com/gagliardetto/solana-go"
)

// Streaming execution executes a turbine block's entry batches while the rest
// of its shreds are still arriving, so that only the last batch and the
// end-of-block tail remain after the final shred. The complete block from the
// ordinary emission path stays the authority: the executor only pre-computes
// the bank overlay for a prefix of it, proves at finalize that the prefix is
// the block (pointer identity of every executed transaction, same parent slot
// and ID, same generation, same features), and otherwise throws the prefix
// away and lets the whole-block path execute the block from scratch.
//
// Nothing a stream does reaches process-global state until finalize: the
// overlay lives in the SlotCtx, vote-cache publication is deferred on the
// SlotCtx, program-cache insertions are recorded for undo, pending stake index
// entries are slot-keyed and dropped, the parent's VoteTimestamps map is
// cloned at open, the process-wide current slot is not published for the
// shell, and the legacy sysvar cache written by bank open is snapshotted and
// restored. Discard therefore restores the world to the state before the
// stream opened.

// StreamingExecutionConfig is set from the node flags before replay starts.
type StreamingExecutionConfig struct {
	// Enabled turns streaming execution on for turbine-sourced blocks.
	Enabled bool
	// Workers bounds the executor goroutines per group (0 = min(txpar, 4)).
	Workers int
	// MinGroupBatches delays a group until this many contiguous batches are
	// ready, unless the slot is already complete (0 or 1 = execute as soon as
	// one batch is ready).
	MinGroupBatches int
	// MaxOpenAge discards a stream that has been open this long without its
	// block completing (0 = 2 s).
	MaxOpenAge time.Duration
}

// StreamingExecutionCfg is the process-wide streaming configuration.
var StreamingExecutionCfg StreamingExecutionConfig

const (
	defaultStreamingWorkers = 4
	defaultStreamingMaxAge  = 2 * time.Second
	streamingPollInterval   = 5 * time.Millisecond
	// Bound the entire group's verification join, not each batch separately.
	// This is a speculative-work budget, not a signature validity deadline.
	streamingVerificationWait = 100 * time.Millisecond
	// Bound speculation across missing leaders; this never advances replay
	// or establishes that the intervening slots are actually skipped.
	streamingMaxSlotDistance = uint64(32)
	// streamingHardOpenAgeFactor bounds a completed-but-not-yet-emitted stream
	// to this multiple of MaxOpenAge.
	streamingHardOpenAgeFactor = 10
)

func (cfg StreamingExecutionConfig) workers(txParallelism int) int {
	workers := cfg.Workers
	if workers <= 0 {
		workers = defaultStreamingWorkers
	}
	if txParallelism > 0 && workers > txParallelism {
		workers = txParallelism
	}
	return workers
}

func (cfg StreamingExecutionConfig) maxOpenAge() time.Duration {
	if cfg.MaxOpenAge <= 0 {
		return defaultStreamingMaxAge
	}
	return cfg.MaxOpenAge
}

// streamingFeed is the block source's view of the turbine feed
// (*blockstream.BlockSource implements it; tests substitute a fake).
type streamingFeed interface {
	StreamEvents() <-chan turbine.StreamEvent
	StreamStatusOf(turbine.StreamGeneration) turbine.StreamStatus
	PendingStreamBatches(turbine.StreamGeneration, uint32) []*turbine.StreamBatch
	PrioritizeStreamRepair(turbine.StreamGeneration)
}

var _ streamingFeed = (*blockstream.BlockSource)(nil)

// streamingDeps is what the executor needs from the replay loop. The closures
// read loop-local state (last slot context, frontier, features, switch
// status) at call time so the executor never caches a stale view.
type streamingDeps struct {
	acctsDb             *accountsdb.AccountsDb
	feed                streamingFeed
	epochSchedule       *sealevel.SysvarEpochSchedule
	txParallelism       int
	dbgOpts             *DebugOptions
	persistedHashes     *persistedTracker
	tail                unrootedState
	transactionStatuses *TransactionStatusCache
	transactionHistory  *TransactionHistorySession
	transactionResults  *TransactionResultSession
	alpenglowClock      bool

	lastSlotCtx func() *sealevel.SlotCtx
	frontier    func() uint64
	// onOpen, when set, is told the slot of each stream that opens (account
	// prefetch tracks the slot replay is executing).
	onOpen func(slot uint64)
	// frontierMark reports the last executed block's replay and full instants
	// (timeline only; nil when the loop does not track it).
	frontierMark    func() streamingFrontierMark
	currentFeatures func() *features.Features
	currentEpoch    func() uint64
	rewardsInFlight func() bool
	switchPending   func() bool
	executedBlockID func(slot uint64) (solana.Hash, bool)
}

type streamingGroup struct {
	// readyAt is when the group was formed from contiguous decoded batches;
	// joinedAt when the consumer finished joining verification and copying
	// batch slices (not the verifier completion instant); startedAt and
	// finishedAt bound the execution itself.
	readyAt, joinedAt, startedAt, finishedAt time.Time
	batches, transactions                    int
	suffix                                   bool // the finalize suffix, run on the complete block
}

// streamingFrontierMark is the replay loop's record of the last executed
// block: the slot, the instant its replay result reached consensus, and its
// last-shred instant (0 for a block that did not arrive as shreds). Skips do
// not update it. It only feeds the timeline; the executor never decides
// anything on it.
type streamingFrontierMark struct {
	slot      uint64
	fullNanos int64
	// admittedAt is when the source handed the block to replay (after its
	// ancestors were replayed and the emitter released it); replayedAt when
	// its replay result reached consensus.
	admittedAt time.Time
	replayedAt time.Time
	// waitEnteredAt is the loop's first entry into the replay wait after
	// replayedAt; what lies between is the executed block's post-replay tail.
	waitEnteredAt time.Time
}

// streamingObservation is what the executor knows about a slot's header. It
// outlives the header itself (pruned when the frontier passes the slot) so
// that a block executed whole can report why no stream opened for it, and a
// stream can report how long its header waited and on what.
type streamingObservation struct {
	verificationWait metrics.Timing
	generation       turbine.StreamGeneration
	parentSlot       uint64
	readyAt          time.Time // header batch decoded (its wake-up's ReadyAt)
	seenAt           time.Time // executor first handled the header
	frontierAtSeen   uint64
	declined         string // eligibility reason, when the header was declined
	discarded        string // discard reason, when a stream opened and was thrown away
	openedAt         time.Time
}

// streamingSlot is one in-progress stream.
type streamingSlot struct {
	slot       uint64
	generation turbine.StreamGeneration
	parentSlot uint64
	parentID   solana.Hash
	exec       *blockExecution
	// origin holds the block's own transaction objects in executed order;
	// the bank executes stream-owned copies (block.ExecutionCopies), and the
	// handshake proves the block by these originals.
	origin           []*solana.Transaction
	nextStart        uint32
	pending          map[uint32]*turbine.StreamBatch
	footerSeen       bool
	completed        bool
	openedAt         time.Time
	headerAt         time.Time
	groups           []streamingGroup
	verificationWait metrics.Timing
	// timeline: what bounded the open (see metrics.StreamingExecution). Kept
	// here rather than in the collector because the loop resets the collector
	// before every wait and the block may arrive several waits after the open.
	headerSeenAt     time.Time
	parentFullNanos  int64
	parentAdmittedAt time.Time
	parentReplayedAt time.Time
	waitEnteredAt    time.Time
	// restoreSysvarCache puts the legacy process-global sysvar cache back to
	// its state before the bank opened; nil when nothing was published.
	restoreSysvarCache func()
}

// streamingExecutor is owned by the replay loop and driven from its select.
type streamingExecutor struct {
	deps    streamingDeps
	current *streamingSlot
	// headers remembers header batches for slots ahead of the frontier so the
	// next slot can open as soon as its parent finishes, even when its header
	// wake-up arrived earlier.
	headers map[uint64]*turbine.StreamBatch
	// retired is the last generation per slot that this executor discarded or
	// declined; header recovery (recoverHeader) never reopens it. Pruned with
	// headers.
	retired map[uint64]turbine.StreamGeneration
	// observed is the per-slot header timeline (see streamingObservation),
	// pruned with headers.
	observed map[uint64]*streamingObservation
	ticker   *time.Ticker
	// Verification observation and group execution hooks; tests substitute them.
	waitVerificationFn func(context.Context, *turbine.StreamBatch) ([]txverify.VerifiedMessageIdentity, bool, error)
	executeFn          func(exec *blockExecution, txs []*solana.Transaction, identities *b.PreparedTransactionMessageIdentities, shouldVerifySignatures bool) error
}

func newStreamingExecutor(deps streamingDeps) *streamingExecutor {
	return &streamingExecutor{
		deps:      deps,
		headers:   make(map[uint64]*turbine.StreamBatch),
		retired:   make(map[uint64]turbine.StreamGeneration),
		observed:  make(map[uint64]*streamingObservation),
		executeFn: (*blockExecution).executeTransactionGroup,
		waitVerificationFn: func(ctx context.Context, batch *turbine.StreamBatch) ([]txverify.VerifiedMessageIdentity, bool, error) {
			return batch.WaitVerification(ctx)
		},
	}
}

// tick returns the polling channel, which is nil (never fires) while no
// stream is open, so the replay loop's select stays quiet when idle.
func (s *streamingExecutor) tick() <-chan time.Time {
	if s == nil || s.current == nil {
		return nil
	}
	if s.ticker == nil {
		s.ticker = time.NewTicker(streamingPollInterval)
	}
	return s.ticker.C
}

func (s *streamingExecutor) stopTicker() {
	if s.ticker != nil {
		s.ticker.Stop()
		s.ticker = nil
	}
}

// events is the feed channel the wait loop selects on; nil when the feed is
// off, which never fires.
func (s *streamingExecutor) events() <-chan turbine.StreamEvent {
	if s == nil || s.deps.feed == nil {
		return nil
	}
	return s.deps.feed.StreamEvents()
}

// matches reports whether a stream is open for slot.
func (s *streamingExecutor) matches(slot uint64) bool {
	return s != nil && s.current != nil && s.current.slot == slot
}

// beforeBlock restores speculative state before an intervening real bank is
// observed. A skip has no bank changes and must not throw away a later child.
func (s *streamingExecutor) beforeBlock(block *b.Block) {
	if s != nil && s.current != nil && !block.IsSkipped && !s.matches(block.Slot) {
		s.discard("other_block")
	}
}

// shutdown discards any open stream; the replay loop defers it so an exiting
// attempt never leaves a speculative bank (and its watchdog) behind.
func (s *streamingExecutor) shutdown() {
	if s == nil {
		return
	}
	s.discard("shutdown")
	s.stopTicker()
	s.headers = make(map[uint64]*turbine.StreamBatch)
	s.retired = make(map[uint64]turbine.StreamGeneration)
	s.observed = make(map[uint64]*streamingObservation)
}

// handleEvent consumes one feed wake-up.
func (s *streamingExecutor) handleEvent(event turbine.StreamEvent) {
	if s == nil {
		return
	}
	var live bool
	event, live = event.Resolve()
	if !live {
		return
	}
	switch event.Kind {
	case turbine.StreamBatchReady:
		if event.Batch == nil {
			return
		}
		if s.current != nil && event.Generation == s.current.generation {
			// A previous group can leave many notifications queued. Refresh
			// the authoritative ready set before choosing the next group.
			if event.Batch.Start < s.current.nextStart {
				return // already consumed by a prior refresh
			}
			s.offer(event.Batch)
			s.pull()
			s.consume()
			return
		}
		if event.Batch.Marker == turbine.StreamMarkerHeader && event.Batch.Start == 0 {
			s.rememberHeader(event.Batch)
		} else {
			s.recoverHeader(event.Slot, event.Generation)
		}
		s.tryOpen()
	case turbine.StreamCancelled:
		if s.current != nil && event.Generation == s.current.generation {
			s.discard("cancelled:" + event.Reason)
		}
		if header, ok := s.headers[event.Slot]; ok && header.Generation == event.Generation {
			delete(s.headers, event.Slot)
		}
		s.tryOpen()
	case turbine.StreamCompleted:
		if s.current != nil && event.Generation == s.current.generation {
			s.current.completed = true
			// Released prefetch results remain immutable and owned by this
			// generation. Recover ready batches whose wake-ups were dropped.
			s.pull()
			s.consume()
			return
		}
		if header, ok := s.headers[event.Slot]; ok && header.Generation == event.Generation {
			delete(s.headers, event.Slot)
		}
	}
}

// handleTick polls the assembler for batches (recovery after dropped
// wake-ups), enforces the open-age bound, and opens the next slot if idle.
func (s *streamingExecutor) handleTick() {
	if s == nil {
		return
	}
	if s.current == nil {
		s.tryOpen()
		return
	}
	cur := s.current
	switch s.deps.feed.StreamStatusOf(cur.generation) {
	case turbine.StreamGone:
		s.discard("gone")
		s.tryOpen()
		return
	case turbine.StreamDone:
		cur.completed = true
	}
	// An incomplete slot is bounded by MaxOpenAge (its shreds stopped
	// arriving); a completed one may legitimately wait longer in the emitter
	// (ancestry decisions) and is only bounded to cap the overlay's lifetime.
	age := time.Since(cur.openedAt)
	if (!cur.completed && age > StreamingExecutionCfg.maxOpenAge()) || age > streamingHardOpenAgeFactor*StreamingExecutionCfg.maxOpenAge() {
		s.discard("timeout")
		s.tryOpen()
		return
	}
	s.pull()
	s.consume()
}

func (s *streamingExecutor) rememberHeader(header *turbine.StreamBatch) {
	frontier := s.deps.frontier()
	if header.Slot <= frontier || header.Slot-frontier > streamingMaxSlotDistance {
		return
	}
	s.headers[header.Slot] = header
	if obs := s.observed[header.Slot]; obs == nil || obs.generation != header.Generation {
		s.observed[header.Slot] = &streamingObservation{
			generation:     header.Generation,
			parentSlot:     header.ParentSlot,
			readyAt:        header.ReadyAt,
			seenAt:         time.Now(),
			frontierAtSeen: frontier,
		}
	}
	s.pruneHeaders(frontier)
}

// recoverHeader handles a wake-up for a batch of a generation whose header
// this executor has not seen: the header's own wake-up may have been dropped
// (full channel), in which case the assembler is the authoritative source.
// Only slots within the bounded lookahead are worth the lookup, and a generation this
// executor already retired (discarded, or declined as ineligible) is never
// brought back: whole-block execution owns it from then on. A recovered
// header retains its original readiness time, including time before this lookup.
func (s *streamingExecutor) recoverHeader(slot uint64, g turbine.StreamGeneration) {
	if g.IsZero() {
		return
	}
	anchor := s.deps.frontier()
	if s.current != nil {
		anchor = s.current.slot
	}
	if slot <= anchor || slot-anchor > streamingMaxSlotDistance {
		return
	}
	if known, ok := s.headers[slot]; ok && known.Generation == g {
		return
	}
	if retired, ok := s.retired[slot]; ok && retired == g {
		return
	}
	// Sorted by start: the header is the first batch, at 0, or not decoded.
	pending := s.deps.feed.PendingStreamBatches(g, 0)
	if len(pending) > 0 && pending[0].Start == 0 && pending[0].Marker == turbine.StreamMarkerHeader {
		s.rememberHeader(pending[0])
	}
}

// retire records that generation g of slot must not open again through
// header recovery; discard and the ineligible path call it.
func (s *streamingExecutor) retire(slot uint64, g turbine.StreamGeneration) {
	if g.IsZero() {
		return
	}
	s.retired[slot] = g
}

// pruneHeaders bounds the header and retired maps: anything at or below the
// frontier can never open.
func (s *streamingExecutor) pruneHeaders(frontier uint64) {
	for slot := range s.headers {
		if slot <= frontier || slot-frontier > streamingMaxSlotDistance {
			delete(s.headers, slot)
		}
	}
	for slot := range s.retired {
		if slot <= frontier || slot-frontier > streamingMaxSlotDistance {
			delete(s.retired, slot)
		}
	}
	for slot := range s.observed {
		if slot <= frontier || slot-frontier > streamingMaxSlotDistance {
			delete(s.observed, slot)
		}
	}
}

// nextHeader prefers the next slot, otherwise the earliest nearby child of
// the executed bank. A header is only a speculation hint: it does not prove
// skips, advance the frontier, or authorize publication or voting.
func (s *streamingExecutor) nextHeader(frontier uint64) *turbine.StreamBatch {
	last := s.deps.lastSlotCtx()
	var selected *turbine.StreamBatch
	for slot, header := range s.headers {
		if slot <= frontier || slot-frontier > streamingMaxSlotDistance {
			continue
		}
		if slot-frontier != 1 && (last == nil || header.ParentSlot != last.Slot) {
			continue
		}
		if selected == nil || slot < selected.Slot {
			selected = header
		}
	}
	return selected
}

// tryOpen may speculate across unresolved slots only on the exact executed
// parent. Real intervening blocks and fork switches discard the overlay;
// skip records leave it alone. The complete-block handshake stays mandatory.
func (s *streamingExecutor) tryOpen() {
	if s == nil || s.current != nil || !StreamingExecutionCfg.Enabled {
		return
	}
	frontier := s.deps.frontier()
	s.pruneHeaders(frontier)
	for {
		header := s.nextHeader(frontier)
		if header == nil {
			return
		}
		delete(s.headers, header.Slot)
		if reason := s.eligibility(header); reason != "" {
			mlog.Log.FileOnlyf("streaming: slot %d not opened (%s)", header.Slot, reason)
			s.retire(header.Slot, header.Generation)
			if obs := s.observed[header.Slot]; obs != nil && obs.generation == header.Generation {
				obs.declined = reason
			}
			continue
		}
		s.openStream(header)
		return
	}
}

// eligibility returns an empty string when a stream may open on header, or
// the reason it may not.
func (s *streamingExecutor) eligibility(header *turbine.StreamBatch) string {
	d := s.deps
	if d.tail == nil {
		return "requires the unrooted tail"
	}
	if d.feed.StreamStatusOf(header.Generation) != turbine.StreamActive {
		return "generation no longer active"
	}
	last := d.lastSlotCtx()
	if last == nil {
		return "no executed parent context"
	}
	if frontier := d.frontier(); header.Slot <= frontier || header.Slot-frontier > streamingMaxSlotDistance || header.ParentSlot != last.Slot {
		return fmt.Sprintf("slot %d on parent %d does not extend the executed frontier %d (parent context %d)", header.Slot, header.ParentSlot, frontier, last.Slot)
	}
	executedID, ok := d.executedBlockID(last.Slot)
	if !ok || executedID == (solana.Hash{}) || executedID != header.ParentBlockID {
		return "parent block id does not match the executed parent"
	}
	if d.switchPending() {
		return "fork switch pending"
	}
	if d.epochSchedule == nil || d.epochSchedule.GetEpoch(header.Slot) != d.currentEpoch() {
		return "epoch boundary"
	}
	if d.rewardsInFlight() {
		return "partitioned rewards in flight"
	}
	if d.currentFeatures() == nil {
		return "no feature set"
	}
	return ""
}

func (s *streamingExecutor) openStream(header *turbine.StreamBatch) {
	d := s.deps
	last := d.lastSlotCtx()
	shell := &b.Block{
		Slot:                      header.Slot,
		SourceParentSlot:          header.ParentSlot,
		FromLiveStream:            true,
		AlpenglowParentBlockID:    header.ParentBlockID,
		HasAlpenglowParentBlockID: true,
	}
	shell.Epoch = d.epochSchedule.GetEpoch(shell.Slot)
	// Same derivation the loop applies to the complete block, minus the
	// process-global "current slot" publication, which stays at the frontier
	// until the complete block is configured.
	if err := configureBlockFromParent(shell, last, d.epochSchedule, false); err != nil {
		mlog.Log.Warnf("streaming: slot %d not opened: %v", shell.Slot, err)
		return
	}
	// The parent's VoteTimestamps map is shared by reference through
	// configureBlock; a speculative bank must mutate its own copy.
	shell.VoteTimestamps = maps.Clone(last.VoteTimestamps)
	shell.Features = d.currentFeatures()

	// Bank open publishes the child's derived Clock/SlotHashes to the legacy
	// process-global sysvar cache (Alpenglow banks never read it back — they
	// pin from parentBankSysvars — but RPC simulation may). Snapshot it so a
	// discard restores the parent's view; the accepted bank leaves it as a
	// whole-block open would have.
	sysvarCacheAtOpen := sealevel.SysvarCache
	exec := newBlockExecution(d.acctsDb, shell, d.epochSchedule, StreamingExecutionCfg.workers(d.txParallelism), d.dbgOpts, d.persistedHashes, d.tail, d.transactionStatuses, d.alpenglowClock, last.BankSysvars())
	exec.metadata = d.transactionHistory.begin()
	exec.results = d.transactionResults.begin()
	if err := exec.open(); err != nil {
		exec.close()
		d.transactionHistory.finish(exec.metadata, false)
		d.transactionResults.discardCapture(exec.results)
		sealevel.SysvarCache = sysvarCacheAtOpen
		mlog.Log.Warnf("streaming: slot %d not opened: %v", shell.Slot, err)
		return
	}
	exec.slotCtx.DeferVoteCachePublication = true
	exec.slotCtx.TrackProgramCacheAdds = true
	exec.setReplayStage("streaming_wait")

	cur := &streamingSlot{
		slot:               shell.Slot,
		generation:         header.Generation,
		parentSlot:         header.ParentSlot,
		parentID:           header.ParentBlockID,
		exec:               exec,
		pending:            make(map[uint32]*turbine.StreamBatch),
		openedAt:           time.Now(),
		headerAt:           header.ReadyAt,
		headerSeenAt:       header.ReadyAt,
		restoreSysvarCache: func() { sealevel.SysvarCache = sysvarCacheAtOpen },
	}
	if obs := s.observed[shell.Slot]; obs != nil && obs.generation == header.Generation {
		obs.openedAt = cur.openedAt
		if !obs.seenAt.IsZero() {
			cur.headerSeenAt = obs.seenAt
		}
	}
	if d.frontierMark != nil {
		// The mark is only the child's parent when the last executed block is
		// that very slot; after a fork-switch re-base it is not, and the
		// timeline says "unknown" rather than blaming the wrong slot.
		if mark := d.frontierMark(); mark.slot == header.ParentSlot && !mark.replayedAt.IsZero() {
			cur.parentFullNanos = mark.fullNanos
			cur.parentAdmittedAt = mark.admittedAt
			cur.parentReplayedAt = mark.replayedAt
			cur.waitEnteredAt = mark.waitEnteredAt
		}
	}
	if cur.exec != nil {
		cur.exec.streamPrehash = newStreamingPrehash(cur.exec.slotCtx)
	}
	s.current = cur
	if d.onOpen != nil {
		d.onOpen(header.Slot)
	}
	metrics.GlobalBlockReplay.StreamingExecution.Opened = 1
	d.feed.PrioritizeStreamRepair(header.Generation)
	mlog.Log.FileOnlyf("streaming: opened slot %d on parent %d | %s", shell.Slot, header.ParentSlot, cur.openTimeline())
	s.offer(header)
	s.pull()
	s.consume()
}

func (s *streamingExecutor) offer(batch *turbine.StreamBatch) {
	cur := s.current
	if cur == nil || batch == nil || batch.Start < cur.nextStart {
		return
	}
	if _, seen := cur.pending[batch.Start]; !seen {
		cur.pending[batch.Start] = batch
	}
}

// pull asks the assembler for everything decoded since nextStart; it is the
// authoritative path after a dropped wake-up.
func (s *streamingExecutor) pull() {
	cur := s.current
	if cur == nil {
		return
	}
	for _, batch := range s.deps.feed.PendingStreamBatches(cur.generation, cur.nextStart) {
		s.offer(batch)
	}
}

// consume executes every contiguous ready batch from nextStart as one group.
// Nothing is removed from pending until the group is committed, so holding
// for the group minimum leaves markers and batches exactly where they were.
func (s *streamingExecutor) consume() {
	cur := s.current
	if cur == nil {
		return
	}
	var group []*turbine.StreamBatch
	next := cur.nextStart
	footer := false
	for {
		batch, ok := cur.pending[next]
		if !ok {
			break
		}
		if batch.Err != nil {
			s.discard("decode_error")
			return
		}
		switch batch.Marker {
		case turbine.StreamMarkerHeader:
			// The header opened the stream; nothing to execute.
		case turbine.StreamMarkerUpdateParent:
			// The leader abandoned the optimistic prefix we executed.
			s.discard("update_parent")
			return
		case turbine.StreamMarkerFooter:
			footer = true
		default:
			group = append(group, batch)
		}
		next = batch.End + 1
	}
	if minBatches := StreamingExecutionCfg.MinGroupBatches; minBatches > 1 && len(group) > 0 && len(group) < minBatches && !cur.completed {
		return // not enough ready work yet; everything stays pending
	}
	for start := cur.nextStart; start < next; {
		batch := cur.pending[start]
		delete(cur.pending, start)
		start = batch.End + 1
	}
	cur.nextStart = next
	if footer {
		cur.footerSeen = true
	}
	if len(group) == 0 {
		return
	}
	if err := s.executeGroup(group); err != nil {
		s.discard(err.Error())
	}
}

// executeGroup joins verification for every batch in the group and executes
// the group's transactions as one unit.
func (s *streamingExecutor) executeGroup(group []*turbine.StreamBatch) error {
	cur := s.current
	var txs []*solana.Transaction
	var verified []txverify.VerifiedMessageIdentity
	allVerified := true
	readyAt := time.Now()
	deadline := readyAt.Add(streamingVerificationWait)
	maxAge := StreamingExecutionCfg.maxOpenAge()
	if cur.completed {
		maxAge *= streamingHardOpenAgeFactor
	}
	if ageDeadline := cur.openedAt.Add(maxAge); ageDeadline.Before(deadline) {
		deadline = ageDeadline
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	cur.exec.setReplayStage("streaming_sigverify_wait")
	// Keep failure timings across replay-loop metric resets, just like headers.
	joinStarted := time.Now()
	recordJoin := func() {
		cur.verificationWait.AddTiming(time.Since(joinStarted))
		if obs := s.observed[cur.slot]; obs != nil && obs.generation == cur.generation {
			obs.verificationWait = cur.verificationWait
		}
		cur.exec.setReplayStage("streaming_wait")
	}
	for _, batch := range group {
		identities, ok, err := s.waitVerificationFn(ctx, batch)
		if errors.Is(err, turbine.ErrStreamBatchUnverified) {
			ok, err = false, nil
		}
		if err != nil {
			recordJoin()
			if errors.Is(err, context.DeadlineExceeded) {
				return errors.New("sigverify_timeout")
			}
			return fmt.Errorf("sigverify: %w", err)
		}
		if !ok {
			allVerified = false
		}
		txs = append(txs, batch.Transactions...)
		verified = append(verified, identities...)
	}
	recordJoin()
	joinedAt := time.Now()
	if len(txs) == 0 {
		return nil
	}
	if !allVerified || len(verified) != len(txs) {
		// The assembler's verifier refused the batch (admission), so the
		// block-level verification at completion will cover it. Verifying here
		// through ProcessTransaction is not an option: that path halts the
		// process on an invalid signature, which a speculative bank on an
		// unauthenticated prefix must never do.
		return errors.New("unverified_batch")
	}
	// The identities are bound to the block's objects by the verifier; that
	// binding is checked here, on the originals. The bank then executes
	// copies made from those very originals (see block.ExecutionCopies): the
	// block's objects are never resolved or otherwise mutated by a stream,
	// so a discard leaves them exactly as turbine decoded them.
	preparedForOriginals, err := b.PrepareVerifiedTransactionMessageIdentities(txs, verified)
	if err != nil {
		return fmt.Errorf("identities: %w", err)
	}
	copies, prepared, err := preparedForOriginals.ExecutionCopies()
	if err != nil {
		if errors.Is(err, b.ErrTransactionAlreadyResolved) {
			return errors.New("resolved_input")
		}
		return fmt.Errorf("copies: %w", err)
	}
	started := time.Now()
	err = s.executeFn(cur.exec, copies, prepared, false)
	cur.exec.setReplayStage("streaming_wait")
	if err != nil {
		var duplicates *DuplicateTransactionMessagesError
		if errors.As(err, &duplicates) {
			return errors.New("duplicate_message")
		}
		if IsAlreadyProcessedTransactionError(err) {
			return errors.New("already_processed")
		}
		return fmt.Errorf("group: %w", err)
	}
	cur.origin = append(cur.origin, txs...)
	cur.groups = append(cur.groups, streamingGroup{readyAt: readyAt, joinedAt: joinedAt, startedAt: started, finishedAt: time.Now(), batches: len(group), transactions: len(txs)})
	if !cur.completed && cur.exec != nil && cur.exec.streamPrehash != nil {
		cur.exec.streamPrehash.onGroupComplete()
	}
	return nil
}

// discard throws the in-progress stream away and undoes every side effect it
// may have had outside its own SlotCtx.
func (s *streamingExecutor) discard(reason string) {
	if s == nil || s.current == nil {
		return
	}
	cur := s.current
	s.current = nil
	s.deps.feed.PrioritizeStreamRepair(turbine.StreamGeneration{})
	s.stopTicker()
	s.retire(cur.slot, cur.generation)
	if obs := s.observed[cur.slot]; obs != nil && obs.generation == cur.generation {
		obs.discarded = reason
	}
	exec := cur.exec
	if exec != nil {
		exec.close()
		s.deps.transactionHistory.finish(exec.metadata, false)
		s.deps.transactionResults.discardCapture(exec.results)
		if exec.slotCtx != nil {
			exec.slotCtx.TrackProgramCacheAdds = false
			for _, key := range exec.slotCtx.TakeProgramCacheAdds() {
				if s.deps.acctsDb != nil {
					s.deps.acctsDb.RemoveProgramFromCache(key)
				}
			}
			// Deferred vote-cache changes die with the SlotCtx; the stake index
			// entries belong to this slot; a concurrent leader bank may own
			// entries at later slots.
			exec.slotCtx.PendingVoteCache = nil
			exec.slotCtx.PendingVoteCacheDeletes = nil
			exec.slotCtx.PendingStakePubkeys = nil
			exec.slotCtx.VoteStakeDirty = false
		}
	}
	global.DropPendingStakePubkeys(cur.slot)
	if cur.restoreSysvarCache != nil {
		cur.restoreSysvarCache()
	}
	metrics.GlobalBlockReplay.StreamingExecution.VerificationWait = cur.verificationWait
	metrics.GlobalBlockReplay.StreamingExecution.Discarded = 1
	metrics.GlobalBlockReplay.StreamingExecution.DiscardReason = reason
	mlog.Log.FileOnlyf("streaming: discarded slot %d after %d groups (%s)", cur.slot, len(cur.groups), reason)
}

// discardSlot discards the stream if it is open for slot.
func (s *streamingExecutor) discardSlot(slot uint64, reason string) {
	if s.matches(slot) {
		s.discard(reason)
	}
}

// streamingFinalizeError marks a failure after the handshake passed; the
// block is as invalid as it would have been for the whole-block path.
type streamingFinalizeError struct{ err error }

func (e *streamingFinalizeError) Error() string { return e.err.Error() }
func (e *streamingFinalizeError) Unwrap() error { return e.err }

// finalize completes execution of block on the open stream. ok reports
// whether the stream matched the block; when it did not, the stream has been
// discarded and the caller must execute the block whole. A non-nil error with
// ok == true is a failure after the handshake and is final for the block,
// exactly as a ProcessBlock error is.
//
// Ownership: the stream keeps owning its bank (s.current) until the tail has
// committed, so every failure path after the handshake goes through the same
// discard as a pre-handshake mismatch — program-cache insertions evicted,
// unpublished vote-cache entries dropped, slot-keyed stake entries dropped,
// the legacy sysvar cache restored, the execution closed. The one publication
// that precedes the tail is the deferred vote cache, applied at the point
// where whole-block execution would already have written it (before fees,
// rent, footer and bank hash); a failure inside the tail therefore leaves the
// same footprint a whole-block tail failure leaves, and the dirty marker it
// sets is what forces the rooted-checkpoint re-replay on recovery.
func (s *streamingExecutor) finalize(block *b.Block, parentBankSysvars *sealevel.BankSysvars) (slotCtx *sealevel.SlotCtx, ok bool, err error) {
	if s == nil || s.current == nil || block == nil {
		return nil, false, nil
	}
	cur := s.current
	finalizeStart := time.Now()
	if reason := s.handshake(block, parentBankSysvars); reason != "" {
		s.discard("prefix_mismatch:" + reason)
		return nil, false, nil
	}
	exec := cur.exec
	fullAt := time.Time{}
	if block.ShredFullNanos > 0 {
		fullAt = time.Unix(0, block.ShredFullNanos)
	}

	// Whole-block plan and status validation, exactly as ProcessBlock does
	// them, now that the authoritative block exists. A failure here is not yet
	// a verdict on the block: the whole-block path re-derives it.
	if err := validateBlockTransactionVersions(block); err != nil {
		s.discard("versions")
		return nil, false, nil
	}
	executionPlanStart := time.Now()
	executionPlan, err := planBlockTransactionExecution(block)
	metrics.GlobalBlockReplay.TransactionExecutionPlan.AddTimingSince(executionPlanStart)
	if err != nil {
		s.discard("plan")
		return nil, false, nil
	}
	executed := len(cur.origin)
	if len(exec.transactions) != executed {
		s.discard("prefix_bookkeeping")
		return nil, false, nil
	}
	for i := 0; i < executed; i++ {
		if executionPlan.execute[i] != exec.execute[i] {
			s.discard("execution_mask")
			return nil, false, nil
		}
	}
	statusValidationStart := time.Now()
	statusValidation, statusValidationErr := s.deps.transactionStatuses.validateBlockForPublication(block, executionPlan)
	metrics.GlobalBlockReplay.TransactionStatusValidation.AddTimingSince(statusValidationStart)
	if statusValidationErr != nil {
		s.discard("status_validation")
		return nil, false, nil
	}
	statusPreparation := s.deps.transactionStatuses.startStatusPreparation(executionPlan)
	defer func() {
		statusPreparation.wait()
		if statusPreparation != nil {
			metrics.GlobalBlockReplay.TransactionStatusPreparation.AddTiming(statusPreparation.duration)
		}
	}()

	// From here on the stream is committed to this block: any failure is the
	// block's failure. fail undoes the stream's side effects and reports it.
	s.stopTicker()
	fail := func(reason string, err error) (*sealevel.SlotCtx, bool, error) {
		s.discard("finalize:" + reason)
		return nil, true, &streamingFinalizeError{err: err}
	}
	block.FeeRateGovernor = exec.block.FeeRateGovernor
	block.VoteTimestamps = exec.slotCtx.VoteTimestamps
	exec.block = block
	exec.slotCtx.Blockhash = block.Blockhash
	exec.slotCtx.Epoch = block.Epoch
	if err := exec.results.openBank(block, exec.slotCtx, requireAlpenglowBlockFooter(block, exec.slotCtx, s.deps.alpenglowClock), cur.openedAt); err != nil {
		return fail("footer_clock", err)
	}
	if suffix := block.Transactions[executed:]; len(suffix) > 0 {
		started := time.Now()
		err := s.executeFn(exec, suffix, executionPlan.messageIdentities.Slice(executed, len(block.Transactions)), !block.TransactionSignaturesVerified())
		if err != nil {
			return fail("suffix", fmt.Errorf("execute block suffix at slot %d: %w", block.Slot, err))
		}
		cur.groups = append(cur.groups, streamingGroup{readyAt: started, joinedAt: started, startedAt: started, finishedAt: time.Now(), transactions: len(suffix), suffix: true})
	}
	if exec.processedSignatures != executionPlan.processedSignatures || exec.processedTxCount != executionPlan.processedTxCount {
		return fail("counts", fmt.Errorf("streaming execution at slot %d processed %d transactions/%d signatures, block plan has %d/%d",
			block.Slot, exec.processedTxCount, exec.processedSignatures, executionPlan.processedTxCount, executionPlan.processedSignatures))
	}
	exec.slotCtx.NumSignatures = executionPlan.processedSignatures

	// Acceptance of the executed transactions: publish what execution would
	// have published as it ran, then run the unchanged tail. Program-cache
	// insertions stay tracked until the tail commits so a tail failure can
	// still evict them.
	publishDeferredVoteCache(exec.slotCtx)
	exec.executionPlan = executionPlan
	exec.statusPreparation = statusPreparation
	exec.statusValidation = statusValidation
	slotCtx, err = exec.finalize()
	if err != nil {
		return fail("tail", err)
	}
	exec.slotCtx.TrackProgramCacheAdds = false
	exec.slotCtx.TakeProgramCacheAdds()
	s.current = nil
	s.deps.feed.PrioritizeStreamRepair(turbine.StreamGeneration{})
	exec.close()

	// The per-block record is rebuilt from the stream's own bookkeeping: the
	// loop resets the collector between waits, so counters accumulated while
	// executing groups may or may not have survived to this point.
	record := &metrics.GlobalBlockReplay.StreamingExecution
	discarded, discardReason := record.Discarded, record.DiscardReason
	*record = metrics.StreamingExecution{Opened: 1, Discarded: discarded, DiscardReason: discardReason}
	record.VerificationWait = cur.verificationWait
	recordGroupTotals(record, cur.groups, fullAt)
	record.OpenDelay.AddTiming(cur.openedAt.Sub(cur.headerAt))
	cur.recordTimeline(record, block, finalizeStart)
	cur.recordGroups(record, fullAt)
	// Publish only the accepted stream, including its open, early groups and
	// suffix. The finalization record already contains any tail loader work.
	metrics.GlobalBlockReplay.AccountLoader.Accumulate(exec.accountLoader)
	return slotCtx, true, nil
}

// handshake proves the executed prefix is the block. It returns the mismatch
// reason, or "" when every binding holds.
func (s *streamingExecutor) handshake(block *b.Block, parentBankSysvars *sealevel.BankSysvars) string {
	cur := s.current
	exec := cur.exec
	switch {
	case block.Slot != cur.slot:
		return "slot"
	case block.IsSkipped || !block.FromLiveStream:
		return "not a live block"
	case !block.HasAlpenglowParentBlockID || block.AlpenglowParentBlockID != cur.parentID || block.SourceParentSlot != cur.parentSlot:
		return "parent"
	case block.ParentSlot != exec.block.ParentSlot || block.ParentBankhash != exec.block.ParentBankhash:
		return "configured parent"
	case block.Features != exec.block.Features:
		return "features"
	case parentBankSysvars == nil || parentBankSysvars != exec.parentBankSysvars:
		return "parent sysvars"
	case block.Epoch != exec.block.Epoch:
		return "epoch"
	case len(block.EpochUpdatedAccts) != 0:
		return "epoch account updates"
	case len(block.Transactions) < len(cur.origin):
		return "shorter than executed prefix"
	}
	status := s.deps.feed.StreamStatusOf(cur.generation)
	if status == turbine.StreamGone {
		return "generation gone"
	}
	for i, tx := range cur.origin {
		if block.Transactions[i] != tx {
			return fmt.Sprintf("transaction %d identity", i)
		}
	}
	return ""
}

// nanosOf is a time as unix nanoseconds, 0 for the zero time.
func nanosOf(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixNano()
}

// recordGroupTotals counts the accepted stream's groups and transactions and
// its execution before the block's own replay. Work that finished before the
// last shred arrived is the latency the stream took off the vote path
// (TxLoopBeforeFull). Every group except the finalize suffix ran while the
// loop waited for the block, before SlotReplay began (TxLoopBeforeReplay);
// the suffix runs inside SlotReplay and must not be counted twice.
func recordGroupTotals(record *metrics.StreamingExecution, groups []streamingGroup, fullAt time.Time) {
	record.Groups = uint64(len(groups))
	for _, group := range groups {
		record.Transactions += uint64(group.transactions)
		elapsed := group.finishedAt.Sub(group.startedAt)
		if !fullAt.IsZero() && group.finishedAt.Before(fullAt) {
			record.TxLoopBeforeFull.AddTiming(elapsed)
		}
		if !group.suffix {
			record.TxLoopBeforeReplay.AddTiming(elapsed)
		}
	}
}

// recordTimeline writes the stream's open timeline and its decomposition
// into the block's record. Every wait is attributed to exactly one thing:
//
//	header ready ─(parent arrival)─▶ parent full ─(parent replay)─▶ parent
//	replayed ─(loop: post-replay tail │ dispatch)─▶ opened
//
// with the header's own wake-up latency (ready → seen) reported alongside.
// Each component is zero when the timeline cannot support it (unknown
// instants, or an ordering that makes it empty). The arithmetic is done on
// the wall-clock nanos the record carries, so the components and the
// instants are exactly consistent for whoever joins them later.
func (cur *streamingSlot) recordTimeline(record *metrics.StreamingExecution, block *b.Block, finalizeStart time.Time) {
	ready, seen, opened := nanosOf(cur.headerAt), nanosOf(cur.headerSeenAt), nanosOf(cur.openedAt)
	if seen == 0 {
		seen = ready
	}
	parentFull, parentAdmitted, parentReplayed, waitEntered := cur.parentFullNanos, nanosOf(cur.parentAdmittedAt), nanosOf(cur.parentReplayedAt), nanosOf(cur.waitEnteredAt)
	record.HeaderReadyNanos = ready
	record.HeaderSeenNanos = seen
	record.OpenedNanos = opened
	record.ParentFullNanos = parentFull
	record.ParentAdmittedNanos = parentAdmitted
	record.ParentReplayedNanos = parentReplayed
	record.WaitEnteredNanos = waitEntered
	if len(cur.groups) > 0 {
		record.FirstGroupStartNanos = nanosOf(cur.groups[0].startedAt)
	}
	if block != nil && block.ShredFullNanos > 0 {
		record.FullNanos = block.ShredFullNanos
	}
	record.FinalizeStartNanos = nanosOf(finalizeStart)

	add := func(timing *metrics.Timing, from, to int64) {
		if from > 0 && to > from {
			timing.AddTiming(time.Duration(to - from))
		}
	}
	add(&record.OpenWaitParentArrival, ready, parentFull)
	if parentReplayed > 0 {
		replayStart := max(ready, parentFull)
		add(&record.OpenWaitParentReplay, replayStart, parentReplayed)
		// Admission is a milestone, not an execution boundary: streaming
		// can execute inside waitForReplayInput before admission.
		if parentAdmitted > 0 {
			add(&record.OpenWaitParentPreAdmission, replayStart, min(parentAdmitted, parentReplayed))
			add(&record.OpenWaitParentPostAdmission, max(parentAdmitted, replayStart), parentReplayed)
		}
	}
	loopStart := max(ready, parentReplayed)
	add(&record.OpenWaitLoop, loopStart, opened)
	// The loop's wait splits at its first entry into the replay wait after
	// the parent: before it is the parent's post-replay tail, after it the
	// dispatch of the child's header (queued events ahead of it, the poll).
	if waitEntered > 0 && parentReplayed > 0 && waitEntered > parentReplayed {
		add(&record.OpenWaitPostReplay, loopStart, min(waitEntered, opened))
		add(&record.OpenWaitDispatch, max(waitEntered, loopStart), opened)
	}
}

// recordGroups writes the per-group view: joining/assembly, preparation,
// and execution elapsed intervals, including how much of each interval
// fell after the last shred (the part FullToReplayed pays for), and the
// largest group (a late open turns the whole backlog into one group). The
// suffix counts as a group that starts after full.
func (cur *streamingSlot) recordGroups(record *metrics.StreamingExecution, fullAt time.Time) {
	// Without a full instant nothing is "after full" (as TxLoopBeforeFull
	// and FullToReplayed record nothing either); waits and sizes still count.
	after := func(from, to time.Time) time.Duration {
		if fullAt.IsZero() {
			return 0
		}
		if fullAt.After(from) {
			from = fullAt
		}
		if to.After(from) {
			return to.Sub(from)
		}
		return 0
	}
	for _, group := range cur.groups {
		if wait := group.joinedAt.Sub(group.readyAt); wait > 0 && !group.suffix {
			record.GroupJoinAssembly.AddTiming(wait)
			if late := after(group.readyAt, group.joinedAt); late > 0 {
				record.GroupJoinAssemblyAfterFull.AddTiming(late)
			}
		}
		if !group.suffix && group.startedAt.After(group.joinedAt) {
			record.GroupPreparation.AddTiming(group.startedAt.Sub(group.joinedAt))
			if late := after(group.joinedAt, group.startedAt); late > 0 {
				record.GroupPreparationAfterFull.AddTiming(late)
			}
		}
		if late := after(group.startedAt, group.finishedAt); late > 0 {
			record.TxLoopAfterFull.AddTiming(late)
			if !group.suffix && !fullAt.IsZero() && group.startedAt.Before(fullAt) {
				record.GroupsStraddlingFull++
			}
		}
		if uint64(group.transactions) > record.LargestGroupTransactions {
			record.LargestGroupTransactions = uint64(group.transactions)
			record.LargestGroupBatches = uint64(group.batches)
		}
	}
	if n := len(cur.groups); n > 0 {
		record.LastGroupEndNanos = nanosOf(cur.groups[n-1].finishedAt)
	}
	// The tail cases are worth a per-group line; bounded so a heavy block
	// with hundreds of groups does not flood the log.
	if record.TxLoopAfterFull.SumNanoseconds > uint64(30*time.Millisecond) || record.GroupJoinAssemblyAfterFull.SumNanoseconds > uint64(5*time.Millisecond) {
		mlog.Log.FileOnlyf("streaming: slot %d groups (vs last shred): %s", cur.slot, cur.groupTimeline(fullAt, 12))
	}
}

// groupTimeline renders up to limit groups (the first ones and the last)
// relative to fullAt: "[#0 b=3 tx=1200 ready-150.2 joined-149.8 exec-149.8..-140.1]".
func (cur *streamingSlot) groupTimeline(fullAt time.Time, limit int) string {
	rel := func(t time.Time) string {
		if t.IsZero() || fullAt.IsZero() {
			return "?"
		}
		return fmt.Sprintf("%+.1f", float64(t.Sub(fullAt).Microseconds())/1e3)
	}
	var out []byte
	render := func(i int) {
		g := cur.groups[i]
		kind := ""
		if g.suffix {
			kind = " suffix"
		}
		out = fmt.Appendf(out, "[#%d%s b=%d tx=%d ready%s joined%s exec%s..%s]", i, kind, g.batches, g.transactions, rel(g.readyAt), rel(g.joinedAt), rel(g.startedAt), rel(g.finishedAt))
	}
	n := len(cur.groups)
	if n <= limit {
		for i := range cur.groups {
			render(i)
		}
		return string(out)
	}
	for i := 0; i < limit-1; i++ {
		render(i)
	}
	out = fmt.Appendf(out, "…(%d more)", n-limit)
	render(n - 1)
	return string(out)
}

// openTimeline renders the open's timeline for the log, relative to the
// header's decode instant.
func (cur *streamingSlot) openTimeline() string {
	base := nanosOf(cur.headerAt)
	rel := func(nanos int64) string {
		if nanos == 0 {
			return "?"
		}
		return fmt.Sprintf("%+.1fms", float64(nanos-base)/1e6)
	}
	return fmt.Sprintf("header seen %s, parent full %s, parent admitted %s, parent replayed %s, wait entered %s, opened %s (vs header ready)",
		rel(nanosOf(cur.headerSeenAt)), rel(cur.parentFullNanos), rel(nanosOf(cur.parentAdmittedAt)), rel(nanosOf(cur.parentReplayedAt)), rel(nanosOf(cur.waitEnteredAt)), rel(nanosOf(cur.openedAt)))
}

// noteWholeBlock records, for a block about to execute whole, why no stream
// opened for it (the block's record otherwise only says Opened == 0). The
// header timeline is filled in when the header was seen, so the analysis can
// tell "never decoded a header" from "decoded one and could not use it".
func (s *streamingExecutor) noteWholeBlock(block *b.Block) {
	if s == nil || block == nil || block.IsSkipped {
		return
	}
	record := &metrics.GlobalBlockReplay.StreamingExecution
	if block.ShredFullNanos > 0 {
		record.FullNanos = block.ShredFullNanos
	}
	obs := s.observed[block.Slot]
	switch {
	case obs == nil:
		record.NotOpenedReason = "header_not_seen"
		return
	case obs.discarded != "":
		record.NotOpenedReason = "discarded:" + obs.discarded
	case obs.declined != "":
		record.NotOpenedReason = "declined:" + obs.declined
	case !obs.openedAt.IsZero():
		// Unreachable in practice (an opened stream ends in finalize or in a
		// discard, which records itself); kept so the record never lies.
		record.NotOpenedReason = "opened_not_discarded"
	default:
		record.NotOpenedReason = fmt.Sprintf("waiting_for_parent:header_on_parent_%d_seen_at_frontier_%d", obs.parentSlot, obs.frontierAtSeen)
	}
	record.VerificationWait = obs.verificationWait
	record.HeaderReadyNanos = nanosOf(obs.readyAt)
	record.HeaderSeenNanos = nanosOf(obs.seenAt)
	record.OpenedNanos = nanosOf(obs.openedAt)
}
