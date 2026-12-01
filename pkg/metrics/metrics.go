package metrics

import (
	"sync"
	"sync/atomic"
	"time"
)

type Timing struct {
	Count          uint64
	SumNanoseconds uint64
}

func (t *Timing) AddTiming(d time.Duration) {
	atomic.AddUint64(&t.Count, 1)
	atomic.AddUint64(&t.SumNanoseconds, uint64(d.Nanoseconds()))
}

// StartTiming avoids reading the clock when a caller does not record timings.
func StartTiming(enabled bool) time.Time {
	if enabled {
		return time.Now()
	}
	return time.Time{}
}

func (t *Timing) AddTimingSince(start time.Time) {
	if !start.IsZero() {
		t.AddTiming(time.Since(start))
	}
}

// AccountLoader is the per-slot decomposition of LoadBlockAccounts. Counters
// describe logical loader work; allocation counters cover objects/data created
// directly by the batch loader rather than runtime or Pebble internals.
// Counts sum loader operations across groups, not unique keys/files per block;
// in particular UniqueAppendVecs sums each batch's distinct file count.
type AccountLoader struct {
	AddressTableLookups Timing
	DedupeBlockAccounts Timing
	SourceBatch         Timing
	ParentMapBuild      Timing
	SysvarUpdates       Timing

	SysvarClockRead             Timing
	SysvarSlotHashesRead        Timing
	SysvarRecentBlockhashesRead Timing
	SysvarSlotHistoryRead       Timing
	SysvarStakeHistoryRead      Timing
	SysvarLastRestartSlotRead   Timing

	WorkingSetLookup     Timing
	AppendVecPinWait     Timing
	ReadCacheEpochWait   Timing
	CacheLookup          Timing
	AdmissionFilter      Timing
	IndexLookup          Timing
	ReadPlanning         Timing
	AppendVecRead        Timing
	CachePublicationWait Timing
	CachePublication     Timing

	SysvarWorkingSetLookup      Timing
	SysvarClone                 Timing
	SysvarAppendVecPinWait      Timing
	SysvarReadCacheEpochWait    Timing
	SysvarCacheLookup           Timing
	SysvarIndexAndAppendVecRead Timing
	SysvarCachePublicationWait  Timing
	SysvarCachePublication      Timing

	RequestedKeys  uint64
	DurableKeys    uint64
	ParentAccounts uint64

	WorkingSetHits    uint64
	PendingFoldHits   uint64
	CacheHits         uint64
	NegativeCacheHits uint64
	IndexHits         uint64
	IndexMisses       uint64
	UniqueAppendVecs  uint64
	AppendVecChunks   uint64
	AppendVecAccounts uint64
	OpenFailures      uint64
	ReadFailures      uint64
	RetryAccounts     uint64

	CommonCacheAdmissions        uint64
	CommonCacheAdmissionsSkipped uint64
	VoteCacheAdmissions          uint64
	VoteCacheAdmissionsSkipped   uint64
	CachePublicationEpochRejects uint64

	DecodedAccountObjects uint64
	DecodedAccountBytes   uint64
	PlaceholderObjects    uint64

	SysvarReads                        uint64
	SysvarWorkingSetHits               uint64
	SysvarPendingFoldHits              uint64
	SysvarCacheHits                    uint64
	SysvarDurableReads                 uint64
	SysvarCachePublicationEpochRejects uint64
}

// Accumulate merges completed loader work. Both records must be exclusively
// owned by the replay goroutine; this is not a concurrent snapshot operation.
func (dst *AccountLoader) Accumulate(src AccountLoader) {
	dst.AddressTableLookups.Count += src.AddressTableLookups.Count
	dst.AddressTableLookups.SumNanoseconds += src.AddressTableLookups.SumNanoseconds
	dst.DedupeBlockAccounts.Count += src.DedupeBlockAccounts.Count
	dst.DedupeBlockAccounts.SumNanoseconds += src.DedupeBlockAccounts.SumNanoseconds
	dst.SourceBatch.Count += src.SourceBatch.Count
	dst.SourceBatch.SumNanoseconds += src.SourceBatch.SumNanoseconds
	dst.ParentMapBuild.Count += src.ParentMapBuild.Count
	dst.ParentMapBuild.SumNanoseconds += src.ParentMapBuild.SumNanoseconds
	dst.SysvarUpdates.Count += src.SysvarUpdates.Count
	dst.SysvarUpdates.SumNanoseconds += src.SysvarUpdates.SumNanoseconds
	dst.SysvarClockRead.Count += src.SysvarClockRead.Count
	dst.SysvarClockRead.SumNanoseconds += src.SysvarClockRead.SumNanoseconds
	dst.SysvarSlotHashesRead.Count += src.SysvarSlotHashesRead.Count
	dst.SysvarSlotHashesRead.SumNanoseconds += src.SysvarSlotHashesRead.SumNanoseconds
	dst.SysvarRecentBlockhashesRead.Count += src.SysvarRecentBlockhashesRead.Count
	dst.SysvarRecentBlockhashesRead.SumNanoseconds += src.SysvarRecentBlockhashesRead.SumNanoseconds
	dst.SysvarSlotHistoryRead.Count += src.SysvarSlotHistoryRead.Count
	dst.SysvarSlotHistoryRead.SumNanoseconds += src.SysvarSlotHistoryRead.SumNanoseconds
	dst.SysvarStakeHistoryRead.Count += src.SysvarStakeHistoryRead.Count
	dst.SysvarStakeHistoryRead.SumNanoseconds += src.SysvarStakeHistoryRead.SumNanoseconds
	dst.SysvarLastRestartSlotRead.Count += src.SysvarLastRestartSlotRead.Count
	dst.SysvarLastRestartSlotRead.SumNanoseconds += src.SysvarLastRestartSlotRead.SumNanoseconds
	dst.WorkingSetLookup.Count += src.WorkingSetLookup.Count
	dst.WorkingSetLookup.SumNanoseconds += src.WorkingSetLookup.SumNanoseconds
	dst.AppendVecPinWait.Count += src.AppendVecPinWait.Count
	dst.AppendVecPinWait.SumNanoseconds += src.AppendVecPinWait.SumNanoseconds
	dst.ReadCacheEpochWait.Count += src.ReadCacheEpochWait.Count
	dst.ReadCacheEpochWait.SumNanoseconds += src.ReadCacheEpochWait.SumNanoseconds
	dst.CacheLookup.Count += src.CacheLookup.Count
	dst.CacheLookup.SumNanoseconds += src.CacheLookup.SumNanoseconds
	dst.AdmissionFilter.Count += src.AdmissionFilter.Count
	dst.AdmissionFilter.SumNanoseconds += src.AdmissionFilter.SumNanoseconds
	dst.IndexLookup.Count += src.IndexLookup.Count
	dst.IndexLookup.SumNanoseconds += src.IndexLookup.SumNanoseconds
	dst.ReadPlanning.Count += src.ReadPlanning.Count
	dst.ReadPlanning.SumNanoseconds += src.ReadPlanning.SumNanoseconds
	dst.AppendVecRead.Count += src.AppendVecRead.Count
	dst.AppendVecRead.SumNanoseconds += src.AppendVecRead.SumNanoseconds
	dst.CachePublicationWait.Count += src.CachePublicationWait.Count
	dst.CachePublicationWait.SumNanoseconds += src.CachePublicationWait.SumNanoseconds
	dst.CachePublication.Count += src.CachePublication.Count
	dst.CachePublication.SumNanoseconds += src.CachePublication.SumNanoseconds
	dst.SysvarWorkingSetLookup.Count += src.SysvarWorkingSetLookup.Count
	dst.SysvarWorkingSetLookup.SumNanoseconds += src.SysvarWorkingSetLookup.SumNanoseconds
	dst.SysvarClone.Count += src.SysvarClone.Count
	dst.SysvarClone.SumNanoseconds += src.SysvarClone.SumNanoseconds
	dst.SysvarAppendVecPinWait.Count += src.SysvarAppendVecPinWait.Count
	dst.SysvarAppendVecPinWait.SumNanoseconds += src.SysvarAppendVecPinWait.SumNanoseconds
	dst.SysvarReadCacheEpochWait.Count += src.SysvarReadCacheEpochWait.Count
	dst.SysvarReadCacheEpochWait.SumNanoseconds += src.SysvarReadCacheEpochWait.SumNanoseconds
	dst.SysvarCacheLookup.Count += src.SysvarCacheLookup.Count
	dst.SysvarCacheLookup.SumNanoseconds += src.SysvarCacheLookup.SumNanoseconds
	dst.SysvarIndexAndAppendVecRead.Count += src.SysvarIndexAndAppendVecRead.Count
	dst.SysvarIndexAndAppendVecRead.SumNanoseconds += src.SysvarIndexAndAppendVecRead.SumNanoseconds
	dst.SysvarCachePublicationWait.Count += src.SysvarCachePublicationWait.Count
	dst.SysvarCachePublicationWait.SumNanoseconds += src.SysvarCachePublicationWait.SumNanoseconds
	dst.SysvarCachePublication.Count += src.SysvarCachePublication.Count
	dst.SysvarCachePublication.SumNanoseconds += src.SysvarCachePublication.SumNanoseconds
	dst.RequestedKeys += src.RequestedKeys
	dst.DurableKeys += src.DurableKeys
	dst.ParentAccounts += src.ParentAccounts
	dst.WorkingSetHits += src.WorkingSetHits
	dst.PendingFoldHits += src.PendingFoldHits
	dst.CacheHits += src.CacheHits
	dst.NegativeCacheHits += src.NegativeCacheHits
	dst.IndexHits += src.IndexHits
	dst.IndexMisses += src.IndexMisses
	dst.UniqueAppendVecs += src.UniqueAppendVecs
	dst.AppendVecChunks += src.AppendVecChunks
	dst.AppendVecAccounts += src.AppendVecAccounts
	dst.OpenFailures += src.OpenFailures
	dst.ReadFailures += src.ReadFailures
	dst.RetryAccounts += src.RetryAccounts
	dst.CommonCacheAdmissions += src.CommonCacheAdmissions
	dst.CommonCacheAdmissionsSkipped += src.CommonCacheAdmissionsSkipped
	dst.VoteCacheAdmissions += src.VoteCacheAdmissions
	dst.VoteCacheAdmissionsSkipped += src.VoteCacheAdmissionsSkipped
	dst.CachePublicationEpochRejects += src.CachePublicationEpochRejects
	dst.DecodedAccountObjects += src.DecodedAccountObjects
	dst.DecodedAccountBytes += src.DecodedAccountBytes
	dst.PlaceholderObjects += src.PlaceholderObjects
	dst.SysvarReads += src.SysvarReads
	dst.SysvarWorkingSetHits += src.SysvarWorkingSetHits
	dst.SysvarPendingFoldHits += src.SysvarPendingFoldHits
	dst.SysvarCacheHits += src.SysvarCacheHits
	dst.SysvarDurableReads += src.SysvarDurableReads
	dst.SysvarCachePublicationEpochRejects += src.SysvarCachePublicationEpochRejects
}

// TurbineIngress records per-slot pre-replay pipeline observations.
// It is written to replay_timings.jsonl without high-cardinality metric labels.
type TurbineIngress struct {
	ShredCollection      Timing
	CompletionQueueDelay Timing
	BlockDecode          Timing
	// Completion-only parse and outstanding-signature join/verification time.
	TransactionParse     Timing
	TransactionSigverify Timing
	ReplayAdmission      Timing
	// Summed completed prefetched component durations, including any discarded
	// optimistic prefix. Overlap reception; not CPU time or additive wall stages.
	// Early sigverify includes queueing.
	EarlyTransactionParse     Timing
	EarlyTransactionSigverify Timing
	// Completion wait for claimed background parsing/submission, outside BlockDecode.
	EarlyPreparationWait      Timing
	EarlyVerifiedTransactions uint64
	// FullToReady contains the completion stages above, excluding admission.
	FullToReady Timing
}

// VoteRewardDetails decomposes RewardCertificatePreflight and
// AlpenglowVoteRewards together. Certificate timers retain exact BLS verification;
// validator preparation measures only immutable epoch-material lookup/build work.
type VoteRewardDetails struct {
	ValidatorPreparation       Timing
	SkipCertificateValidation  Timing
	NotarCertificateValidation Timing
	FinalCertificateDecode     Timing
	FinalCertificateValidation Timing
	StatePreparation           Timing
	AccountMutation            Timing

	ValidatorCacheHits   uint64
	ValidatorCacheMisses uint64
	RewardValidators     uint64
	FinalSigners         uint64
	VoteAccountsUpdated  uint64
}

// TipPath accounts for a turbine block's vote-path latency, from the kernel
// receiving the shred that completed the block to the replay result reaching
// consensus. Every interval is measured in this process from wall-clock
// instants and the intervals are consecutive, so
//
//	FullToReplayed = FullToReady + WaitParentArrival + WaitParentReplay +
//	                 LoopUntilAdmitted + WaitUnclassified + AdmittedToReplay +
//	                 ReplayToHandoff + Unattributed
//
// with Unattributed holding whatever the instants could not place (a missing
// instant, or a clock step). ReceiveToFull lies before FullToReplayed.
//
// WaitParentArrival is the only interval set by the network: the block was
// ready but its parent's last shred had not yet arrived. Every other interval
// is Mithril's own work or queueing.
type TipPath struct {
	// ShredReceivedNanos is the kernel's receive time (Linux SO_TIMESTAMPNS,
	// unix nanoseconds) of the shred whose arrival completed the block; zero
	// when unknown (other platforms, recovered or repaired completions).
	ShredReceivedNanos int64
	// ReceiveToFull runs from that receive time to the block being
	// assembled full: socket queueing, shred parsing and signature checks,
	// FEC recovery and assembly.
	ReceiveToFull Timing
	// HandedOffNanos is when the replay result reached consensus (unix
	// nanoseconds), the end of FullToReplayed; votes in VoteEvents join to
	// it by slot.
	HandedOffNanos int64
	// LastShredToReplayed runs from the last shred to the replay result
	// reaching consensus: from its kernel receive time when known (then it
	// is ReceiveToFull + FullToReplayed), otherwise from full assembly.
	LastShredToReplayed Timing
	// FirstShredToReplayed runs from the slot's first accepted shred to the
	// same end: whether the block is ready sooner, however its shreds arrive.
	FirstShredToReplayed Timing
	// Where the block's data shreds came from: DataShreds in the block,
	// RepairedShreds delivered by repair, RecoveredShreds rebuilt from
	// coding shreds.
	DataShreds      int
	RepairedShreds  int
	RecoveredShreds int
	// TipLagSlots is how far the newest data shred slot this process had
	// received was ahead of this block at hand-off; ForkSwitch is set when
	// replay switched forks to reach this block.
	TipLagSlots uint64
	ForkSwitch  bool
	// FullToReady is block completion: decode and outstanding transaction
	// signature verification (TurbineIngress.FullToReady).
	FullToReady Timing
	// The wait from ready to the replay loop admitting the block, split by
	// what it waited on. WaitParentArrival: the parent's last shred had not
	// arrived. WaitParentReplay: the parent was replaying. LoopUntilAdmitted:
	// the rest, the loop finishing the parent's post-replay tail, running
	// this block's streamed execution, or other loop work. WaitUnclassified:
	// the parent's instants were unknown (first block, fork switch).
	WaitParentArrival Timing
	WaitParentReplay  Timing
	LoopUntilAdmitted Timing
	WaitUnclassified  Timing
	// AdmittedToReplay is setup between admission and SlotReplay's start.
	AdmittedToReplay Timing
	// ReplayToHandoff runs from SlotReplay's start to the result reaching
	// consensus, inside SlotReplay.
	ReplayToHandoff Timing
	Unattributed    Timing
}

// RuntimeInterference is Go runtime activity over one row's window, read from
// runtime/metrics. Pause and latency maxima are bucket upper bounds of the
// runtime's histograms, so they bound rather than equal the true values.
type RuntimeInterference struct {
	GCCycles uint64
	// GCPauseCPU is CPU time in stop-the-world GC phases summed over all Ps;
	// GCAssistCPU is mutator time spent assisting the GC.
	GCPauseCPU  Timing
	GCAssistCPU Timing
	// GCPauseMax bounds the longest stop-the-world GC pause in the window.
	GCPauseMax Timing
	// SchedLatencyMax bounds the longest wait of a runnable goroutine for a
	// thread; SchedLatencyOver1ms counts waits longer than 1 ms.
	SchedLatencyMax     Timing
	SchedLatencyOver1ms uint64
	// KernelShredDrops counts shred packets the kernel dropped because a
	// receive socket's buffer was full (Linux SO_RXQ_OVFL); zero elsewhere.
	KernelShredDrops uint64
	// Process context switches (involuntary: preempted by the kernel) and
	// page faults (major: needed disk I/O), from getrusage.
	InvoluntaryContextSwitches uint64
	VoluntaryContextSwitches   uint64
	MajorPageFaults            uint64
	MinorPageFaults            uint64
	// PressureCPU/IO/Memory are the host's pressure-stall time (Linux PSI
	// "some": at least one task stalled on the resource). They are
	// system-wide, not this process's; zero where PSI is unavailable.
	PressureCPU    Timing
	PressureIO     Timing
	PressureMemory Timing
}

// Stages a vote passes through on its way out.
const (
	// VoteQueued: signed, recorded in vote history and queued for broadcast.
	VoteQueued = "queued"
	// VoteFirstSend: the first peer's copy was handed to QUIC.
	VoteFirstSend = "first_send"
	// VoteFanoutDone: every connected peer's copy was sent or failed; Peers
	// counts the copies sent.
	VoteFanoutDone = "fanout_done"
)

// VoteEvent is one stage of one vote this node cast.
type VoteEvent struct {
	Slot    uint64
	Type    string
	Stage   string
	Peers   int   `json:",omitempty"`
	AtNanos int64 // unix nanoseconds
}

// voteEvents holds vote stages since the replay loop last drained them; it is
// bounded so a node whose replay loop is not writing rows cannot grow it.
var voteEvents struct {
	sync.Mutex
	pending []VoteEvent
	dropped uint64
}

const maxPendingVoteEvents = 512

// RecordVoteEvent notes one stage of a vote.
func RecordVoteEvent(slot uint64, voteType, stage string, peers int, at time.Time) {
	voteEvents.Lock()
	defer voteEvents.Unlock()
	if len(voteEvents.pending) >= maxPendingVoteEvents {
		copy(voteEvents.pending, voteEvents.pending[1:])
		voteEvents.pending = voteEvents.pending[:len(voteEvents.pending)-1]
		voteEvents.dropped++
	}
	voteEvents.pending = append(voteEvents.pending, VoteEvent{Slot: slot, Type: voteType, Stage: stage, Peers: peers, AtNanos: at.UnixNano()})
}

// DrainVoteEvents returns the vote stages since the last call, oldest first,
// and how many older ones were dropped because nobody drained them.
func DrainVoteEvents() ([]VoteEvent, uint64) {
	voteEvents.Lock()
	defer voteEvents.Unlock()
	out, dropped := voteEvents.pending, voteEvents.dropped
	voteEvents.pending, voteEvents.dropped = nil, 0
	return out, dropped
}

// StreamingExecution records execution that ran while a block's shreds were
// still arriving. Groups are the contiguous ready-batch sets executed per
// wake-up; Transactions counts what they executed. TxLoopBeforeFull is the
// group execution wall time that finished before the slot was fully
// assembled, i.e. the work hidden behind reception. OpenDelay runs from the
// header batch being decoded to the stream opening; the timeline fields and
// the OpenWait* timings below say what held the child (its parent's arrival,
// its parent's replay, or the loop itself). Discarded is 1 when a stream for
// this slot was thrown away and the block was executed whole; DiscardReason
// names why.
type StreamingExecution struct {
	// VerificationWait is wall time joining speculative verification groups,
	// including failed joins. It overlaps GroupJoinAssembly for successful
	// groups; it is neither crypto CPU time nor additional replay latency.
	VerificationWait Timing
	Opened           uint64
	Groups           uint64
	Transactions     uint64
	TxLoopBeforeFull Timing
	// TxLoopBeforeReplay is the execution wall time of every accepted group
	// except the finalize suffix: work that ran while the loop waited for the
	// block, before this block's SlotReplay interval began. Unlike
	// TxLoopBeforeFull it also counts groups that finished after the last
	// shred. SlotReplay + TxLoopBeforeReplay is BlockReplay.ReplayWork.
	TxLoopBeforeReplay Timing
	OpenDelay          Timing
	Discarded          uint64
	DiscardReason      string

	// Timeline: wall-clock unix nanoseconds of the events that bound the
	// stream's open, zero when unknown. They join with the parent's record
	// (ParentFullNanos is the parent's FullNanos) and with external captures.
	//
	//   HeaderReadyNanos     the child's header batch was decoded
	//   HeaderSeenNanos      the executor first handled that header (from its
	//                        wake-up, or recovered from the assembler after a
	//                        dropped wake-up, in which case ready is the
	//                        lookup instant and seen follows it at once)
	//   ParentFullNanos      the parent's last shred (0: parent was a skip or
	//                        not a turbine block)
	//   ParentAdmittedNanos  the source handed the parent to replay (its own
	//                        ancestors replayed, the emitter released it)
	//   ParentReplayedNanos  the parent's replay result reached consensus and
	//                        the frontier advanced to it (0: unknown, e.g. the
	//                        frontier was re-based by a fork switch)
	//   OpenedNanos          the stream's bank opened
	//   FirstGroupStartNanos the first executed group started
	//   WaitEnteredNanos     the loop first entered the replay wait after the
	//                        parent was replayed (0: unknown)
	//   FullNanos            this block's last shred
	//   FinalizeStartNanos   the complete block reached the stream
	HeaderReadyNanos     int64
	HeaderSeenNanos      int64
	ParentFullNanos      int64
	ParentAdmittedNanos  int64
	ParentReplayedNanos  int64
	WaitEnteredNanos     int64
	OpenedNanos          int64
	FirstGroupStartNanos int64
	FullNanos            int64
	FinalizeStartNanos   int64

	// OpenDelay decomposed into attributable waits (each zero when the
	// timeline cannot support it):
	//   OpenWaitParentArrival  header ready → parent's last shred: the child's
	//                          header was decoded before its parent was even
	//                          fully received (arrival timing; cause not established)
	//   OpenWaitParentReplay   parent's last shred (or header ready, whichever
	//                          is later) → parent replayed: the parent's own
	//                          post-full path held the child; split, when the
	//                          parent's admission is known, into
	//   OpenWaitParentPreAdmission  … → admission, including any streamed execution
	//   OpenWaitParentPostAdmission admission → replayed, including finalization
	//   OpenWaitLoop           max(parent replayed, header ready) → opened;
	//                          includes time before the header is handled
	//   OpenWaitPostReplay     loop start → first wait entry after the parent
	//   OpenWaitDispatch       max(wait entry, loop start) → opened
	// These are elapsed intervals, not CPU times. Subdivisions must not be
	// added to their aggregates. Unknown parent milestones limit attribution.
	OpenWaitParentArrival       Timing
	OpenWaitParentReplay        Timing
	OpenWaitParentPreAdmission  Timing
	OpenWaitParentPostAdmission Timing
	OpenWaitLoop                Timing
	OpenWaitPostReplay          Timing
	OpenWaitDispatch            Timing

	// Groups, from the executor's per-group bookkeeping (each group is the
	// contiguous set of decoded batches that was ready at one wake-up, or
	// the finalize suffix):
	//   GroupJoinAssembly          verification joins plus batch-slice assembly;
	//                              not pure cryptography or verifier queue time
	//   GroupJoinAssemblyAfterFull intersection of that interval with post-full
	//   GroupPreparation           identity binding and execution-copy creation
	//   GroupPreparationAfterFull  intersection of preparation with post-full
	//   TxLoopAfterFull          group/suffix execution after the last shred:
	//                            the execution FullToReplayed actually paid for
	//   GroupsStraddlingFull     groups that started before and finished after
	//   LargestGroupTransactions / LargestGroupBatches: the biggest group (a
	//                            late open turns the whole backlog into one);
	//                            Batches is 0 when that group was the suffix
	//   LastGroupEndNanos        when the last group (or suffix) finished
	GroupJoinAssembly          Timing
	GroupJoinAssemblyAfterFull Timing
	GroupPreparation           Timing
	GroupPreparationAfterFull  Timing
	TxLoopAfterFull            Timing
	GroupsStraddlingFull       uint64
	LargestGroupTransactions   uint64
	LargestGroupBatches        uint64
	LastGroupEndNanos          int64

	// NotOpenedReason is set when the block was executed whole without a
	// stream having opened for it: why the executor never opened one
	// ("header_not_seen", "declined:<eligibility>", "waiting_for_parent:…").
	// Empty when a stream opened (see Discarded for the ones thrown away).
	NotOpenedReason string
}

// Metrics for replaying a single block
type BlockReplay struct {
	ComputeUnitsConsumed uint64
	Transactions         uint64 // transactions in the block, votes included
	Slot                 uint64
	// LongestChainCU is the largest total consumed CU along any chain of
	// transactions that had to run one after another, in block order, because
	// of account conflicts (both use an account and at least one has it
	// writable; reads of the same account do not conflict). A failed
	// transaction counts what it consumed. LongestChainTransactions is the
	// number of transactions on that chain. It is the least CU that executes
	// serially however many workers there are, so ComputeUnitsConsumed divided
	// by LongestChainCU bounds the parallel speedup the block allows, and a
	// block that replays slowly for its size often has a long chain. Both are
	// zero when replay did not execute the block's transactions itself (a block
	// adopted from local production).
	//
	// The chain follows the writability Mithril schedules with: the message
	// header and the address-table lookups, as the dependency planner reads
	// them. It does not apply Agave's demotion of writable reserved keys and
	// program ids to read-only, so a block where that demotion matters shows a
	// longer chain here than Agave's lock rules would give.
	//
	// The measurement runs on its own goroutine beside the block's tail (fees,
	// rent, bank hash, commit). LongestChainMeasurement is how long that pass
	// took; it overlaps SlotReplay and is not part of any interval of the
	// replay loop. LongestChainWait is how long the loop waited for the pass
	// when it wrote this row: normally nothing, and part of LoopAfterReplay
	// when it is not.
	LongestChainCU           uint64
	LongestChainTransactions uint32
	LongestChainMeasurement  Timing
	LongestChainWait         Timing
	// CompletedUnixNano is when the block's SlotReplay ended (wall clock), so
	// a run's first block start and last block end are exact.
	CompletedUnixNano int64
	AccountLoader     AccountLoader
	TurbineIngress    TurbineIngress

	// RewardCertificatePreflight runs before consensus admission and bank replay,
	// outside SlotReplay, which starts after the candidate is admitted.
	RewardCertificatePreflight Timing

	// Replay-loop closure, so time outside SlotReplay cannot go unseen.
	// SinceLastRow is the wall time since the previous row was written. It is
	// this block's loop iteration plus the gap since the previous timestamp,
	// including row export and iterations that wrote no row. The iteration tiles
	// as LoopSourceWait (the source call, including any streaming callbacks) +
	// LoopBeforeReplay (setup, admission, switches and preflight) +
	// SlotReplay + LoopAfterReplay (consensus hand-off, promotion, logging and
	// stats before this row). Source-call time is not necessarily idle time.
	SinceLastRow     Timing
	LoopIteration    Timing
	LoopSourceWait   Timing
	LoopBeforeReplay Timing
	LoopAfterReplay  Timing
	// ReplayStages tiles bank execution by the replay watchdog's stages: each
	// stage change ends the previous stage, so the stages never overlap.
	// Whole-block execution reports ProcessBlockUnstaged, the part of
	// ProcessBlock before the first stage and after the last. For a streamed
	// block the stages also cover waiting for its shreds (streaming_wait).
	ReplayStages         map[string]Timing `json:",omitempty"`
	ProcessBlockUnstaged Timing

	// FoldOverlap is how much of this block's SlotReplay overlapped background
	// fold work, which competes for CPU, the index and the disk. Comparing blocks
	// with and without overlap measures that interference. UnrootedRetainedBytes
	// and UnrootedHeldSlots are the unfolded tail after this block; replay stops
	// admitting blocks when either reaches its cap.
	FoldOverlap           Timing
	UnrootedRetainedBytes uint64
	UnrootedHeldSlots     uint64

	// Exact slot wall-clock closure: SlotReplay equals the sum of the disjoint
	// PreprocessBlock, ProcessBlock, and PostProcessBlock intervals. The more
	// detailed timers below are nested diagnostics and must not be added to that
	// top-level sum.
	//
	// SlotReplay starts when replay takes the complete block. With streaming
	// execution most of a block near the tip has already executed while its
	// shreds arrived, so SlotReplay alone understates the block's execution
	// cost there. ReplayWork is SlotReplay plus that earlier streamed
	// execution (StreamingExecution.TxLoopBeforeReplay): the block's replay
	// work wherever it ran, equal to SlotReplay for a block replayed whole.
	// Use ReplayWork to compare live blocks with corpus replays or to report
	// execution cost; use SlotReplay for latency after the block is complete.
	ReplayWork                   Timing
	SlotReplay                   Timing
	PreprocessBlock              Timing
	ProcessBlock                 Timing
	TransactionExecutionPlan     Timing
	TransactionStatusValidation  Timing
	DependencyPlannerPreparation Timing
	LoadBlockAccounts            Timing
	SlotCtxSetup                 Timing
	// DependencyPlannerBuild is measured account-extraction plus graph/batch
	// construction work, independent of which planner route a block uses and
	// excluding goroutine scheduling delay. On the prepared route some or all
	// of it overlaps LoadBlockAccounts and it is therefore not a top-level
	// additive phase. DependencyPlannerWait is the residual join nested within
	// TxLoop. DependencyPlannerDispatch runs from a ready plan until its final
	// transaction wave is enqueued, excluding the final wave's execution, and
	// is also nested within TxLoop.
	DependencyPlannerBuild          Timing
	DependencyPlannerWait           Timing
	DependencyPlannerDispatch       Timing
	DependencyPlannerPrepared       uint64
	DependencyPlannerFallback       uint64
	TxLoop                          Timing
	Reward                          Timing
	Rent                            Timing
	RunIncinerator                  Timing
	AlpenglowFooterClock            Timing
	AlpenglowVoteRewards            Timing
	VoteRewardDetails               VoteRewardDetails
	CompileWritableAndModifiedAccts Timing
	ReusedVotePublicationAccounts   uint64 `json:",omitempty"`
	ReusedVotePublicationBytes      uint64 `json:",omitempty"`
	EnsureParentAccountsForModified Timing
	// BlockUpdateAccounts is synchronous critical-path work: rooted-tail
	// buffering (including its callback) or legacy store enqueue. It excludes
	// legacy asynchronous disk completion.
	BlockUpdateAccounts     Timing
	TransactionStatusCommit Timing
	// Preparation overlaps execution and is not additive with replay wall time.
	// PreparationWait is the residual join nested within TransactionStatusCommit.
	TransactionStatusPreparation     Timing
	TransactionStatusPreparationWait Timing
	SignatureVerificationJoin        Timing
	AccountsDeltaHash                Timing
	LtHashDedupe                     Timing
	LtHashWorkerCompute              Timing
	LtHashPartialReduce              Timing
	BankHashFinalize                 Timing
	BankHash                         Timing
	AlpenglowFooterVerification      Timing
	// PostProcessBlock is caller-side state publication and replay
	// bookkeeping after ProcessBlock returns. TransactionStatusView,
	// ChainTipUpdate, and ResumeContext are nested sub-phases; logging, summary
	// generation, and metric I/O are deliberately excluded.
	PostProcessBlock      Timing
	TransactionStatusView Timing
	ChainTipUpdate        Timing
	ResumeContext         Timing

	// FullToReplayed is the vote-path latency Mithril controls: wall time from
	// the last shred of a turbine block being assembled (the assembler's fullAt)
	// to the replay result being handed to consensus. Absent for blocks that
	// did not arrive as shreds. It is the number streaming execution reduces.
	FullToReplayed Timing
	// TipPath divides FullToReplayed into consecutive intervals and adds the
	// time before the last shred was assembled; zero for blocks that did not
	// arrive as shreds.
	TipPath TipPath
	// RuntimeInterference is Go runtime activity since the previous row,
	// the same window as SinceLastRow.
	RuntimeInterference RuntimeInterference
	// VoteEvents lists the stages this node's votes reached since the
	// previous row, for any slot (a block's own vote usually lands in the
	// next row); VoteEventsDropped counts older ones lost because rows were
	// not being written.
	VoteEvents        []VoteEvent `json:",omitempty"`
	VoteEventsDropped uint64      `json:",omitempty"`
	// StreamingExecution summarizes any execution that overlapped shred
	// reception for this block; all zero when the block was executed whole.
	StreamingExecution StreamingExecution

	LtHashInputAccounts     uint64
	LtHashUniqueAccounts    uint64
	LtHashUnchangedAccounts uint64
	LtHashCreatedAccounts   uint64
	LtHashDeletedAccounts   uint64
	LtHashOldDataBytes      uint64
	LtHashNewDataBytes      uint64
	// LtHashUnchangedDataBytes is the data of modified accounts whose new
	// value hashes like their parent's, so they contribute no delta.
	LtHashUnchangedDataBytes uint64

	// Tx-level latencies summed for all the txs in a block.
	InstructionsAndAccountMetasFromTx  Timing
	ComputeBudgetExecutionInstructions Timing
	AccountsFromTx                     Timing
	PreBalanceDivergenceCheck          Timing
	CalcAndDeductFees                  Timing
	ReadRentSysvar                     Timing
	PreTxRentStates                    Timing
	IxLoop                             Timing
	PostTxRentStates                   Timing
	PostBalanceDivergenceCheck         Timing
	// TxUpdateAccounts is the inclusive successful-transaction publication
	// total. The TxPublish* fields below are nested children and must not be
	// added to it. TouchedAccountState intentionally covers the complete scan,
	// zero-lamport cleanup, MemAccounts.SetAccount, and RecordModifiedAcct loop:
	// separating those calls requires observer-costly per-account clocks.
	TxUpdateAccounts                 Timing
	TxPublishRecordWritableAcct      Timing
	TxPublishTouchedAccountState     Timing
	TxPublishStakeVoteBookkeeping    Timing
	TxPublicationTouchedAccounts     uint64
	TxPublicationTouchedAccountBytes uint64

	// TxFailedUpdateAccounts is the inclusive publication total for failed
	// transactions that still charge the payer and may advance a durable nonce.
	// Preparation, payer, and nonce timers are nested children.
	TxFailedUpdateAccounts         Timing
	TxFailedPublicationPreparation Timing
	TxFailedPayerPublication       Timing
	TxFailedNoncePublication       Timing

	// Sigverify is summed asynchronous worker time. It overlaps other wall-clock
	// phases; only SignatureVerificationJoin above is a disjoint blocking phase.
	Sigverify Timing

	// Ix-level latencies summed across all the instructions in a block.
	GetNextIxCtx                            Timing
	NextIxCtxConfigure                      Timing
	IxPush                                  Timing
	IxPop                                   Timing
	ExecIxResolveNativeProgram              Timing
	ExecIxNativeProgramSystem               Timing
	ExecIxNativeProgramStake                Timing
	ExecIxNativeProgramVote                 Timing
	ExecIxNativeProgramComputeBudget        Timing
	ExecIxNativeProgramBpfLoader2           Timing
	ExecIxNativeProgramBpfLoaderDeprecated  Timing
	ExecIxNativeProgramBpfLoaderUpgradeable Timing
	ExecIxNativeProgramZkElgamalProof       Timing
	ExecIxNativeProgramEd25519Precompile    Timing
	ExecIxNativeProgramSecp256kPrecompile   Timing
	FixupInstructionsSysvarAccount          Timing
	InstructionAccountsFromAccountMetas     Timing

	// BPF Loader
	SbpfInterpreterNew               Timing
	SbpfInterpreterRun               Timing
	AddProgramToCache                Timing
	GetProgramAccount                Timing
	GetProgramDataCached             Timing
	GetProgramDataUncachedAccountsDb Timing
	GetProgramDataUncachedAccounts   Timing
	GetProgramDataUncachedMarshal    Timing
}

var GlobalBlockReplay = BlockReplay{}

// Counter is a monotonic atomic counter for events. Operations are
// lock-free; use it for high-frequency increments where Timing's
// nanosecond accumulator is unnecessary.
type Counter struct {
	value uint64
}

func (c *Counter) Inc() {
	atomic.AddUint64(&c.value, 1)
}

func (c *Counter) Get() uint64 {
	return atomic.LoadUint64(&c.value)
}

// Simulate tracks RPC simulateTransaction handler events. Counters are
// surfaced through the standard metrics endpoint; latency uses the same
// Timing type as block replay so dashboards can reuse existing rendering.
type Simulate struct {
	TotalCalls         Counter
	SanitizeFailures   Counter
	AddressLookupFails Counter
	NonceFallbackHits  Counter
	Errors             Counter
	Successes          Counter
	HandlerLatency     Timing
}

var GlobalSimulate = Simulate{}
