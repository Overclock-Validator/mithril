package replay

import (
	"bytes"
	"errors"
	"os"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/rewardcerts"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

var voteRewardPrecomputeEnabled = os.Getenv("MITHRIL_VOTE_REWARD_PRECOMPUTE") != "0"

// cachedAlpenglowMigrationEpoch stores migrationEpoch+1 once observed on the
// first Alpenglow block so background precomputation at SetReplayEmitHook
// (before block.Features is attached) knows the exact migration epoch.
// applyVoteAccountUpdates always verifies job.migrationEpoch == u.migrationEpoch.
var cachedAlpenglowMigrationEpoch atomic.Uint64

type precomputedVoteItem struct {
	key          solana.PublicKey
	acct         *accounts.Account
	published    *accounts.Account
	parent       *accounts.Account
	leaderReward uint64
	written      bool
	hasLtDelta   bool
	// skipped means parent read failed or was not a live vote account; replay
	// still checks live state in case a same-slot tx created/modified it.
	skipped bool
}

type voteRewardPrecomputeJob struct {
	slot                  uint64
	parentSlot            uint64
	tailVersion           uint64
	skipRaw               []byte
	notarRaw              []byte
	finalCertRaw          []byte
	shredVersion          uint16
	producerTimeNanos     int64
	currentEpoch          uint64
	migrationEpoch        uint64
	inflation             EpochInflationState
	totalStake            uint64
	rewardSlot            uint64
	rewardSlotTimestampNs int64
	finalSlot             uint64
	finalSlotTimestampNs  int64
	// The verifier material (validator set, stakes) each side was decoded and
	// computed with; nil for a side without certificates.
	rewardMaterial       *voteRewardVerifierMaterial
	finalMaterial        *voteRewardVerifierMaterial
	leaderVote           solana.PublicKey
	rewardValidatorCount int
	finalSignerCount     int
	leaderInUnion        bool

	done chan struct{}
	// Set before done closes.
	ok                bool
	items             []precomputedVoteItem
	leaderRewardAccum uint64
	baseLtDelta       lthash.LtHash
	hasBaseLtDelta    bool
	// Prebuilt in the background goroutine so the clean hit path swaps maps in
	// O(1) instead of inserting 650+ entries synchronously on the replay thread.
	parentKeys             [][32]byte
	parentAccts            []*accounts.Account
	modKeys                []solana.PublicKey
	versions               votePublicationVersions
	prehashedVotePublished map[*accounts.Account]*accounts.Account
	prehashedSkip          map[*accounts.Account]struct{}
	writtenCount           int
}

// One speculative job per replay attempt. A footer that arrives while a job
// is running can always use the ordinary verified foreground path.
type voteRewardPrecomputeState struct {
	mu      sync.Mutex
	closed  bool
	active  <-chan struct{}
	pending *voteRewardPrecomputeJob
}

func (s *voteRewardPrecomputeState) close() {
	s.mu.Lock()
	s.closed = true
	s.pending = nil
	active := s.active
	s.mu.Unlock()
	if active != nil {
		<-active
	}
}

// offerVoteRewardPrecompute starts background vote-account cloning, VoteState4
// reward mutation, and fused 1-pass LtHash computation as soon as a block with
// footer certs is emitted or admitted and its parent is already in tail.
func offerVoteRewardPrecompute(blk *b.Block, tail *unrootedTail, epochSchedule *sealevel.SysvarEpochSchedule) {
	if !voteRewardPrecomputeEnabled || blk == nil || blk.IsSkipped || !blk.HasAlpenglowFooter || tail == nil || epochSchedule == nil {
		return
	}
	parentSlot := blk.ParentSlot
	if parentSlot == 0 {
		parentSlot = blk.SourceParentSlot
	}
	producerTimeNanos, ok, err := alpenglowFooterProducerTimeNanos(blk)
	if err != nil || !ok {
		return
	}
	offerVoteRewardPrecomputeFromFooter(
		blk.Slot, parentSlot, blk.AlpenglowShredVersion, producerTimeNanos,
		blk.SkipRewardCert, blk.NotarRewardCert, blk.BlockFinalCert,
		tail, epochSchedule,
	)
}

// offerVoteRewardPrecomputeFromFooter triggers background vote-reward
// precomputation directly from footer decode (entry_prefetch or decodeBlock),
// ahead of signature verification and block emission.
func offerVoteRewardPrecomputeFromFooter(
	slot, parentSlot uint64,
	shredVersion uint16,
	producerTimeNanos int64,
	skipRaw, notarRaw, finalCertRaw []byte,
	tail *unrootedTail,
	epochSchedule *sealevel.SysvarEpochSchedule,
) {
	if !voteRewardPrecomputeEnabled || slot == 0 || parentSlot == 0 || producerTimeNanos <= 0 || tail == nil || epochSchedule == nil {
		return
	}
	if len(skipRaw) == 0 && len(notarRaw) == 0 && len(finalCertRaw) == 0 {
		return
	}
	// Mirror applyVoteRewardsWithVersions: only vote-credit updates use the
	// migration epoch. Final-cert-only updates leave it zero in both paths.
	var migrationEpoch uint64
	if len(skipRaw) > 0 || len(notarRaw) > 0 {
		migPlus1 := cachedAlpenglowMigrationEpoch.Load()
		if migPlus1 == 0 {
			return
		}
		migrationEpoch = migPlus1 - 1
	}

	tip, tailVer := tail.StateVersion()
	if tip == 0 || tip != parentSlot {
		return
	}

	state := tail.votePrecompute
	if state == nil {
		return
	}
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.closed {
		return
	}
	if state.active != nil {
		select {
		case <-state.active:
		default:
			return
		}
	}
	// Dedupe a completed job still awaiting consumption.
	if prev := state.pending; prev != nil &&
		prev.slot == slot &&
		prev.tailVersion == tailVer &&
		prev.shredVersion == shredVersion &&
		prev.producerTimeNanos == producerTimeNanos &&
		bytes.Equal(prev.skipRaw, skipRaw) &&
		bytes.Equal(prev.notarRaw, notarRaw) &&
		bytes.Equal(prev.finalCertRaw, finalCertRaw) {
		return
	}

	job := &voteRewardPrecomputeJob{
		slot:              slot,
		parentSlot:        parentSlot,
		tailVersion:       tailVer,
		skipRaw:           bytes.Clone(skipRaw),
		notarRaw:          bytes.Clone(notarRaw),
		finalCertRaw:      bytes.Clone(finalCertRaw),
		shredVersion:      shredVersion,
		producerTimeNanos: producerTimeNanos,
		currentEpoch:      epochSchedule.GetEpoch(slot),
		migrationEpoch:    migrationEpoch,
		done:              make(chan struct{}),
	}
	state.pending = job
	state.active = job.done
	go runVoteRewardPrecompute(job, tail, epochSchedule)
}

func (s *voteRewardPrecomputeState) take(slot uint64) *voteRewardPrecomputeJob {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	job := s.pending
	if job == nil || job.slot != slot {
		return nil
	}
	s.pending = nil
	return job
}

func runVoteRewardPrecompute(job *voteRewardPrecomputeJob, tail *unrootedTail, epochSchedule *sealevel.SysvarEpochSchedule) {
	defer close(job.done)

	var rewardValidators map[solana.PublicKey]struct{}
	var rewardEpochStakes map[solana.PublicKey]uint64
	if len(job.skipRaw) > 0 || len(job.notarRaw) > 0 {
		rewardSlot, ok := rewardcerts.RewardSlotForLeader(job.slot)
		if !ok {
			return
		}
		rewardEpoch := epochSchedule.GetEpoch(rewardSlot)
		material, err := loadVoteRewardVerifierMaterial(rewardEpoch, job.shredVersion, nil)
		if err != nil {
			return
		}
		// Speculatively decode participating reward validators without waiting
		// for BLS verification so vote-account mutation and fused LtHash run
		// concurrently with RewardCertPreflight. applyVoteRewardsWithVersions
		// still enforces full BLS verification before consuming this job.
		job.rewardMaterial = material
		validatorSet, ok := material.verifier.ValidatorSetForEpoch(rewardEpoch)
		if !ok {
			return
		}
		validated, err := rewardcerts.DecodeRewardValidatorsUnverified(job.slot, job.skipRaw, job.notarRaw, validatorSet)
		if err != nil {
			return
		}
		if validated != nil {
			rewardValidators = validated.Validators
			job.rewardSlot = validated.RewardSlot
		}

		// Bail early if tail already changed (e.g. unwind or next slot).
		if _, curVer := tail.StateVersion(); curVer != job.tailVersion {
			return
		}
		inflAcct, err := tail.GetAccountShared(job.slot, VoteRewardAccountAddr())
		if err != nil || inflAcct == nil {
			return
		}
		inflState, err := decodeEpochInflationAccountFromAcct(inflAcct, job.parentSlot)
		if err != nil {
			return
		}
		job.inflation, err = voteRewardInflationState(inflState, job.currentEpoch, rewardEpoch)
		if err != nil {
			return
		}
		rewardEpochStakes = material.snapshot.Stakes
		job.totalStake = material.snapshot.TotalStake
		if job.totalStake == 0 {
			for _, st := range rewardEpochStakes {
				job.totalStake += st
			}
		}
		_, scheduledVote, ok := global.LeaderForSlotWithVoteAccount(job.slot)
		if !ok {
			return
		}
		job.leaderVote = scheduledVote
		if len(rewardValidators) > 0 {
			job.rewardSlotTimestampNs = calcSlotTimestampNanos(job.rewardSlot, job.slot, job.producerTimeNanos)
		}
	}

	var finalSigners map[solana.PublicKey]struct{}
	if len(job.finalCertRaw) > 0 {
		fc, err := rewardcerts.DecodeFinalCertificate(job.finalCertRaw)
		if err != nil {
			return
		}
		finalEpoch := epochSchedule.GetEpoch(fc.Slot)
		material, err := loadVoteRewardVerifierMaterial(finalEpoch, job.shredVersion, nil)
		if err != nil {
			return
		}
		job.finalMaterial = material
		validatorSet, ok := material.verifier.ValidatorSetForEpoch(finalEpoch)
		if !ok {
			return
		}
		validatedFinal, err := rewardcerts.DecodeBlockFinalSignersUnverified(fc, validatorSet)
		if err != nil {
			return
		}
		if validatedFinal != nil {
			finalSigners = validatedFinal.Signers
			job.finalSlot = validatedFinal.FinalSlot
			if len(finalSigners) > 0 {
				job.finalSlotTimestampNs = calcSlotTimestampNanos(job.finalSlot, job.slot, job.producerTimeNanos)
			}
		}
	}

	precomputeVoteAccounts(job, tail, rewardValidators, finalSigners, rewardEpochStakes)
}

func precomputeVoteAccounts(job *voteRewardPrecomputeJob, tail *unrootedTail, rewardValidators, finalSigners map[solana.PublicKey]struct{}, rewardEpochStakes map[solana.PublicKey]uint64) {
	if len(rewardValidators) == 0 && len(finalSigners) == 0 {
		return
	}
	if _, curVer := tail.StateVersion(); curVer != job.tailVersion {
		return
	}

	job.rewardValidatorCount = len(rewardValidators)
	job.finalSignerCount = len(finalSigners)
	union := unionVotePubkeys(rewardValidators, finalSigners)
	votePubkeys := make([]solana.PublicKey, 0, len(union))
	for pk := range union {
		if pk == job.leaderVote {
			job.leaderInUnion = true
			continue // leader vote stacks leaderRewardAccum at finalize time
		}
		votePubkeys = append(votePubkeys, pk)
	}
	if len(votePubkeys) == 0 {
		return
	}

	items := make([]precomputedVoteItem, len(votePubkeys))
	workers := 1
	if len(votePubkeys) >= 2*voteAccountsPerWorker {
		workers = min(runtime.GOMAXPROCS(0), maxVoteAccountWorkers, len(votePubkeys)/voteAccountsPerWorker)
	}
	type preChunk struct {
		leaderReward uint64
		ltDelta      lthash.LtHash
		hasLtDelta   bool
	}
	chunks := make([]preChunk, workers)
	claim := voteAccountClaim
	if claim <= 0 || workers == 1 {
		claim = (len(votePubkeys) + workers - 1) / workers
	}
	fuseLtHash := voteFusedLtHashMode != voteLtHashModeOff
	var claimed atomic.Int64
	var jobFailed atomic.Bool

	runWorker := func(w int) {
		ch := &chunks[w]
		var hasher lthash.AccountHasher
		for {
			if _, curVer := tail.StateVersion(); curVer != job.tailVersion {
				return
			}
			end := int(claimed.Add(int64(claim)))
			start := end - claim
			if start >= len(votePubkeys) {
				return
			}
			for i := start; i < min(end, len(votePubkeys)); i++ {
				pk := votePubkeys[i]
				shared, err := tail.GetAccountShared(job.slot, pk)
				if err != nil && !errors.Is(err, accountsdb.ErrNoAccount) {
					// Not a missing account: leave the block to the normal path,
					// which reads again.
					jobFailed.Store(true)
					return
				}
				if err != nil || shared == nil || !isLiveVoteAccount(shared) {
					items[i] = precomputedVoteItem{key: pk, skipped: true}
					continue
				}
				acct := shared.Clone()
				parentHeader := *shared
				_, inReward := rewardValidators[pk]
				_, inFinal := finalSigners[pk]
				var itemLeader uint64
				var applied bool
				if inReward && inFinal {
					applied, err = applyVoteRewardAndFinalCertToAccount(
						acct, job.rewardSlot, job.rewardSlotTimestampNs, job.finalSlot, job.finalSlotTimestampNs,
						job.currentEpoch, job.migrationEpoch, job.inflation, job.totalStake,
						rewardEpochStakes[pk], &itemLeader,
					)
				} else if inReward {
					applied, err = applyVoteRewardToAccount(
						acct, job.rewardSlot, job.rewardSlotTimestampNs,
						job.currentEpoch, job.migrationEpoch, job.inflation, job.totalStake,
						rewardEpochStakes[pk], &itemLeader,
					)
				} else if inFinal {
					err = applyFinalCertToAccount(acct, job.finalSlot, job.finalSlotTimestampNs)
					applied = err == nil
				}
				if err != nil {
					// Foreground mutation can accumulate a leader reward before a
					// serialization error. Let it handle the entire job.
					jobFailed.Store(true)
					return
				}
				if !applied {
					items[i] = precomputedVoteItem{key: pk, skipped: true}
					continue
				}
				acct.Data = acct.Data[:len(acct.Data):len(acct.Data)]
				pubHeader := *acct
				published := &pubHeader
				ch.leaderReward += itemLeader
				item := precomputedVoteItem{
					key:          pk,
					acct:         acct,
					published:    published,
					parent:       &parentHeader,
					leaderReward: itemLeader,
					written:      true,
				}
				if fuseLtHash {
					var oldHash, newHash lthash.LtHash
					if shared.Lamports > 0 {
						var hit bool
						oldHash, hit = voteLtCache.lookup(voteFusedLtHashMode, pk, shared, &hasher)
						if !hit {
							hasher.HashInto(&oldHash, shared)
						}
					}
					if published.Lamports > 0 {
						hasher.HashInto(&newHash, published)
						voteLtCache.store(voteFusedLtHashMode, pk, published, &newHash)
					}
					ch.ltDelta.Add(&newHash)
					ch.ltDelta.Sub(&oldHash)
					ch.hasLtDelta = true
					item.hasLtDelta = true
				}
				items[i] = item
			}
		}
	}

	if workers == 1 {
		runWorker(0)
	} else {
		var wg sync.WaitGroup
		for w := 1; w < workers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				runWorker(w)
			}(w)
		}
		runWorker(0)
		wg.Wait()
	}

	if jobFailed.Load() {
		return
	}
	if _, curVer := tail.StateVersion(); curVer != job.tailVersion {
		return
	}
	for i := range chunks {
		job.leaderRewardAccum += chunks[i].leaderReward
		if chunks[i].hasLtDelta {
			job.baseLtDelta.Add(&chunks[i].ltDelta)
			job.hasBaseLtDelta = true
		}
	}

	job.items = items
	job.buildFastInstallTables()
	if _, curVer := tail.StateVersion(); curVer != job.tailVersion {
		return
	}
	job.ok = true
}

func (job *voteRewardPrecomputeJob) buildFastInstallTables() {
	items := job.items
	parentKeys := make([][32]byte, 0, len(items))
	parentAccts := make([]*accounts.Account, 0, len(items))
	modKeys := make([]solana.PublicKey, 0, len(items))
	versions := make(votePublicationVersions, len(items)+1)
	var prePub map[*accounts.Account]*accounts.Account
	var preSkip map[*accounts.Account]struct{}
	if job.hasBaseLtDelta {
		prePub = make(map[*accounts.Account]*accounts.Account, len(items))
		preSkip = make(map[*accounts.Account]struct{}, len(items))
	}
	writtenCount := 0
	for i := range items {
		item := &items[i]
		if !item.written {
			continue
		}
		writtenCount++
		if item.parent != nil {
			parentKeys = append(parentKeys, [32]byte(item.key))
			parentAccts = append(parentAccts, item.parent)
		}
		modKeys = append(modKeys, item.key)
		versions[item.key] = item.acct
		if job.hasBaseLtDelta && item.hasLtDelta && item.published != nil {
			prePub[item.acct] = item.published
			preSkip[item.published] = struct{}{}
		}
	}
	job.parentKeys = parentKeys
	job.parentAccts = parentAccts
	job.modKeys = modKeys
	job.versions = versions
	job.prehashedVotePublished = prePub
	job.prehashedSkip = preSkip
	job.writtenCount = writtenCount
}

func (job *voteRewardPrecomputeJob) matches(u *voteAccountUpdate, tailVer uint64) bool {
	if job == nil || !job.ok || job.tailVersion != tailVer {
		return false
	}
	if job.slot != u.slot ||
		job.rewardSlot != u.rewardSlot ||
		job.rewardSlotTimestampNs != u.rewardSlotTimestampNs ||
		job.finalSlot != u.finalSlot ||
		job.finalSlotTimestampNs != u.finalSlotTimestampNs ||
		job.currentEpoch != u.currentEpoch ||
		job.migrationEpoch != u.migrationEpoch ||
		job.inflation != u.inflation ||
		job.totalStake != u.totalStake ||
		job.leaderVote != u.leaderVote ||
		job.rewardMaterial != u.rewardMaterial ||
		job.finalMaterial != u.finalMaterial ||
		job.rewardValidatorCount != len(u.rewardValidators) ||
		job.finalSignerCount != len(u.finalSigners) {
		return false
	}
	if !bytes.Equal(job.skipRaw, u.skipRaw) ||
		!bytes.Equal(job.notarRaw, u.notarRaw) ||
		!bytes.Equal(job.finalCertRaw, u.finalCertRaw) {
		return false
	}
	return true
}

// tryApplyPrecomputedVoteAccountUpdates consumes a matching background
// voteRewardPrecomputeJob if available, installing all untouched vote accounts
// in parallel and recomputing only leaderVote and any rare same-slot-modified
// vote accounts synchronously.
func tryApplyPrecomputedVoteAccountUpdates(
	slotCtx *sealevel.SlotCtx,
	u *voteAccountUpdate,
	fuseLtHash bool,
	updateVoteAccount func(solana.PublicKey, *uint64, int, *lthash.AccountHasher, *lthash.LtHash) (*creditedVoteAccount, error),
) (uint64, int, bool, error, bool) {
	if !slotCtx.Replay || slotCtx.PrivateReplay || !voteRewardPrecomputeEnabled || u.versions == nil {
		return 0, 0, false, nil, false
	}
	tail, ok := slotCtx.UnrootedRead.(*unrootedTail)
	if !ok || tail == nil {
		return 0, 0, false, nil, false
	}
	ov, ok := slotCtx.Accounts.(*accounts.OverlayAccounts)
	if !ok || ov == nil {
		return 0, 0, false, nil, false
	}
	job := tail.votePrecompute.take(u.slot)
	if job == nil {
		return 0, 0, false, nil, false
	}
	<-job.done
	_, tailVer := tail.StateVersion()
	if !job.matches(u, tailVer) {
		return 0, 0, false, nil, false
	}

	items := job.items
	leaderRewardAccum := job.leaderRewardAccum

	// Single parallel pass: atomically install clean precomputed accounts via
	// SetAccountIfAbsent (1 shard lock per vote account) and collect any rare
	// vote account already modified by a same-slot transaction into dirty.
	workers := min(8, runtime.GOMAXPROCS(0))
	if len(items) < 64 || workers < 2 {
		workers = 1
	}
	workerDirty := make([][]int, workers)
	installRange := func(w, start, end int) {
		var localDirty []int
		for i := start; i < end; i++ {
			item := &items[i]
			if item.written {
				if !ov.SetAccountIfAbsent([32]byte(item.key), item.acct) {
					localDirty = append(localDirty, i)
				}
			} else if ov.DeltaVersion([32]byte(item.key)) != nil {
				localDirty = append(localDirty, i)
			}
		}
		workerDirty[w] = localDirty
	}
	if workers == 1 {
		installRange(0, 0, len(items))
	} else {
		chunk := (len(items) + workers - 1) / workers
		var wg sync.WaitGroup
		for w := 1; w < workers; w++ {
			s := w * chunk
			if s >= len(items) {
				break
			}
			e := min(len(items), s+chunk)
			wg.Add(1)
			go func(w, s, e int) {
				defer wg.Done()
				installRange(w, s, e)
			}(w, s, e)
		}
		installRange(0, 0, min(len(items), chunk))
		wg.Wait()
	}

	var dirty []int
	for _, d := range workerDirty {
		if len(d) > 0 {
			dirty = append(dirty, d...)
		}
	}

	recordParents := slotCtx.ParentAccts != nil && slotCtx.Features != nil && slotCtx.Features.IsActive(features.AccountsLtHash)
	parentMem, parentIsMem := slotCtx.ParentAccts.(accounts.MemAccounts)

	// Clean fast path (~99%+ of live slots): zero per-account map building on
	// the critical path; swap prebuilt maps in O(1) and overlap parent-image
	// recording with modified-account recording.
	if len(dirty) == 0 && job.versions != nil {
		useBaseDelta := fuseLtHash && job.hasBaseLtDelta
		if useBaseDelta {
			if slotCtx.PrehashedVotePublished == nil {
				slotCtx.PrehashedVotePublished = job.prehashedVotePublished
			} else {
				for k, v := range job.prehashedVotePublished {
					slotCtx.PrehashedVotePublished[k] = v
				}
			}
			if slotCtx.PrehashedSkip == nil {
				slotCtx.PrehashedSkip = job.prehashedSkip
			} else {
				for k, v := range job.prehashedSkip {
					slotCtx.PrehashedSkip[k] = v
				}
			}
			if slotCtx.PrehashedBaseDelta == nil {
				slotCtx.PrehashedBaseDelta = new(lthash.LtHash)
			}
			slotCtx.PrehashedBaseDelta.Add(&job.baseLtDelta)
		}
		if *u.versions == nil || len(*u.versions) == 0 {
			*u.versions = job.versions
		} else {
			for k, v := range job.versions {
				(*u.versions)[k] = v
			}
		}

		var batchWG sync.WaitGroup
		if recordParents && len(job.parentKeys) > 0 {
			if parentIsMem {
				batchWG.Add(1)
				go func() {
					defer batchWG.Done()
					parentMem.SetAccountsIfMissing(job.parentKeys, job.parentAccts)
				}()
			} else {
				for i := range job.parentKeys {
					recordParentImage(slotCtx, solana.PublicKey(job.parentKeys[i]), job.parentAccts[i])
				}
			}
		}
		if len(job.modKeys) > 0 {
			batchWG.Add(1)
			go func() {
				defer batchWG.Done()
				slotCtx.RecordModifiedAcctsBatch(job.modKeys)
			}()
		}

		// Handle leaderVote concurrently while parent/mod batches run, then wait
		// before recording leaderVote into ParentAccts / ModifiedAccts.
		var leaderCredited *creditedVoteAccount
		var leaderErr error
		if job.leaderInUnion {
			leaderCredited, leaderErr = updateVoteAccount(u.leaderVote, &leaderRewardAccum, -1, nil, nil)
		}
		batchWG.Wait()
		if leaderErr != nil {
			return 0, 0, false, leaderErr, true
		}

		voteAccountsUpdated := job.writtenCount
		leaderUpdatedInUnion := false
		if leaderCredited != nil {
			if leaderCredited.parent != nil && recordParents {
				recordParentImage(slotCtx, u.leaderVote, leaderCredited.parent)
			}
			slotCtx.RecordModifiedAcct(u.leaderVote)
			voteAccountsUpdated++
			leaderUpdatedInUnion = true
			if acct, gerr := slotCtx.GetAccountShared(u.leaderVote); gerr == nil && acct != nil {
				(*u.versions)[u.leaderVote] = acct
			}
		}
		return leaderRewardAccum, voteAccountsUpdated, leaderUpdatedInUnion, nil, true
	}

	// Dirty fallback path (rare same-slot tx modified one or more vote accounts).
	dirtyAffectedBaseDelta := false
	dirtySet := make([]bool, len(items))
	for _, idx := range dirty {
		dirtySet[idx] = true
		item := &items[idx]
		if item.written {
			leaderRewardAccum -= item.leaderReward
			if item.hasLtDelta {
				dirtyAffectedBaseDelta = true
			}
		}
	}

	var batchParentKeys [][32]byte
	var batchParentAccts []*accounts.Account
	if recordParents && parentIsMem {
		batchParentKeys = make([][32]byte, 0, len(items)+1)
		batchParentAccts = make([]*accounts.Account, 0, len(items)+1)
	}
	modKeys := make([]solana.PublicKey, 0, len(items)+1)
	if *u.versions == nil {
		*u.versions = make(votePublicationVersions, len(items)+1)
	}

	useBaseDelta := fuseLtHash && job.hasBaseLtDelta && !dirtyAffectedBaseDelta
	if useBaseDelta {
		if slotCtx.PrehashedVotePublished == nil {
			slotCtx.PrehashedVotePublished = make(map[*accounts.Account]*accounts.Account, len(items))
		}
		if slotCtx.PrehashedSkip == nil {
			slotCtx.PrehashedSkip = make(map[*accounts.Account]struct{}, len(items))
		}
	}

	voteAccountsUpdated := 0
	for i := range items {
		if dirtySet[i] {
			continue
		}
		item := &items[i]
		if !item.written {
			continue
		}
		if item.parent != nil && recordParents {
			if parentIsMem {
				batchParentKeys = append(batchParentKeys, [32]byte(item.key))
				batchParentAccts = append(batchParentAccts, item.parent)
			} else {
				recordParentImage(slotCtx, item.key, item.parent)
			}
		}
		modKeys = append(modKeys, item.key)
		(*u.versions)[item.key] = item.acct
		voteAccountsUpdated++
		if useBaseDelta && item.hasLtDelta && item.published != nil {
			slotCtx.PrehashedVotePublished[item.acct] = item.published
			slotCtx.PrehashedSkip[item.published] = struct{}{}
		}
	}

	for _, idx := range dirty {
		pk := items[idx].key
		credited, err := updateVoteAccount(pk, &leaderRewardAccum, -1, nil, nil)
		if err != nil {
			return 0, 0, false, err, true
		}
		if credited != nil {
			if credited.parent != nil && recordParents {
				if parentIsMem {
					batchParentKeys = append(batchParentKeys, [32]byte(pk))
					batchParentAccts = append(batchParentAccts, credited.parent)
				} else {
					recordParentImage(slotCtx, pk, credited.parent)
				}
			}
			modKeys = append(modKeys, pk)
			voteAccountsUpdated++
			if acct, gerr := slotCtx.GetAccountShared(pk); gerr == nil && acct != nil {
				(*u.versions)[pk] = acct
			}
		}
	}

	leaderUpdatedInUnion := false
	if job.leaderInUnion {
		credited, err := updateVoteAccount(u.leaderVote, &leaderRewardAccum, -1, nil, nil)
		if err != nil {
			return 0, 0, false, err, true
		}
		if credited != nil {
			if credited.parent != nil && recordParents {
				if parentIsMem {
					batchParentKeys = append(batchParentKeys, [32]byte(u.leaderVote))
					batchParentAccts = append(batchParentAccts, credited.parent)
				} else {
					recordParentImage(slotCtx, u.leaderVote, credited.parent)
				}
			}
			modKeys = append(modKeys, u.leaderVote)
			voteAccountsUpdated++
			leaderUpdatedInUnion = true
			if acct, gerr := slotCtx.GetAccountShared(u.leaderVote); gerr == nil && acct != nil {
				(*u.versions)[u.leaderVote] = acct
			}
		}
	}

	if len(batchParentKeys) > 0 {
		parentMem.SetAccountsIfMissing(batchParentKeys, batchParentAccts)
	}
	slotCtx.RecordModifiedAcctsBatch(modKeys)
	if useBaseDelta {
		if slotCtx.PrehashedBaseDelta == nil {
			slotCtx.PrehashedBaseDelta = new(lthash.LtHash)
		}
		slotCtx.PrehashedBaseDelta.Add(&job.baseLtDelta)
	}
	return leaderRewardAccum, voteAccountsUpdated, leaderUpdatedInUnion, nil, true
}
