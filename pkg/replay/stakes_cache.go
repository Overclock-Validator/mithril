package replay

import (
	"context"
	"fmt"
	"maps"
	"math"
	"os"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

const stakesCacheShards = 64

var verifyEpochStakesCache = os.Getenv("MITHRIL_VERIFY_STAKES_CACHE") == "1"

// cachedStakeEntry holds one live delegated stake account in 56 pointer-free
// bytes. The data length fits in 32 bits under Solana's 10 MiB account limit.
type cachedStakeEntry struct {
	StakeLamports      uint64
	ActivationEpoch    uint64
	DeactivationEpoch  uint64
	WarmupCooldownBits uint64 // math.Float64bits(WarmupCooldownRate)
	CreditsObserved    uint64
	AccountLamports    uint64
	VoterIdx           uint32
	DataLen            uint32
}

type stakePendingDelta struct {
	present bool
	entry   cachedStakeEntry
}

// StakesCache is an Agave/Firedancer-style fork-aware in-memory cache of all
// live delegated stake accounts (Owner == StakeProgram, Lamports > 0, Status ==
// StakeStateV2StatusStake).
//
// Lifecycle and safety invariants:
//   - At startup, StartHydration populates durable shards in a background
//     goroutine from AccountsDB using the cache-bypassing bulk scanner.
//   - Unrooted replay slots record deltas only into pending[slot], never
//     touching the durable shards while hydration is in flight.
//   - Before the first fold commits to AccountsDB, the promoter waits for
//     hydration to complete so durable AccountsDB remains frozen at the startup
//     root slot for the entire hydration scan.
//   - CommitThrough(through) folds pending[slot <= through] into durable shards
//     in ascending slot order once a fold is durable.
//   - DropFrom(fromSlot) discards pending[slot >= fromSlot] on fork unwinds.
//   - At epoch boundaries, SnapshotShards returns 64 cache-friendly slices for
//     parallel Pass 1, Pass 2, and partitioned reward calculation with zero
//     AccountsDB I/O.
type StakesCache struct {
	cancel      context.CancelFunc
	hydrateDone chan struct{}
	hydrateErr  error
	broken      atomic.Bool

	voterMu    sync.RWMutex
	voters     []solana.PublicKey
	voterIndex map[solana.PublicKey]uint32

	// mu guards shards after hydration completes.
	mu     sync.RWMutex
	shards [stakesCacheShards]map[solana.PublicKey]cachedStakeEntry

	// pendingMu guards pending (unrooted per-slot deltas). Separate from mu so
	// RecordSlot never contends with background hydration.
	pendingMu sync.Mutex
	pending   map[uint64]map[solana.PublicKey]stakePendingDelta
}

func newStakesCache() *StakesCache {
	c := &StakesCache{
		hydrateDone: make(chan struct{}),
		voterIndex:  make(map[solana.PublicKey]uint32, 4096),
		pending:     make(map[uint64]map[solana.PublicKey]stakePendingDelta),
	}
	for i := range c.shards {
		c.shards[i] = make(map[solana.PublicKey]cachedStakeEntry)
	}
	return c
}

// newReadyStakesCache creates a StakesCache with hydration already complete
// (primarily for tests constructing state directly).
func newReadyStakesCache() *StakesCache {
	c := newStakesCache()
	close(c.hydrateDone)
	return c
}

func stakesShardIndex(pk solana.PublicKey) int {
	return int(pk[0] >> 2)
}

func (c *StakesCache) internVoter(voter solana.PublicKey) uint32 {
	c.voterMu.RLock()
	idx, ok := c.voterIndex[voter]
	c.voterMu.RUnlock()
	if ok {
		return idx
	}
	c.voterMu.Lock()
	defer c.voterMu.Unlock()
	if idx, ok = c.voterIndex[voter]; ok {
		return idx
	}
	idx = uint32(len(c.voters))
	c.voters = append(c.voters, voter)
	c.voterIndex[voter] = idx
	return idx
}

func (c *StakesCache) votersSnapshot() []solana.PublicKey {
	c.voterMu.RLock()
	out := make([]solana.PublicKey, len(c.voters))
	copy(out, c.voters)
	c.voterMu.RUnlock()
	return out
}

func (c *StakesCache) encodeEntry(del *sealevel.Delegation, creditsObserved, lamports, dataLen uint64) cachedStakeEntry {
	return cachedStakeEntry{
		StakeLamports:      del.StakeLamports,
		ActivationEpoch:    del.ActivationEpoch,
		DeactivationEpoch:  del.DeactivationEpoch,
		WarmupCooldownBits: math.Float64bits(del.WarmupCooldownRate),
		CreditsObserved:    creditsObserved,
		AccountLamports:    lamports,
		VoterIdx:           c.internVoter(del.VoterPubkey),
		DataLen:            uint32(dataLen),
	}
}

func decodeCachedStakeEntry(pk solana.PublicKey, e cachedStakeEntry, voters []solana.PublicKey) rewards.StakeDelegationRecord {
	return rewards.StakeDelegationRecord{
		Pubkey: pk,
		Delegation: sealevel.Delegation{
			VoterPubkey:        voters[e.VoterIdx],
			StakeLamports:      e.StakeLamports,
			ActivationEpoch:    e.ActivationEpoch,
			DeactivationEpoch:  e.DeactivationEpoch,
			WarmupCooldownRate: math.Float64frombits(e.WarmupCooldownBits),
		},
		CreditsObserved: e.CreditsObserved,
		AccountLamports: e.AccountLamports,
		DataLen:         uint64(e.DataLen),
	}
}

// StartStakesCacheHydration begins populating a StakesCache from durable
// AccountsDB in the background. Callers MUST wait via WaitHydrated() before
// committing any fold to AccountsDB and MUST call Close() before closing
// AccountsDB on shutdown.
func StartStakesCacheHydration(parent context.Context, acctsDb *accountsdb.AccountsDb) *StakesCache {
	c := newStakesCache()
	if acctsDb == nil {
		c.broken.Store(true)
		c.hydrateErr = fmt.Errorf("stakes cache: nil AccountsDb")
		close(c.hydrateDone)
		return c
	}
	ctx, cancel := context.WithCancel(parent)
	c.cancel = cancel

	go func() {
		defer close(c.hydrateDone)
		start := time.Now()
		var shardLocks [stakesCacheShards]sync.Mutex

		count, err := global.StreamStakeAccountsWithMeta(ctx, acctsDb, 0,
			func(pk solana.PublicKey, del *sealevel.Delegation, creditsObs, lamports, dataLen uint64) {
				entry := c.encodeEntry(del, creditsObs, lamports, dataLen)
				s := stakesShardIndex(pk)
				shardLocks[s].Lock()
				c.shards[s][pk] = entry
				shardLocks[s].Unlock()
			})
		if err != nil {
			c.hydrateErr = err
			c.broken.Store(true)
			if ctx.Err() == nil {
				mlog.Log.Warnf("stakes cache: hydration failed (will fall back to DB scan at epoch boundary): %v", err)
			}
			return
		}
		c.voterMu.RLock()
		voterCount := len(c.voters)
		c.voterMu.RUnlock()
		mlog.Log.Infof("stakes cache: hydrated %d delegated stakes (%d vote accounts) in %s",
			count, voterCount, time.Since(start).Round(time.Millisecond))
	}()
	return c
}

// WaitHydrated blocks until background hydration finishes. Returns nil when
// durable shards are ready for use.
func (c *StakesCache) WaitHydrated() error {
	if c == nil {
		return fmt.Errorf("stakes cache is nil")
	}
	return c.waitHydrated(context.Background())
}

func (c *StakesCache) waitHydrated(ctx context.Context) error {
	select {
	case <-c.hydrateDone:
		return c.hydrateErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close cancels any in-flight hydration and waits for its goroutine to exit so
// AccountsDB can be safely closed on shutdown.
func (c *StakesCache) Close() {
	if c == nil {
		return
	}
	if c.cancel != nil {
		c.cancel()
	}
	<-c.hydrateDone
}

// RecordSlot records all stake delegation creations, updates, and removals
// (closures, de-delegations, owner reassignments) performed by slot into
// pending[slot]. Safe to call concurrently with background hydration.
func (c *StakesCache) RecordSlot(slot uint64, slotCtx *sealevel.SlotCtx, modified []*accounts.Account) {
	if c == nil || c.broken.Load() {
		return
	}

	var slotDeltas map[solana.PublicKey]stakePendingDelta
	seen := make(map[solana.PublicKey]struct{}, len(modified))
	record := func(pk solana.PublicKey, delta stakePendingDelta) {
		if slotDeltas == nil {
			slotDeltas = make(map[solana.PublicKey]stakePendingDelta, 8)
		}
		slotDeltas[pk] = delta
	}

	// Iterate newest-first so if a key appears multiple times in modified, the
	// slot's final write wins (matching WorkingSet and BankHash semantics).
	for i := len(modified) - 1; i >= 0; i-- {
		acct := modified[i]
		if acct == nil {
			continue
		}
		pk := acct.Key
		// Mark the final image before any filter. A final non-stake image
		// must suppress earlier stake writes even for a non-stake parent.
		if _, dup := seen[pk]; dup {
			continue
		}
		seen[pk] = struct{}{}

		isStakeOwner := acct.Owner == a.StakeProgramAddr
		if !isStakeOwner {
			// A non-stake-owned write can only remove a cached stake if its
			// pre-slot parent was owned by StakeProgram (or parent is unknown).
			if slotCtx != nil && slotCtx.ParentAccts != nil {
				parent, err := slotCtx.GetParentAccount(pk)
				// A zero-lamport placeholder does not prove the old owner.
				if err == nil && parent != nil && parent.Lamports > 0 && parent.Owner != a.StakeProgramAddr {
					continue
				}
			}
		}

		if isStakeOwner && acct.Lamports > 0 {
			del, credits, isStake, err := sealevel.UnmarshalStakeDelegation(acct.Data)
			if err == nil && isStake {
				record(pk, stakePendingDelta{
					present: true,
					entry:   c.encodeEntry(&del, credits, acct.Lamports, uint64(len(acct.Data))),
				})
				continue
			}
		}
		record(pk, stakePendingDelta{present: false})
	}

	c.pendingMu.Lock()
	if len(slotDeltas) > 0 {
		c.pending[slot] = slotDeltas
	} else {
		delete(c.pending, slot)
	}
	c.pendingMu.Unlock()
}

// CommitThrough folds pending deltas for all slots <= through into the durable
// shards in ascending slot order once those slots have been durably folded.
func (c *StakesCache) CommitThrough(through uint64) {
	if c == nil || c.broken.Load() {
		return
	}
	if err := c.WaitHydrated(); err != nil {
		return
	}

	// Use the same lock order as SnapshotShards. Pending changes must
	// remain visible until the committed shard images replace them.
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pendingMu.Lock()
	var slots []uint64
	for slot := range c.pending {
		if slot <= through {
			slots = append(slots, slot)
		}
	}
	if len(slots) == 0 {
		c.pendingMu.Unlock()
		return
	}
	slices.Sort(slots)
	toApply := make([]map[solana.PublicKey]stakePendingDelta, len(slots))
	for i, slot := range slots {
		toApply[i] = c.pending[slot]
		delete(c.pending, slot)
	}
	c.pendingMu.Unlock()

	for _, deltas := range toApply {
		for pk, d := range deltas {
			s := stakesShardIndex(pk)
			if d.present {
				c.shards[s][pk] = d.entry
			} else {
				delete(c.shards[s], pk)
			}
		}
	}
}

// DropFrom discards pending deltas for all unwound slots >= fromSlot.
func (c *StakesCache) DropFrom(fromSlot uint64) {
	if c == nil {
		return
	}
	c.pendingMu.Lock()
	for slot := range c.pending {
		if slot >= fromSlot {
			delete(c.pending, slot)
		}
	}
	c.pendingMu.Unlock()
}

// SnapshotShards materializes the coherent delegated-stake state as of
// throughSlot (durable shards overlaid by pending slots <= throughSlot) into 64
// flat, pointer-free slices suitable for lock-free parallel scanning and reward
// calculation.
func (c *StakesCache) SnapshotShards(throughSlot uint64) ([][]rewards.StakeDelegationRecord, error) {
	if c == nil {
		return nil, fmt.Errorf("stakes cache is nil")
	}
	if err := c.WaitHydrated(); err != nil {
		return nil, err
	}
	if c.broken.Load() {
		return nil, fmt.Errorf("stakes cache is unavailable")
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	// Collect any unrooted pending overrides <= throughSlot into per-shard maps.
	var overrides [stakesCacheShards]map[solana.PublicKey]stakePendingDelta
	c.pendingMu.Lock()
	var pendingSlots []uint64
	for slot := range c.pending {
		if slot <= throughSlot {
			pendingSlots = append(pendingSlots, slot)
		}
	}
	if len(pendingSlots) > 0 {
		slices.Sort(pendingSlots)
		for _, slot := range pendingSlots {
			for pk, delta := range c.pending[slot] {
				s := stakesShardIndex(pk)
				if overrides[s] == nil {
					overrides[s] = make(map[solana.PublicKey]stakePendingDelta)
				}
				overrides[s][pk] = delta
			}
		}
	}
	c.pendingMu.Unlock()

	voters := c.votersSnapshot()
	out := make([][]rewards.StakeDelegationRecord, stakesCacheShards)

	workers := min(stakesCacheShards, max(1, runtime.GOMAXPROCS(0)))
	var nextShard atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				s := int(nextShard.Add(1) - 1)
				if s >= stakesCacheShards {
					return
				}
				base := c.shards[s]
				ov := overrides[s]
				slice := make([]rewards.StakeDelegationRecord, 0, len(base)+len(ov))
				if len(ov) == 0 {
					for pk, entry := range base {
						slice = append(slice, decodeCachedStakeEntry(pk, entry, voters))
					}
				} else {
					for pk, entry := range base {
						if d, overridden := ov[pk]; overridden {
							if d.present {
								slice = append(slice, decodeCachedStakeEntry(pk, d.entry, voters))
							}
							continue
						}
						slice = append(slice, decodeCachedStakeEntry(pk, entry, voters))
					}
					for pk, d := range ov {
						if !d.present {
							continue
						}
						if _, existed := base[pk]; !existed {
							slice = append(slice, decodeCachedStakeEntry(pk, d.entry, voters))
						}
					}
				}
				out[s] = slice
			}
		}()
	}
	wg.Wait()
	return out, nil
}

// scanStakesFromShards runs both epoch-boundary stake aggregation passes in
// parallel across pre-sharded in-memory delegation slices with zero mutexes and
// zero disk I/O.
func scanStakesFromShards(
	shards [][]rewards.StakeDelegationRecord,
	targetEpoch uint64,
	newEpoch uint64,
	stakeHistory *sealevel.SysvarStakeHistory,
	epochSchedule *sealevel.SysvarEpochSchedule,
	f *features.Features,
) *BoundaryStakeScanResult {
	activation := sealevel.NewStakeActivationParams(f, newWarmupCooldownRateEpoch(epochSchedule, f))
	workers := max(1, runtime.GOMAXPROCS(0))
	if len(shards) > 0 && workers > len(shards) {
		workers = len(shards)
	}

	// ==================== PASS 1: targetEpoch stake history + raw vote stakes ====================
	type pass1Local struct {
		shEffective                uint64
		shActivating               uint64
		shDeactivating             uint64
		voteAcctStakes             map[solana.PublicKey]uint64
		rewardEpochEffectiveStakes map[solana.PublicKey]uint64
	}
	p1Locals := make([]pass1Local, workers)
	var nextShard atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			local := pass1Local{
				voteAcctStakes:             make(map[solana.PublicKey]uint64, 2048),
				rewardEpochEffectiveStakes: make(map[solana.PublicKey]uint64, 2048),
			}
			for {
				idx := int(nextShard.Add(1) - 1)
				if idx >= len(shards) {
					break
				}
				shard := shards[idx]
				for i := range shard {
					d := &shard[i].Delegation
					if d.StakeLamports > 0 {
						entry := activation.Status(d, targetEpoch, stakeHistory)
						local.shEffective += entry.Effective
						local.shActivating += entry.Activating
						local.shDeactivating += entry.Deactivating
						if entry.Effective > 0 {
							local.rewardEpochEffectiveStakes[d.VoterPubkey] += entry.Effective
						}
					}
					local.voteAcctStakes[d.VoterPubkey] += d.StakeLamports
				}
			}
			p1Locals[workerID] = local
		}(w)
	}
	wg.Wait()

	var shEffective, shActivating, shDeactivating uint64
	voteAcctStakes := make(map[solana.PublicKey]uint64, 2048)
	rewardEpochEffectiveStakes := make(map[solana.PublicKey]uint64, 2048)
	for w := range workers {
		shEffective += p1Locals[w].shEffective
		shActivating += p1Locals[w].shActivating
		shDeactivating += p1Locals[w].shDeactivating
		for pk, stake := range p1Locals[w].voteAcctStakes {
			voteAcctStakes[pk] += stake
		}
		for pk, stake := range p1Locals[w].rewardEpochEffectiveStakes {
			rewardEpochEffectiveStakes[pk] += stake
		}
	}

	// Match Agave's calculate_activated_stake: append completed targetEpoch
	// before computing newEpoch effective weights. Leave parent history intact.
	newStakeHistory := append(sealevel.SysvarStakeHistory(nil), (*stakeHistory)...)
	newStakeHistory.Update(targetEpoch, sealevel.StakeHistoryEntry{
		Effective:    shEffective,
		Activating:   shActivating,
		Deactivating: shDeactivating,
	})

	// ==================== PASS 2: newEpoch effective stakes ====================
	type pass2Local struct {
		effectiveStakes     map[solana.PublicKey]uint64
		totalEffectiveStake uint64
	}
	p2Locals := make([]pass2Local, workers)
	nextShard.Store(0)
	wg.Add(workers)
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			local := pass2Local{
				effectiveStakes: make(map[solana.PublicKey]uint64, 2048),
			}
			for {
				idx := int(nextShard.Add(1) - 1)
				if idx >= len(shards) {
					break
				}
				shard := shards[idx]
				for i := range shard {
					d := &shard[i].Delegation
					eff := activation.Status(d, newEpoch, &newStakeHistory).Effective
					if eff > 0 {
						local.effectiveStakes[d.VoterPubkey] += eff
						local.totalEffectiveStake += eff
					}
				}
			}
			p2Locals[workerID] = local
		}(w)
	}
	wg.Wait()

	effectiveStakes := make(map[solana.PublicKey]uint64, len(voteAcctStakes))
	var totalEffectiveStake uint64
	for w := range workers {
		totalEffectiveStake += p2Locals[w].totalEffectiveStake
		for pk, stake := range p2Locals[w].effectiveStakes {
			effectiveStakes[pk] += stake
		}
	}

	return &BoundaryStakeScanResult{
		StakeHistoryEffective:      shEffective,
		StakeHistoryActivating:     shActivating,
		StakeHistoryDeactivating:   shDeactivating,
		VoteAcctStakes:             voteAcctStakes,
		EffectiveStakes:            effectiveStakes,
		RewardEpochEffectiveStakes: rewardEpochEffectiveStakes,
		TotalEffectiveStake:        totalEffectiveStake,
	}
}

// collectShardsFromDB reads all delegated stake accounts from AccountsDB via
// the cache-bypassing bulk scanner into 64 in-memory shards. Used as the
// fallback when StakesCache is unavailable and for shadow verification.
func collectShardsFromDB(acctsDb *accountsdb.AccountsDb, slot uint64) ([][]rewards.StakeDelegationRecord, error) {
	return collectStakeShards(context.Background(), acctsDb, nil, slot)
}

// collectStakeShards is collectShardsFromDB for a bank whose newest account
// versions may still be in unfolded.
func collectStakeShards(ctx context.Context, acctsDb *accountsdb.AccountsDb, unfolded global.UnfoldedAccounts, slot uint64) ([][]rewards.StakeDelegationRecord, error) {
	shards := make([][]rewards.StakeDelegationRecord, stakesCacheShards)
	var locks [stakesCacheShards]sync.Mutex
	_, err := global.StreamStakeAccountsFrom(ctx, acctsDb, unfolded, slot,
		func(pk solana.PublicKey, delegation *sealevel.Delegation, creditsObs, lamports, dataLen uint64) {
			rec := rewards.StakeDelegationRecord{
				Pubkey:          pk,
				Delegation:      *delegation,
				CreditsObserved: creditsObs,
				AccountLamports: lamports,
				DataLen:         dataLen,
			}
			s := stakesShardIndex(pk)
			locks[s].Lock()
			shards[s] = append(shards[s], rec)
			locks[s].Unlock()
		})
	if err != nil {
		return nil, err
	}
	return shards, nil
}

// diffBoundaryStakeScanResult returns a diagnostic description when two
// BoundaryStakeScanResults differ, or "" when they are identical.
func diffBoundaryStakeScanResult(got, want *BoundaryStakeScanResult) string {
	if got.StakeHistoryEffective != want.StakeHistoryEffective ||
		got.StakeHistoryActivating != want.StakeHistoryActivating ||
		got.StakeHistoryDeactivating != want.StakeHistoryDeactivating {
		return fmt.Sprintf("stake history mismatch: cache=(%d,%d,%d) db=(%d,%d,%d)",
			got.StakeHistoryEffective, got.StakeHistoryActivating, got.StakeHistoryDeactivating,
			want.StakeHistoryEffective, want.StakeHistoryActivating, want.StakeHistoryDeactivating)
	}
	if got.TotalEffectiveStake != want.TotalEffectiveStake {
		return fmt.Sprintf("total effective stake mismatch: cache=%d db=%d", got.TotalEffectiveStake, want.TotalEffectiveStake)
	}
	if !maps.Equal(got.VoteAcctStakes, want.VoteAcctStakes) {
		return fmt.Sprintf("VoteAcctStakes mismatch: cache=%d entries db=%d entries", len(got.VoteAcctStakes), len(want.VoteAcctStakes))
	}
	if !maps.Equal(got.EffectiveStakes, want.EffectiveStakes) {
		return fmt.Sprintf("EffectiveStakes mismatch: cache=%d entries db=%d entries", len(got.EffectiveStakes), len(want.EffectiveStakes))
	}
	if !maps.Equal(got.RewardEpochEffectiveStakes, want.RewardEpochEffectiveStakes) {
		return fmt.Sprintf("RewardEpochEffectiveStakes mismatch: cache=%d entries db=%d entries", len(got.RewardEpochEffectiveStakes), len(want.RewardEpochEffectiveStakes))
	}
	return ""
}

// verifyStakeRecords checks every reward input, even when stake totals match.
// Shard iteration order is arbitrary. Bound scratch memory to one shard.
func verifyStakeRecords(got, want [][]rewards.StakeDelegationRecord) error {
	if len(got) != stakesCacheShards || len(want) != stakesCacheShards {
		return fmt.Errorf("invalid stake shard count: cache=%d db=%d", len(got), len(want))
	}
	for i, shard := range want {
		if len(got[i]) != len(shard) {
			return fmt.Errorf("shard %d length mismatch: cache=%d db=%d", i, len(got[i]), len(shard))
		}
		byKey := make(map[solana.PublicKey]int, len(shard))
		for j := range shard {
			key := shard[j].Pubkey
			if _, dup := byKey[key]; dup || stakesShardIndex(key) != i {
				return fmt.Errorf("duplicate or misplaced indexed stake %s", key)
			}
			byKey[key] = j
		}
		for _, rec := range got[i] {
			j, ok := byKey[rec.Pubkey]
			if !ok {
				return fmt.Errorf("unexpected or repeated cached stake %s", rec.Pubkey)
			}
			delete(byKey, rec.Pubkey)
			expected := shard[j]
			if rec.AccountLamports != expected.AccountLamports || rec.DataLen != expected.DataLen {
				return fmt.Errorf("balance or data length mismatch for stake %s", rec.Pubkey)
			}
			d, e := rec.Delegation, expected.Delegation
			if d.VoterPubkey != e.VoterPubkey || d.StakeLamports != e.StakeLamports ||
				d.ActivationEpoch != e.ActivationEpoch || d.DeactivationEpoch != e.DeactivationEpoch ||
				math.Float64bits(d.WarmupCooldownRate) != math.Float64bits(e.WarmupCooldownRate) ||
				rec.CreditsObserved != expected.CreditsObserved {
				return fmt.Errorf("delegation or credits mismatch for stake %s", rec.Pubkey)
			}
		}
	}
	return nil
}
