package accountsdb

import (
	"math"
	"sync"
	"unsafe"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/spinlock"
	"github.com/cespare/xxhash/v2"
	"github.com/gagliardetto/solana-go"
)

const commonTierShards = 64
const commonTierWays = 4
const commonEmptySlotBytes = uint64(unsafe.Sizeof(commonTierHeader{}))
const commonSmallSlotBytes = uint64(unsafe.Sizeof(commonTierSmall{}))

// No pointers in either slot array: retained small accounts do not contribute
// per-account pointers to the GC scan set. Gets return owned copies; eviction
// and refresh cannot mutate an account already handed to a caller.
type commonTierHeader struct {
	key                                      solana.PublicKey
	owner                                    [32]byte
	slot, lamports, rent                     uint64
	length                                   uint16
	used, recent, executable, dummy, nilData bool
}
type commonTierSmall struct {
	commonTierHeader
	data [200]byte
}
type commonTierShard struct {
	mu                   sync.Mutex
	emptyUsed, smallUsed uint64
	empty                []commonTierHeader
	small                []commonTierSmall
	activity             [4]uint64 // empty/small lookup hits, then capacity replacements
	activitySaturated    bool
	smallCopyBytes       uint64 // payload bytes delivered by small-tier hits; MaxUint64 is unknown
}
type commonAccountCache struct {
	large          *WeightedCache[solana.PublicKey, *accounts.Account]
	enabled        bool
	recordActivity bool
	shards         [commonTierShards]commonTierShard
	// Immutable capacities avoid scanning the fixed tiers for monitoring.
	budgetBytes, emptyCapacity, smallCapacity uint64
}

func newCommonAccountCache(budget uint64, enabled bool) *commonAccountCache {
	return newCommonAccountCacheWithActivity(budget, enabled, false)
}

func newCommonAccountCacheWithActivity(budget uint64, enabled, recordActivity bool) *commonAccountCache {
	budget = max(budget, 1) // Match WeightedCache's effective minimum budget.
	c := &commonAccountCache{enabled: enabled, budgetBytes: budget, recordActivity: recordActivity}
	if !enabled || budget < 1<<20 {
		c.enabled = false
		c.large = newWeightedCache(budget, func(_ solana.PublicKey, a *accounts.Account) uint32 { return commonAccountCacheCost(a) }, recordActivity)
		return c
	}
	// Split the existing budget, never add a second independent full budget.
	// Measured on mainnet catch-up: every empty account read fits in about
	// 6 MiB and small-account reuse stops improving near 32-64 MiB, while the
	// large tier keeps gaining up to ~1 GiB. Give the small tiers fixed caps
	// (a modest share of a small budget, so large program-data accounts still
	// fit the large tier and its per-entry admission ceiling) and the large
	// tier the rest.
	emptyShare, smallShare := min(budget/8, 16<<20), min(budget/4, 64<<20)

	emptyN := int(emptyShare/commonTierShards/commonEmptySlotBytes/commonTierWays) * commonTierWays
	smallN := int(smallShare/commonTierShards/commonSmallSlotBytes/commonTierWays) * commonTierWays
	c.emptyCapacity = uint64(emptyN) * commonTierShards
	c.smallCapacity = uint64(smallN) * commonTierShards
	for i := range c.shards {
		c.shards[i].empty = make([]commonTierHeader, emptyN)
		c.shards[i].small = make([]commonTierSmall, smallN)
	}
	c.large = newWeightedCache(budget-emptyShare-smallShare, func(_ solana.PublicKey, a *accounts.Account) uint32 { return commonAccountCacheCost(a) }, recordActivity)
	return c
}
func (c *commonAccountCache) locate(k solana.PublicKey) (*commonTierShard, uint64) {
	h := xxhash.Sum64(k[:])
	return &c.shards[h%commonTierShards], h / commonTierShards
}
func tierStart(hash uint64, n int) int { return int(hash%uint64(n/commonTierWays)) * commonTierWays }
func tierHeader(k solana.PublicKey, a *accounts.Account) commonTierHeader {
	return commonTierHeader{key: k, owner: a.Owner, slot: a.Slot, lamports: a.Lamports, rent: a.RentEpoch, length: uint16(len(a.Data)), used: true, recent: true, executable: a.Executable, dummy: a.IsDummy, nilData: a.Data == nil}
}
func (h *commonTierHeader) account(data []byte) *accounts.Account {
	a := &accounts.Account{Key: h.key, Owner: h.owner, Slot: h.slot, Lamports: h.lamports, RentEpoch: h.rent, Executable: h.executable, IsDummy: h.dummy}
	if !h.nilData {
		a.Data = make([]byte, int(h.length))
		copy(a.Data, data)
	}
	return a
}
func (s *commonTierShard) remove(k solana.PublicKey, hash uint64) {
	start := tierStart(hash, len(s.empty))
	for i := start; i < start+commonTierWays; i++ {
		if s.empty[i].used && s.empty[i].key == k {
			s.empty[i].used = false
			s.emptyUsed--
		}
	}
	start = tierStart(hash, len(s.small))
	for i := start; i < start+commonTierWays; i++ {
		if s.small[i].used && s.small[i].key == k {
			s.small[i].used = false
			s.smallUsed--
		}
	}
}
func (c *commonAccountCache) Get(k solana.PublicKey) (a *accounts.Account, ok bool) {
	if !c.enabled {
		return c.large.Get(k)
	}
	s, h := c.locate(k)
	// Copy a tier hit out under the lock and allocate the returned account
	// after releasing it: allocation can stall in GC assist, and every other
	// worker reading this shard would park behind it. The large tier is read
	// under the lock so a concurrent Set's migration is never seen half done.
	var hit commonTierHeader
	var data [200]byte
	spinlock.Lock(&s.mu)
	start := tierStart(h, len(s.empty))
	for i := start; i < start+commonTierWays; i++ {
		e := &s.empty[i]
		if e.used && e.key == k {
			e.recent = true
			if c.recordActivity {
				s.recordActivity(0)
			}
			hit = *e
			s.mu.Unlock()
			return hit.account(nil), true
		}
	}
	start = tierStart(h, len(s.small))
	for i := start; i < start+commonTierWays; i++ {
		e := &s.small[i]
		if e.used && e.key == k {
			e.recent = true
			if c.recordActivity {
				s.recordActivity(1)
				s.smallCopyBytes += min(math.MaxUint64-s.smallCopyBytes, uint64(e.length))
			}
			hit = e.commonTierHeader
			copy(data[:hit.length], e.data[:])
			s.mu.Unlock()
			return hit.account(data[:]), true
		}
	}
	a, ok = c.large.Get(k)
	s.mu.Unlock()
	return a, ok
}
func (c *commonAccountCache) Has(k solana.PublicKey) bool {
	if !c.enabled {
		return c.large.Has(k)
	}
	s, h := c.locate(k)
	s.mu.Lock()
	defer s.mu.Unlock()
	start := tierStart(h, len(s.empty))
	for i := start; i < start+commonTierWays; i++ {
		if s.empty[i].used && s.empty[i].key == k {
			return true
		}
	}
	start = tierStart(h, len(s.small))
	for i := start; i < start+commonTierWays; i++ {
		if s.small[i].used && s.small[i].key == k {
			return true
		}
	}
	return c.large.Has(k)
}
func (c *commonAccountCache) Set(k solana.PublicKey, a *accounts.Account) (ok bool) {
	if !c.enabled {
		return c.large.Set(k, a)
	}
	s, h := c.locate(k)
	s.mu.Lock()
	defer s.mu.Unlock()
	// Serialize migration across tiers; a rejected refresh must also evict old data.
	s.remove(k, h)
	c.large.Delete(k)
	if a == nil || len(a.Data) > 200 || a.Key != k {
		return c.large.Set(k, a)
	}
	if len(a.Data) == 0 {
		start := tierStart(h, len(s.empty))
		chosen := start
		for i := start; i < start+commonTierWays; i++ {
			if !s.empty[i].used {
				chosen = i
				goto emptyFound
			}
		}
		for pass := 0; pass < 2; pass++ {
			for i := start; i < start+commonTierWays; i++ {
				e := &s.empty[i]
				if !e.used || !e.recent {
					chosen = i
					goto emptyFound
				}
				e.recent = false
			}
		}
	emptyFound:
		if c.recordActivity && s.empty[chosen].used {
			s.recordActivity(2)
		}
		if !s.empty[chosen].used {
			s.emptyUsed++
		}
		s.empty[chosen] = tierHeader(k, a)
		return true
	}
	start := tierStart(h, len(s.small))
	chosen := start
	for i := start; i < start+commonTierWays; i++ {
		if !s.small[i].used {
			chosen = i
			goto smallFound
		}
	}
	for pass := 0; pass < 2; pass++ {
		for i := start; i < start+commonTierWays; i++ {
			e := &s.small[i]
			if !e.used || !e.recent {
				chosen = i
				goto smallFound
			}
			e.recent = false
		}
	}
smallFound:
	e := &s.small[chosen]
	if c.recordActivity && e.used {
		s.recordActivity(3)
	}
	if !e.used {
		s.smallUsed++
	}
	e.commonTierHeader = tierHeader(k, a)
	copy(e.data[:], a.Data)
	return true
}

// recordActivity runs under the shard's existing lock, never a new hot-path
// mutex or atomic. Saturation makes the observed aggregate unknown, not wrapped.
func (s *commonTierShard) recordActivity(index int) {
	if s.activity[index] == math.MaxUint64 {
		s.activitySaturated = true
		return
	}
	s.activity[index]++
}
func (c *commonAccountCache) Delete(k solana.PublicKey) {
	if !c.enabled {
		c.large.Delete(k)
		return
	}
	s, h := c.locate(k)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.remove(k, h)
	c.large.Delete(k)
}
func (c *commonAccountCache) Clear() {
	if !c.enabled {
		c.large.Clear()
		return
	}
	// Same lock order as ordinary operations, with all shards held for a full clear.
	for i := range c.shards {
		c.shards[i].mu.Lock()
	}
	for i := range c.shards {
		clear(c.shards[i].empty)
		clear(c.shards[i].small)
		c.shards[i].emptyUsed, c.shards[i].smallUsed = 0, 0
	}
	c.large.Clear()
	for i := len(c.shards) - 1; i >= 0; i-- {
		c.shards[i].mu.Unlock()
	}
}

// fixedOccupancy is approximate across shards. A busy shard makes the whole
// pair unknown; monitoring never waits for a shard or scans its slot arrays.
func (c *commonAccountCache) fixedOccupancy() (empty, small uint64, known bool) {
	if !c.enabled {
		return 0, 0, true
	}
	for i := range c.shards {
		s := &c.shards[i]
		if !s.mu.TryLock() {
			return 0, 0, false
		}
		empty += s.emptyUsed
		small += s.smallUsed
		s.mu.Unlock()
	}
	return empty, small, true
}
