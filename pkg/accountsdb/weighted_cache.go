package accountsdb

import (
	"sync/atomic"

	"github.com/maypok86/otter/v2"
)

// WeightedCache is a weight-bounded Otter v2 cache with the semantics the
// account and program caches rely on:
//   - Set reports whether the value is now cached. A value heavier than a tenth
//     of the budget is refused, and any prior value for the key is discarded,
//     so one giant entry never evicts most of the working set and a refused
//     refresh never leaves a stale value behind (the per-entry ceiling Otter v1
//     applied through its small-queue budget).
//   - Has does not count as an access for the eviction policy.
//   - Clear may run beside the other operations, which Otter's own clearing may
//     not: it starts an empty cache. An operation that began before it applies
//     to the old one.
type WeightedCache[K comparable, V any] struct {
	cache     atomic.Pointer[otter.Cache[K, V]]
	weigh     func(K, V) uint32
	maxWeight uint64
}

// NewWeightedCache returns a cache holding at most maxWeight total weight.
func NewWeightedCache[K comparable, V any](maxWeight uint64, weigh func(K, V) uint32) *WeightedCache[K, V] {
	if maxWeight == 0 {
		maxWeight = 1
	}
	c := &WeightedCache[K, V]{weigh: weigh, maxWeight: maxWeight}
	c.Clear()
	return c
}

func (c *WeightedCache[K, V]) Get(key K) (V, bool) {
	if c == nil {
		var zero V
		return zero, false
	}
	return c.cache.Load().GetIfPresent(key)
}

func (c *WeightedCache[K, V]) Set(key K, value V) bool {
	if c == nil {
		return false
	}
	cache := c.cache.Load()
	if w := uint64(c.weigh(key, value)); w > c.maxWeight/10 && w > 1 {
		cache.Invalidate(key)
		return false
	}
	cache.Set(key, value)
	return true
}

// SetIfAbsent caches value only when the key has no value, in one step. It
// reports whether value is now the cached one. A value Set would refuse is
// not cached, and leaves any prior value in place.
func (c *WeightedCache[K, V]) SetIfAbsent(key K, value V) bool {
	if c == nil {
		return false
	}
	if w := uint64(c.weigh(key, value)); w > c.maxWeight/10 && w > 1 {
		return false
	}
	_, stored := c.cache.Load().SetIfAbsent(key, value)
	return stored
}

func (c *WeightedCache[K, V]) Has(key K) bool {
	if c == nil {
		return false
	}
	_, ok := c.cache.Load().GetEntryQuietly(key)
	return ok
}

func (c *WeightedCache[K, V]) Delete(key K) {
	if c == nil {
		return
	}
	c.cache.Load().Invalidate(key)
}

func (c *WeightedCache[K, V]) Clear() {
	if c == nil {
		return
	}
	c.cache.Store(otter.Must(&otter.Options[K, V]{MaximumWeight: c.maxWeight, Weigher: c.weigh}))
}
