package replay

import (
	"os"
	"sync"
	"sync/atomic"
	"weak"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/gagliardetto/solana-go"
)

const (
	voteLtHashModeOff = iota
	voteLtHashModeVerify
	voteLtHashModeOn
)

var voteFusedLtHashMode = func() int {
	switch os.Getenv("MITHRIL_VOTE_FUSED_LTHASH") {
	case "0", "off":
		return voteLtHashModeOff
	case "verify":
		return voteLtHashModeVerify
	}
	return voteLtHashModeOn
}()

const (
	voteLtHashShards         = 32
	voteLtHashMaxPerShard    = 128
	voteLtHashSelfCheckEvery = 64
)

type voteLtHashEntry struct {
	state   weak.Pointer[accounts.Account]
	dataLen int
	hash    lthash.LtHash
}

type voteLtHashShard struct {
	mu      sync.Mutex
	entries map[solana.PublicKey]*voteLtHashEntry
}

// voteAccountLtHashCache remembers the LtHash of the immutable vote account
// written by slot S so slot S+1 (whose parent read borrows that exact
// immutable *accounts.Account pointer from WorkingSet) skips re-hashing the
// parent vote account. Entries hold weak pointers so closed/folded accounts
// are collected normally by GC.
type voteAccountLtHashCache struct {
	shards         [voteLtHashShards]voteLtHashShard
	selfCheckEvery uint64
	uses           atomic.Uint64
	disabled       atomic.Bool
	hits           atomic.Uint64
	mismatches     atomic.Uint64
}

func newVoteAccountLtHashCache(selfCheckEvery uint64) *voteAccountLtHashCache {
	c := &voteAccountLtHashCache{selfCheckEvery: selfCheckEvery}
	for i := range c.shards {
		c.shards[i].entries = make(map[solana.PublicKey]*voteLtHashEntry, 32)
	}
	return c
}

var voteLtCache = newVoteAccountLtHashCache(voteLtHashSelfCheckEvery)

func (c *voteAccountLtHashCache) shardFor(key solana.PublicKey) *voteLtHashShard {
	return &c.shards[key[0]&(voteLtHashShards-1)]
}

func (c *voteAccountLtHashCache) lookup(mode int, key solana.PublicKey, parentSource *accounts.Account, hasher *lthash.AccountHasher) (lthash.LtHash, bool) {
	if mode == voteLtHashModeOff || c.disabled.Load() || parentSource == nil || parentSource.Lamports == 0 {
		return lthash.LtHash{}, false
	}
	sh := c.shardFor(key)
	sh.mu.Lock()
	e := sh.entries[key]
	if e == nil || e.dataLen != len(parentSource.Data) || e.state != weak.Make(parentSource) {
		sh.mu.Unlock()
		return lthash.LtHash{}, false
	}
	cached := e.hash
	sh.mu.Unlock()

	verify := mode == voteLtHashModeVerify
	if !verify && c.selfCheckEvery > 0 && c.uses.Add(1)%c.selfCheckEvery == 0 {
		verify = true
	}
	if verify {
		var full lthash.LtHash
		hasher.HashInto(&full, parentSource)
		if !full.Equals(&cached) {
			c.mismatches.Add(1)
			mlog.Log.Errorf("vote LtHash cache mismatch for %s; disabling cache", key)
			if mode == voteLtHashModeOn {
				c.disabled.Store(true)
			}
			sh.mu.Lock()
			delete(sh.entries, key)
			sh.mu.Unlock()
			return full, true
		}
	}
	c.hits.Add(1)
	return cached, true
}

func (c *voteAccountLtHashCache) store(mode int, key solana.PublicKey, acct *accounts.Account, h *lthash.LtHash) {
	if mode == voteLtHashModeOff || c.disabled.Load() || acct == nil || acct.Lamports == 0 || h == nil {
		return
	}
	sh := c.shardFor(key)
	sh.mu.Lock()
	e := sh.entries[key]
	if e == nil {
		if len(sh.entries) >= voteLtHashMaxPerShard {
			// Evict dead weak pointers first, else drop one entry to stay bounded.
			for k, cand := range sh.entries {
				if cand.state.Value() == nil {
					delete(sh.entries, k)
				}
			}
			if len(sh.entries) >= voteLtHashMaxPerShard {
				for k := range sh.entries {
					delete(sh.entries, k)
					break
				}
			}
		}
		e = &voteLtHashEntry{}
		sh.entries[key] = e
	}
	e.state = weak.Make(acct)
	e.dataLen = len(acct.Data)
	e.hash = *h
	sh.mu.Unlock()
}

// rebind updates the cached weak pointer from the in-slot vote account to the
// freshly published header copy that WorkingSet will retain for the next slot.
func (c *voteAccountLtHashCache) rebind(mode int, key solana.PublicKey, oldAcct, newAcct *accounts.Account) {
	if mode == voteLtHashModeOff || c.disabled.Load() || oldAcct == nil || newAcct == nil {
		return
	}
	sh := c.shardFor(key)
	sh.mu.Lock()
	if e := sh.entries[key]; e != nil && e.state == weak.Make(oldAcct) {
		e.state = weak.Make(newAcct)
	}
	sh.mu.Unlock()
}
