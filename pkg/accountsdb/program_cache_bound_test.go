package accountsdb

import (
	"sync"
	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// A program the cache evicted is not served from anywhere else, so the memory
// limit bounds what is kept, and adding one program never hides the others.
func TestProgramCacheLookupFollowsEviction(t *testing.T) {
	const limit = 64
	db := &AccountsDb{ProgramCache: NewWeightedCache(limit, func(solana.PublicKey, *ProgramCacheEntry) uint32 { return 1 })}
	key := func(i int) solana.PublicKey { return solana.PublicKey{byte(i), byte(i >> 8), 0x31} }
	const n = 6000
	for i := range n {
		db.AddProgramToCache(key(i), &ProgramCacheEntry{})
	}
	require.Eventually(t, func() bool {
		held := 0
		for i := range n {
			if db.ProgramCached(key(i)) {
				held++
			}
		}
		return held > 0 && held <= 2*limit
	}, 5e9, 1e7)
	held := func() (count int) {
		for i := range n {
			if _, ok := db.MaybeGetProgramFromCache(key(i)); ok {
				count++
			}
		}
		return count
	}
	before := held()
	db.AddProgramToCache(key(n), &ProgramCacheEntry{})
	require.GreaterOrEqual(t, held(), before/2)
}

// A rewind clears the cache beside lookups and insertions of other workers.
func TestProgramCacheClearBesideUse(t *testing.T) {
	db := &AccountsDb{ProgramCache: NewWeightedCache(1<<20, func(solana.PublicKey, *ProgramCacheEntry) uint32 { return 1 })}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k := solana.PublicKey{byte(i), byte(w)}
				db.AddProgramToCache(k, &ProgramCacheEntry{})
				db.MaybeGetProgramFromCache(k)
				db.ProgramCached(k)
				db.RemoveProgramFromCache(solana.PublicKey{byte(i + 1), byte(w)})
			}
		})
	}
	for range 200 {
		db.ProgramCache.Clear()
	}
	close(stop)
	wg.Wait()
	db.ProgramCache.Clear()
	require.False(t, db.ProgramCached(solana.PublicKey{1, 1}))
}
