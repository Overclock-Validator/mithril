package replay

import (
	"bytes"
	"os"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

var streamingPrehashEnabled = os.Getenv("MITHRIL_STREAMING_PREHASH") != "0"

const (
	streamingPrehashMinCloneWorkers = 32
	streamingPrehashMaxWorkers      = 8
)

type prehashedAccountEntry struct {
	version     *accounts.Account
	detached    *accounts.Account
	deltaLtHash lthash.LtHash
	hasDelta    bool
}

type streamingPrehashJob struct {
	key      solana.PublicKey
	entry    *prehashedAccountEntry
	parent   *accounts.Account
	detached *accounts.Account
}

// streamingPrehash detaches and pre-computes per-account LtHash deltas during
// idle gaps between streaming execution groups before the block becomes full.
// An entry is reused at finalize time only if OverlayAccounts.DeltaVersion
// still holds the exact same *accounts.Account pointer captured when the copy
// and hash were produced, guaranteeing exact equivalence to full post-Full
// cloning and hashing.
type streamingPrehash struct {
	slotCtx *sealevel.SlotCtx
	overlay *accounts.OverlayAccounts

	// submitted and entries are mutated only on the replay loop goroutine
	// (onGroupComplete) before finalizeTail reads them.
	submitted map[solana.PublicKey]*accounts.Account
	entries   map[solana.PublicKey]*prehashedAccountEntry

	// parentHashes caches h(parent) per key across multiple streaming groups
	// that re-modify the same account.
	parentHashMu sync.Mutex
	parentHashes map[solana.PublicKey]*lthash.LtHash

	wg     sync.WaitGroup
	closed atomic.Bool
}

func newStreamingPrehash(slotCtx *sealevel.SlotCtx) *streamingPrehash {
	if !streamingPrehashEnabled || slotCtx == nil {
		return nil
	}
	overlay, ok := slotCtx.Accounts.(*accounts.OverlayAccounts)
	if !ok || overlay == nil {
		return nil
	}
	return &streamingPrehash{
		slotCtx:      slotCtx,
		overlay:      overlay,
		submitted:    make(map[solana.PublicKey]*accounts.Account, 256),
		entries:      make(map[solana.PublicKey]*prehashedAccountEntry, 256),
		parentHashes: make(map[solana.PublicKey]*lthash.LtHash, 256),
	}
}

func (p *streamingPrehash) onGroupComplete() {
	if p == nil || p.closed.Load() {
		return
	}
	if len(p.slotCtx.ModifiedAccts) == 0 {
		return
	}
	type dirtyItem struct {
		key    solana.PublicKey
		ver    *accounts.Account
		parent *accounts.Account
	}
	var dirty []dirtyItem
	for key := range p.slotCtx.ModifiedAccts {
		ver := p.overlay.DeltaVersion([32]byte(key))
		if ver == nil {
			continue
		}
		if p.submitted[key] == ver {
			continue
		}
		parent, err := p.slotCtx.GetParentAccount(key)
		if err != nil {
			parent = nil
		}
		p.submitted[key] = ver
		dirty = append(dirty, dirtyItem{key: key, ver: ver, parent: parent})
	}
	if len(dirty) == 0 {
		return
	}

	// Detach account payloads synchronously while slotCtx is quiescent so no
	// later group or arena reset can alias the bytes.
	jobs := make([]streamingPrehashJob, len(dirty))
	cloneItem := func(i int) {
		item := dirty[i]
		detached := item.ver.Clone()
		entry := &prehashedAccountEntry{
			version:  item.ver,
			detached: detached,
		}
		jobs[i] = streamingPrehashJob{
			key:      item.key,
			entry:    entry,
			parent:   item.parent,
			detached: detached,
		}
	}
	if len(dirty) < streamingPrehashMinCloneWorkers {
		for i := range dirty {
			cloneItem(i)
		}
	} else {
		workers := min(streamingPrehashMaxWorkers, runtime.GOMAXPROCS(0), len(dirty)/16)
		if workers < 2 {
			for i := range dirty {
				cloneItem(i)
			}
		} else {
			var idx atomic.Int64
			var cwg sync.WaitGroup
			for w := 0; w < workers; w++ {
				cwg.Add(1)
				go func() {
					defer cwg.Done()
					for {
						end := int(idx.Add(8))
						start := end - 8
						if start >= len(dirty) {
							return
						}
						for i := start; i < min(end, len(dirty)); i++ {
							cloneItem(i)
						}
					}
				}()
			}
			cwg.Wait()
		}
	}

	for i := range jobs {
		p.entries[jobs[i].key] = jobs[i].entry
	}

	workers := 1
	if len(jobs) >= 16 {
		workers = min(streamingPrehashMaxWorkers, runtime.GOMAXPROCS(0), (len(jobs)+7)/8)
	}
	var claimed atomic.Int64
	p.wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer p.wg.Done()
			var hasher lthash.AccountHasher
			var scratch lthash.LtHash
			for {
				if p.closed.Load() {
					return
				}
				end := int(claimed.Add(8))
				start := end - 8
				if start >= len(jobs) {
					return
				}
				for i := start; i < min(end, len(jobs)); i++ {
					if p.closed.Load() {
						return
					}
					p.computeJob(&jobs[i], &hasher, &scratch)
				}
			}
		}()
	}
}

func (p *streamingPrehash) computeJob(job *streamingPrehashJob, hasher *lthash.AccountHasher, scratch *lthash.LtHash) {
	parent := job.parent
	next := job.detached
	if parent == nil || next == nil {
		return
	}
	var delta lthash.LtHash
	if parent.Lamports == 0 {
		if next.Lamports != 0 {
			hasher.HashInto(&delta, next)
		}
		job.entry.deltaLtHash = delta
		job.entry.hasDelta = true
		return
	}
	if next.Lamports == 0 {
		oldH := p.getOrHashParent(job.key, parent, hasher)
		delta.Sub(oldH)
		job.entry.deltaLtHash = delta
		job.entry.hasDelta = true
		return
	}
	if parent.Lamports == next.Lamports &&
		parent.Executable == next.Executable &&
		parent.Owner == next.Owner &&
		bytes.Equal(parent.Data, next.Data) {
		job.entry.deltaLtHash = delta
		job.entry.hasDelta = true
		return
	}
	oldH := p.getOrHashParent(job.key, parent, hasher)
	hasher.HashInto(scratch, next)
	delta.Add(scratch)
	delta.Sub(oldH)
	job.entry.deltaLtHash = delta
	job.entry.hasDelta = true
}

func (p *streamingPrehash) getOrHashParent(key solana.PublicKey, parent *accounts.Account, hasher *lthash.AccountHasher) *lthash.LtHash {
	p.parentHashMu.Lock()
	h, ok := p.parentHashes[key]
	p.parentHashMu.Unlock()
	if ok {
		return h
	}
	computed := new(lthash.LtHash)
	hasher.HashInto(computed, parent)
	p.parentHashMu.Lock()
	if existing, ok := p.parentHashes[key]; ok {
		p.parentHashMu.Unlock()
		return existing
	}
	p.parentHashes[key] = computed
	p.parentHashMu.Unlock()
	return computed
}

func (p *streamingPrehash) matchDetached(key solana.PublicKey) (*prehashedAccountEntry, bool) {
	if p == nil {
		return nil, false
	}
	entry := p.entries[key]
	if entry == nil {
		return nil, false
	}
	if p.overlay.DeltaVersion([32]byte(key)) != entry.version {
		return nil, false
	}
	return entry, true
}

// populateDeltas joins any still-running background hashing jobs and populates
// dst with exact pointer-keyed LtHash deltas for every matched entry whose
// delta completed.
func (p *streamingPrehash) populateDeltas(matched []*prehashedAccountEntry, dst map[*accounts.Account]*lthash.LtHash) map[*accounts.Account]*lthash.LtHash {
	if p == nil || len(matched) == 0 {
		return dst
	}
	p.wg.Wait()
	if dst == nil {
		dst = make(map[*accounts.Account]*lthash.LtHash, len(matched))
	}
	for _, entry := range matched {
		if entry != nil && entry.hasDelta {
			dst[entry.detached] = &entry.deltaLtHash
		}
	}
	return dst
}

func (p *streamingPrehash) discard() {
	if p == nil {
		return
	}
	p.closed.Store(true)
	p.wg.Wait()
}
