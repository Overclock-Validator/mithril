package rpcindex

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/gagliardetto/solana-go"
)

// AccountSelectors limits enumeration to the operator's configured keys.
type AccountSelectors struct {
	programs, mints, delegates []solana.PublicKey
	largestFloor               uint64
	supply                     bool
}

// ParseAccountSelectors validates rpc.account_index before replay starts.
func ParseAccountSelectors(entries []string) (AccountSelectors, error) {
	var s AccountSelectors
	for _, entry := range entries {
		if entry == "supply" {
			s.supply = true
			continue
		}
		kind, address, ok := strings.Cut(entry, ":")
		if kind == "largest" {
			floor, err := strconv.ParseUint(address, 10, 64)
			if err != nil || floor == 0 || s.largestFloor != 0 {
				return s, errors.New("rpc.account_index requires one positive lamport floor for largest")
			}
			s.largestFloor = floor
			continue
		}
		if !ok || len(address) > 44 {
			return s, errors.New("rpc.account_index requires kind:address")
		}
		key, err := solana.PublicKeyFromBase58(address)
		if err != nil {
			return s, errors.New("rpc.account_index requires a valid public key")
		}
		switch kind {
		case "program":
			s.programs = append(s.programs, key)
		case "delegate":
			s.delegates = append(s.delegates, key)
		case "mint":
			s.mints = append(s.mints, key)
		default:
			return s, fmt.Errorf("unknown rpc.account_index kind %q", kind)
		}
	}
	return s, nil
}

type candidateKeys struct {
	seen map[solana.PublicKey]struct{}
	keys []solana.PublicKey
}

// AccountIndex holds a bounded superset of keys, never account data. A scan
// seeds durable versions; replay adds new matches before publishing each bank.
// Retaining old matches lets reads of an earlier bank survive transfers,
// closes and discarded forks. Every read must recheck the selected bank.
type AccountIndex struct {
	programs, mints, delegates map[solana.PublicKey]*candidateKeys
	largest, supply            *candidateKeys
	largestFloor               uint64

	mu             sync.Mutex
	count          int
	ready, invalid bool
}

// MaxIndexKeys bounds account-index storage and wallet query candidates.
const MaxIndexKeys = 100_000

func newBuckets(keys []solana.PublicKey) map[solana.PublicKey]*candidateKeys {
	buckets := make(map[solana.PublicKey]*candidateKeys, len(keys))
	for _, key := range keys {
		buckets[key] = &candidateKeys{seen: make(map[solana.PublicKey]struct{})}
	}
	return buckets
}

func (s AccountSelectors) newIndex() *AccountIndex {
	if len(s.programs)+len(s.mints)+len(s.delegates) == 0 && s.largestFloor == 0 && !s.supply {
		return nil
	}
	x := &AccountIndex{programs: newBuckets(s.programs), mints: newBuckets(s.mints), delegates: newBuckets(s.delegates)}
	if s.largestFloor != 0 {
		x.largestFloor = s.largestFloor
		x.largest = &candidateKeys{seen: make(map[solana.PublicKey]struct{})}
	}
	if s.supply {
		x.supply = &candidateKeys{seen: make(map[solana.PublicKey]struct{})}
		for key := range fixedSupplyAccounts() {
			x.add(x.supply, key)
		}
	}
	return x
}

// Start attaches to a fresh replay run before its first write. The returned
// cleanup joins the scan before the database can be closed.
func (s AccountSelectors) Start(ctx context.Context, db *accountsdb.AccountsDb) (*AccountIndex, func()) {
	x := s.newIndex()
	if x == nil {
		return nil, func() {}
	}
	stop := db.ObserveAccountState(x)
	scan, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		cfg := accountsdb.ScanRecordsConfig{Workers: 1, MaxBytesPerSecond: 256 << 20}
		for p := range x.programs {
			cfg.Programs = append(cfg.Programs, p)
		}
		if len(x.mints)+len(x.delegates) > 0 {
			cfg.Programs = append(cfg.Programs, SPLTokenProgram, Token2022Program)
		}
		if x.supply != nil {
			cfg.Programs = append(cfg.Programs, solana.StakeProgramID)
		}
		if x.largest != nil {
			cfg.Programs = nil // large balances can belong to any program
		}
		for attempt := 1; ; attempt++ {
			x.mu.Lock()
			invalid := x.invalid
			x.mu.Unlock()
			if invalid || scan.Err() != nil {
				return
			}
			_, err := db.ScanRecords(scan, cfg, x.visit)
			if err == nil {
				x.mu.Lock()
				x.ready = scan.Err() == nil && !x.invalid
				x.mu.Unlock()
				return
			}
			if scan.Err() != nil {
				return
			}
			x.mu.Lock()
			invalid = x.invalid
			x.mu.Unlock()
			if invalid {
				return
			}
			mlog.Log.Warnf("rpc account index scan attempt %d failed: %v; retrying", attempt, err)
			backoff := min(time.Duration(attempt)*5*time.Second, 30*time.Second)
			timer := time.NewTimer(backoff)
			select {
			case <-scan.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	}()
	return x, func() {
		cancel()
		x.invalidate()
		stop()
		<-done
	}
}

func (x *AccountIndex) add(b *candidateKeys, key solana.PublicKey) {
	if b == nil {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if b.seen == nil {
		return
	}
	if _, ok := b.seen[key]; ok {
		return
	}
	if x.count >= MaxIndexKeys {
		// Never publish a truncated bucket. Keep other selectors usable.
		x.count -= len(b.keys)
		*b = candidateKeys{}
		return
	}
	b.seen[key] = struct{}{}
	b.keys = append(b.keys, key)
	x.count++
}

func (x *AccountIndex) visit(key, program [32]byte, lamports uint64, data []byte) {
	if lamports == 0 {
		return
	}
	if x.largest != nil && lamports >= x.largestFloor {
		x.add(x.largest, key)
	}
	if x.supply != nil && program == solana.StakeProgramID && restrictedStake(data, 0, 0) {
		x.add(x.supply, key)
	}
	if len(x.programs) > 0 {
		x.add(x.programs[program], key)
	}
	if len(x.mints)+len(x.delegates) == 0 {
		return
	}
	mint, _, _, ok := TokenAccountFields(program, lamports, data)
	if !ok {
		return
	}
	if len(x.mints) > 0 {
		x.add(x.mints[mint], key)
	}
	if data[72] == 1 {
		x.add(x.delegates[solana.PublicKey(data[76:108])], key)
	}
}

// Add records the modified accounts of a bank before publication.
func (x *AccountIndex) Add(changed []*accounts.Account) {
	for _, a := range changed {
		if a != nil {
			x.visit(a.Key, a.Owner, a.Lamports, a.Data)
		}
	}
}

// AccountsChanged also covers durable writes made outside the replay tail.
// A recovery may restore an account no longer in any scanned file.
func (x *AccountIndex) AccountsChanged(_ uint64, changed []*accounts.Account, reset bool) {
	if reset {
		x.invalidate()
		return
	}
	x.Add(changed)
}

func (x *AccountIndex) invalidate() {
	x.mu.Lock()
	x.invalid = true
	x.mu.Unlock()
}

var (
	ErrNotIndexed    = errors.New("key excluded from rpc.account_index")
	ErrIndexNotReady = errors.New("account index is not ready")
	ErrIndexTooLarge = errors.New("account index capacity exceeded")
)

// LargestFloor is the minimum observed balance the index tracks.
func (x *AccountIndex) LargestFloor() uint64 {
	if x == nil {
		return 0
	}
	return x.largestFloor
}

// Candidates returns a read-only prefix. Appends do not mutate older prefixes.
func (x *AccountIndex) Candidates(kind string, key solana.PublicKey) ([]solana.PublicKey, error) {
	if x == nil {
		return nil, ErrNotIndexed
	}
	var b *candidateKeys
	switch kind {
	case "program":
		b = x.programs[key]
	case "mint":
		b = x.mints[key]
	case "delegate":
		b = x.delegates[key]
	case "largest":
		b = x.largest
	case "supply":
		b = x.supply
	}
	if b == nil {
		return nil, ErrNotIndexed
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.ready || x.invalid {
		return nil, ErrIndexNotReady
	}
	if b.seen == nil {
		return nil, ErrIndexTooLarge
	}
	return b.keys[:len(b.keys):len(b.keys)], nil
}
