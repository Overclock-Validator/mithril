package rpcindex

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/rpcdb"
	"github.com/gagliardetto/solana-go"
)

// AccountScanner visits every stored version of accounts owned by the given
// programs: unrooted writes first, then the account files. Versions may be
// stale; the caller checks what it keeps against a bank. fn may run on
// several goroutines at once and must not retain data.
type AccountScanner interface {
	ScanAccounts(ctx context.Context, cfg accountsdb.ScanRecordsConfig, fn func(pubkey, owner [32]byte, lamports uint64, data []byte)) error
}

// Enumerator finds the token accounts a watched wallet owned before it was
// registered. Accounts it acquires later are discovered when replay writes
// them; accounts it already held and that stay idle are found only by
// scanning the account store.
//
// A wallet is armed in the watch set before its scan starts, so every write
// after that point is discovered. The scan then reads the unrooted writes
// and every account file, keeping every version that names the wallet as
// owner. The result is a superset: requests check each candidate against the
// bank they read. The wallet is ready once that superset is stored.
//
// Discovery depends on the indexer seeing every completed block. When the
// indexer drops a block, wallets that were ready are scanned again.
type Enumerator struct {
	ix     *Indexer
	source func() AccountScanner
	cfg    accountsdb.ScanRecordsConfig
	start  uint64 // the first scan can precede the first wallet watermark

	mu    sync.Mutex
	ready map[solana.PublicKey]uint64 // owner -> indexer drop count when it became ready
	want  map[solana.PublicKey]bool   // true: queued, false: over capacity
	kick  chan struct{}
}

// TokenOwnerSidecar fingerprints token accounts by owner in the account
// store's key sidecars, so a wallet's accounts are found without reading
// every data file. Token-2022 mints padded to account length are included;
// callers check the account type.
var TokenOwnerSidecar = accountsdb.KeySidecarConfig{
	Programs:   [][32]byte{SPLTokenProgram, Token2022Program},
	KeyOffset:  32,
	MinDataLen: 165,
}

// EnumerationRetry backs off after a failed scan, not normal replay startup.
var EnumerationRetry = 10 * time.Second

var errWatchLimit = errors.New("token account enumeration exceeds the watch limit")

// NewEnumerator restores the wallets enumerated before a restart. Markers are
// valid only if the history store recorded every block up to the account
// store's durable slot: replay resumes after that slot, so discoveries in a
// gap below it would never be made again.
func NewEnumerator(ix *Indexer, source func() AccountScanner, cfg accountsdb.ScanRecordsConfig, durableSlot uint64) (*Enumerator, error) {
	e := &Enumerator{
		ix:     ix,
		source: source,
		cfg:    cfg,
		start:  durableSlot,
		ready:  map[solana.PublicKey]uint64{},
		want:   map[solana.PublicKey]bool{},
		kick:   make(chan struct{}, 1),
	}
	markers, err := ix.Store().Enumerated()
	if err != nil {
		return nil, err
	}
	watermark, err := ix.Store().Watermark()
	if err != nil {
		return nil, err
	}
	if watermark >= durableSlot {
		for owner := range markers {
			e.ready[owner] = 0
		}
	} else if len(markers) > 0 {
		mlog.Log.Infof("rpc history: store watermark %d is below the durable slot %d; rescanning %d wallets", watermark, durableSlot, len(markers))
		batch := ix.Store().NewBatch()
		defer batch.Close()
		for owner := range markers {
			if err := batch.DeleteEnumerated(owner); err != nil {
				return nil, err
			}
		}
		if err := batch.Commit(); err != nil {
			return nil, err
		}
	}
	return e, nil
}

// Want schedules owners that are not ready for a scan. Owners must already
// be watched as wallets.
func (e *Enumerator) Want(owners ...solana.PublicKey) {
	e.mu.Lock()
	for _, o := range owners {
		if _, ok := e.ready[o]; !ok {
			e.want[o] = true
		}
	}
	e.mu.Unlock()
	e.wake()
}

func (e *Enumerator) wake() {
	select {
	case e.kick <- struct{}{}:
	default:
	}
}

// Ready reports whether owner's token accounts are fully known. A wallet that
// was ready becomes not ready, and is scanned again, once the indexer drops a
// block.
func (e *Enumerator) Ready(owner solana.PublicKey) bool {
	return e.Status(owner) == nil
}

// Status distinguishes a pending scan from a wallet that exceeds capacity.
func (e *Enumerator) Status(owner solana.PublicKey) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if queued, known := e.want[owner]; known && !queued {
		return ErrIndexTooLarge
	}
	dropped, ok := e.ready[owner]
	if !ok {
		return ErrIndexNotReady
	}
	if e.ix.Dropped() != dropped {
		delete(e.ready, owner)
		e.want[owner] = true
		e.wake()
		return ErrIndexNotReady
	}
	return nil
}

// Run scans for wanted owners until ctx ends. Owners requested while a scan
// runs wait for the next one, so a burst of registrations shares one scan.
func (e *Enumerator) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.kick:
		}
		e.mu.Lock()
		batch := make(map[solana.PublicKey]bool, len(e.want))
		for o, queued := range e.want {
			if queued {
				batch[o] = true
			}
		}
		e.mu.Unlock()
		if len(batch) == 0 {
			continue
		}
		if err := e.scan(ctx, batch); err != nil {
			if ctx.Err() != nil {
				return
			}
			mlog.Log.Warnf("rpc history: token account scan for %d wallets failed: %v", len(batch), err)
			if err != errWatchLimit {
				time.AfterFunc(EnumerationRetry, e.wake)
			}
		}
	}
}

func (e *Enumerator) scan(ctx context.Context, owners map[solana.PublicKey]bool) error {
	src := e.source()
	// Wallets are registered before replay installs its account store.
	// Only the scan worker waits; owners stay unready until the scan commits.
	for src == nil {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
			src = e.source()
		}
	}
	// Read before scanning: a block dropped during the scan may hold a
	// discovery the scan cannot see, so it must leave the owner not ready.
	dropped := e.ix.Dropped()
	watermark, err := e.ix.Store().Watermark()
	if err != nil {
		return err
	}
	started := time.Now()
	var mu sync.Mutex
	// Every version naming a wanted owner is kept: an account can have
	// versions owned by different watched wallets, and each owner needs the
	// candidate for the bank where it held the account.
	found := make(map[solana.PublicKey]map[rpcdb.TokenAccount]bool)
	limited := make(map[solana.PublicKey]bool)
	count := 0
	cfg := e.cfg
	cfg.Programs = [][32]byte{SPLTokenProgram, Token2022Program}
	cfg.Keys = make([][32]byte, 0, len(owners))
	for o := range owners {
		cfg.Keys = append(cfg.Keys, o)
	}
	err = src.ScanAccounts(ctx, cfg, func(pubkey, program [32]byte, lamports uint64, data []byte) {
		mint, owner, _, ok := TokenAccountFields(program, lamports, data)
		if !ok || !owners[owner] {
			return
		}
		ta := rpcdb.TokenAccount{Owner: owner, Mint: mint, Account: pubkey}
		if solana.PublicKey(program) == Token2022Program {
			ta.Program = 1
		}
		mu.Lock()
		defer mu.Unlock()
		if limited[owner] || found[owner][ta] {
			return
		}
		if count >= MaxIndexKeys {
			// Discard the entire affected wallet, not another wallet's scan.
			count -= len(found[owner])
			delete(found, owner)
			limited[owner] = true
			return
		}
		if found[owner] == nil {
			found[owner] = make(map[rpcdb.TokenAccount]bool)
		}
		found[owner][ta] = true
		count++
	})
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return err
	}

	groups := make(map[solana.PublicKey]map[solana.PublicKey]bool, len(found))
	for owner, accounts := range found {
		keys := make(map[solana.PublicKey]bool, len(accounts))
		for ta := range accounts {
			keys[ta.Account] = true
		}
		groups[owner] = keys
	}
	if e.ix.Dropped() != dropped {
		return ErrIndexerBehind
	}
	for owner := range e.ix.Registry().AddWalletTokens(groups) {
		limited[owner] = true
	}
	batch := e.ix.Store().NewBatch()
	defer batch.Close()
	for owner := range owners {
		if limited[owner] {
			continue
		}
		for ta := range found[owner] {
			if err := batch.PutTokenAccountCandidate(ta); err != nil {
				return err
			}
		}
		for key := range groups[owner] {
			if err := e.ix.putTokenWatch(batch, key, max(e.start, watermark)); err != nil {
				return err
			}
		}
		if err := batch.PutEnumerated(owner, watermark); err != nil {
			return err
		}
	}
	// A drop may have invalidated the persisted markers while this scan
	// ran. Never restore one after the watermark advanced past the gap.
	e.ix.markerMu.Lock()
	if e.ix.Dropped() != dropped {
		e.ix.markerMu.Unlock()
		return ErrIndexerBehind
	}
	err = batch.Commit()
	e.ix.markerMu.Unlock()
	if err != nil {
		return err
	}
	e.mu.Lock()
	for owner := range owners {
		if limited[owner] {
			e.want[owner] = false
			delete(e.ready, owner)
			continue
		}
		delete(e.want, owner)
		e.ready[owner] = dropped
	}
	e.mu.Unlock()
	if len(limited) != 0 {
		return errWatchLimit
	}
	mlog.Log.Infof("rpc history: enumerated %d token accounts for %d wallets in %s", count, len(owners), time.Since(started).Round(time.Millisecond))
	return nil
}
