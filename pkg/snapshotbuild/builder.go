// Package snapshotbuild writes snapshot archives of a running node in the
// background, so that other nodes can start from them.
//
// It works from folds. Every fold leaves the account files exactly at one
// finalized slot, and files do not change afterwards except by compaction,
// which can be held off. A full snapshot is therefore a copy of the files that
// exist at a fold, and an incremental one a merge of the folds since. Replay
// only decides at a fold whether a snapshot is due and hands over a few
// pointers. The rest happens on one low-priority thread that reads and writes
// outside the page cache and pauses while a block executes.
package snapshotbuild

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/base58"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/snapshot"
	"github.com/Overclock-Validator/mithril/pkg/state"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

// Config selects what is built. An interval of zero turns that kind off.
type Config struct {
	Dir                 string // holds only archives made here
	FullInterval        uint64 // slots between full snapshots
	IncrementalInterval uint64 // slots between incremental snapshots
	KeepFull            int    // newest full snapshots kept
	BytesPerSecond      int64  // average read rate of a build; 0 = no limit
	MinFreeBytes        uint64 // a build stops rather than go below this
}

// Validate reports settings that cannot work.
func (c *Config) Validate() error {
	if c.IncrementalInterval > 0 && c.FullInterval == 0 {
		return errors.New("incremental snapshots need full snapshots to build on: set full_interval_slots as well")
	}
	if c.IncrementalInterval > 0 && c.IncrementalInterval >= c.FullInterval {
		return fmt.Errorf("incremental_interval_slots (%d) must be shorter than full_interval_slots (%d)", c.IncrementalInterval, c.FullInterval)
	}
	return nil
}

// StatusCache is the transaction status member of an archive.
type StatusCache interface {
	Size() int64
	WriteStatusCache(io.Writer) error
}

// Bank is what replay hands over at a fold. Nothing in it changes afterwards.
type Bank struct {
	Context     *state.ResumeContext // the bank at the slot the fold ended at
	Leader      solana.PublicKey     // of that slot
	Features    *features.Features   // active at that slot, or since
	EpochStakes []epochstakes.Snapshot
	Statuses    StatusCache
	Capture     time.Duration // how long replay took to put this together
}

// baseSnapshot is the full snapshot that incremental ones build on. It is
// saved next to the archive so that they continue after a restart.
type baseSnapshot struct {
	Slot           uint64 `json:"slot"`
	Hash           string `json:"hash"`
	Capitalization uint64 `json:"capitalization"`
	FoldSeq        uint64 `json:"fold_seq"`     // the fold that ended at Slot
	NextFileId     uint64 `json:"next_file_id"` // above every file ID in the archive
}

// Builder schedules and writes snapshots. A nil Builder does nothing.
type Builder struct {
	db    *accountsdb.AccountsDb
	cfg   Config
	chain Chain

	opened    time.Time
	idleSince atomic.Int64 // when replay went idle, after opened; 0 while a block executes

	mu       sync.Mutex // never held during I/O
	base     *baseSnapshot
	lastFull uint64 // slot of the last full snapshot tried, for the interval
	lastAny  uint64
	started  bool // a full snapshot exists or was tried
	closed   bool
	cancel   context.CancelFunc
	done     chan struct{} // closed when the running build has ended; nil if none
}

// Open prepares cfg.Dir and picks up the snapshots already in it. durable is
// the slot the account files are at. Call it before compaction starts.
func Open(db *accountsdb.AccountsDb, cfg Config, chain Chain, durable uint64) (*Builder, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg.KeepFull = max(cfg.KeepFull, 1)
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	b := &Builder{db: db, cfg: cfg, chain: chain, opened: time.Now()}
	b.SetReplaying(false)
	if err := b.adopt(durable); err != nil {
		return nil, err
	}
	return b, nil
}

// adopt brings the schedule in line with the archives on disk. Archives above
// durable describe slots this node no longer has, perhaps of a dropped fork.
func (b *Builder) adopt(durable uint64) error {
	if err := removeUnfinished(b.cfg.Dir); err != nil {
		return err
	}
	list, err := List(b.cfg.Dir)
	if err != nil {
		return err
	}
	kept := list[:0]
	for _, a := range list {
		if a.Slot > durable {
			mlog.Log.Infof("snapshot: removing %s: the node is at slot %d", a.Name, durable)
			if err := os.Remove(filepath.Join(b.cfg.Dir, a.Name)); err != nil {
				return err
			}
			continue
		}
		kept = append(kept, a)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.base, b.started, b.lastFull, b.lastAny = nil, false, 0, 0
	b.db.ReleaseSnapshotFiles()
	defer func() {
		if b.base == nil {
			b.db.ReleaseFolds()
		}
	}()
	newest := newestFull(kept)
	if newest == nil {
		return nil
	}
	b.started, b.lastFull, b.lastAny = true, newest.Slot, newest.Slot
	for _, a := range kept {
		b.lastAny = max(b.lastAny, a.Slot)
	}
	if b.cfg.IncrementalInterval == 0 {
		return nil
	}
	base, err := readBase(b.cfg.Dir)
	if err == nil && (base.Slot != newest.Slot || base.Hash != newest.Hash) {
		err = fmt.Errorf("%s names slot %d, the newest full snapshot is at %d", baseFile, base.Slot, newest.Slot)
	}
	if err == nil {
		b.db.HoldFoldsAfter(base.Slot)
		if durable > base.Slot {
			_, err = b.db.SnapshotFolds(base.Slot, base.FoldSeq, durable)
		}
	}
	if err != nil {
		mlog.Log.Infof("snapshot: incremental snapshots wait for the next full one: %v", err)
		return nil
	}
	b.base = base
	return nil
}

// Dir is where the finished archives are.
func (b *Builder) Dir() string { return b.cfg.Dir }

// SetReplaying tells the builder whether a block is executing.
func (b *Builder) SetReplaying(on bool) {
	switch {
	case b == nil:
	case on:
		b.idleSince.Store(0)
	default:
		b.idleSince.Store(int64(max(time.Since(b.opened), 1)))
	}
}

// busy returns 0 if replay has been idle for minIdle and no fold is being
// written, and otherwise when to look again.
func (b *Builder) busy() time.Duration {
	since := b.idleSince.Load()
	if since == 0 || b.db.FoldInProgress() {
		return minIdle
	}
	return max(minIdle-(time.Since(b.opened)-time.Duration(since)), 0)
}

type kind uint8

const (
	none kind = iota
	full
	incremental
)

func (k kind) String() string {
	if k == full {
		return "full"
	}
	return "incremental"
}

func (b *Builder) dueLocked(slot uint64) kind {
	switch {
	case b.closed || b.done != nil:
		return none
	case b.cfg.FullInterval > 0 && (!b.started || slot >= b.lastFull+b.cfg.FullInterval):
		return full
	case b.cfg.IncrementalInterval > 0 && b.base != nil && slot >= b.lastAny+b.cfg.IncrementalInterval:
		return incremental
	}
	return none
}

// Due reports whether a snapshot should be made of the bank at the end of
// ctx.Slot, where a fold just ended. If so, Start follows on the same
// goroutine before the next fold.
func (b *Builder) Due(ctx *state.ResumeContext) bool {
	if b == nil || ctx == nil {
		return false
	}
	b.mu.Lock()
	due := b.dueLocked(ctx.Slot)
	b.mu.Unlock()
	return due != none && hasEvictedBlockhash(ctx)
}

// Start begins a snapshot in the background. It does not block.
func (b *Builder) Start(bank Bank) {
	slot := bank.Context.Slot
	b.mu.Lock()
	defer b.mu.Unlock()
	what := b.dueLocked(slot)
	if what == none {
		return
	}
	b.lastAny = slot
	base := b.base
	if what == full {
		b.started, b.lastFull = true, slot
		b.db.HoldSnapshotFiles(slot)
		if b.cfg.IncrementalInterval > 0 && base == nil {
			b.db.HoldFoldsAfter(slot)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	b.cancel, b.done = cancel, done
	go func() {
		defer close(done)
		defer cancel()
		lowPriority()
		b.run(ctx, what, base, bank)
	}()
}

// run makes one snapshot and publishes the outcome.
func (b *Builder) run(ctx context.Context, what kind, base *baseSnapshot, bank Bank) {
	slot := bank.Context.Slot
	started := time.Now()
	res, err := b.build(ctx, what, base, bank)

	b.mu.Lock()
	if what == full {
		if err == nil {
			b.base = nil
			if b.cfg.IncrementalInterval > 0 {
				b.base = res.base
				b.db.HoldFoldsAfter(slot)
			}
		} else if base == nil {
			b.db.ReleaseFolds()
		}
		b.db.ReleaseSnapshotFiles()
	}
	b.cancel, b.done = nil, nil
	b.mu.Unlock()

	switch {
	case err == nil:
		took := time.Since(started)
		mlog.Log.Infof("snapshot: wrote %s: %s of accounts in %s, %s read, took %s (%s waiting for replay and the rate limit); replay spent %s on it",
			res.name, size(res.accounts), size(res.written), size(res.read), took.Round(time.Millisecond), res.waited.Round(time.Millisecond), bank.Capture.Round(time.Microsecond))
		if err := prune(b.cfg.Dir, b.cfg.KeepFull); err != nil {
			mlog.Log.Warnf("snapshot: removing old archives: %v", err)
		}
	case ctx.Err() != nil:
		mlog.Log.Infof("snapshot: %s snapshot at slot %d stopped after reading %s in %s (%s waiting for replay and the rate limit)",
			what, slot, size(res.read), time.Since(started).Round(time.Millisecond), res.waited.Round(time.Millisecond))
	default:
		mlog.Log.Errorf("snapshot: %s snapshot at slot %d failed, replay is not affected: %v", what, slot, err)
	}
}

type result struct {
	name                    string
	base                    *baseSnapshot
	accounts, written, read int64
	waited                  time.Duration
}

func (b *Builder) build(ctx context.Context, what kind, base *baseSnapshot, bank Bank) (res result, err error) {
	slot := bank.Context.Slot
	manifestBase := base
	if what == full {
		manifestBase = nil
	}
	contents := func(es epochstakes.Snapshot) epochstakes.VoteContents {
		return voteContents(filepath.Dir(b.db.AcctsDir), es)
	}
	manifest, missing, err := buildManifest(b.chain, bank, contents, manifestBase)
	if err != nil {
		return res, err
	}
	if len(missing) > 0 || manifest.BlockId == nil {
		mlog.Log.Infof("snapshot: only Mithril nodes can start from the one at slot %d: vote accounts not recorded for epochs %v, block ID known: %t", slot, missing, manifest.BlockId != nil)
	}
	hash := manifest.AccountsDb.BankHashInfo.SnapshotHash
	name := Archive{Slot: slot, Hash: base58.Encode(hash[:])}
	if what == incremental {
		name.Base = base.Slot
	}
	res.name = name.fileName()
	partial := filepath.Join(b.cfg.Dir, res.name+partialSuffix)

	p := &pacer{ctx: ctx, rate: newLimiter(b.cfg.BytesPerSecond, rateBurst), busy: b.busy}
	defer func() { res.read, res.waited = p.read, p.waited }()
	a, err := createArchive(partial, p, b.checkSpace)
	if err != nil {
		return res, err
	}
	finished := false
	defer func() {
		if !finished {
			a.abort()
		}
		if err != nil {
			_ = os.Remove(partial)
		}
	}()
	if err := writeMetadata(a, manifest, bank.Statuses); err != nil {
		return res, err
	}

	var foldSeq uint64
	nextId := b.db.LargestFileId.Load() + 1
	if what == full {
		var files []accountsdb.SnapshotFile
		if files, foldSeq, err = b.db.SnapshotFiles(slot); err != nil {
			return res, err
		}
		err = writeFull(a, p, files)
	} else {
		// File IDs must not repeat between a full snapshot and an incremental
		// one that is unpacked on top of it.
		nextId = max(nextId, base.NextFileId)
		var folds []accountsdb.ManifestHeader
		if folds, err = b.db.SnapshotFolds(base.Slot, base.FoldSeq, slot); err != nil {
			return res, err
		}
		_, err = writeIncremental(a, p, b.db, folds, base.Slot, slot, nextId)
	}
	if err != nil {
		return res, err
	}
	finished = true
	if res.written, err = a.finish(); err != nil {
		return res, err
	}
	if err = ctx.Err(); err != nil {
		return res, err
	}
	if err = os.Rename(partial, filepath.Join(b.cfg.Dir, res.name)); err != nil {
		return res, err
	}
	res.accounts = a.accounts
	if what == full {
		res.base = &baseSnapshot{Slot: slot, Hash: name.Hash, Capitalization: bank.Context.Capitalization, FoldSeq: foldSeq, NextFileId: nextId}
		if err := writeBase(b.cfg.Dir, res.base); err != nil {
			// Only a restart needs the file.
			mlog.Log.Warnf("snapshot: %v", err)
		}
	}
	return res, syncDir(b.cfg.Dir)
}

// writeMetadata writes the members that come before the account files, so that
// a reader has the bank before it has downloaded the accounts.
func writeMetadata(a *archive, manifest *snapshot.SnapshotManifest, statuses StatusCache) error {
	if err := a.bytes("version", []byte("1.2.0")); err != nil {
		return err
	}
	want := statuses.Size()
	if err := a.header("snapshots/status_cache", want); err != nil {
		return err
	}
	counted := &countingWriter{w: a.paced}
	if err := statuses.WriteStatusCache(counted); err != nil {
		return err
	}
	if counted.n != want {
		return fmt.Errorf("transaction statuses are %d bytes, not %d", counted.n, want)
	}
	var encoded bytes.Buffer
	if err := manifest.MarshalWithEncoder(bin.NewBinEncoder(&encoded)); err != nil {
		return err
	}
	slot := manifest.Bank.Slot
	return a.bytes(fmt.Sprintf("snapshots/%d/%d", slot, slot), encoded.Bytes())
}

func (b *Builder) checkSpace() error {
	free, err := accountsdb.AvailableDiskBytes(b.cfg.Dir)
	if err != nil {
		return err
	}
	if free < b.cfg.MinFreeBytes {
		return fmt.Errorf("%s has %s free, and %s must stay free for the node", b.cfg.Dir, size(int64(free)), size(int64(b.cfg.MinFreeBytes)))
	}
	return nil
}

// stop cancels the running build and waits until it has let go of its files.
func (b *Builder) stop(closing bool) {
	b.mu.Lock()
	b.closed = true
	cancel, done := b.cancel, b.done
	b.mu.Unlock()
	if done != nil {
		cancel()
		<-done
	}
	if !closing {
		b.mu.Lock()
		b.closed = false
		b.mu.Unlock()
	}
}

// Close ends the running build, if any. Call it before AccountsDB closes.
func (b *Builder) Close() {
	if b != nil {
		b.stop(true)
	}
}

// Rewind runs rewind, which moves the account files back to an earlier slot
// and returns it, while no snapshot is being made. Snapshots of the dropped
// slots are deleted.
func (b *Builder) Rewind(rewind func() (durable uint64, err error)) error {
	if b == nil {
		_, err := rewind()
		return err
	}
	b.stop(false)
	durable, err := rewind()
	if err != nil {
		return err
	}
	if err := b.adopt(durable); err != nil {
		mlog.Log.Warnf("snapshot: after rewinding to slot %d: %v", durable, err)
	}
	return nil
}

func size(n int64) string {
	switch {
	case n >= 10<<30:
		return fmt.Sprintf("%d GiB", n>>30)
	case n >= 10<<20:
		return fmt.Sprintf("%d MiB", n>>20)
	}
	return fmt.Sprintf("%d KiB", (n+1023)>>10)
}

const baseFile = "base.json"

func readBase(dir string) (*baseSnapshot, error) {
	data, err := os.ReadFile(filepath.Join(dir, baseFile))
	if err != nil {
		return nil, err
	}
	base := new(baseSnapshot)
	if err := json.Unmarshal(data, base); err != nil {
		return nil, fmt.Errorf("%s: %w", baseFile, err)
	}
	return base, nil
}

func writeBase(dir string, base *baseSnapshot) error {
	data, err := json.Marshal(base)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, baseFile)
	f, err := os.Create(path + partialSuffix)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	err = errors.Join(err, f.Sync(), f.Close())
	if err != nil {
		return err
	}
	return os.Rename(path+partialSuffix, path)
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
