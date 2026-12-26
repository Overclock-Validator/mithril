package snapshot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"golang.org/x/sync/errgroup"
)

// ErrWrongAccounts means that a snapshot's accounts are not the ones its
// manifest was made for. The snapshot must not be used.
var ErrWrongAccounts = errors.New("the snapshot's accounts do not match its manifest")

// accountsCheck recomputes the accounts hash and the capitalization of a
// snapshot while it is unpacked, for comparison with the manifest.
//
// Every version of an account is added while its file is in memory, so that
// nothing is read back for the great majority that have only one version. When
// the index then picks the newest version of each account, the older ones are
// read and taken out again.
type accountsCheck struct {
	dirs    *appendVecDirs
	readers chan struct{} // bounds the reads of older versions

	mu   sync.Mutex
	sum  accountsSum
	mark accountsSum

	older atomic.Uint64
}

type accountsSum struct {
	hash     lthash.LtHash
	lamports uint64
	accounts uint64
}

func (s *accountsSum) add(o *accountsSum) {
	s.hash.MixIn(&o.hash)
	s.lamports += o.lamports
	s.accounts += o.accounts
}

func (s *accountsSum) remove(o *accountsSum) {
	s.hash.MixOut(&o.hash)
	s.lamports -= o.lamports
	s.accounts -= o.accounts
}

// accountsAdder adds up accounts on one goroutine.
type accountsAdder struct {
	accountsSum
	hasher lthash.AccountHasher
	one    lthash.LtHash
}

var accountsAdders = sync.Pool{New: func() any { return new(accountsAdder) }}

func (a *accountsAdder) account(acct *accounts.Account) {
	a.accounts++
	if acct.Lamports == 0 {
		return // closed
	}
	a.hasher.HashInto(&a.one, acct)
	a.hash.MixIn(&a.one)
	a.lamports += acct.Lamports
}

// settle passes the total to apply and makes a ready for reuse.
func (c *accountsCheck) settle(a *accountsAdder, apply func(*accountsSum)) {
	c.mu.Lock()
	apply(&a.accountsSum)
	c.mu.Unlock()
	a.accountsSum = accountsSum{}
	accountsAdders.Put(a)
}

func newAccountsCheck(dirs *appendVecDirs) *accountsCheck {
	return &accountsCheck{dirs: dirs, readers: make(chan struct{}, snapshotIndexEntryBuilderWorkers())}
}

// addFile adds the accounts of one file, which entries describe.
func (c *accountsCheck) addFile(data []byte, entries []accountsdb.AccountIndexEntry) error {
	a := accountsAdders.Get().(*accountsAdder)
	var acct accounts.Account
	for i := range entries {
		if err := accountsdb.AccountInFile(data, entries[i].Offset, &acct); err != nil {
			return err
		}
		a.account(&acct)
	}
	c.settle(a, c.sum.add)
	return nil
}

// removeOlder takes out versions that a newer one replaces. It reorders old.
func (c *accountsCheck) removeOlder(ctx context.Context, old []shardRequest) error {
	c.older.Add(uint64(len(old)))
	sort.Slice(old, func(i, j int) bool {
		a, b := &old[i].v, &old[j].v
		if a.FileId != b.FileId {
			return a.FileId < b.FileId
		}
		return a.Offset < b.Offset
	})
	const chunk = 64
	g, ctx := errgroup.WithContext(ctx)
	for len(old) > 0 && ctx.Err() == nil {
		part := old[:min(chunk, len(old))]
		old = old[len(part):]
		c.readers <- struct{}{}
		g.Go(func() error {
			defer func() { <-c.readers }()
			return c.removeChunk(part)
		})
	}
	return g.Wait()
}

func (c *accountsCheck) removeChunk(old []shardRequest) (err error) {
	a := accountsAdders.Get().(*accountsAdder)
	var f *os.File
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()
	buf := make([]byte, 4096)
	var open accountsdb.AccountIndexEntry
	var acct accounts.Account
	for i := range old {
		at := &old[i].v
		if f == nil || at.FileId != open.FileId || at.Slot != open.Slot {
			if f != nil {
				_ = f.Close()
			}
			dir := c.dirs.dirs[at.FileId%c.dirs.n()]
			if f, err = os.Open(filepath.Join(dir, accountsdb.SegmentDataName(at.Slot, at.FileId))); err != nil {
				return err
			}
			open = *at
		}
		n, err := f.ReadAt(buf, int64(at.Offset))
		if err != nil && err != io.EOF {
			return err
		}
		raw := buf[:n]
		if size := accountsdb.AccountRecordSize(raw); size > uint64(len(raw)) && n == len(buf) {
			if size > maxAccountRecord {
				return fmt.Errorf("account %s at %d.%d+%d is %d bytes", old[i].k, at.Slot, at.FileId, at.Offset, size)
			}
			if uint64(cap(buf)) < size {
				buf = make([]byte, size)
			}
			raw = buf[:size]
			if _, err := f.ReadAt(raw, int64(at.Offset)); err != nil {
				return err
			}
		}
		if err := accountsdb.AccountInFile(raw, 0, &acct); err != nil {
			return err
		}
		if acct.Key != old[i].k {
			return fmt.Errorf("expected account %s at %d.%d+%d, found %s", old[i].k, at.Slot, at.FileId, at.Offset, acct.Key)
		}
		a.account(&acct)
	}
	c.settle(a, c.sum.remove)
	return nil
}

// maxAccountRecord is above the largest account with its header.
const maxAccountRecord = 11 << 20

// verify compares the accounts with what m says about them.
func (c *accountsCheck) verify(m *SnapshotManifest) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if m.LtHash == nil {
		return fmt.Errorf("%w: it has no accounts hash", ErrWrongAccounts)
	}
	if !c.sum.hash.Equals(m.LtHash) {
		return fmt.Errorf("%w: accounts hash %x at slot %d, expected %x", ErrWrongAccounts, c.sum.hash.Checksum(), m.Bank.Slot, m.LtHash.Checksum())
	}
	if c.sum.lamports != m.Bank.Capitalization {
		return fmt.Errorf("%w: %d lamports at slot %d, expected %d", ErrWrongAccounts, c.sum.lamports, m.Bank.Slot, m.Bank.Capitalization)
	}
	return nil
}

func (c *accountsCheck) report() {
	mlog.Log.Infof("Snapshot accounts match the manifest: accounts hash and capitalization of %d accounts (%d older versions left out)",
		c.sum.accounts, c.older.Load())
}

// removeDownloaded deletes the archives that were saved to dir, given the
// paths or URLs they came from.
func removeDownloaded(dir string, sources ...string) {
	if dir == "" {
		return
	}
	for _, source := range sources {
		if source == "" {
			continue
		}
		path := filepath.Join(dir, filepath.Base(source))
		if err := os.Remove(path); err == nil {
			mlog.Log.Infof("removed %s", path)
		} else if !os.IsNotExist(err) {
			mlog.Log.Warnf("%v", err)
		}
	}
}
