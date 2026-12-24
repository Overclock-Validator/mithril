package bankview

import (
	"context"
	"errors"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/gagliardetto/solana-go"
)

// StoreAccounts reads a replay working set layered over AccountsDb.
type StoreAccounts struct {
	WorkingSet *accounts.WorkingSet
	DB         *accountsdb.AccountsDb
	Index      *rpcindex.AccountIndex
}

var (
	_ Accounts            = StoreAccounts{}
	_ HeaderAccounts      = StoreAccounts{}
	_ LookupLimitAccounts = StoreAccounts{}
)

// LargestFloor belongs to the same index as this read's candidates.
func (r *Read) LargestFloor() uint64 {
	store, _ := r.accounts.(StoreAccounts)
	return store.Index.LargestFloor()
}

// Candidates uses the index attached to this read, never a replacement bank.
func (r *Read) Candidates(kind string, key solana.PublicKey) ([]solana.PublicKey, error) {
	store, _ := r.accounts.(StoreAccounts)
	return store.Index.Candidates(kind, key)
}

// ModifiedProgramKeys returns candidates written in this bank. A folded
// bank no longer has a complete write set, even when its balances are readable.
func (r *Read) ModifiedProgramKeys(programs map[solana.PublicKey]bool) (map[solana.PublicKey][]solana.PublicKey, error) {
	store, ok := r.accounts.(StoreAccounts)
	if !ok || store.WorkingSet == nil || r.View.Slot <= r.DurableSlot() {
		return nil, ErrNotReady
	}
	keys, ok := store.WorkingSet.ModifiedKeys(r.View.Slot, programs, rpcindex.MaxIndexKeys)
	if !ok {
		return nil, ErrNotReady
	}
	return keys, nil
}

// ModifiedAccountKeys returns the subset of wanted keys written in this bank
// when it is still retained in the working set. ok is false for folded banks or
// synthetic stores without a working set.
func (r *Read) ModifiedAccountKeys(wanted map[[32]byte]struct{}) (map[[32]byte]struct{}, bool) {
	store, ok := r.accounts.(StoreAccounts)
	if !ok || store.WorkingSet == nil || r.View.Slot <= r.DurableSlot() {
		return nil, false
	}
	return store.WorkingSet.ModifiedAccountKeys(r.View.Slot, wanted)
}

func (s StoreAccounts) Generation() uint64 { return s.WorkingSet.Generation() }

func (s StoreAccounts) LookupAt(pubkey [32]byte, maxSlot uint64) (*accounts.Account, bool) {
	return s.WorkingSet.LookupAt(pubkey, maxSlot)
}

func (s StoreAccounts) LookupAtWithDataLimit(pubkey [32]byte, maxSlot uint64, maxDataBytes uint64) (*accounts.Account, bool, error) {
	return s.WorkingSet.LookupAtWithDataLimit(pubkey, maxSlot, maxDataBytes)
}

func (s StoreAccounts) LookupHeaderAt(pubkey [32]byte, maxSlot uint64) (*accounts.AccountHeader, bool) {
	return s.WorkingSet.LookupHeaderAt(pubkey, maxSlot)
}

func (s StoreAccounts) GetDurableHeader(pubkey solana.PublicKey) (*accounts.AccountHeader, error) {
	h, err := s.DB.GetAccountHeader(pubkey)
	if errors.Is(err, accountsdb.ErrNoAccount) {
		return nil, nil
	}
	return h, err
}

func (s StoreAccounts) ReadPublication() (uint64, uint64, bool) { return durablePublication(s.DB) }

// durablePublication combines the store's read-cache epoch, which every fold
// publication advances, with its committed account version, which every
// fold, rewind and recovery advances. A read that overlaps either is retried.
// Reads are refused only while committed state is uncertain after a failed
// change. A fold stages its segment against the old view and fences the
// manifest and index publication. An in-progress version alone is not a failure.
func durablePublication(db *accountsdb.AccountsDb) (uint64, uint64, bool) {
	epoch, through := db.ReadPublication()
	version, _ := db.CommittedAccountVersion()
	return epoch ^ version<<32, through, !db.AccountStateUncertain()
}

func (s StoreAccounts) GetDurable(pubkey solana.PublicKey) (*accounts.Account, error) {
	a, err := s.DB.GetAccount(0, pubkey)
	if errors.Is(err, accountsdb.ErrNoAccount) {
		return nil, nil
	}
	return a, err
}

func (s StoreAccounts) GetDurableBatch(ctx context.Context, pubkeys []solana.PublicKey, maxDataBytes uint64) ([]*accounts.Account, error) {
	if maxDataBytes == NoDataLimit {
		return s.DB.GetAccountsBatchShared(ctx, 0, pubkeys)
	}
	out, _, err := s.DB.GetAccountsBatchSharedWithDataLimit(ctx, 0, pubkeys, maxDataBytes)
	return out, err
}

// ScanAccounts visits every unrooted version of accounts owned by
// cfg.Programs, then every record in the account files (see
// accountsdb.AccountsDb.ScanRecords). The working set goes first: a version
// folded while the files are read is then still seen, because the files
// listed after it include its fold segment.
func (s StoreAccounts) ScanAccounts(ctx context.Context, cfg accountsdb.ScanRecordsConfig, fn func(pubkey, owner [32]byte, lamports uint64, data []byte)) error {
	programs := make(map[[32]byte]bool, len(cfg.Programs))
	for _, p := range cfg.Programs {
		programs[p] = true
	}
	s.WorkingSet.RangeVersions(func(_ uint64, a *accounts.Account) {
		if len(programs) == 0 || programs[a.Owner] {
			fn(a.Key, a.Owner, a.Lamports, a.Data)
		}
	})
	if !s.DB.KeySidecarsEnabled() {
		cfg.Keys = nil // read every file; the caller filters
	}
	_, err := s.DB.ScanRecords(ctx, cfg, fn)
	return err
}

// DurableAccounts reads only the durable store: the account state of a
// rooted bank when no replay working set is attached. With a nil DB every
// account is missing, which serves a bank's scalars alone.
type DurableAccounts struct{ DB *accountsdb.AccountsDb }

var (
	_ Accounts       = DurableAccounts{}
	_ HeaderAccounts = DurableAccounts{}
)

func (DurableAccounts) Generation() uint64 { return 0 }

func (DurableAccounts) LookupAt([32]byte, uint64) (*accounts.Account, bool) { return nil, false }

func (DurableAccounts) LookupHeaderAt([32]byte, uint64) (*accounts.AccountHeader, bool) {
	return nil, false
}

func (d DurableAccounts) GetDurableHeader(pubkey solana.PublicKey) (*accounts.AccountHeader, error) {
	if d.DB == nil {
		return nil, nil
	}
	return StoreAccounts{DB: d.DB}.GetDurableHeader(pubkey)
}

func (d DurableAccounts) ReadPublication() (uint64, uint64, bool) {
	if d.DB == nil {
		return 0, 0, true
	}
	return durablePublication(d.DB)
}

func (d DurableAccounts) GetDurable(pubkey solana.PublicKey) (*accounts.Account, error) {
	if d.DB == nil {
		return nil, nil
	}
	return StoreAccounts{DB: d.DB}.GetDurable(pubkey)
}

func (d DurableAccounts) GetDurableBatch(ctx context.Context, pubkeys []solana.PublicKey, maxDataBytes uint64) ([]*accounts.Account, error) {
	if d.DB == nil {
		return make([]*accounts.Account, len(pubkeys)), nil
	}
	return StoreAccounts{DB: d.DB}.GetDurableBatch(ctx, pubkeys, maxDataBytes)
}
