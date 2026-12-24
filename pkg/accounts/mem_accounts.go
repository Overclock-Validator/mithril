package accounts

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/base58"
	"github.com/gagliardetto/solana-go"
)

// ErrAccountNotFound indicates that an account key is absent from the store.
var ErrAccountNotFound = errors.New("account not found")

// memAccountsSync is shared by every copy of a MemAccounts.
type memAccountsSync struct {
	mu sync.RWMutex
	// After Seal, Map is never written again and is read without the lock.
	// Later stores go to late, under mu. hasLate is set with the first of them.
	sealed  atomic.Bool
	hasLate atomic.Bool
	late    map[[32]byte]*Account
}

type MemAccounts struct {
	Map  map[[32]byte]*Account
	mu   *sync.RWMutex
	sync *memAccountsSync
}

// A miss is an ordinary step when falling back to parent accounts. Defer the
// diagnostic encoding until it is needed, and copy the key so callers can reuse it.
type missingMemAccountError struct {
	key [32]byte
}

func (e *missingMemAccountError) Error() string {
	return "no such account " + base58.Encode(e.key[:]) + " found"
}

func (e *missingMemAccountError) Unwrap() error {
	return ErrAccountNotFound
}

func newMemAccounts(m map[[32]byte]*Account) MemAccounts {
	s := &memAccountsSync{}
	return MemAccounts{Map: m, mu: &s.mu, sync: s}
}

func NewMemAccounts() MemAccounts {
	return newMemAccounts(make(map[[32]byte]*Account))
}

func NewMemAccountsWithLen(len uint64) MemAccounts {
	return newMemAccounts(make(map[[32]byte]*Account, len))
}

// Seal freezes the accounts stored so far, so that reading one of them takes
// no lock. Accounts can still be stored: they go to a second map that stays
// under the lock. The caller must be the only user of m when it calls Seal.
func (m MemAccounts) Seal() {
	m.sync.sealed.Store(true)
}

// lookup returns the account for pubkey. The caller does not hold the lock.
func (m MemAccounts) lookup(pubkey *[32]byte) (*Account, bool) {
	if !m.sync.sealed.Load() {
		m.mu.RLock()
		acct, ok := m.Map[*pubkey]
		m.mu.RUnlock()
		return acct, ok
	}
	// A late account replaces a sealed one, so late is checked first.
	if m.sync.hasLate.Load() {
		m.mu.RLock()
		acct, ok := m.sync.late[*pubkey]
		m.mu.RUnlock()
		if ok {
			return acct, true
		}
	}
	acct, ok := m.Map[*pubkey]
	return acct, ok
}

// hasLocked reports whether pubkey is stored. The caller holds the lock.
func (m MemAccounts) hasLocked(pubkey *[32]byte) bool {
	if _, ok := m.Map[*pubkey]; ok {
		return true
	}
	_, ok := m.sync.late[*pubkey]
	return ok
}

// setLocked stores acct. The caller holds the lock for writing.
func (m MemAccounts) setLocked(pubkey [32]byte, acct *Account) {
	if !m.sync.sealed.Load() {
		m.Map[pubkey] = acct
		return
	}
	if m.sync.late == nil {
		m.sync.late = make(map[[32]byte]*Account)
	}
	m.sync.late[pubkey] = acct
	m.sync.hasLate.Store(true)
}

// Has reports whether an account is stored for pubkey.
func (m MemAccounts) Has(pubkey [32]byte) bool {
	_, ok := m.lookup(&pubkey)
	return ok
}

// IsSealed reports whether Seal was called.
func (m MemAccounts) IsSealed() bool {
	return m.sync != nil && m.sync.sealed.Load()
}

func (m MemAccounts) GetAccount(pubkey *[32]byte) (*Account, error) {
	acct, ok := m.lookup(pubkey)
	if !ok {
		return nil, &missingMemAccountError{key: *pubkey}
	}
	return acct, nil
}

// GetAccountByValue avoids making a temporary lookup key escape through the
// pointer-based Accounts interface.
func (m MemAccounts) GetAccountByValue(pubkey solana.PublicKey) (*Account, error) {
	acct, ok := m.lookup((*[32]byte)(&pubkey))
	if !ok {
		return nil, &missingMemAccountError{key: pubkey}
	}
	return acct, nil
}

func (m MemAccounts) GetAccountWithoutLock(pubkey solana.PublicKey) (*Account, error) {
	acct, ok := m.sync.late[pubkey]
	if !ok {
		acct, ok = m.Map[pubkey]
	}
	if !ok {
		return nil, &missingMemAccountError{key: pubkey}
	}
	return acct, nil
}

func (m MemAccounts) SetAccount(pubkey *[32]byte, acct *Account) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.setLocked(*pubkey, acct)
	return nil
}

func (m MemAccounts) SetTransactionAccounts(accountStates []*Account, touched []bool) error {
	if err := validateTransactionAccountBatch(accountStates, touched); err != nil {
		return err
	}
	m.setTransactionAccounts(accountStates, touched)
	return nil
}

func (m MemAccounts) setTransactionAccounts(accountStates []*Account, touched []bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for idx, acct := range accountStates {
		if touched[idx] {
			m.setLocked(acct.Key, transactionAccountForStorage(acct))
		}
	}
}

func (m MemAccounts) SetAccountWithoutLock(pubkey solana.PublicKey, acct *Account) error {
	m.setLocked(pubkey, acct)
	return nil
}

func (m MemAccounts) AllAccounts() []*Account {
	m.mu.RLock()
	defer m.mu.RUnlock()
	accts := make([]*Account, 0, len(m.Map)+len(m.sync.late))

	for key, acct := range m.Map {
		if _, replaced := m.sync.late[key]; !replaced {
			accts = append(accts, acct)
		}
	}
	for _, acct := range m.sync.late {
		accts = append(accts, acct)
	}

	return accts
}

// MissingAccountKeys returns the subset of non-nil accounts whose keys are not
// currently present in m, under one read lock for the entire batch.
func (m MemAccounts) MissingAccountKeys(accts []*Account) [][32]byte {
	m.mu.RLock()
	defer m.mu.RUnlock()
	missingIn := func(part []*Account) (missing [][32]byte) {
		for _, a := range part {
			if a == nil {
				continue
			}
			k := [32]byte(a.Key)
			if !m.hasLocked(&k) {
				missing = append(missing, k)
			}
		}
		return missing
	}
	if len(accts) < 256 {
		return missingIn(accts)
	}
	const workers = 4
	var parts [workers][][32]byte
	chunk := (len(accts) + workers - 1) / workers
	var wg sync.WaitGroup
	for w := 1; w < workers; w++ {
		lo, hi := min(w*chunk, len(accts)), min((w+1)*chunk, len(accts))
		wg.Go(func() { parts[w] = missingIn(accts[lo:hi]) })
	}
	parts[0] = missingIn(accts[:chunk])
	wg.Wait()
	missing := parts[0]
	for _, part := range parts[1:] {
		missing = append(missing, part...)
	}
	return missing
}

// SetAccountsIfMissing inserts each (key, acct) whose key is not yet in m,
// acquiring the write lock once for the entire batch.
func (m MemAccounts) SetAccountsIfMissing(keys [][32]byte, accts []*Account) {
	m.mu.Lock()
	for i, k := range keys {
		if !m.hasLocked(&k) {
			m.setLocked(k, accts[i])
		}
	}
	m.mu.Unlock()
}
