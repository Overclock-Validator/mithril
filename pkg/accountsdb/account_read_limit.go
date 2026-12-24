package accountsdb

import (
	"errors"
	"fmt"
	"os"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/cockroachdb/pebble/v2"
	"github.com/gagliardetto/solana-go"
)

// ErrAccountDataLimit means an optional read was refused before allocating or
// copying account data larger than its caller's limit. It is not account absence.
var ErrAccountDataLimit = errors.New("account data limit exceeded")

// accountDataBudget charges every output occurrence and attempted cold decode.
// Reservations are monotonic: failed reads and discarded views are not refunded.
// A nil budget preserves the existing unbounded replay/read behavior.
type accountDataBudget struct {
	limit   uint64
	charged atomic.Uint64
}

func (b *accountDataBudget) reserve(size uint64) error {
	if b == nil {
		return nil
	}
	for {
		used := b.charged.Load()
		if size > b.limit-used {
			return accountDataLimitError(size, b.limit-used)
		}
		if b.charged.CompareAndSwap(used, used+size) {
			return nil
		}
	}
}

// GetAccountWithDataLimit preserves GetAccount's source precedence and ownership
// semantics, but rejects oversized data before cloning or decoding it. The limit
// bounds this read's data allocation, not memory already retained by the store.
func (accountsDb *AccountsDb) GetAccountWithDataLimit(slot uint64, pubkey solana.PublicKey, maxDataBytes uint64) (*accounts.Account, error) {
	if accountsDb == nil {
		return nil, ErrNoAccount
	}
	accountsDb.appendVecReadMu.RLock()
	defer accountsDb.appendVecReadMu.RUnlock()
	return accountsDb.getStoredAccountPinnedWithDataLimit(slot, pubkey, maxDataBytes)
}

// GetAccountHeader reads an account's metadata without allocating or reading
// its data payload from disk.
func (accountsDb *AccountsDb) GetAccountHeader(pubkey solana.PublicKey) (*accounts.AccountHeader, error) {
	if accountsDb == nil || accountsDb.Index == nil {
		return nil, ErrNoAccount
	}
	accountsDb.appendVecReadMu.RLock()
	defer accountsDb.appendVecReadMu.RUnlock()
	if cachedAcct, hasAcct, _ := accountsDb.getCachedAccountAndEpoch(pubkey); hasAcct {
		if cachedAcct == nil {
			return nil, ErrNoAccount
		}
		return &accounts.AccountHeader{
			Key:        pubkey,
			Lamports:   cachedAcct.Lamports,
			Owner:      cachedAcct.Owner,
			Executable: cachedAcct.Executable,
			RentEpoch:  cachedAcct.RentEpoch,
			DataLen:    uint64(len(cachedAcct.Data)),
		}, nil
	}
	hdr, err := accountsDb.readIndexedAccountHeader(pubkey)
	if err == ErrNoAccount {
		return nil, ErrNoAccount
	}
	if err != nil {
		if hdr, err = accountsDb.readIndexedAccountHeader(pubkey); err != nil {
			if err == ErrNoAccount {
				return nil, ErrNoAccount
			}
			return nil, fmt.Errorf("accountsdb: read header %s failed after retry: %w", pubkey, err)
		}
	}
	return hdr, nil
}

func (accountsDb *AccountsDb) readIndexedAccountHeader(pubkey solana.PublicKey) (*accounts.AccountHeader, error) {
	acctIdxEntryBytes, c, err := accountsDb.Index.Get(pubkey[:])
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, ErrNoAccount
		}
		return nil, fmt.Errorf("index get: %w", err)
	}
	acctIdxEntry, err := UnmarshalAcctIdxEntry(acctIdxEntryBytes)
	c.Close()
	if err != nil {
		return nil, fmt.Errorf("unmarshal index entry: %w", err)
	}
	appendVecFileName := accountsDb.appendVecPath(acctIdxEntry.Slot, acctIdxEntry.FileId)
	appendVecFile, err := os.Open(appendVecFileName)
	if err != nil {
		return nil, err
	}
	defer appendVecFile.Close()
	if _, err := appendVecFile.Seek(int64(acctIdxEntry.Offset), 0); err != nil {
		return nil, fmt.Errorf("seek %s@%d: %w", appendVecFileName, acctIdxEntry.Offset, err)
	}
	var appendVecAcct AppendVecAccount
	if err := appendVecAcct.unmarshalHeader(appendVecFile); err != nil {
		return nil, fmt.Errorf("unmarshal account header at %s@%d: %w", appendVecFileName, acctIdxEntry.Offset, err)
	}
	if appendVecAcct.Pubkey != pubkey {
		return nil, fmt.Errorf("record at %s@%d holds %s (stale index entry)", appendVecFileName, acctIdxEntry.Offset, appendVecAcct.Pubkey)
	}
	return &accounts.AccountHeader{
		Key:        pubkey,
		Lamports:   appendVecAcct.Lamports,
		Owner:      [32]byte(appendVecAcct.Owner),
		Executable: appendVecAcct.Executable,
		RentEpoch:  appendVecAcct.RentEpoch,
		DataLen:    appendVecAcct.DataLen,
	}, nil
}

func accountDataLimitError(size, limit uint64) error {
	return fmt.Errorf("%w: %d bytes exceeds %d", ErrAccountDataLimit, size, limit)
}
