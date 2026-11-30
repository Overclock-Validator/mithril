package replay

import (
	"encoding/binary"
	"errors"

	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/gagliardetto/solana-go"
)

const (
	// MaxTxAccountLocks is the protocol's account lock limit once
	// IncreaseTxAccountLockLimit is active.
	MaxTxAccountLocks = 128
	// legacyTxAccountLockLimit applies before IncreaseTxAccountLockLimit.
	legacyTxAccountLockLimit = 64
	// accountLockSetThreshold is the key count from which a set beats a
	// pairwise scan for duplicate detection.
	accountLockSetThreshold = 32
)

var (
	TxErrTooManyAccountLocks = errors.New("TxErrTooManyAccountLocks")
	TxErrAccountLoadedTwice  = errors.New("TxErrAccountLoadedTwice")
)

// TransactionAccountLockLimit returns how many accounts a transaction may
// lock under f.
func TransactionAccountLockLimit(f *features.Features) int {
	if f != nil && f.IsActive(features.IncreaseTxAccountLockLimit) {
		return MaxTxAccountLocks
	}
	return legacyTxAccountLockLimit
}

// ValidateAccountLocks applies the Solana protocol's account lock rules: a
// transaction naming more accounts than the lock limit fails with
// TooManyAccountLocks, otherwise one naming any account twice fails with
// AccountLoadedTwice. Such a transaction can never be processed or charged,
// and a block containing one is invalid. solana-go only rejects duplicate
// keys for v1 messages, so legacy and v0 messages must be checked here.
//
// The account count includes address-table lookups. The keys of a v0 message
// whose lookups are not resolved yet are unknown, so only its static keys are
// checked for duplicates; check the resolved message again once its loaded
// addresses are appended.
func ValidateAccountLocks(tx *solana.Transaction, f *features.Features) *TransactionError {
	msg := &tx.Message
	numAccounts := len(msg.AccountKeys)
	if msg.GetVersion() == solana.MessageVersionV0 && !msg.IsResolved() {
		numAccounts += msg.AddressTableLookups.NumLookups()
	}
	if numAccounts > TransactionAccountLockLimit(f) {
		return &TransactionError{ErrorType: TransactionErrorTooManyAccountLocks, InstructionError: TxErrTooManyAccountLocks}
	}
	if hasDuplicateAccountKeys(msg.AccountKeys) {
		return &TransactionError{ErrorType: TransactionErrorAccountLoadedTwice, InstructionError: TxErrAccountLoadedTwice}
	}
	return nil
}

func hasDuplicateAccountKeys(keys solana.PublicKeySlice) bool {
	n := len(keys)
	if n <= 1 {
		return false
	}
	if n <= 8 {
		for i := 1; i < n; i++ {
			ki := keys[i]
			for j := 0; j < i; j++ {
				if ki == keys[j] {
					return true
				}
			}
		}
		return false
	}
	if n <= 64 {
		// Stack-resident 128-slot open-addressing hash table: O(N), zero allocs.
		var tab [128]uint8 // stores idx+1 (0 = empty)
		for i := 0; i < n; i++ {
			k := keys[i]
			h := (binary.LittleEndian.Uint64(k[0:8]) ^ binary.LittleEndian.Uint64(k[24:32])) * 0x9e3779b97f4a7c15
			pos := (h >> 57) & 127
			for {
				e := tab[pos]
				if e == 0 {
					tab[pos] = uint8(i + 1)
					break
				}
				if keys[e-1] == k {
					return true
				}
				pos = (pos + 1) & 127
			}
		}
		return false
	}
	seen := make(map[solana.PublicKey]struct{}, n)
	for _, key := range keys {
		if _, ok := seen[key]; ok {
			return true
		}
		seen[key] = struct{}{}
	}
	return false
}
