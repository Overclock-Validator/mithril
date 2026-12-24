package sealevel

import (
	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/gagliardetto/solana-go"
)

// IsInitializedTokenAccount distinguishes token accounts from mints and
// multisigs, including Token-2022 accounts with extensions.
func IsInitializedTokenAccount(account *accounts.Account) bool {
	return account != nil && IsInitializedTokenAccountData(account.Owner, account.Lamports, account.Data)
}

// IsInitializedTokenAccountData also accepts a borrowed account-store record.
func IsInitializedTokenAccountData(program solana.PublicKey, lamports uint64, data []byte) bool {
	if lamports == 0 || (program != solana.TokenProgramID && program != solana.Token2022ProgramID) {
		return false
	}
	validSize := len(data) == 165 || (program == solana.Token2022ProgramID && len(data) > 165 && len(data) != 355 && data[165] == 2)
	return validSize && data[108] != 0
}

// IsInitializedTokenMint checks the base layout used for balance collection.
// Extended mints carry type 1 at byte 165; 355 bytes is reserved for multisigs.
func IsInitializedTokenMint(account *accounts.Account) bool {
	if account == nil || account.Lamports == 0 || (account.Owner != solana.TokenProgramID && account.Owner != solana.Token2022ProgramID) {
		return false
	}
	data := account.Data
	validSize := len(data) == 82 || (account.Owner == solana.Token2022ProgramID && len(data) > 165 && len(data) != 355 && data[165] == 1)
	return validSize && data[45] != 0
}
