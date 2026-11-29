package replay

import (
	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/addresses"

	"github.com/gagliardetto/solana-go"
)

type metadataAccountReader func(uint64, solana.PublicKey) (*accounts.Account, error)

func (read metadataAccountReader) GetAccount(slot uint64, key solana.PublicKey) (*accounts.Account, error) {
	return read(slot, key)
}

func (read metadataAccountReader) GetAccountWithDataLimit(slot uint64, key solana.PublicKey, limit uint64) (*accounts.Account, error) {
	account, err := read(slot, key)
	if err == nil && account != nil && uint64(len(account.Data)) > limit {
		return nil, accountsdb.ErrAccountDataLimit
	}
	return account, err
}

type metadataFailingAccounts struct {
	accounts.Accounts
	err    error
	failed bool
}

func (view *metadataFailingAccounts) GetAccount(key *[32]byte) (*accounts.Account, error) {
	if *key == addresses.SystemProgramAddr && !view.failed {
		view.failed = true
		return nil, view.err
	}
	return view.Accounts.GetAccount(key)
}
