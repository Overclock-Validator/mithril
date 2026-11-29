package replay

import (
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/gagliardetto/solana-go"
)

type boundedTestDurable struct {
	sharedAccountDurable
	reads int
}

func (d *boundedTestDurable) GetAccountWithDataLimit(_ uint64, _ solana.PublicKey, limit uint64) (*accounts.Account, error) {
	d.reads++
	if d.acct == nil {
		return nil, accountsdb.ErrNoAccount
	}
	if uint64(len(d.acct.Data)) > limit {
		return nil, fmt.Errorf("%w: test account", accountsdb.ErrAccountDataLimit)
	}
	return d.acct, nil
}
