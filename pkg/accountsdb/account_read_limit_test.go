package accountsdb

import (
	"bytes"

	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestGetAccountWithDataLimitDisk(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	acct := foldAcct(1, 100, bytes.Repeat([]byte{7}, 1<<20))
	commitTestBatch(t, db, 100, acct)
	db.CommonAcctsCache.Delete(acct.Key)

	got, err := db.GetAccountWithDataLimit(100, acct.Key, 64)
	require.ErrorIs(t, err, ErrAccountDataLimit)
	require.Nil(t, got)
	require.False(t, db.CommonAcctsCache.Has(acct.Key), "a rejected read must not populate the cache")
	got, err = db.GetAccountWithDataLimit(100, acct.Key, uint64(len(acct.Data)))
	require.NoError(t, err)
	require.Equal(t, acct.Data, got.Data)
	require.Equal(t, acct.Lamports, got.Lamports)
	ordinary, err := db.GetAccount(100, acct.Key)
	require.NoError(t, err)
	require.Equal(t, ordinary, got)

	got, err = db.GetAccountWithDataLimit(100, solana.PublicKey{99}, 0)
	require.ErrorIs(t, err, ErrNoAccount)
	require.Nil(t, got)
	var absent *AccountsDb
	_, err = absent.GetAccountWithDataLimit(100, acct.Key, 0)
	require.ErrorIs(t, err, ErrNoAccount)
}
