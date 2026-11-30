package sealevel

import (
	"bytes"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/stretchr/testify/require"
)

// An account a transaction published may still be read after later transactions
// of the block replaced it (by an early execution that started before, or by a
// query on the bank). Its data must not be handed to another transaction.
func TestPublishedAccountDataIsNotReused(t *testing.T) {
	const size = 40 << 10
	key := [32]byte{1}
	parent := accounts.NewMemAccounts()
	require.NoError(t, parent.SetAccount(&key, &accounts.Account{Key: key, Lamports: 1, Data: make([]byte, size)}))
	overlay := accounts.NewOverlayAccounts(parent)

	write := func(fill byte) *accounts.Account {
		cur, err := overlay.GetAccount(&key)
		require.NoError(t, err)
		tx := NewTransactionAccountsFromRefs([]*accounts.Account{cur}, []bool{true})
		acct, err := tx.Touch(0)
		require.NoError(t, err)
		for i := range acct.Data {
			acct.Data[i] = fill
		}
		require.NoError(t, accounts.SetTransactionAccounts(overlay, tx.Accounts, tx.Touched))
		tx.ReleaseReplacedPooledBufs()
		return acct
	}
	var published []*accounts.Account
	for fill := byte(1); fill <= 40; fill++ {
		published = append(published, write(fill))
		// A failed transaction gives its buffer back, for others to use.
		cur, err := overlay.GetAccount(&key)
		require.NoError(t, err)
		failed := NewTransactionAccountsFromRefs([]*accounts.Account{cur}, []bool{true})
		acct, err := failed.Touch(0)
		require.NoError(t, err)
		clear(acct.Data)
		failed.ReleaseFailedPooledBufs()
	}
	for i, acct := range published {
		require.True(t, bytes.Equal(acct.Data, bytes.Repeat([]byte{byte(i + 1)}, size)), "version %d changed", i+1)
	}
}

// A buffer a resize replaced within the transaction is not published, so it can
// be used again; the published one cannot.
func TestReplacedBufferIsReusedPublishedOneIsNot(t *testing.T) {
	const size = 100 << 10 // a size no other test uses
	tx := NewTransactionAccountsFromRefs([]*accounts.Account{{Lamports: 1, Data: make([]byte, size)}}, []bool{true})
	acct, err := tx.Touch(0)
	require.NoError(t, err)
	require.Len(t, tx.pooledCowBufs, 1)
	replaced := &acct.Data[0]
	acct.Resize(size+10<<10, 0)
	published := &acct.Data[0]
	tx.ReleaseReplacedPooledBufs()
	require.Empty(t, tx.pooledCowBufs)
	found := false
	for range cowBucketCaps[4] + 1 {
		holder, _ := allocCowBuf(size)
		require.NotSame(t, published, &(*holder)[0])
		found = found || replaced == &(*holder)[0]
	}
	require.True(t, found)
}
