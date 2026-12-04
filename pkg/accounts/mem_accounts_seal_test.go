package accounts

import (
	"sync"
	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func sealTestKey(i int) [32]byte { return [32]byte{byte(i), byte(i >> 8), 0x77} }

// Streaming replay adds parent accounts while transactions of earlier groups
// read others, and vote rewards add theirs during finalization. Neither may
// write the map that readers of a sealed set use without the lock.
func TestSealedMemAccountsTakesLaterStoresBesideReaders(t *testing.T) {
	const base, added = 200, 2000
	m := NewMemAccounts()
	for i := range base {
		k := sealTestKey(i)
		require.NoError(t, m.SetAccount(&k, &Account{Key: k, Lamports: uint64(i + 1)}))
	}
	m.Seal()
	sealed := len(m.Map)

	var readers sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		readers.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k := sealTestKey(i % (base + added))
				acct, err := m.GetAccount(&k)
				if i%(base+added) < base && (err != nil || acct.Lamports != uint64(i%(base+added)+1)) {
					t.Errorf("sealed account %d: %v, %v", i%(base+added), acct, err)
					return
				}
			}
		})
	}
	keys, accts := make([][32]byte, 0, added), make([]*Account, 0, added)
	for i := range added {
		k := sealTestKey(base + i)
		if i%2 == 0 {
			require.NoError(t, m.SetAccount(&k, &Account{Key: k, Lamports: 9}))
			continue
		}
		keys, accts = append(keys, k), append(accts, &Account{Key: k, Lamports: 9})
	}
	m.SetAccountsIfMissing(keys, accts)
	close(stop)
	readers.Wait()

	require.Len(t, m.Map, sealed)
	require.Len(t, m.AllAccounts(), base+added)
	for i := range added {
		acct, err := m.GetAccountByValue(solana.PublicKey(sealTestKey(base + i)))
		require.NoError(t, err)
		require.Equal(t, uint64(9), acct.Lamports)
	}
}

func TestSealedMemAccountsReplacesAndKeeps(t *testing.T) {
	m := NewMemAccounts()
	a, b, c := sealTestKey(1), sealTestKey(2), sealTestKey(3)
	require.NoError(t, m.SetAccount(&a, &Account{Key: a, Lamports: 1}))
	m.Seal()
	copied := m // every copy sees the same stores
	require.NoError(t, copied.SetAccount(&a, &Account{Key: a, Lamports: 2}))
	m.SetAccountsIfMissing([][32]byte{a, b}, []*Account{{Key: a, Lamports: 3}, {Key: b, Lamports: 4}})
	m.SetAccountsIfMissing([][32]byte{b}, []*Account{{Key: b, Lamports: 5}})

	for key, want := range map[[32]byte]uint64{a: 2, b: 4} {
		acct, err := m.GetAccount(&key)
		require.NoError(t, err)
		require.Equal(t, want, acct.Lamports)
		acct, err = m.GetAccountWithoutLock(key)
		require.NoError(t, err)
		require.Equal(t, want, acct.Lamports)
		require.True(t, m.Has(key))
	}
	require.False(t, m.Has(c))
	require.Len(t, m.AllAccounts(), 2)
	require.Equal(t, [][32]byte{c}, m.MissingAccountKeys([]*Account{{Key: a}, {Key: b}, {Key: c}, nil}))
}
