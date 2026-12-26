package snapshot

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// A download that breaks off is followed by another one, which can be for
// another slot. Only the accounts of the archives that were read to the end
// may count.
func TestAccountsCheckWithOlderVersionsAndABrokenDownload(t *testing.T) {
	root, logs := t.TempDir(), t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "accounts"), 0o755))
	dirs := testAppendVecDirs(t, root)
	sl := NewShardLogger(4, logs)
	sl.check = newAccountsCheck(dirs)
	manifest := &SnapshotManifest{AccountsDb: &AccountsDbFields{}} // no file list, as Agave writes it
	stakes := &stakeIndexCollector{}
	wg := &sync.WaitGroup{}
	pools, err := initWorkerPools(wg, sl, manifest, manifest, dirs, stakes)
	require.NoError(t, err)
	defer pools.Release()

	rng := rand.New(rand.NewSource(1))
	latest := map[solana.PublicKey]*accounts.Account{}
	file := func(slot uint64, incremental, counts bool, keys int) {
		var data bytes.Buffer
		for _, i := range rng.Perm(400)[:keys] {
			a := accountsdb.AppendVecAccount{Pubkey: solana.PublicKey{byte(i), byte(i >> 8), 1}, Lamports: uint64(rng.Intn(4)), Owner: solana.PublicKey{8}, Executable: rng.Intn(2) == 0}
			a.Data = make([]byte, rng.Intn(300))
			if rng.Intn(40) == 0 {
				a.Data = make([]byte, 20_000)
			}
			rng.Read(a.Data)
			a.DataLen = uint64(len(a.Data))
			require.NoError(t, a.Marshal(&data))
			if counts {
				latest[a.Pubkey] = a.ToAccount()
			}
		}
		require.NoError(t, invokeSnapshotTask(wg, pools.appendVecCopying, appendVecCopyingTask{
			Filename: fmt.Sprintf("accounts/%d.%d", slot, slot), Buf: data.Bytes(), FromIncrementalSnapshot: incremental,
		}))
	}
	for slot := uint64(10); slot < 20; slot++ {
		file(slot, false, true, 200)
	}
	require.NoError(t, waitForSnapshotWorkers(wg, pools))
	require.NoError(t, sl.mark())

	for slot := uint64(30); slot < 34; slot++ {
		file(slot, true, false, 100)
	}
	require.NoError(t, waitForSnapshotWorkers(wg, pools))
	require.NoError(t, sl.rollback())
	files, err := filepath.Glob(filepath.Join(root, "accounts", "3*"))
	require.NoError(t, err)
	require.Empty(t, files)

	for slot := uint64(20); slot < 25; slot++ {
		file(slot, true, true, 100)
	}
	require.NoError(t, waitForSnapshotWorkers(wg, pools))
	require.NoError(t, sl.Close(context.Background()))

	var sum, one lthash.LtHash
	var lamports uint64
	for _, a := range latest {
		if a.Lamports > 0 {
			sum.MixIn(one.InitWithAcct(a))
			lamports += a.Lamports
		}
	}
	want := &SnapshotManifest{Bank: &DeserializableVersionedBank{Slot: 24, Capitalization: lamports}, LtHash: &sum}
	require.NoError(t, sl.check.verify(want))
	require.EqualValues(t, len(latest), sl.check.sum.accounts)
	require.EqualValues(t, 10*200+5*100-len(latest), sl.check.older.Load())

	db, err := ingestSSTFiles(t.TempDir(), logs)
	require.NoError(t, err)
	defer db.Close()
	iter, err := db.NewIter(nil)
	require.NoError(t, err)
	indexed := 0
	for iter.First(); iter.Valid(); iter.Next() {
		indexed++
	}
	require.NoError(t, iter.Close())
	require.Equal(t, len(latest), indexed)

	want.Bank.Capitalization++
	require.ErrorIs(t, sl.check.verify(want), ErrWrongAccounts)
	want.Bank.Capitalization--
	want.LtHash = sum.Clone().Add(one.InitWithAcct(&accounts.Account{Lamports: 1}))
	require.ErrorIs(t, sl.check.verify(want), ErrWrongAccounts)
	want.LtHash = nil
	require.ErrorIs(t, sl.check.verify(want), ErrWrongAccounts)
}

// An older version that cannot be read has to stop the build: skipping it
// would report a wrong hash for a good snapshot.
func TestAccountsCheckStopsWhenAFileCannotBeRead(t *testing.T) {
	root := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(root, "accounts"), 0o755))
	sl := NewShardLogger(1, t.TempDir())
	sl.check = newAccountsCheck(testAppendVecDirs(t, root))
	key := solana.PublicKey{1}
	sl.EnqueueRequest(key, accountsdb.AccountIndexEntry{Slot: 5, FileId: 5})
	sl.EnqueueRequest(key, accountsdb.AccountIndexEntry{Slot: 6, FileId: 6})
	require.ErrorIs(t, sl.Close(context.Background()), os.ErrNotExist)
}
