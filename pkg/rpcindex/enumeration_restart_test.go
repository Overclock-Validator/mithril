package rpcindex

import (
	"context"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/watch"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestEnumerationRetainsEveryWatchedOwnerVersion(t *testing.T) {
	alice, bob, mint, acct := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{3}, solana.PublicKey{4}
	ix, _ := newTestIndexer(t, alice)
	ix.Registry().AddKeys(watch.Key{Key: bob, Kind: watch.Wallet})
	src := &fakeStore{records: []*accounts.Account{tokenAcct(acct, mint, alice, SPLTokenProgram, 0), tokenAcct(acct, mint, bob, SPLTokenProgram, 0)}}
	e, err := NewEnumerator(ix, func() AccountScanner { return src }, accountsdb.ScanRecordsConfig{}, 0)
	require.NoError(t, err)
	require.NoError(t, e.scan(context.Background(), map[solana.PublicKey]bool{alice: true, bob: true}))
	require.True(t, e.Ready(alice))
	require.True(t, e.Ready(bob))
	for _, owner := range []solana.PublicKey{alice, bob} {
		rows, err := ix.Store().TokenAccounts(owner)
		require.NoError(t, err)
		require.Len(t, rows, 1, "each watched owner needs the candidate for the bank where they held it")
	}
}

func TestDroppedDiscoveryInvalidatesRestartReadiness(t *testing.T) {
	wallet := solana.PublicKey{1}
	running, _ := newTestIndexer(t, wallet)
	// A separate, non-running indexer gives deterministic queue-full behavior.
	ix := New(running.Store(), running.Registry())
	src := &fakeStore{}
	e, err := NewEnumerator(ix, func() AccountScanner { return src }, accountsdb.ScanRecordsConfig{}, 0)
	require.NoError(t, err)
	require.NoError(t, e.scan(context.Background(), map[solana.PublicKey]bool{wallet: true}))
	for i := 0; i < queueDepth; i++ {
		ix.CompletedBlock(uint64(i), solana.Hash{}, &b.Block{}, nil, nil)
	}
	mint, acct := solana.PublicKey{3}, solana.PublicKey{4}
	src.records = []*accounts.Account{tokenAcct(acct, mint, wallet, SPLTokenProgram, 0)}
	ix.CompletedBlock(1025, solana.Hash{}, &b.Block{}, nil, []TokenAccountChange{{Owner: wallet, Mint: mint, Account: acct, Program: SPLTokenProgram}})
	require.EqualValues(t, 1, ix.Dropped())
	require.False(t, ix.SignatureGap(), "losing only a token discovery does not lose a transaction")
	ix.CompletedBlock(1026, solana.Hash{}, &b.Block{}, []*Captured{{Signature: solana.Signature{1}}}, nil)
	require.True(t, ix.SignatureGap())
	// A subsequent finalized notice can advance the global watermark over
	// the missing discovery; no owner query ran to notice the in-memory drop.
	require.NoError(t, ix.handle(event{kind: evFinalized, slot: 2000}))
	restarted := New(ix.Store(), ix.Registry())
	require.True(t, restarted.SignatureGap(), "a newer watermark cannot repair missing signatures")
	after, err := NewEnumerator(restarted, func() AccountScanner { return src }, accountsdb.ScanRecordsConfig{}, 2000)
	require.NoError(t, err)
	require.False(t, after.Ready(wallet), "restart must not certify the old marker after a lost discovery")
}

func TestDroppedSignaturesSurviveDrainWithoutFinality(t *testing.T) {
	running, _ := newTestIndexer(t, solana.PublicKey{1})
	ix := New(running.Store(), running.Registry())
	for i := 0; i < queueDepth; i++ {
		ix.CompletedBlock(uint64(i), solana.Hash{}, nil, nil, nil)
	}
	ix.CompletedBlock(1025, solana.Hash{}, nil, []*Captured{{Signature: solana.Signature{1}}}, nil)
	ix.Finalized(1025)
	go ix.Run(t.Context())
	t.Cleanup(func() { <-ix.done })
	ix.Sync()
	require.NoError(t, ix.Err())
	require.True(t, New(ix.Store(), ix.Registry()).SignatureGap())
}

func TestScanCannotRestoreInvalidatedMarker(t *testing.T) {
	wallet := solana.PublicKey{1}
	running, _ := newTestIndexer(t, wallet)
	ix := New(running.Store(), running.Registry())
	src := &fakeStore{afterScan: func() {
		// A write to an already scanned account is lost before the scan commits.
		ix.dropped.Add(1)
		require.NoError(t, ix.persistThrough(10))
	}}
	source := func() AccountScanner { return src }
	e, err := NewEnumerator(ix, source, accountsdb.ScanRecordsConfig{}, 0)
	require.NoError(t, err)
	scanErr := e.scan(t.Context(), map[solana.PublicKey]bool{wallet: true})
	after, err := NewEnumerator(New(ix.Store(), ix.Registry()), source, accountsdb.ScanRecordsConfig{}, 10)
	require.NoError(t, err)
	require.False(t, after.Ready(wallet), "restart must not trust a scan that missed a write")
	require.Error(t, scanErr)
}

func TestEnumeratedTokenWatchSurvivesRestart(t *testing.T) {
	wallet, mint, acct := solana.PublicKey{1}, solana.PublicKey{3}, solana.PublicKey{4}
	ix, _ := newTestIndexer(t, wallet)
	src := &fakeStore{records: []*accounts.Account{tokenAcct(acct, mint, wallet, SPLTokenProgram, 0)}}
	e, err := NewEnumerator(ix, func() AccountScanner { return src }, accountsdb.ScanRecordsConfig{}, 0)
	require.NoError(t, err)
	t.Run("watch limit", func(t *testing.T) {
		defer func(max int) { watch.MaxKeys = max }(watch.MaxKeys)
		other, second := solana.PublicKey{2}, solana.PublicKey{5}
		ix.Registry().AddKeys(watch.Key{Key: other, Kind: watch.Wallet})
		watch.MaxKeys = 3 // Two wallets, one free slot, two token accounts for wallet.
		src.records = append(src.records, tokenAcct(second, mint, wallet, SPLTokenProgram, 0))
		require.ErrorContains(t, e.scan(t.Context(), map[solana.PublicKey]bool{wallet: true, other: true}), "watch limit")
		require.Zero(t, ix.Registry().Kinds(acct)|ix.Registry().Kinds(second))
		require.False(t, e.Ready(wallet))
		require.ErrorIs(t, e.Status(wallet), ErrIndexTooLarge)
		require.True(t, e.Ready(other))
		markers, err := ix.Store().Enumerated()
		require.NoError(t, err)
		require.NotContains(t, markers, wallet)
		require.Contains(t, markers, other)
		watch.MaxKeys = 2
		ix.Registry().AddKeys(watch.Key{Key: acct, Kind: watch.TokenAccount})
		ix.CompletedBlock(1, solana.Hash{1}, nil, nil, []TokenAccountChange{{Owner: wallet, Mint: mint, Account: acct, Program: SPLTokenProgram}})
		ix.Finalized(1)
		ix.Sync()
		require.NoError(t, ix.Err())
		watches, err := ix.Store().Watches()
		require.NoError(t, err)
		require.Empty(t, watches)
		rows, err := ix.Store().TokenAccounts(wallet)
		require.NoError(t, err)
		require.Len(t, rows, 1)
	})
	require.NoError(t, e.scan(context.Background(), map[solana.PublicKey]bool{wallet: true}))
	require.NotZero(t, ix.Registry().Kinds(acct)&watch.TokenAccount)
	// EnableHistory reconstructs the registry from persisted watches plus
	// configured wallets, then trusts enumeration markers at startup.
	reg := watch.NewRegistry()
	reg.AddKeys(watch.Key{Key: wallet, Kind: watch.Wallet})
	persisted, err := ix.Store().Watches()
	require.NoError(t, err)
	for _, w := range persisted {
		reg.AddKeys(watch.Key{Tenant: w.Tenant, Key: w.Addr, Kind: watch.Kind(w.Kind)})
	}
	restarted := New(ix.Store(), reg)
	after, err := NewEnumerator(restarted, func() AccountScanner { return src }, accountsdb.ScanRecordsConfig{}, 0)
	require.NoError(t, err)
	require.True(t, after.Ready(wallet), "persisted marker skips a rescan")
	require.NotZero(t, reg.Kinds(acct)&watch.TokenAccount, "future transactions naming only this idle token account must remain captured")
}
