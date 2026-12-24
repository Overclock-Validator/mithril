package rpcserver

import (
	"context"
	"errors"
	"sync"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/rpcdb"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/watch"
	"github.com/gagliardetto/solana-go"
)

// EnableHistory opens the wallet history store at dir, registers watched
// wallets, and starts the indexer. Replay captures transactions only after
// this.
func (rpcServer *RpcServer) EnableHistory(dir string, genesis solana.Hash, wallets []solana.PublicKey, durableSlot uint64) error {
	rpcServer.lifecycleMu.Lock()
	defer rpcServer.lifecycleMu.Unlock()
	if rpcServer.lifecycle != nil || rpcServer.lifecycleStopped || rpcServer.history != nil {
		return errors.New("wallet history must be configured once before RPC start")
	}
	store, err := rpcdb.Open(dir, genesis)
	if err != nil {
		return err
	}
	registry := watch.NewRegistry()
	persisted, err := store.Watches()
	if err != nil {
		_ = store.Close()
		return err
	}
	keys := make([]watch.Key, 0, len(persisted)+len(wallets))
	firstWallet, hasWallet := durableSlot, false
	for _, w := range persisted {
		keys = append(keys, watch.Key{Tenant: w.Tenant, Key: w.Addr, Kind: watch.Kind(w.Kind)})
		if watch.Kind(w.Kind)&watch.Wallet != 0 {
			firstWallet, hasWallet = min(firstWallet, w.Since), true
		}
	}
	for _, wallet := range wallets {
		keys = append(keys, watch.Key{Key: wallet, Kind: watch.Wallet})
	}
	registry.AddKeys(keys[:len(persisted)]...)
	added := registry.AddKeys(keys[len(persisted):]...)
	if registry.Refused() != 0 {
		_ = store.Close()
		return errors.New("wallet history exceeds the watch limit")
	}
	since, err := store.Watermark()
	if err != nil {
		_ = store.Close()
		return err
	}
	// Replay resumes after the durable bank. A token rescan can recover
	// balances, but not any watched signatures lost before that bank.
	// If persisted watches contain only token rows without an original wallet
	// starting slot, a gap cannot be ruled out.
	if len(persisted) != 0 && since < durableSlot && (!hasWallet || firstWallet < durableSlot) {
		if err := store.MarkSignatureGap(); err != nil {
			_ = store.Close()
			return err
		}
	}
	if len(added) > 0 {
		batch := store.NewBatch()
		for _, k := range added {
			kind := registry.TenantKinds(k.Tenant, k.Key)
			if err := batch.PutWatch(k.Tenant, k.Key, uint8(kind), max(since, durableSlot)); err != nil {
				_ = batch.Close()
				_ = store.Close()
				return err
			}
		}
		if err := batch.Commit(); err != nil {
			_ = store.Close()
			return err
		}
	}
	// Folds and compaction write token owner sidecars from here on; files
	// without one are read whole by the first scan, which writes theirs.
	if rpcServer.acctsDb != nil {
		if err := rpcServer.acctsDb.EnableKeySidecars(rpcindex.TokenOwnerSidecar); err != nil {
			_ = store.Close()
			return err
		}
	}
	ix := rpcindex.New(store, registry)
	enum, err := rpcindex.NewEnumerator(ix, rpcServer.accountScanner, TokenScanConfig, durableSlot)
	if err != nil {
		_ = store.Close()
		return err
	}
	rpcServer.history = ix
	rpcServer.enumerator = enum
	scanCtx, stopScan := context.WithCancel(context.Background())
	indexCtx, stopIndex := context.WithCancel(context.Background())
	var workers sync.WaitGroup
	workers.Go(func() { ix.Run(indexCtx) })
	// Check the recovered store before the first request, even if replay
	// hasn't started yet. Only startup waits for the wallet worker.
	ix.BeginReplay(durableSlot)
	ix.Sync()
	workers.Go(func() { enum.Run(scanCtx) })
	done := make(chan struct{})
	var closeErr error
	stop := sync.OnceFunc(func() {
		stopScan()
		go func() {
			defer close(done)
			// Replay is stopped. Drain its queued events before closing the index.
			ix.Sync()
			stopIndex()
			workers.Wait()
			closeErr = errors.Join(ix.Err(), store.Close())
		}()
	})
	rpcServer.stopWallet = func(ctx context.Context) (bool, error) {
		stop()
		select {
		case <-done:
			return true, closeErr
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	var owners []solana.PublicKey
	for _, k := range keys {
		if registry.Kinds(k.Key)&watch.Wallet != 0 {
			owners = append(owners, k.Key)
		}
	}
	enum.Want(owners...)
	return nil
}

// TokenScanConfig bounds the account store scans that enumerate a newly
// watched wallet's token accounts.
var TokenScanConfig = accountsdb.ScanRecordsConfig{Workers: 2, MaxBytesPerSecond: 1 << 30}

// accountScanner returns the account store replay installed, once it has.
func (rpcServer *RpcServer) accountScanner() rpcindex.AccountScanner {
	s, _ := rpcServer.bankViews.Accounts().(rpcindex.AccountScanner)
	return s
}

// RPCIndexer is the history indexer, or nil when history is disabled.
func (rpcServer *RpcServer) RPCIndexer() *rpcindex.Indexer {
	return rpcServer.history
}

// historyAvailable returns the indexer, or an error when history is off.
func (rpcServer *RpcServer) historyAvailable() (*rpcindex.Indexer, error) {
	if rpcServer.history == nil {
		return nil, &InvalidParamsError{Message: "this node keeps no wallet index for this method; set rpc.serve to wallet or above and configure rpc.watch or rpc.index_wallets"}
	}
	if rpcServer.history.Recovering() || rpcServer.history.Err() != nil {
		return nil, &transactionHistoryNotAvailableError{}
	}
	return rpcServer.history, nil
}
