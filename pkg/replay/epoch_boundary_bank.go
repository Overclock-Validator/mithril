package replay

import (
	"context"
	"fmt"
	"maps"
	"path/filepath"
	"sync"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

// epochBoundaryBank is the state an epoch transition reads and changes besides
// its block's own accounts: the parent's accounts, the epoch stakes, the vote
// cache, and the Rent and EpochRewards sysvars.
//
// Ordered replay works on the process-wide state. A leader computes the same
// transition before replay has accepted the block, and its block may never be
// accepted, so it reads the parent's state and keeps every change to itself.
type epochBoundaryBank struct {
	db *accountsdb.AccountsDb
	// ctx ends the transition's scans early.
	ctx context.Context
	// reader resolves the parent bank's accounts. tail is the part of them
	// that AccountsDB does not have yet, nil when it has them all.
	reader sealevel.AccountReader
	tail   *unrootedTail
	// stakesCache holds the parent's stake accounts. Without one, the
	// transition scans them.
	stakesCache *StakesCache
	// private holds the leader's changes; nil for ordered replay.
	private *privateEpochState
}

type privateEpochState struct {
	mu          sync.Mutex
	votes       map[solana.PublicKey]*sealevel.VoteStateVersions
	epochStakes *epochstakes.EpochStakesCache
	rent        *sealevel.SysvarRent
}

// replayEpochBoundary is ordered replay's boundary: accounts come from
// AccountsDB, and changes go to the process-wide caches.
func replayEpochBoundary(db *accountsdb.AccountsDb) *epochBoundaryBank {
	return &epochBoundaryBank{db: db, ctx: context.Background(), reader: db}
}

// readThrough makes the parent's accounts the tail's, for a parent that is not
// in AccountsDB yet.
func (e *epochBoundaryBank) readThrough(tail *unrootedTail) {
	e.reader, e.tail = tail, tail
}

// leaderEpochBoundary reads the replay tip's caches and changes none of them.
// The caller must check afterwards that replay has not moved on meanwhile.
func leaderEpochBoundary(ctx context.Context, db *accountsdb.AccountsDb, reader *leaderBoundaryReader) *epochBoundaryBank {
	votes := global.VoteCacheSnapshot()
	if votes == nil {
		votes = make(map[solana.PublicKey]*sealevel.VoteStateVersions)
	}
	bank := &epochBoundaryBank{db: db, ctx: ctx, reader: reader, private: &privateEpochState{
		votes: votes, epochStakes: epochstakes.NewEpochStakesCache(),
	}}
	if tail, ok := reader.reader.(*unrootedTail); ok {
		bank.tail, bank.stakesCache = tail, tail.stakesCache
	}
	return bank
}

func (e *epochBoundaryBank) GetAccount(slot uint64, pubkey solana.PublicKey) (*accounts.Account, error) {
	return e.reader.GetAccount(slot, pubkey)
}

// scratchDir holds the stake index and the calculation's temporary files.
func (e *epochBoundaryBank) scratchDir() string {
	return filepath.Join(e.db.AcctsDir, "..")
}

// accountsBatch returns the account of every key, with nil or an empty account
// where there is none. It returns nil when they cannot be read together: the
// caller then reads one at a time, which reports each failure.
func (e *epochBoundaryBank) accountsBatch(slot uint64, keys []solana.PublicKey) []*accounts.Account {
	reader, ok := e.reader.(interface {
		GetAccountsBatchShared(context.Context, uint64, []solana.PublicKey) ([]*accounts.Account, error)
	})
	if !ok || e.db == nil || e.db.Index == nil || len(keys) == 0 {
		return nil
	}
	batch, err := reader.GetAccountsBatchShared(e.ctx, slot, keys)
	if err != nil || len(batch) != len(keys) {
		return nil
	}
	return batch
}

// stakeShards returns the parent's delegated stake accounts, and whether they
// came from the stakes cache rather than a scan.
func (e *epochBoundaryBank) stakeShards(slot uint64) ([][]rewards.StakeDelegationRecord, bool, error) {
	if e.stakesCache != nil {
		err := e.stakesCache.waitHydrated(e.ctx)
		if err == nil {
			var shards [][]rewards.StakeDelegationRecord
			if shards, err = e.stakesCache.SnapshotShards(slot); err == nil {
				return shards, true, nil
			}
		}
		if e.ctx.Err() != nil {
			return nil, false, e.ctx.Err()
		}
		mlog.Log.Warnf("epoch boundary: stakes cache unavailable (%v), falling back to a scan of the stake accounts", err)
	}
	shards, err := e.scanStakeShards(slot)
	return shards, false, err
}

func (e *epochBoundaryBank) scanStakeShards(slot uint64) ([][]rewards.StakeDelegationRecord, error) {
	if e.db == nil {
		return nil, fmt.Errorf("no AccountsDB to scan for stake accounts")
	}
	if e.tail == nil {
		return collectStakeShards(e.ctx, e.db, nil, slot)
	}
	return collectStakeShards(e.ctx, e.db, e.tail.overlay, slot)
}

func (e *epochBoundaryBank) epochStakesSnapshot(epoch uint64) (epochstakes.Snapshot, bool) {
	if e.private != nil {
		if snapshot, ok := e.private.epochStakes.Snapshot(epoch); ok {
			return snapshot, true
		}
	}
	return global.EpochStakesSnapshot(epoch)
}

func (e *epochBoundaryBank) stakes(epoch uint64) map[solana.PublicKey]uint64 {
	snapshot, ok := e.epochStakesSnapshot(epoch)
	if !ok {
		return nil
	}
	return snapshot.Stakes
}

func (e *epochBoundaryBank) putEpochStakes(epoch uint64, stakes map[solana.PublicKey]uint64, votes map[solana.PublicKey]*epochstakes.VoteAccount, total uint64) {
	if e.private != nil {
		e.private.epochStakes.PutEpoch(epoch, stakes, votes, total)
		return
	}
	global.PutEpochStakes(epoch, stakes, votes, total)
}

func (e *epochBoundaryBank) putVote(pubkey solana.PublicKey, vote *sealevel.VoteStateVersions) {
	if e.private != nil {
		e.private.mu.Lock()
		e.private.votes[pubkey] = vote
		e.private.mu.Unlock()
		return
	}
	global.PutVoteCacheItem(pubkey, vote)
}

func (e *epochBoundaryBank) deleteVote(pubkey solana.PublicKey) {
	if e.private != nil {
		e.private.mu.Lock()
		delete(e.private.votes, pubkey)
		e.private.mu.Unlock()
		return
	}
	global.DeleteVoteCacheItem(pubkey)
}

// votes returns a map the caller may change.
func (e *epochBoundaryBank) votes() map[solana.PublicKey]*sealevel.VoteStateVersions {
	if e.private != nil {
		e.private.mu.Lock()
		defer e.private.mu.Unlock()
		return maps.Clone(e.private.votes)
	}
	return global.VoteCacheSnapshot()
}

func (e *epochBoundaryBank) rent() *sealevel.SysvarRent {
	if e.private != nil {
		return e.private.rent
	}
	return sealevel.SysvarCache.Rent.Sysvar
}

func (e *epochBoundaryBank) setRent(rent *sealevel.SysvarRent, acct *accounts.Account) {
	if e.private != nil {
		e.private.rent = rent
		return
	}
	sealevel.SysvarCache.Rent.Sysvar = rent
	sealevel.SysvarCache.Rent.Acct = acct
}

func (e *epochBoundaryBank) setEpochRewards(epochRewards *sealevel.SysvarEpochRewards, acct *accounts.Account) {
	if e.private != nil {
		return // the leader's copy is in its block's accounts
	}
	sealevel.SysvarCache.EpochRewards.Acct = acct
	sealevel.SysvarCache.EpochRewards.Sysvar = epochRewards
}
