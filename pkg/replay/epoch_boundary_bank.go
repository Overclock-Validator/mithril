package replay

import (
	"maps"
	"path/filepath"
	"sync"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/global"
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
	// reader resolves the parent bank's accounts.
	reader sealevel.AccountReader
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
	return &epochBoundaryBank{db: db, reader: db}
}

// leaderEpochBoundary reads the replay tip's caches and changes none of them.
// The caller must check afterwards that replay has not moved on meanwhile.
func leaderEpochBoundary(db *accountsdb.AccountsDb, reader sealevel.AccountReader) *epochBoundaryBank {
	votes := global.VoteCacheSnapshot()
	if votes == nil {
		votes = make(map[solana.PublicKey]*sealevel.VoteStateVersions)
	}
	return &epochBoundaryBank{db: db, reader: reader, private: &privateEpochState{
		votes: votes, epochStakes: epochstakes.NewEpochStakesCache(),
	}}
}

func (e *epochBoundaryBank) GetAccount(slot uint64, pubkey solana.PublicKey) (*accounts.Account, error) {
	return e.reader.GetAccount(slot, pubkey)
}

// scratchDir holds the stake index and the calculation's temporary files.
func (e *epochBoundaryBank) scratchDir() string {
	return filepath.Join(e.db.AcctsDir, "..")
}

func (e *epochBoundaryBank) streamStakes(slot uint64, visit rewards.StakeAccountVisitor) (int, error) {
	return global.StreamStakeAccountsFrom(e.scratchDir(), e.reader, slot, visit)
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
