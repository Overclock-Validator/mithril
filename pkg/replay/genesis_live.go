package replay

import (
	"fmt"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/gagliardetto/solana-go"
)

// liveGenesis is the verified slot-0 bank a live node starts from. Replay and
// block production find it by the identity of its sysvar snapshot, so it only
// ever applies to a block that extends that exact bank.
var liveGenesis atomic.Pointer[GenesisReplayBootstrap]

// SetLiveGenesisParent registers the slot-0 bank before replay starts.
func SetLiveGenesisParent(g *GenesisReplayBootstrap) { liveGenesis.Store(g) }

func liveGenesisParentFor(parent *sealevel.BankSysvars) *GenesisReplayBootstrap {
	if g := liveGenesis.Load(); g != nil && parent != nil && g.sysvars == parent {
		return g
	}
	return nil
}

func orLiveGenesisParent(given []*GenesisReplayBootstrap, parent *sealevel.BankSysvars) []*GenesisReplayBootstrap {
	if len(given) == 0 {
		if g := liveGenesisParentFor(parent); g != nil {
			return []*GenesisReplayBootstrap{g}
		}
	}
	return given
}

// startingGenesisParent returns the slot-0 bank when replay starts from it, and
// nil when it resumes from a later root or a snapshot.
func startingGenesisParent(resume *ResumeState, persisted *state.MithrilState) *GenesisReplayBootstrap {
	if resume != nil || !persisted.IsGenesisLive() || persisted.LastRootedSlot != 0 {
		return nil
	}
	return liveGenesis.Load()
}

func (g *GenesisReplayBootstrap) voteTimestamps() map[solana.PublicKey]sealevel.BlockTimestamp {
	out := make(map[solana.PublicKey]sealevel.BlockTimestamp)
	for _, epoch := range g.metadata.EpochStakes {
		if epoch.Epoch != 0 {
			continue
		}
		for _, vote := range epoch.Votes {
			// ValidateProfile requires never-voted vote accounts.
			out[solana.MustPublicKeyFromBase58(vote.VoteAccount)] = sealevel.BlockTimestamp{}
		}
	}
	return out
}

// openGenesisParentBank builds the executed-parent context for slot 0 before
// the first block arrives. A snapshot start can wait for that block, because
// another validator produces it. At genesis this node may be its leader, and
// the leader needs a published parent first.
func openGenesisParentBank(g *GenesisReplayBootstrap, acctsDb *accountsdb.AccountsDb, persisted *state.MithrilState, schedule *sealevel.SysvarEpochSchedule, tail *unrootedTail, rewardsEnabled bool, ctx *ReplayCtx) (*sealevel.SlotCtx, error) {
	if g == nil || tail == nil {
		return nil, fmt.Errorf("genesis start has no verified slot-0 bank")
	}
	if persisted.ManifestParentBankhash != g.metadata.BankHash {
		return nil, fmt.Errorf("genesis start: state names bank %s, the genesis file builds %s", persisted.ManifestParentBankhash, g.metadata.BankHash)
	}
	first := &b.Block{Slot: 1, Epoch: schedule.GetEpoch(1)}
	if err := configureInitialBlock(acctsDb, first, persisted, schedule); err != nil {
		return nil, err
	}
	tail.initStakeTotals(acctsDb, configuredStakeTotals)
	fork := captureReplayForkState(0, ctx, rewardsEnabled, nil, partitionedRewardsCompletion{}, 0, tail.rewardWindowSlots)
	if err := seedInitialRootAnchor(tail, acctsDb, first, nil, persisted, fork); err != nil {
		return nil, err
	}
	rs, err := ResumeStateFromRootedContext(tail.rootContext, nil)
	if err != nil {
		return nil, err
	}
	return restoredParentSlotCtx(rs, g.sysvars, tail, acctsDb, persisted, 0, ctx)
}
