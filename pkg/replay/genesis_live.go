package replay

import (
	"context"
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

// openStartParentBank builds the executed-parent context for the slot replay
// starts after, before the first block arrives. A snapshot start can wait for
// that block, because another validator produces it. In a network that starts at
// genesis, or starts again after every node stopped, this node may be the next
// leader, and a leader needs a published parent.
//
// It returns nil while epoch rewards are being paid out: the first block's own
// setup decides whether such a start is possible.
func openStartParentBank(ctx context.Context, acctsDb *accountsdb.AccountsDb, resume *ResumeState, persisted *state.MithrilState, schedule *sealevel.SysvarEpochSchedule, tail *unrootedTail, fork *replayForkState, runtime *ReplayCtx) (*sealevel.SlotCtx, error) {
	genesis := startingGenesisParent(resume, persisted)
	first := &b.Block{}
	if resume != nil {
		first.Slot = resume.ParentSlot + 1
		first.Epoch = schedule.GetEpoch(first.Slot)
		if err := configureInitialBlockFromResume(acctsDb, first, resume, persisted, schedule); err != nil {
			return nil, err
		}
	} else {
		if genesis == nil {
			return nil, fmt.Errorf("rooted slot %d has neither a resume context nor a verified slot-0 bank", persisted.LastRootedSlot)
		}
		if persisted.ManifestParentBankhash != genesis.metadata.BankHash {
			return nil, fmt.Errorf("state names genesis bank %s, the genesis file builds %s", persisted.ManifestParentBankhash, genesis.metadata.BankHash)
		}
		first.Slot, first.Epoch = 1, schedule.GetEpoch(1)
		if err := configureInitialBlock(acctsDb, first, persisted, schedule); err != nil {
			return nil, err
		}
	}
	tail.initStakeTotals(acctsDb, configuredStakeTotals)
	// Before the bank is published: a leader reads the cache from the tail.
	tail.initStakesCache(ctx, acctsDb)
	if err := seedInitialRootAnchor(tail, acctsDb, first, resume, persisted, fork); err != nil {
		return nil, err
	}
	if rewards, ok := tail.rootBankSysvars.EpochRewards(); ok && rewards.Active {
		return nil, nil
	}
	rs := resume
	if rs == nil {
		var err error
		if rs, err = ResumeStateFromRootedContext(tail.rootContext, nil); err != nil {
			return nil, err
		}
	}
	return restoredParentSlotCtx(rs, tail.rootBankSysvars, tail, acctsDb, persisted, fork.epoch, &tail.rootForkState.ctx)
}
