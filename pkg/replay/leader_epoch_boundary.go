package replay

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

// ErrLeaderEpochBoundaryUnsupported marks a boundary whose first block only
// replay can build.
var ErrLeaderEpochBoundaryUnsupported = errors.New("leader cannot build this epoch's first block")

// LeaderEpochBoundaryParent is the last bank of the outgoing epoch, as one
// chain tip publication describes it.
type LeaderEpochBoundaryParent struct {
	Slot         uint64
	BlockHeight  uint64
	Blockhash    solana.Hash
	Features     *features.Features
	BankSysvars  *sealevel.BankSysvars
	UnrootedRead sealevel.AccountReader
	Runtime      *ReplayCtx
}

// LeaderEpochBoundary is what an epoch's first block starts from: the new
// epoch's features and stakes, and the accounts the transition changed.
type LeaderEpochBoundary struct {
	slot       uint64
	features   *features.Features
	stakes     map[solana.PublicKey]uint64
	totalStake uint64
	receipt    *LeaderEpochRewards
}

// leaderBoundaryReader reads the parent for one computation. It fails every
// read once ctx ends, so an abandoned scan stops. The transition code counts
// some unreadable accounts as missing, so the first failure is kept in err.
type leaderBoundaryReader struct {
	ctx    context.Context
	reader sealevel.AccountReader
	err    atomic.Pointer[error]
}

func (r *leaderBoundaryReader) GetAccount(slot uint64, pubkey solana.PublicKey) (*accounts.Account, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	acct, err := r.reader.GetAccount(slot, pubkey)
	if err != nil && !errors.Is(err, accountsdb.ErrNoAccount) {
		failed := fmt.Errorf("read account %s: %w", pubkey, err)
		r.err.CompareAndSwap(nil, &failed)
	}
	return acct, err
}

// GetAccountsBatchShared fails when the parent cannot read in batches. The
// caller then uses GetAccount, which records why.
func (r *leaderBoundaryReader) GetAccountsBatchShared(_ context.Context, slot uint64, keys []solana.PublicKey) ([]*accounts.Account, error) {
	batch, ok := r.reader.(interface {
		GetAccountsBatchShared(context.Context, uint64, []solana.PublicKey) ([]*accounts.Account, error)
	})
	if !ok {
		return nil, errors.ErrUnsupported
	}
	return batch.GetAccountsBatchShared(r.ctx, slot, keys)
}

// PrepareLeaderEpochBoundary computes the epoch transition for a block at slot
// on parent, with the code ordered replay uses. It changes no shared state:
// replay computes the transition again when the block reaches it, and adopts
// the block only if both agree.
//
// The caches it reads follow the replay tip. The caller must drop the result
// unless parent is still the published tip after it returns.
func PrepareLeaderEpochBoundary(ctx context.Context, db *accountsdb.AccountsDb, parent LeaderEpochBoundaryParent, slot uint64) (boundary *LeaderEpochBoundary, err error) {
	if db == nil || parent.Features == nil || parent.BankSysvars == nil || parent.UnrootedRead == nil || parent.Runtime == nil {
		return nil, fmt.Errorf("leader epoch boundary at slot %d: incomplete parent bank %d", slot, parent.Slot)
	}
	schedule, ok := parent.BankSysvars.EpochSchedule()
	if !ok {
		return nil, fmt.Errorf("leader epoch boundary at slot %d: parent %d has no EpochSchedule", slot, parent.Slot)
	}
	parentEpoch, epoch := schedule.GetEpoch(parent.Slot), schedule.GetEpoch(slot)
	if epoch != parentEpoch+1 {
		return nil, fmt.Errorf("%w: slot %d is in epoch %d, its parent %d in epoch %d", ErrLeaderEpochBoundaryUnsupported, slot, epoch, parent.Slot, parentEpoch)
	}

	reader := &leaderBoundaryReader{ctx: ctx, reader: parent.UnrootedRead}
	var plan *rewards.PartitionedRewardPlan
	defer func() {
		// The transition code panics on an unreadable bank. Replay stops on
		// that; a leader only loses its slot.
		if r := recover(); r != nil {
			err = fmt.Errorf("leader epoch boundary at slot %d: %v", slot, r)
		}
		// Later blocks distribute from the plan replay calculates.
		plan.Discard()
		if readErr := reader.err.Load(); readErr != nil {
			err = *readErr
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = ctxErr
		}
		if err != nil {
			boundary = nil
		}
	}()

	started := time.Now()
	bank := leaderEpochBoundary(ctx, db, reader)
	if err := refuseProgramMigrations(bank, slot); err != nil {
		return nil, err
	}

	parentCtx, err := leaderBoundaryParentCtx(db, bank, parent, parentEpoch)
	if err != nil {
		return nil, err
	}
	runtime := *parent.Runtime
	if err := prepareEpochBoundaryFeatureScan(&runtime, runtime.Capitalization, parent.Slot, parent.BankSysvars, bank); err != nil {
		return nil, err
	}
	active, activated, activatedParents := scanAndEnableFeatures(bank, &runtime, slot, true)
	applyAlpenglowRuntimeFeatureOverrides(active, slot)
	runtime.CurrentFeatures = active
	if !active.IsActive(features.EnablePartitionedEpochReward) && !active.IsActive(features.EnablePartitionedEpochRewardsSuperfeature) {
		return nil, fmt.Errorf("%w: partitioned epoch rewards are not active", ErrLeaderEpochBoundaryUnsupported)
	}
	if NanosecondClockAccountAddr(active) != NanosecondClockAccountAddr(parent.Features) {
		return nil, fmt.Errorf("%w: the clock account moves at this boundary", ErrLeaderEpochBoundaryUnsupported)
	}

	block := &b.Block{
		Slot: slot, ParentSlot: parent.Slot, Epoch: epoch, Features: active,
		BlockHeight: parent.BlockHeight + 1, LastBlockhash: parent.Blockhash,
	}
	info := handleEpochTransition(bank, true, parentCtx, &runtime, &schedule, active, block, parentEpoch, nil, nil)
	plan = RewardPlanForDistribution(info)
	// The first partition is paid at the next height, so this block's only
	// epoch updates are the transition's own.
	updated, parents := coalesceEpochAccountUpdates(
		append(block.EpochUpdatedAccts, activated...),
		append(block.ParentEpochUpdatedAccts, activatedParents...),
	)
	mlog.Log.Infof("leader epoch boundary: prepared epoch %d for slot %d on parent %d in %.1f ms (%d accounts)",
		epoch, slot, parent.Slot, float64(time.Since(started).Microseconds())/1000, len(updated))
	return &LeaderEpochBoundary{
		slot: slot, features: active, stakes: block.EpochStakesPerVoteAcct, totalStake: block.TotalEpochStake,
		receipt: &LeaderEpochRewards{updated: updated, parents: parents, records: block.Rewards},
	}, nil
}

// refuseProgramMigrations rejects a boundary that replaces a builtin program.
// Programs are cached by address for the whole process, so a leader running
// the new one would change it under replay, which still runs the old one.
func refuseProgramMigrations(bank *epochBoundaryBank, slot uint64) error {
	for _, gate := range []features.FeatureGate{features.ReplaceSplTokenWithPToken, features.UpgradeBpfStakeProgramToV5} {
		acct, err := bank.GetAccount(slot, gate.Address)
		if err != nil || acct == nil || acct.Owner != a.FeatureAddr {
			continue
		}
		if features.UnmarshalFeatureAcct(acct.Data).ActivatedAt == nil {
			return fmt.Errorf("%w: feature %s replaces a program", ErrLeaderEpochBoundaryUnsupported, gate.Name)
		}
	}
	return nil
}

func leaderBoundaryParentCtx(db *accountsdb.AccountsDb, bank *epochBoundaryBank, parent LeaderEpochBoundaryParent, epoch uint64) (*sealevel.SlotCtx, error) {
	parentCtx := &sealevel.SlotCtx{
		Accounts: accounts.NewMemAccounts(), AccountsDb: db, UnrootedRead: bank.reader,
		Slot: parent.Slot, Epoch: epoch, Features: parent.Features,
		Blockhash: parent.Blockhash, LastBlockhash: parent.Blockhash,
	}
	if err := parent.BankSysvars.RangeAccountViews(func(pubkey solana.PublicKey, acct *accounts.Account) error {
		if acct == nil {
			return nil
		}
		key := [32]byte(pubkey)
		return parentCtx.Accounts.SetAccount(&key, acct.Clone())
	}); err != nil {
		return nil, err
	}
	if err := parentCtx.PublishBankSysvars(parent.BankSysvars); err != nil {
		return nil, err
	}
	return parentCtx, nil
}

// Apply installs the transition on a leader bank built from the same parent,
// before any transaction runs. The receipt goes to replay with the block.
func (e *LeaderEpochBoundary) Apply(slotCtx *sealevel.SlotCtx) (*LeaderEpochRewards, error) {
	if e == nil || slotCtx == nil || slotCtx.Slot != e.slot || slotCtx.BankSysvars() == nil {
		return nil, fmt.Errorf("leader epoch boundary does not match its bank")
	}
	var sysvars []*accounts.Account
	for i, updated := range e.receipt.updated {
		if err := slotCtx.ParentAccts.SetAccountWithoutLock(updated.Key, e.receipt.parents[i].Clone()); err != nil {
			return nil, err
		}
		if err := slotCtx.SetAccount(updated.Key, updated.Clone()); err != nil {
			return nil, err
		}
		slotCtx.RecordModifiedAcct(updated.Key)
		if sealevel.IsBankSysvarAccount(updated.Key) {
			sysvars = append(sysvars, updated)
		}
	}
	bankSysvars, err := slotCtx.BankSysvars().WithAccounts(sysvars...)
	if err != nil {
		return nil, err
	}
	if err := slotCtx.PublishBankSysvars(bankSysvars); err != nil {
		return nil, err
	}
	slotCtx.Features = e.features.Clone()
	slotCtx.VoteAccts, slotCtx.TotalEpochStake = maps.Clone(e.stakes), e.totalStake
	return e.receipt, nil
}
