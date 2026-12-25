package replay

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

const (
	boundaryTestEpoch  = uint64(33)
	boundaryTestParent = (boundaryTestEpoch+1)*100 - 1
	boundaryTestSlot   = boundaryTestParent + 1
)

// leaderBoundaryFixture is a store at the last slot of an epoch, with stakes,
// earned vote credits, and one feature waiting for the next epoch.
type leaderBoundaryFixture struct {
	db     *accountsdb.AccountsDb
	dir    string
	parent LeaderEpochBoundaryParent
	votes  []solana.PublicKey
}

func boundaryFeatureAccount(t *testing.T, gate features.FeatureGate, activatedAt *uint64) *accounts.Account {
	t.Helper()
	data := make([]byte, 9) // pending
	if activatedAt != nil {
		var err error
		data, err = features.MarshalFeatureAcct(&features.FeatureAcct{ActivatedAt: activatedAt})
		require.NoError(t, err)
	}
	return &accounts.Account{Key: gate.Address, Owner: addresses.FeatureAddr, Lamports: 1_000_000, Data: data}
}

func boundaryStakeAccount(t *testing.T, key, voter solana.PublicKey, lamports uint64) *accounts.Account {
	t.Helper()
	stake := &sealevel.StakeStateV2{Status: sealevel.StakeStateV2StatusStake}
	stake.Stake.Stake.Delegation = sealevel.Delegation{VoterPubkey: voter, StakeLamports: lamports, ActivationEpoch: math.MaxUint64, DeactivationEpoch: math.MaxUint64, WarmupCooldownRate: .25}
	data, err := sealevel.MarshalStakeStake(stake)
	require.NoError(t, err)
	return &accounts.Account{Key: key, Owner: addresses.StakeProgramAddr, Lamports: lamports + 2_282_880, Data: data}
}

func newLeaderBoundaryFixture(t *testing.T, pending ...features.FeatureGate) *leaderBoundaryFixture {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	t.Cleanup(db.CloseDb)
	global.ClearPendingStakePubkeys()

	oldCache := sealevel.SysvarCache
	oldVotes := global.VoteCacheSnapshot()
	t.Cleanup(func() {
		sealevel.SysvarCache = oldCache
		for key := range global.VoteCacheSnapshot() {
			global.DeleteVoteCacheItem(key)
		}
		for key, vote := range oldVotes {
			global.PutVoteCacheItem(key, vote)
		}
		for _, epoch := range []uint64{boundaryTestEpoch, boundaryTestEpoch + 1, boundaryTestEpoch + 2} {
			global.ClearEpochStakes(epoch)
		}
		global.EnqueuePendingStakePubkey(boundaryTestParent, solana.PublicKey{0xa0})
		_, err := global.FlushPendingStakePubkeys(dir)
		require.NoError(t, err)
		global.ClearPendingStakePubkeys()
	})
	for key := range oldVotes {
		global.DeleteVoteCacheItem(key)
	}

	fx := &leaderBoundaryFixture{db: db, dir: dir}
	var accts []*accounts.Account
	for i := byte(1); i <= 5; i++ {
		key := solana.PublicKey{0xc0, i}
		bps, collector := uint16(500), key
		vote := &sealevel.VoteStateVersions{Type: sealevel.VoteStateVersionV4, V4: sealevel.VoteState4{
			NodePubkey: solana.PublicKey{0xd0, i}, InflationRewardsCommissionBps: bps,
			InflationRewardsCollector: collector, BlockRevenueCollector: collector,
			EpochCredits: []sealevel.EpochCredits{{Epoch: boundaryTestEpoch, Credits: 1000 + uint64(i), PrevCredits: 10}},
		}}
		data, err := sealevel.MarshalVersionedVoteState(vote)
		require.NoError(t, err)
		accts = append(accts, &accounts.Account{Key: key, Owner: addresses.VoteProgramAddr, Lamports: 1_000_000_000, Data: data})
		global.PutVoteCacheItem(key, vote)
		fx.votes = append(fx.votes, key)
	}
	stakes := map[solana.PublicKey]uint64{}
	for i := uint64(0); i < 60; i++ {
		key := solana.PublicKey{0xa0}
		binary.LittleEndian.PutUint64(key[1:9], i+1)
		voter, lamports := fx.votes[i%5], 7_000_000_000+i*1_000_003
		accts = append(accts, boundaryStakeAccount(t, key, voter, lamports))
		stakes[voter] += lamports
		global.EnqueuePendingStakePubkey(boundaryTestParent, key)
	}
	for _, epoch := range []uint64{boundaryTestEpoch, boundaryTestEpoch + 1} {
		global.PutEpochStakes(epoch, stakes, nil, 5)
	}

	active := features.NewFeaturesDefault()
	activated := uint64(5)
	active.EnableFeature(features.EnablePartitionedEpochReward, activated)
	accts = append(accts, boundaryFeatureAccount(t, features.EnablePartitionedEpochReward, &activated))
	for _, gate := range pending {
		accts = append(accts, boundaryFeatureAccount(t, gate, nil))
	}

	rent := sealevel.NewDefaultRentSysvar()
	schedule := sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100, LeaderScheduleSlotOffset: 100}
	var scheduleData, rewardData bytes.Buffer
	enc := bin.NewBinEncoder(&scheduleData)
	for _, v := range []any{schedule.SlotsPerEpoch, schedule.LeaderScheduleSlotOffset, false, uint64(0), uint64(0)} {
		require.NoError(t, enc.Encode(v))
	}
	require.NoError(t, (&sealevel.SysvarEpochRewards{}).MarshalWithEncoder(bin.NewBinEncoder(&rewardData)))
	clock := sealevel.SysvarClock{Slot: boundaryTestParent, Epoch: boundaryTestEpoch}
	hashes := sealevel.SysvarSlotHashes{{Slot: boundaryTestParent - 1}}
	recent := sealevel.SysvarRecentBlockhashes{{Blockhash: [32]byte{4}}}
	history := sealevel.SysvarSlotHistory{Bits: sealevel.SlotHistoryBitvec{Bits: sealevel.SlotHistoryInner{BlocksLen: 1, Blocks: []uint64{1}}, Len: 64}, NextSlot: boundaryTestParent + 1}
	sysvars := []*accounts.Account{
		{Key: sealevel.SysvarClockAddr, Lamports: 1, Data: clock.MustMarshal()},
		{Key: sealevel.SysvarRentAddr, Lamports: 1, Data: rent.MustMarshal()},
		{Key: sealevel.SysvarEpochScheduleAddr, Lamports: 1, Data: scheduleData.Bytes()},
		{Key: sealevel.SysvarSlotHashesAddr, Lamports: 1, Data: hashes.MustMarshal()},
		{Key: sealevel.SysvarRecentBlockHashesAddr, Lamports: 1, Data: recent.MustMarshal()},
		{Key: sealevel.SysvarSlotHistoryAddr, Lamports: 1, Data: history.MustMarshal()},
		{Key: sealevel.SysvarStakeHistoryAddr, Lamports: 1, Data: make([]byte, 16392)},
		{Key: sealevel.SysvarLastRestartSlotAddr, Lamports: 1, Data: make([]byte, 8)},
		{Key: sealevel.SysvarEpochRewardsAddr, Lamports: 1, Data: rewardData.Bytes()},
	}
	bankSysvars, err := sealevel.NewBankSysvars(boundaryTestParent, sysvars...)
	require.NoError(t, err)
	seedDurableAccounts(t, db, append(accts, sysvars...), boundaryTestParent)
	_, err = global.FlushPendingStakePubkeys(dir)
	require.NoError(t, err)
	sealevel.SysvarCache.Rent.Sysvar = &rent
	sealevel.SysvarCache.Rent.Acct = sysvars[1]

	fx.parent = LeaderEpochBoundaryParent{
		Slot: boundaryTestParent, BlockHeight: 900, Blockhash: solana.Hash{9}, Features: active,
		BankSysvars: bankSysvars, UnrootedRead: db,
		Runtime: &ReplayCtx{CurrentFeatures: active, Capitalization: 500_000_000_000_000, SlotsPerYear: 78_892_314.984,
			Inflation: rewards.Inflation{Initial: 0.08, Terminal: 0.015, Taper: 0.15}},
	}
	return fx
}

// replayTransition crosses the boundary the way ordered replay does.
func (fx *leaderBoundaryFixture) replayTransition(t *testing.T) (*b.Block, *ReplayCtx) {
	t.Helper()
	bank := replayEpochBoundary(fx.db)
	if tail, ok := fx.parent.UnrootedRead.(*unrootedTail); ok {
		bank.readThrough(tail)
		bank.stakesCache = tail.stakesCache
	}
	schedule, _ := fx.parent.BankSysvars.EpochSchedule()
	parentCtx, err := leaderBoundaryParentCtx(fx.db, bank, fx.parent, boundaryTestEpoch)
	require.NoError(t, err)
	runtime := *fx.parent.Runtime
	require.NoError(t, prepareEpochBoundaryFeatureScan(&runtime, runtime.Capitalization, fx.parent.Slot, fx.parent.BankSysvars, bank))
	active, activated, activatedParents := scanAndEnableFeatures(bank, &runtime, boundaryTestSlot, true)
	applyAlpenglowRuntimeFeatureOverrides(active, boundaryTestSlot)
	runtime.CurrentFeatures = active
	block := &b.Block{Slot: boundaryTestSlot, ParentSlot: fx.parent.Slot, Epoch: boundaryTestEpoch + 1, Features: active,
		BlockHeight: fx.parent.BlockHeight + 1, LastBlockhash: fx.parent.Blockhash}
	info := handleEpochTransition(bank, true, parentCtx, &runtime, &schedule, active, block, boundaryTestEpoch, nil, nil)
	plan := RewardPlanForDistribution(info)
	require.NotNil(t, plan)
	t.Cleanup(plan.Discard)
	block.EpochUpdatedAccts = append(block.EpochUpdatedAccts, activated...)
	block.ParentEpochUpdatedAccts = append(block.ParentEpochUpdatedAccts, activatedParents...)
	return block, &runtime
}

func (fx *leaderBoundaryFixture) rewardPlans(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir(fx.dir)
	require.NoError(t, err)
	count := 0
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "reward-plan-") {
			count++
		}
	}
	return count
}

// The parent's last changes are in AccountsDB or still in memory, and the stake
// accounts come from the stakes cache or a scan. None of it may change the
// epoch's first block, or make the leader's differ from replay's.
func TestLeaderEpochBoundaryMatchesReplay(t *testing.T) {
	oldVerify := verifyEpochStakesCache
	verifyEpochStakesCache = true // replay also compares the cache with a scan
	t.Cleanup(func() { verifyEpochStakesCache = oldVerify })

	var want *b.Block
	for _, tc := range []struct {
		name          string
		folded, cache bool
	}{
		{"folded parent, scan", true, false},
		{"folded parent, stakes cache", true, true},
		{"unfolded parent, scan", false, false},
		{"unfolded parent, stakes cache", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newLeaderBoundaryFixture(t, features.SetLamportsPerByteTo1322)
			tail := newUnrootedTail(fx.db, fx.db, 512, 64, fx.dir)
			if tc.cache {
				tail.initStakesCache(context.Background(), fx.db)
				t.Cleanup(tail.closeStakesCache)
				require.NoError(t, tail.stakesCache.WaitHydrated())
			}
			created := solana.PublicKey{0xa1, 1}
			changes := []*accounts.Account{
				boundaryStakeAccount(t, solana.PublicKey{0xa0, 1}, fx.votes[0], 90_000_000_000),
				boundaryStakeAccount(t, created, fx.votes[1], 80_000_000_000),
				{Key: solana.PublicKey{0xa0, 2}, Owner: addresses.SystemProgramAddr},
				{Key: solana.PublicKey{0xa0, 3}, Owner: solana.PublicKey{0x77}, Lamports: 5},
			}
			global.EnqueuePendingStakePubkey(boundaryTestParent, created)
			tail.recordStakeChange(&sealevel.SlotCtx{Slot: boundaryTestParent}, changes)
			if tc.folded {
				_, err := global.FlushPendingStakePubkeys(fx.dir)
				require.NoError(t, err)
				seedDurableAccounts(t, fx.db, changes, boundaryTestParent)
				tail.stakesCache.CommitThrough(boundaryTestParent)
			} else {
				tail.Add(boundaryTestParent, changes, make([]byte, 32))
			}
			fx.parent.UnrootedRead = tail

			votes := global.VoteCacheSnapshot()
			epochs := global.GetAllCachedEpochs()
			cache := sealevel.SysvarCache
			runtime := *fx.parent.Runtime

			leader, err := PrepareLeaderEpochBoundary(context.Background(), fx.db, fx.parent, boundaryTestSlot)
			require.NoError(t, err)

			// Nothing ordered replay reads may have changed.
			require.Equal(t, votes, global.VoteCacheSnapshot())
			require.ElementsMatch(t, epochs, global.GetAllCachedEpochs())
			require.Equal(t, cache, sealevel.SysvarCache)
			require.Equal(t, runtime, *fx.parent.Runtime)
			require.Zero(t, fx.rewardPlans(t), "the leader's reward plan must be deleted")

			block, _ := fx.replayTransition(t)
			require.True(t, global.HasEpochStakes(boundaryTestEpoch+2), "replay publishes the next epoch's stakes")
			require.NotEmpty(t, block.Rewards)
			require.True(t, leader.features.IsActive(features.SetLamportsPerByteTo1322))
			require.True(t, leader.features.Equal(block.Features))
			require.Equal(t, block.EpochStakesPerVoteAcct, leader.stakes)
			require.Equal(t, block.TotalEpochStake, leader.totalStake)
			require.ElementsMatch(t, block.Rewards, leader.receipt.records)
			require.NoError(t, leader.receipt.validate(block))
			require.Greater(t, leader.stakes[fx.votes[1]], uint64(80_000_000_000), "the parent's new stake must count")

			if want == nil {
				want = block
				return
			}
			require.Equal(t, want.EpochStakesPerVoteAcct, block.EpochStakesPerVoteAcct)
			require.ElementsMatch(t, want.Rewards, block.Rewards)
			require.ElementsMatch(t, want.EpochUpdatedAccts, block.EpochUpdatedAccts)
			require.ElementsMatch(t, want.ParentEpochUpdatedAccts, block.ParentEpochUpdatedAccts)
		})
	}
}

// A leader starts while the stakes cache still loads, and gives up its slot
// before the load ends.
func TestLeaderEpochBoundaryStopsWaitingForStakesCache(t *testing.T) {
	fx := newLeaderBoundaryFixture(t)
	tail := newUnrootedTail(fx.db, fx.db, 512, 64, fx.dir)
	tail.stakesCache = newStakesCache() // never hydrated
	fx.parent.UnrootedRead = tail
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := PrepareLeaderEpochBoundary(ctx, fx.db, fx.parent, boundaryTestSlot)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestLeaderEpochBoundaryReceiptIgnoresOrderAndCatchesChanges(t *testing.T) {
	acct := func(key byte, lamports uint64) *accounts.Account {
		return &accounts.Account{Key: solana.PublicKey{key}, Lamports: lamports}
	}
	receipt := &LeaderEpochRewards{
		updated: []*accounts.Account{acct(1, 11), acct(2, 12)}, parents: []*accounts.Account{acct(1, 1), acct(2, 2)},
	}
	block := &b.Block{
		EpochUpdatedAccts:       []*accounts.Account{acct(2, 12), acct(1, 11)},
		ParentEpochUpdatedAccts: []*accounts.Account{acct(2, 2), acct(1, 1)},
	}
	require.NoError(t, receipt.validate(block))
	// Every mismatch must send the block to full verification, not stop replay.
	block.EpochUpdatedAccts[0] = acct(2, 13)
	require.ErrorIs(t, receipt.validate(block), ErrLocalLeaderCommitMismatch)
	block.EpochUpdatedAccts[0] = acct(3, 12)
	block.ParentEpochUpdatedAccts[0] = acct(3, 2)
	require.ErrorIs(t, receipt.validate(block), ErrLocalLeaderCommitMismatch)
	require.ErrorIs(t, (*LeaderEpochRewards)(nil).validate(block), ErrLocalLeaderCommitMismatch)
}

func TestLeaderEpochBoundaryRefusals(t *testing.T) {
	t.Run("program migration", func(t *testing.T) {
		fx := newLeaderBoundaryFixture(t, features.ReplaceSplTokenWithPToken)
		_, err := PrepareLeaderEpochBoundary(context.Background(), fx.db, fx.parent, boundaryTestSlot)
		require.ErrorIs(t, err, ErrLeaderEpochBoundaryUnsupported)
	})
	t.Run("two epochs", func(t *testing.T) {
		fx := newLeaderBoundaryFixture(t)
		_, err := PrepareLeaderEpochBoundary(context.Background(), fx.db, fx.parent, boundaryTestSlot+100)
		require.ErrorIs(t, err, ErrLeaderEpochBoundaryUnsupported)
	})
	t.Run("cancelled", func(t *testing.T) {
		fx := newLeaderBoundaryFixture(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := PrepareLeaderEpochBoundary(ctx, fx.db, fx.parent, boundaryTestSlot)
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, fx.rewardPlans(t))
	})
	t.Run("unreadable parent", func(t *testing.T) {
		fx := newLeaderBoundaryFixture(t)
		fx.parent.UnrootedRead = failingReader{reader: fx.db, key: fx.votes[0]}
		_, err := PrepareLeaderEpochBoundary(context.Background(), fx.db, fx.parent, boundaryTestSlot)
		require.ErrorContains(t, err, "read failed", "a vote account that cannot be read must not be treated as missing")
		require.Zero(t, fx.rewardPlans(t))
	})
}

type failingReader struct {
	reader sealevel.AccountReader
	key    solana.PublicKey
}

func (r failingReader) GetAccount(slot uint64, key solana.PublicKey) (*accounts.Account, error) {
	if key == r.key {
		return nil, errors.New("read failed")
	}
	return r.reader.GetAccount(slot, key)
}
