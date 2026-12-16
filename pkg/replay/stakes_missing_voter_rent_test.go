package replay

import (
	"context"
	"math"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// Agave v4.4.1 runtime/src/bank/partitioned_epoch_rewards/calculation.rs:684-737,
// 2253-2329 and Firedancer src/flamenco/rewards/fd_rewards.c:610-637 queue
// a rent-only rewrite when an active stake has no corresponding vote account.
func TestStakeCacheMissingVoterRentAdjustment(t *testing.T) {
	const epoch, slot, stake = uint64(70), uint64(7100), uint64(1_000_000_000)
	rent := sealevel.NewDefaultRentSysvar()
	reserve := rent.MinimumBalance(200)
	voter, absent := solana.PublicKey{1}, solana.PublicKey{2}
	// A separate vote must earn points so Tower runs reward calculation.
	votes := map[solana.PublicKey]*sealevel.VoteStateVersions{
		voter: {Type: sealevel.VoteStateVersionV4, V4: sealevel.VoteState4{
			EpochCredits: []sealevel.EpochCredits{{Epoch: epoch, Credits: 100}},
		}},
	}
	earning := makeTestStakeAccount(t, solana.PublicKey{3}, voter, stake+reserve, stake, 1, math.MaxUint64, 0)
	short := makeTestStakeAccount(t, solana.PublicKey{4}, absent, stake, stake, 1, math.MaxUint64, 42)
	funded := makeTestStakeAccount(t, solana.PublicKey{5}, absent, stake+reserve, stake, 1, math.MaxUint64, 42)
	all := []*accounts.Account{earning, short, funded}
	cache := newReadyStakesCache()
	cache.RecordSlot(slot-1, nil, all)
	shards, err := cache.SnapshotShards(slot - 1)
	require.NoError(t, err)
	count := 0
	for _, shard := range shards {
		count += len(shard)
	}
	require.Equal(t, len(all), count)
	history := &sealevel.SysvarStakeHistory{}
	bank, err := sealevel.NewBankSysvars(slot-1, &accounts.Account{Key: sealevel.SysvarRentAddr, Lamports: 1, Data: rent.MustMarshal()})
	require.NoError(t, err)

	for _, active := range []bool{false, true} {
		f := &features.Features{}
		if active {
			f.EnableFeature(features.RelaxPostExecMinBalanceCheck, 0)
		}
		ctx := &sealevel.SlotCtx{Slot: slot - 1, Features: f}
		require.NoError(t, ctx.PublishBankSysvars(bank))
		result, err := rewards.CalculateRewardsFromShards(nil, slot, history, nil, votes,
			rewards.PointValue{Rewards: 1000}, epoch, [32]byte{}, ctx, f,
			&sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, rewards.RewardCalculationMode{InMemory: true}, shards)
		require.NoError(t, err)
		require.Len(t, result.Partitions, 1)
		load := func(keys []solana.PublicKey) ([]*accounts.Account, error) {
			out := make([]*accounts.Account, len(keys))
			for i, key := range keys {
				for _, account := range all {
					if account.Key == key {
						out[i] = account
					}
				}
			}
			return out, nil
		}
		updated, _, paid, burned, _ := rewards.DistributeStakingRewardsFromRecords(nil, result.Partitions[0], slot+1, nil,
			result.VoteCommissions, rewards.StakeRewardDistributionConfig{
				BatchLoader: load, AdjustDelegationsForRent: active, Rent: rent, RewardedEpoch: epoch,
			})
		require.Equal(t, uint64(1000), paid)
		require.Zero(t, burned)
		final := short
		for _, account := range updated {
			require.NotNil(t, account)
			require.NotEqual(t, funded.Key, account.Key)
			if account.Key == short.Key {
				final = account
			}
		}
		state, err := sealevel.UnmarshalStakeState(final.Data)
		require.NoError(t, err)
		require.Equal(t, stake, final.Lamports)
		require.Equal(t, uint64(42), state.Stake.Stake.CreditsObserved)
		want, wantCount := stake, uint64(1)
		if active {
			want, wantCount = stake-reserve, 2
		}
		got := state.Stake.Stake.Delegation.StakeLamports
		t.Logf("SIMD-0392=%t, paid=%d, burned=%d, records=%d (want %d), delegated=%d (want %d)", active, paid, burned, result.NumStakeRewards, wantCount, got, want)
		require.Equal(t, want, got, "the missing voter must not prevent a required rent adjustment")
		require.Equal(t, wantCount, result.NumStakeRewards)
	}
}

// These are the six cases from the Agave v4.4.1, Agave master and Firedancer
// rent probes. A top-up after planning must be visible at distribution.
func TestStakeCacheMissingVoterRentVectors(t *testing.T) {
	const epoch, stake, never = uint64(70), uint64(1_000_000_000), uint64(math.MaxUint64)
	rent := sealevel.NewDefaultRentSysvar()
	const reserve = 2_282_880
	require.Equal(t, uint64(reserve), rent.MinimumBalance(200))
	f := &features.Features{}
	f.EnableFeature(features.RelaxPostExecMinBalanceCheck, 0)
	for _, tc := range []struct {
		name                                     string
		activation, deactivation, balance, topUp uint64
		planned                                  bool
		wantStake, wantDeactivation              uint64
	}{
		{"active_short", 1, never, stake, 0, true, 997_717_120, never},
		{"active_funded", 1, never, stake + reserve, 0, false, stake, never},
		{"inert", 1, 69, stake, 0, false, stake, 69},
		{"activating", epoch, never, stake, 0, true, 997_717_120, never},
		{"topped_up", 1, never, stake, reserve, true, stake, never},
		{"depleted", 1, never, 1, 0, true, 0, epoch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := makeTestStakeAccount(t, solana.PublicKey{1}, solana.PublicKey{2}, tc.balance, stake, tc.activation, tc.deactivation, 42)
			cache := newReadyStakesCache()
			cache.RecordSlot(7099, nil, []*accounts.Account{parent})
			shards, err := cache.SnapshotShards(7099)
			require.NoError(t, err)
			mode := rewards.RewardCalculationMode{BoundaryRent: &rent, InMemory: true, FullAlpenglow: true}
			r, err := rewards.CalculateRewardsFromShards(nil, 7100, &sealevel.SysvarStakeHistory{}, nil, nil,
				rewards.PointValue{Rewards: 1000}, epoch, [32]byte{}, &sealevel.SlotCtx{Features: f}, f,
				&sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, mode, shards)
			require.NoError(t, err)
			require.Empty(t, r.ValidatorRewards)
			require.Zero(t, r.TotalStakerRewards)
			require.Equal(t, uint64(1000), r.RewardBudget, "Alpenglow retains its ceiling with zero reported points")
			require.Equal(t, tc.planned, r.NumStakeRewards != 0)
			live := parent.Clone()
			live.Lamports += tc.topUp
			before := live.Clone()
			final := live
			if tc.planned {
				require.Equal(t, uint64(1), r.NumStakeRewards)
				require.Len(t, r.Partitions, 1)
				load := func(key solana.PublicKey) (*accounts.Account, error) { return live, nil }
				updated, _, paid, burned, _ := rewards.DistributeStakingRewardsFromRecords(nil, r.Partitions[0], 7101, load, nil,
					rewards.StakeRewardDistributionConfig{AdjustDelegationsForRent: true, RewardedEpoch: epoch, Rent: rent})
				require.Zero(t, paid)
				require.Zero(t, burned)
				require.Len(t, updated, 1)
				require.NotNil(t, updated[0])
				final = updated[0]
			}
			require.Equal(t, before, live)
			require.Equal(t, tc.balance+tc.topUp, final.Lamports)
			state, err := sealevel.UnmarshalStakeState(final.Data)
			require.NoError(t, err)
			require.Equal(t, uint64(42), state.Stake.Stake.CreditsObserved)
			require.Equal(t, tc.wantStake, state.Stake.Stake.Delegation.StakeLamports)
			require.Equal(t, tc.wantDeactivation, state.Stake.Stake.Delegation.DeactivationEpoch)
		})
	}
}

func TestStakeRewardRentRequiresBankAndAccountMetadata(t *testing.T) {
	f := &features.Features{}
	f.EnableFeature(features.RelaxPostExecMinBalanceCheck, 0)
	record := rewards.StakeDelegationRecord{Delegation: sealevel.Delegation{StakeLamports: 100, ActivationEpoch: 1, DeactivationEpoch: math.MaxUint64}}
	calc := func(rent *sealevel.SysvarRent) error {
		_, err := rewards.CalculateRewardsFromShards(nil, 7100, &sealevel.SysvarStakeHistory{}, nil, nil,
			rewards.PointValue{Rewards: 1000}, 70, [32]byte{}, &sealevel.SlotCtx{Features: f}, f,
			&sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, rewards.RewardCalculationMode{InMemory: true, BoundaryRent: rent},
			[][]rewards.StakeDelegationRecord{{record}})
		return err
	}
	require.ErrorContains(t, calc(nil), "missing boundary rent")
	rent := sealevel.NewDefaultRentSysvar()
	require.ErrorContains(t, calc(&rent), "missing stake account metadata")
	record.AccountLamports = 100
	require.ErrorContains(t, calc(&rent), "missing stake account metadata")
	record.DataLen = 197
	require.NoError(t, calc(&rent))
}

func TestStakeRentPlanTowerCreditsAndRounding(t *testing.T) {
	const epoch, stake = uint64(70), uint64(1_000_000_000)
	f := &features.Features{}
	f.EnableFeature(features.RelaxPostExecMinBalanceCheck, 0)
	rent := sealevel.NewDefaultRentSysvar()
	votes := map[solana.PublicKey]*sealevel.VoteStateVersions{}
	for i := byte(1); i <= 4; i++ {
		votes[solana.PublicKey{i}] = &sealevel.VoteStateVersions{Type: sealevel.VoteStateVersionV4, V4: sealevel.VoteState4{
			EpochCredits: []sealevel.EpochCredits{{Epoch: epoch, Credits: 100}},
		}}
	}
	acct := func(i byte, amount, activation, credits uint64) *accounts.Account {
		return makeTestStakeAccount(t, solana.PublicKey{10 + i}, solana.PublicKey{i}, amount, amount, activation, math.MaxUint64, credits)
	}
	earning, activating := acct(1, stake, 1, 0), acct(2, stake, epoch, 42)
	noCredits, dust, absent := acct(3, stake, 1, 100), acct(4, 10000, 1, 7), acct(5, stake, 1, 42)
	plan := func(all ...*accounts.Account) *rewards.StreamingRewardsResult {
		cache := newReadyStakesCache()
		cache.RecordSlot(7099, nil, all)
		shards, err := cache.SnapshotShards(7099)
		require.NoError(t, err)
		r, err := rewards.CalculateRewardsFromShards(nil, 7100, &sealevel.SysvarStakeHistory{}, nil, votes,
			rewards.PointValue{Rewards: 1000}, epoch, [32]byte{}, &sealevel.SlotCtx{Features: f}, f,
			&sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, rewards.RewardCalculationMode{BoundaryRent: &rent, InMemory: true}, shards)
		require.NoError(t, err)
		return r
	}
	// Tower skips the entire plan if the epoch earned no points, including
	// forced credit updates and missing-voter adjustments.
	empty := plan(activating, noCredits, absent)
	require.Zero(t, empty.NumStakeRewards)
	require.Zero(t, empty.RewardBudget)
	require.Empty(t, empty.ValidatorRewards)
	r := plan(earning, activating, noCredits, dust, absent)
	require.Equal(t, uint64(1000), r.RewardBudget)
	require.Len(t, r.Partitions, 1)
	require.Len(t, r.Partitions[0], 5)
	require.Len(t, r.ValidatorRewards, 4)
	require.NotContains(t, r.ValidatorRewards, solana.PublicKey{5})
	byKey := make(map[solana.PublicKey]rewards.PartitionRewardRecord)
	for _, rec := range r.Partitions[0] {
		byKey[rec.StakePubkey] = rec
	}
	require.Positive(t, byKey[earning.Key].RewardLamports)
	for a, want := range map[*accounts.Account]uint64{activating: 100, noCredits: 100, dust: 7, absent: 42} {
		require.Contains(t, byKey, a.Key)
		require.Zero(t, byKey[a.Key].RewardLamports)
		require.Equal(t, want, byKey[a.Key].CreditsObserved)
	}
}

func TestStakeRentPlanMatchesDatabaseHydrationAndCapturedStream(t *testing.T) {
	db, history, votes := epochScanReuseFixture(t, 8)
	delete(votes, solana.PublicKey{1})
	f := &features.Features{}
	f.EnableFeature(features.RelaxPostExecMinBalanceCheck, 0)
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 54000}
	rent := sealevel.NewDefaultRentSysvar()
	mode := rewards.RewardCalculationMode{InMemory: true, BoundaryRent: &rent}
	cache := StartStakesCacheHydration(context.Background(), db)
	t.Cleanup(cache.Close)
	require.NoError(t, cache.WaitHydrated())
	shards, err := cache.SnapshotShards(100)
	require.NoError(t, err)
	cold, err := collectShardsFromDB(db, 100)
	require.NoError(t, err)
	require.NoError(t, verifyStakeRecords(shards, cold))
	ctx := &sealevel.SlotCtx{Features: f}
	value := rewards.PointValue{Rewards: 1_000_000}
	hot, err := rewards.CalculateRewardsFromShards(nil, 100, history, nil, votes, value, 33, [32]byte{}, ctx, f, schedule, mode, shards)
	require.NoError(t, err)
	require.Len(t, hot.Partitions, 1)
	var found bool
	for _, rec := range hot.Partitions[0] {
		if rec.StakePubkey == (solana.PublicKey{0xa0}) {
			found = true
			require.Zero(t, rec.RewardLamports)
		}
	}
	require.True(t, found, "the missing voter still requires a rent adjustment")
	_, spool := captureStakesForEpochBoundary(db, 100, 33, 34, history, schedule, f)
	defer spool.Close()
	for _, source := range [][]rewards.StakeAccountStream{nil, {spool.Stream}} {
		r, err := rewards.CalculateRewardsStreaming(db, 100, history, nil, votes, value, 33, [32]byte{}, ctx, f, schedule, mode, source...)
		require.NoError(t, err)
		require.Len(t, r.Partitions, 1)
		require.ElementsMatch(t, hot.Partitions[0], r.Partitions[0])
	}
}
