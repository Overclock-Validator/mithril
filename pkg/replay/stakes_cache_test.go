package replay

import (
	"context"
	"encoding/binary"
	"math"
	"os"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func makeTestStakeAccount(t *testing.T, key, voter solana.PublicKey, lamports, stakeLamports, actEpoch, deactEpoch, credits uint64) *accounts.Account {
	t.Helper()
	st := &sealevel.StakeStateV2{Status: sealevel.StakeStateV2StatusStake}
	st.Stake.Stake.Delegation = sealevel.Delegation{
		VoterPubkey:        voter,
		StakeLamports:      stakeLamports,
		ActivationEpoch:    actEpoch,
		DeactivationEpoch:  deactEpoch,
		WarmupCooldownRate: 0.25,
	}
	st.Stake.Stake.CreditsObserved = credits
	raw, err := sealevel.MarshalStakeStake(st)
	require.NoError(t, err)
	data := make([]byte, 200)
	copy(data, raw)
	return &accounts.Account{
		Key:      key,
		Owner:    addresses.StakeProgramAddr,
		Lamports: lamports,
		Data:     data,
	}
}

func TestStakesCacheHydrationLifecycleForkUnwindAndParity(t *testing.T) {
	db, history, votes := epochScanReuseFixture(t, 128)
	f := &features.Features{}
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 54_000}

	// 1. Hydrate from durable DB at slot 100.
	cache := StartStakesCacheHydration(context.Background(), db)
	t.Cleanup(cache.Close)
	require.NoError(t, cache.WaitHydrated())

	// Parity at base slot 100 against full DB scan.
	baseShards, err := cache.SnapshotShards(100)
	require.NoError(t, err)
	gotBase := scanStakesFromShards(baseShards, 33, 34, history, schedule, f)
	wantBase := legacyBoundaryScan(t, db, 100, history)
	require.Empty(t, diffBoundaryStakeScanResult(gotBase, wantBase))

	// 2. Apply mutations on slot 101:
	//    - New stake account created
	//    - Existing stake account #0 updated (rewarded: stake + credits bumped)
	//    - Existing stake account #1 closed (lamports=0, owner=SystemProgram)
	//    - Existing stake account #2 de-delegated (Status=Initialized)
	//    - Existing stake account #3 written twice in the same slot (newest wins)
	//    - Unrelated non-stake account (ignored)
	keyOf := func(i uint64) solana.PublicKey {
		k := solana.PublicKey{0xa0}
		binary.LittleEndian.PutUint64(k[1:9], i)
		return k
	}
	newKey := solana.PublicKey{0xbb, 1}
	voter1 := solana.PublicKey{1}
	voter2 := solana.PublicKey{2}

	parent0, err := db.GetAccount(100, keyOf(0))
	require.NoError(t, err)
	parent1, err := db.GetAccount(100, keyOf(1))
	require.NoError(t, err)
	parent2, err := db.GetAccount(100, keyOf(2))
	require.NoError(t, err)
	parent3, err := db.GetAccount(100, keyOf(3))
	require.NoError(t, err)

	parentAccts := accounts.NewMemAccounts()
	require.NoError(t, parentAccts.SetAccountWithoutLock(parent0.Key, parent0.Clone()))
	require.NoError(t, parentAccts.SetAccountWithoutLock(parent1.Key, parent1.Clone()))
	require.NoError(t, parentAccts.SetAccountWithoutLock(parent2.Key, parent2.Clone()))
	require.NoError(t, parentAccts.SetAccountWithoutLock(parent3.Key, parent3.Clone()))
	nonStakeKey := solana.PublicKey{0xcc, 9}
	require.NoError(t, parentAccts.SetAccountWithoutLock(nonStakeKey, &accounts.Account{Key: nonStakeKey, Owner: addresses.SystemProgramAddr, Lamports: 500}))

	updated0 := makeTestStakeAccount(t, keyOf(0), voter1, 2_000_000_000, 1_999_000_000, math.MaxUint64, math.MaxUint64, 50)
	closed1 := &accounts.Account{Key: keyOf(1), Owner: addresses.SystemProgramAddr, Lamports: 0}
	initOnlyData, err := sealevel.MarshalStakeStake(&sealevel.StakeStateV2{Status: sealevel.StakeStateV2StatusInitialized})
	require.NoError(t, err)
	deDelegated2 := &accounts.Account{Key: keyOf(2), Owner: addresses.StakeProgramAddr, Lamports: 5_000_000, Data: initOnlyData}
	stale3 := makeTestStakeAccount(t, keyOf(3), voter2, 100, 50, 30, math.MaxUint64, 1)
	final3 := makeTestStakeAccount(t, keyOf(3), voter2, 9_000_000_000, 8_000_000_000, math.MaxUint64, math.MaxUint64, 77)
	createdNew := makeTestStakeAccount(t, newKey, voter2, 3_000_000_000, 2_500_000_000, 33, math.MaxUint64, 0)
	nonStakeWrite := &accounts.Account{Key: nonStakeKey, Owner: addresses.SystemProgramAddr, Lamports: 600}

	slot101Ctx := &sealevel.SlotCtx{Slot: 101, ParentAccts: parentAccts}
	slot101Modified := []*accounts.Account{stale3, updated0, closed1, deDelegated2, final3, createdNew, nonStakeWrite}
	cache.RecordSlot(101, slot101Ctx, slot101Modified)

	// 3. Apply a speculative wrong-fork slot 102, then unwind slot 102!
	forkKey := solana.PublicKey{0xdd, 2}
	cache.RecordSlot(102, &sealevel.SlotCtx{Slot: 102, ParentAccts: accounts.NewMemAccounts()}, []*accounts.Account{
		makeTestStakeAccount(t, forkKey, voter1, 99_000_000_000, 99_000_000_000, math.MaxUint64, math.MaxUint64, 0),
	})
	cache.DropFrom(102)

	// Snapshot at slot 101 BEFORE commit (unrooted overlay) must match DB after folding slot 101.
	unrootedShards, err := cache.SnapshotShards(101)
	require.NoError(t, err)
	gotUnrooted := scanStakesFromShards(unrootedShards, 33, 34, history, schedule, f)

	// Commit slot 101 into AccountsDB + stake index + StakesCache.
	global.EnqueuePendingStakePubkey(101, newKey)
	_, err = global.FlushPendingStakePubkeys(db.AcctsDir + "/..")
	require.NoError(t, err)
	_, err = db.CommitBatch([]accounts.SlotDelta{{Slot: 101, Delta: []*accounts.Account{updated0, closed1, deDelegated2, final3, createdNew, nonStakeWrite}}}, 101, map[uint64][32]byte{101: {2}}, []byte(`{}`))
	require.NoError(t, err)
	cache.CommitThrough(101)

	want101 := legacyBoundaryScan(t, db, 101, history)
	require.Empty(t, diffBoundaryStakeScanResult(gotUnrooted, want101), "unrooted snapshot must match folded DB scan")

	committedShards, err := cache.SnapshotShards(101)
	require.NoError(t, err)
	gotCommitted := scanStakesFromShards(committedShards, 33, 34, history, schedule, f)
	require.Empty(t, diffBoundaryStakeScanResult(gotCommitted, want101), "committed snapshot must match folded DB scan")

	// 4. Verify in-memory parallel rewards from StakesCache shards match DB-streamed rewards bit-for-bit.
	for _, fullAlpenglow := range []bool{false, true} {
		modeDB := rewards.RewardCalculationMode{
			FullAlpenglow:              fullAlpenglow,
			RewardEpochDelegatedStakes: want101.RewardEpochEffectiveStakes,
		}
		wantRewards, err := rewards.CalculateRewardsStreaming(db, 101, history, nil, votes, rewards.PointValue{Rewards: 1_000_000}, 33, [32]byte{9}, &sealevel.SlotCtx{Features: f}, f, schedule, modeDB)
		require.NoError(t, err)
		t.Cleanup(func() {
			if wantRewards.SpoolDir != "" {
				_ = os.RemoveAll(wantRewards.SpoolDir)
			}
		})

		modeMem := modeDB
		modeMem.InMemory = true
		gotRewards, err := rewards.CalculateRewardsFromShards(nil, 101, history, nil, votes, rewards.PointValue{Rewards: 1_000_000}, 33, [32]byte{9}, &sealevel.SlotCtx{Features: f}, f, schedule, modeMem, committedShards)
		require.NoError(t, err)

		require.Empty(t, gotRewards.SpoolDir)
		require.Equal(t, wantRewards.TotalPoints, gotRewards.TotalPoints)
		require.Equal(t, wantRewards.TotalStakerRewards, gotRewards.TotalStakerRewards)
		require.Equal(t, wantRewards.VoteCommissions, gotRewards.VoteCommissions)
		require.Equal(t, wantRewards.NumStakeRewards, gotRewards.NumStakeRewards)
		require.Equal(t, wantRewards.NumPartitions, gotRewards.NumPartitions)
		require.Equal(t, wantRewards.SelfCollectorRewards, gotRewards.SelfCollectorRewards)
		require.Len(t, gotRewards.ValidatorRewards, len(wantRewards.ValidatorRewards))
		for k, v := range wantRewards.ValidatorRewards {
			require.Equal(t, v.Load(), gotRewards.ValidatorRewards[k].Load())
		}

		// Compare every single staking reward record across all partitions.
		wantByKey := make(map[solana.PublicKey]rewards.PartitionRewardRecord)
		for _, part := range wantRewards.Partitions {
			for _, rec := range part {
				wantByKey[rec.StakePubkey] = rec
			}
		}
		gotByKey := make(map[solana.PublicKey]rewards.PartitionRewardRecord)
		for pIdx, part := range gotRewards.Partitions {
			for _, rec := range part {
				require.Equal(t, uint64(pIdx), rewards.CalculateRewardPartitionForPubkey(rec.StakePubkey, [32]byte{9}, gotRewards.NumPartitions))
				gotByKey[rec.StakePubkey] = rec
			}
		}
		require.Equal(t, wantByKey, gotByKey)
	}
}

func BenchmarkEpochBoundaryStakesCacheInMemory(b *testing.B) {
	b.Run("16384_stakes_matches_reuse_fixture", func(b *testing.B) {
		db, history, votes := epochScanReuseFixture(b, 16384)
		f := &features.Features{}
		schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 54_000}
		cache := StartStakesCacheHydration(context.Background(), db)
		b.Cleanup(cache.Close)
		require.NoError(b, cache.WaitHydrated())

		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			shards, err := cache.SnapshotShards(100)
			require.NoError(b, err)
			scanRes := scanStakesFromShards(shards, 33, 34, history, schedule, f)
			r, err := rewards.CalculateRewardsFromShards(nil, 100, history, nil, votes,
				rewards.PointValue{Rewards: 1_000_000}, 33, [32]byte{7},
				&sealevel.SlotCtx{Features: f}, f, schedule,
				rewards.RewardCalculationMode{InMemory: true, RewardEpochDelegatedStakes: scanRes.RewardEpochEffectiveStakes}, shards)
			require.NoError(b, err)
			require.NotZero(b, r.NumPartitions)
		}
	})

	b.Run("100k_stakes_512_history_64_credits", func(b *testing.B) {
		const (
			stakeCount = 100_000
			voteCount  = 1_000
		)
		var history sealevel.SysvarStakeHistory
		for ep := uint64(400); ep < 912; ep++ {
			history.Update(ep, sealevel.StakeHistoryEntry{
				Effective:    400_000_000_000_000_000,
				Activating:   1_000_000_000_000_000,
				Deactivating: 1_000_000_000_000_000,
			})
		}

		votes := make(map[solana.PublicKey]*sealevel.VoteStateVersions, voteCount)
		voterKeys := make([]solana.PublicKey, voteCount)
		for v := range voteCount {
			var pk solana.PublicKey
			pk[0] = 0x55
			binary.LittleEndian.PutUint64(pk[1:9], uint64(v+1))
			voterKeys[v] = pk
			ec := make([]sealevel.EpochCredits, 64)
			for j := range 64 {
				ep := uint64(912 - 64 + j)
				ec[j] = sealevel.EpochCredits{
					Epoch:       ep,
					PrevCredits: uint64(j) * 400_000,
					Credits:     uint64(j+1) * 400_000,
				}
			}
			votes[pk] = &sealevel.VoteStateVersions{
				Type: sealevel.VoteStateVersionV4,
				V4:   sealevel.VoteState4{InflationRewardsCommissionBps: 500, EpochCredits: ec},
			}
		}

		cache := newReadyStakesCache()
		for i := range stakeCount {
			var pk solana.PublicKey
			pk[0] = byte(i)
			pk[1] = byte(i >> 8)
			binary.LittleEndian.PutUint64(pk[2:10], uint64(i))
			voter := voterKeys[i%voteCount]
			actEp := uint64(100 + (i % 812)) // mix of >512 epochs old and recent
			deactEp := uint64(math.MaxUint64)
			if i%20 == 0 {
				deactEp = 911
			}
			d := sealevel.Delegation{
				VoterPubkey:        voter,
				StakeLamports:      2_000_000_000 + uint64(i)*1000,
				ActivationEpoch:    actEp,
				DeactivationEpoch:  deactEp,
				WarmupCooldownRate: 0.25,
			}
			// 95% observed through previous epoch (910), 5% older
			creditsObs := uint64(63) * 400_000
			if i%20 == 0 {
				creditsObs = uint64(50) * 400_000
			}
			s := stakesShardIndex(pk)
			cache.shards[s][pk] = cache.encodeEntry(&d, creditsObs, d.StakeLamports+3_000_000, 200)
		}

		f := &features.Features{}
		schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 432_000}

		b.ResetTimer()
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			shards, err := cache.SnapshotShards(100)
			require.NoError(b, err)
			scanRes := scanStakesFromShards(shards, 911, 912, &history, schedule, f)
			r, err := rewards.CalculateRewardsFromShards(nil, 100, &history, nil, votes,
				rewards.PointValue{Rewards: 100_000_000_000_000}, 911, [32]byte{7},
				&sealevel.SlotCtx{Features: f}, f, schedule,
				rewards.RewardCalculationMode{InMemory: true, RewardEpochDelegatedStakes: scanRes.RewardEpochEffectiveStakes}, shards)
			require.NoError(b, err)
			require.GreaterOrEqual(b, r.NumPartitions, uint64(20))
		}
	})
}
