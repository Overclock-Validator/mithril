package replay

import (
	"bytes"
	"math/big"
	"math/rand"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func makeTestVoteV4Account(t testing.TB, hasBls bool, numAuthVoters int, numEpochCredits int, currentEpoch uint64, rootSlot uint64, voteSlot uint64, ts int64) *accounts.Account {
	t.Helper()
	var vs sealevel.VoteState4
	vs.NodePubkey[0] = 1
	vs.AuthorizedWithdrawer[0] = 2
	vs.InflationRewardsCollector[0] = 3
	vs.BlockRevenueCollector[0] = 4
	vs.InflationRewardsCommissionBps = 500
	vs.BlockRevenueCommissionBps = 1000
	vs.PendingDelegatorRewards = 123456
	if hasBls {
		var bls [48]byte
		bls[0] = 0xAB
		bls[47] = 0xCD
		vs.BlsPubkeyCompressed = &bls
	}
	vs.Votes.SetBaseCap(1)
	vs.Votes.PushBack(sealevel.LandedVote{
		Latency: 2,
		Lockout: sealevel.VoteLockout{Slot: voteSlot, ConfirmationCount: 5},
	})
	r := rootSlot
	vs.RootSlot = &r
	for i := 0; i < numAuthVoters; i++ {
		var pk solana.PublicKey
		pk[0] = byte(i + 10)
		vs.AuthorizedVoters.AuthorizedVoters.Set(currentEpoch-uint64(numAuthVoters-1-i), pk)
	}
	for i := 0; i < numEpochCredits; i++ {
		ep := currentEpoch - uint64(numEpochCredits-1-i)
		vs.EpochCredits = append(vs.EpochCredits, sealevel.EpochCredits{
			Epoch:       ep,
			Credits:     uint64(1000 + i*100),
			PrevCredits: uint64(900 + i*100),
		})
	}
	vs.LastTimestamp = sealevel.BlockTimestamp{Slot: voteSlot, Timestamp: ts}

	v := &sealevel.VoteStateVersions{Type: sealevel.VoteStateVersionV4, V4: vs}
	buf := make([]byte, 3762)
	// Fill tail with non-zero bytes to prove clear() matches WriteVersionedVoteStateInPlace.
	for i := range buf {
		buf[i] = 0xEE
	}
	require.NoError(t, sealevel.WriteVersionedVoteStateInPlace(buf, v))
	return &accounts.Account{Data: buf, Lamports: 1_000_000_000, Owner: a.VoteProgramAddr}
}

func TestVoteRewardFastPatchBitForBitIdentical(t *testing.T) {
	infl := EpochInflationState{MaxPossibleValidatorReward: 1_000_000_000_000, SlotsPerEpoch: 432000, Epoch: 1100}
	rng := rand.New(rand.NewSource(42))

	for _, hasBls := range []bool{false, true} {
		for _, numAV := range []int{1, 2, 5} {
			for _, numEC := range []int{1, 32, 64} {
				for trial := 0; trial < 20; trial++ {
					curEpoch := uint64(1100)
					migEpoch := uint64(1000)
					rootSlot := uint64(475_000_000 + rng.Intn(50))
					voteSlot := uint64(475_000_000 + rng.Intn(50))
					rewardSlot := uint64(475_000_000 + rng.Intn(80))
					finalSlot := uint64(475_000_000 + rng.Intn(80))
					ts := int64(1_795_000_000)
					rewTsNs := (ts + int64(rng.Intn(5)-2)) * 1_000_000_000
					finTsNs := (ts + int64(rng.Intn(5)-2)) * 1_000_000_000
					stake := uint64(1_000_000_000 + rng.Intn(10_000_000_000))
					totalStake := uint64(400_000_000_000_000)

					base := makeTestVoteV4Account(t, hasBls, numAV, numEC, curEpoch, rootSlot, voteSlot, ts)

					// 1. Reward only
					aFast, aSlow := base.Clone(), base.Clone()
					var lFast, lSlow uint64
					voteRewardFastPatchEnabled = true
					okFast, err := applyVoteRewardToAccount(aFast, rewardSlot, rewTsNs, curEpoch, migEpoch, infl, totalStake, stake, &lFast)
					require.NoError(t, err)
					require.True(t, okFast)
					voteRewardFastPatchEnabled = false
					okSlow, err := applyVoteRewardToAccount(aSlow, rewardSlot, rewTsNs, curEpoch, migEpoch, infl, totalStake, stake, &lSlow)
					require.NoError(t, err)
					require.True(t, okSlow)
					require.Equal(t, lSlow, lFast)
					require.True(t, bytes.Equal(aSlow.Data, aFast.Data), "reward-only byte mismatch")

					// 2. Reward + Final cert
					aFast, aSlow = base.Clone(), base.Clone()
					lFast, lSlow = 0, 0
					voteRewardFastPatchEnabled = true
					okFast, err = applyVoteRewardAndFinalCertToAccount(aFast, rewardSlot, rewTsNs, finalSlot, finTsNs, curEpoch, migEpoch, infl, totalStake, stake, &lFast)
					require.NoError(t, err)
					require.True(t, okFast)
					voteRewardFastPatchEnabled = false
					okSlow, err = applyVoteRewardAndFinalCertToAccount(aSlow, rewardSlot, rewTsNs, finalSlot, finTsNs, curEpoch, migEpoch, infl, totalStake, stake, &lSlow)
					require.NoError(t, err)
					require.True(t, okSlow)
					require.Equal(t, lSlow, lFast)
					require.True(t, bytes.Equal(aSlow.Data, aFast.Data), "reward+final byte mismatch")

					// 3. Final cert only
					aFast, aSlow = base.Clone(), base.Clone()
					voteRewardFastPatchEnabled = true
					require.NoError(t, applyFinalCertToAccount(aFast, finalSlot, finTsNs))
					voteRewardFastPatchEnabled = false
					require.NoError(t, applyFinalCertToAccount(aSlow, finalSlot, finTsNs))
					require.True(t, bytes.Equal(aSlow.Data, aFast.Data), "final-only byte mismatch")
				}
			}
		}
	}
	voteRewardFastPatchEnabled = true
}

func BenchmarkVoteRewardMutate652(b *testing.B) {
	infl := EpochInflationState{MaxPossibleValidatorReward: 1_000_000_000_000, SlotsPerEpoch: 432000, Epoch: 1100}
	accts := make([]*accounts.Account, 652)
	for i := range accts {
		accts[i] = makeTestVoteV4Account(b, true, 1, 64, 1100, 475_000_000, 475_000_005, 1_795_000_000)
	}
	for _, tc := range []struct {
		name string
		fast bool
	}{
		{"bincode_slow", false},
		{"inplace_fast", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			voteRewardFastPatchEnabled = tc.fast
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				var leader uint64
				for i := 0; i < 652; i++ {
					_, _ = applyVoteRewardAndFinalCertToAccount(accts[i], 475_000_010+uint64(n), 1_795_000_002_000_000_000, 475_000_012+uint64(n), 1_795_000_003_000_000_000, 1100, 1000, infl, 400_000_000_000_000, 5_000_000_000, &leader)
				}
			}
		})
	}
	voteRewardFastPatchEnabled = true
}

func TestCalculateAlpenglowRewardFastMatchesBigInt(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	// Edge cases + 10,000 random 64-bit / realistic mainnet stake values
	edge := [][4]uint64{
		{0, 432000, 1000, 100},
		{1_000_000_000_000, 432000, 400_000_000_000_000_000, 10_000_000_000_000_000},
		{1<<63 + 12345, 432000, 1<<62 + 999, 1<<60 + 7},
		{^uint64(0), 1, ^uint64(0), ^uint64(0)},
		{^uint64(0), ^uint64(0), ^uint64(0), ^uint64(0)},
		{1_000_000_000_000_000, 1, 1, 1_000_000},
	}
	bigRef := func(infl EpochInflationState, totalStake, validatorStake uint64) (uint64, uint64) {
		if totalStake == 0 || validatorStake == 0 || infl.SlotsPerEpoch == 0 {
			return 0, 0
		}
		num := new(big.Int).Mul(new(big.Int).SetUint64(infl.MaxPossibleValidatorReward), new(big.Int).SetUint64(validatorStake))
		den := new(big.Int).Mul(new(big.Int).SetUint64(infl.SlotsPerEpoch), new(big.Int).SetUint64(totalStake))
		rew := new(big.Int).Div(num, den).Uint64()
		return rew / 2, rew - rew/2
	}
	for _, e := range edge {
		infl := EpochInflationState{MaxPossibleValidatorReward: e[0], SlotsPerEpoch: e[1], Epoch: 1100}
		v1, l1 := bigRef(infl, e[2], e[3])
		v2, l2 := calculateAlpenglowRewardFast(infl, e[2], e[3])
		require.Equal(t, v1, v2, "edge %v", e)
		require.Equal(t, l1, l2, "edge %v", e)
	}
	for i := 0; i < 10000; i++ {
		var mpr, spe, tot, val uint64
		if i%2 == 0 {
			// Realistic mainnet scale (dHi > 0: 432000 * 4e17 ~ 1.7e23 > 2^64)
			mpr = uint64(rng.Int63n(1e16)) + 1
			spe = 432000
			tot = uint64(rng.Int63n(1e18)) + 1e14
			val = uint64(rng.Int63n(int64(tot))) + 1
		} else {
			mpr = rng.Uint64()
			spe = rng.Uint64()
			tot = rng.Uint64()
			val = rng.Uint64()
		}
		infl := EpochInflationState{MaxPossibleValidatorReward: mpr, SlotsPerEpoch: spe, Epoch: 1100}
		v1, l1 := bigRef(infl, tot, val)
		v2, l2 := calculateAlpenglowRewardFast(infl, tot, val)
		require.Equal(t, v1, v2, "i=%d mpr=%d spe=%d tot=%d val=%d", i, mpr, spe, tot, val)
		require.Equal(t, l1, l2, "i=%d", i)
	}
}
