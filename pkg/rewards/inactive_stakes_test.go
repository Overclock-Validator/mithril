package rewards

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/bankhash"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// This reduced incident fixture holds all unrelated slot effects constant.
// The production reward calculator, spool distributor and bank hasher must
// leave the 33 fully cooled stakes unchanged. See testdata/epoch116/README.md.
func TestEpoch116InactiveStakeBankHash(t *testing.T) {
	var fixture struct {
		ParentBankhash   string `json:"parent_bankhash"`
		Blockhash        string `json:"blockhash"`
		ExpectedBankhash string `json:"expected_bankhash"`
		OriginalBankhash string `json:"original_bankhash"`
		BaseLtHash       []byte `json:"base_accounts_lt_hash"`
		StakeHistory     []byte `json:"stake_history"`
		Stakes           []struct {
			Account                   *accounts.Account     `json:"account"`
			VoteEpochCredits          sealevel.EpochCredits `json:"vote_epoch_credits"`
			OriginalUpdatedDataSHA256 string                `json:"original_updated_data_sha256"`
		} `json:"stakes"`
	}
	raw, err := os.ReadFile("testdata/epoch116/inactive-stakes.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &fixture))
	require.Len(t, fixture.Stakes, 33)

	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	t.Cleanup(db.CloseDb)
	global.ClearPendingStakePubkeys()
	t.Cleanup(global.ClearPendingStakePubkeys)

	parents := accounts.NewMemAccounts()
	var storedAccounts, erroneousUpdates []*accounts.Account
	votes := make(map[solana.PublicKey]*sealevel.VoteStateVersions)
	for _, row := range fixture.Stakes {
		acct := row.Account
		stake, err := sealevel.UnmarshalStakeState(acct.Data)
		require.NoError(t, err)
		require.Equal(t, uint64(114), stake.Stake.Stake.Delegation.DeactivationEpoch)
		require.Equal(t, uint64(115), row.VoteEpochCredits.Epoch)
		voteKey := stake.Stake.Stake.Delegation.VoterPubkey
		votes[voteKey] = &sealevel.VoteStateVersions{
			Type: sealevel.VoteStateVersionV4,
			V4:   sealevel.VoteState4{EpochCredits: []sealevel.EpochCredits{row.VoteEpochCredits}},
		}
		require.NoError(t, parents.SetAccountWithoutLock(acct.Key, acct))
		storedAccounts = append(storedAccounts, acct)
		global.EnqueuePendingStakePubkey(6264000, acct.Key)

		// Independently reconstruct the logged erroneous write, and verify its
		// byte hash before using it to establish the original bad bank hash.
		bad := acct.Clone()
		stake.Stake.Stake.CreditsObserved = row.VoteEpochCredits.Credits
		require.NoError(t, sealevel.MarshalStakeStakeInto(stake, bad.Data))
		require.Equal(t, row.OriginalUpdatedDataSHA256, fmt.Sprintf("%x", sha256.Sum256(bad.Data)))
		erroneousUpdates = append(erroneousUpdates, bad)
	}
	seedDurableAccounts(t, db, storedAccounts, 6264000)
	count, err := global.FlushPendingStakePubkeysThrough(dir, 6264000)
	require.NoError(t, err)
	require.Equal(t, len(fixture.Stakes), count)

	f := &features.Features{}
	f.EnableFeature(features.AccountsLtHash, 0)
	f.EnableFeature(features.RemoveAccountsDeltaHash, 0)
	calculateHash := func(updates []*accounts.Account) string {
		ctx := &sealevel.SlotCtx{
			Features: f, ParentAccts: parents,
			AcctsLtHash: new(lthash.LtHash).InitWithHash(fixture.BaseLtHash),
		}
		return solana.HashFromBytes(bankhash.CalculateBankHash(ctx, nil, updates,
			solana.MustHashFromBase58(fixture.ParentBankhash), 0,
			solana.MustHashFromBase58(fixture.Blockhash))).String()
	}
	require.Equal(t, fixture.OriginalBankhash, calculateHash(erroneousUpdates))

	var history sealevel.SysvarStakeHistory
	require.NoError(t, history.UnmarshalWithDecoder(bin.NewBinDecoder(fixture.StakeHistory)))
	newRateEpoch := uint64(0)
	result, err := CalculateRewardsStreaming(db, 6264000, &history, &newRateEpoch,
		votes, PointValue{Rewards: 12922370184029}, 115, [32]byte{},
		&sealevel.SlotCtx{Features: f}, f, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 54000}, RewardCalculationMode{FullAlpenglow: true})
	require.NoError(t, err)
	updated, _, distributed, burned, _ := DistributeStakingRewardsFromSpool(
		db, result.SpoolDir, result.SpoolSlot, 0, 6264001, nil, result.VoteCommissions, StakeRewardDistributionConfig{})
	require.Zero(t, distributed)
	require.Zero(t, burned)
	require.Equal(t, fixture.ExpectedBankhash, calculateHash(updated))
	require.Zero(t, result.NumStakeRewards)
	require.Equal(t, uint64(1), result.NumPartitions)
	require.Empty(t, updated)
}

func TestStakePointsUseExactCooldown(t *testing.T) {
	// Nine percent of the cluster's effective stake exactly covers all
	// deactivations. Floating-point division leaves one lamport effective.
	history := sealevel.SysvarStakeHistory{{Epoch: 10, Entry: sealevel.StakeHistoryEntry{
		Effective: 500_000_000_000, Deactivating: 45_000_000_000,
	}}}
	rateEpoch := uint64(0)
	parent := features.NewFeaturesDefault()
	parent.EnableFeature(features.ReduceStakeWarmupCooldown, 0)
	f := parent.Clone()
	f.EnableFeature(features.UpgradeBpfStakeProgramToV5_1, 1200)
	activation := sealevel.NewStakeActivationParams(f, &rateEpoch)
	voter := solana.PublicKey{1}
	delegation := &sealevel.Delegation{
		VoterPubkey: voter, StakeLamports: 1_000_000_010,
		ActivationEpoch: 5, DeactivationEpoch: 10, CreditsObserved: 50,
	}
	vote := &sealevel.VoteStateVersions{
		Type: sealevel.VoteStateVersionV4,
		V4: sealevel.VoteState4{EpochCredits: []sealevel.EpochCredits{
			{Epoch: 10, Credits: 50},
			{Epoch: 11, Credits: 150, PrevCredits: 50},
		}},
	}
	votes := map[solana.PublicKey]*sealevel.VoteStateVersions{voter: vote}
	prepared := prepareVoteStatesForPoints(votes)[voter]
	for _, mode := range []struct {
		name          string
		fullAlpenglow bool
	}{
		{"Tower", false},
		{"Alpenglow", true},
	} {
		cfg := RewardCalculationMode{
			FullAlpenglow:              mode.fullAlpenglow,
			RewardEpochDelegatedStakes: map[solana.PublicKey]uint64{voter: 100},
		}
		want := CalculatedStakePoints{NewCreditsObserved: 150, Inactive: mode.fullAlpenglow}
		t.Run(mode.name+"/direct", func(t *testing.T) {
			got := calculateStakePointsAndCredits(solana.PublicKey{2}, &history, delegation, vote, activation, 11, cfg)
			require.Equal(t, want, got)
		})
		t.Run(mode.name+"/prepared", func(t *testing.T) {
			got := calculateStakePointsAndCreditsPrepared(&history, delegation, delegation.CreditsObserved, prepared, activation, 11, cfg)
			require.Equal(t, want, got)
			require.False(t, shouldForceCreditsOnly(got, 100, delegation.ActivationEpoch, 11, delegation.CreditsObserved, cfg))
		})
		t.Run(mode.name+"/activation bank", func(t *testing.T) {
			// The parent still has the old arithmetic when the distribution
			// bank activates SIMD-0391. No reward should be earned in epoch 11.
			cfg.InMemory = true
			shards := [][]StakeDelegationRecord{{{
				Pubkey: solana.PublicKey{2}, Delegation: *delegation, CreditsObserved: 50,
			}}}
			calculate := func(bank *features.Features) *StreamingRewardsResult {
				t.Helper()
				r, err := CalculateRewardsFromShards(nil, 1200, &history, &rateEpoch, votes,
					PointValue{Rewards: 100}, 11, [32]byte{}, &sealevel.SlotCtx{Slot: 1199, Features: parent},
					bank, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, cfg, shards)
				require.NoError(t, err)
				return r
			}
			require.Equal(t, uint64(1), calculate(parent).NumStakeRewards)
			r := calculate(f)
			require.Zero(t, r.NumStakeRewards)
			require.Zero(t, r.TotalStakerRewards)
			require.Empty(t, r.ValidatorRewards)
		})
	}
}

func TestRemoveInactiveStakesFromPartitionedRewards(t *testing.T) {
	const rewardedEpoch, distributionSlot = 70, 7100
	vote := solana.PublicKey{1}
	activating, cooling, cooled, neverEffective := solana.PublicKey{2}, solana.PublicKey{3}, solana.PublicKey{4}, solana.PublicKey{5}
	votes := map[solana.PublicKey]*sealevel.VoteStateVersions{
		vote: {Type: sealevel.VoteStateVersionV4, V4: sealevel.VoteState4{
			EpochCredits: []sealevel.EpochCredits{{Epoch: rewardedEpoch, Credits: 1_000_000}},
		}},
	}
	source := func(visit StakeAccountVisitor) (int, error) {
		stake := sealevel.Delegation{VoterPubkey: vote, StakeLamports: 100, ActivationEpoch: math.MaxUint64, DeactivationEpoch: math.MaxUint64}
		for i := 0; i < 2046; i++ {
			visit(solana.PublicKey{100, byte(i >> 8), byte(i)}, &stake, 0, 3_000_100, 200)
		}
		stake.ActivationEpoch = rewardedEpoch
		visit(activating, &stake, 0, 3_000_100, 200)
		stake.ActivationEpoch, stake.DeactivationEpoch = rewardedEpoch-3, rewardedEpoch
		visit(cooling, &stake, 0, 3_000_100, 200)
		stake.DeactivationEpoch = rewardedEpoch - 1
		visit(cooled, &stake, 1_000_001, 3_000_100, 200)
		stake.ActivationEpoch, stake.DeactivationEpoch = rewardedEpoch, rewardedEpoch
		visit(neverEffective, &stake, 0, 3_000_100, 200)
		return 2050, nil
	}

	for _, tc := range []struct {
		name           string
		removeInactive bool
		records, parts uint64
	}{
		{name: "before activation", records: 2050, parts: 2},
		{name: "after activation", removeInactive: true, records: 2048, parts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := features.NewFeaturesDefault()
			f.EnableFeature(features.ReduceSlotTimeTo200ms, 0)
			if tc.removeInactive {
				f.EnableFeature(features.RemoveInactiveStakes, distributionSlot)
			}
			db := &accountsdb.AccountsDb{AcctsDir: filepath.Join(t.TempDir(), "accounts")}
			mode := RewardCalculationMode{FullAlpenglow: true, RewardEpochDelegatedStakes: map[solana.PublicKey]uint64{vote: 2047 * 100}}
			result, err := CalculateRewardsStreaming(db, distributionSlot, &sealevel.SysvarStakeHistory{}, nil,
				votes, PointValue{Rewards: 1_000_000}, rewardedEpoch, [32]byte{}, &sealevel.SlotCtx{Features: f}, f,
				&sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100}, mode, source)
			require.NoError(t, err)
			require.Equal(t, tc.records, result.NumStakeRewards)
			require.Equal(t, tc.parts, result.NumPartitions)
			paid := make(map[solana.PublicKey]uint64)
			for p := uint32(0); p < uint32(result.NumPartitions); p++ {
				reader, err := NewPartitionReader(result.SpoolDir, result.SpoolSlot, p)
				require.NoError(t, err)
				require.NotNil(t, reader)
				for {
					record, err := reader.Next()
					if err == io.EOF {
						break
					}
					require.NoError(t, err)
					paid[record.StakePubkey] = record.RewardLamports
				}
				require.NoError(t, reader.Close())
			}
			require.Contains(t, paid, activating)
			require.Zero(t, paid[activating])
			require.Positive(t, paid[cooling])
			if tc.removeInactive {
				require.NotContains(t, paid, cooled)
				require.NotContains(t, paid, neverEffective)
			} else {
				require.Contains(t, paid, cooled)
				require.Contains(t, paid, neverEffective)
			}
		})
	}
}
