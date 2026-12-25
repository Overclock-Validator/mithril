package replay

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/base58"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/stretchr/testify/require"
)

func TestDecodeEncodeEpochInflationAccountStateAgaveFixture(t *testing.T) {
	// Observed on Alpenglow RPC after the epoch 114 -> 115 boundary.
	const fixtureHex = "2446a24a89170000f0d20000000000007300000000000000018fe1d3b589170000f0d20000000000007200000000000000"
	data, err := hex.DecodeString(fixtureHex)
	require.NoError(t, err)

	decoded, err := decodeEpochInflationAccountState(data)
	require.NoError(t, err)
	require.Equal(t, uint64(25878430107172), decoded.Current.MaxPossibleValidatorReward)
	require.Equal(t, uint64(54000), decoded.Current.SlotsPerEpoch)
	require.Equal(t, uint64(115), decoded.Current.Epoch)
	require.NotNil(t, decoded.Prev)
	require.Equal(t, uint64(114), decoded.Prev.Epoch)
	require.Equal(t, data, encodeEpochInflationAccountState(decoded))
}

func TestNewEpochInflationStateUsesVotingRewards(t *testing.T) {
	epochSchedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 54000}
	inflation := rewards.Inflation{Initial: 0.08, Terminal: 0.015, Taper: 0.15}
	f := features.NewFeaturesDefault()
	f.EnableFeature(features.FullInflationEnable, 0)
	f.EnableFeature(features.FullInflationVote, 0)

	withoutVotingRewards := newEpochInflationState(
		epochSchedule, &inflation, 10_000_000_000_000, 0, 115, 78_840_000, f,
	)
	withVotingRewards := newEpochInflationState(
		epochSchedule, &inflation, 10_000_000_000_000, 5_000_000_000_000, 115, 78_840_000, f,
	)

	require.Greater(t, withVotingRewards.MaxPossibleValidatorReward, withoutVotingRewards.MaxPossibleValidatorReward)
	require.Equal(t, uint64(115), withVotingRewards.Epoch)
	require.Equal(t, uint64(54000), withVotingRewards.SlotsPerEpoch)
}

func TestCapitalizingEpochRewardsIncludesVotingAndStakingRewards(t *testing.T) {
	require.Equal(t, uint64(11_079_554_932_262), capitalizingEpochRewards(
		10_515_249_682_157,
		564_305_250_105,
	))
}

func TestPartitionedRewardsBudgetUsesRecordedAlpenglowCeilingAtEpoch46Boundary(t *testing.T) {
	const (
		rewardedEpoch       = uint64(45)
		recordedCeiling     = uint64(13_001_490_002_123)
		recalculatedCeiling = uint64(12_999_897_233_543)
	)

	state := EpochInflationAccountState{
		Current: EpochInflationState{
			MaxPossibleValidatorReward: recordedCeiling,
			SlotsPerEpoch:              54_000,
			Epoch:                      rewardedEpoch,
		},
	}
	acct := &accounts.Account{
		Key:  VoteRewardAccountAddr(),
		Data: encodeEpochInflationAccountState(state),
	}
	slotCtx := &sealevel.SlotCtx{
		Accounts:     accounts.NewMemAccounts(),
		Slot:         2_483_999,
		ParentSlot:   2_483_998,
		UnrootedRead: rewardAccountReader{acct: acct},
	}
	epochSchedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 54_000}
	f := features.NewFeaturesDefault()
	f.EnableFeature(features.Alpenglow, 324_000)

	got, err := partitionedRewardsBudget(
		slotCtx, epochSchedule, f, rewardedEpoch, recalculatedCeiling,
	)
	require.NoError(t, err)
	require.Equal(t, recordedCeiling, got)
	require.NotEqual(t, recalculatedCeiling, got,
		"recomputing after epoch VAT burns caused the slot-2484000 bank-hash divergence")

	// Golden from the canonical slot-2,484,000 boundary bank.  Every other
	// EpochRewards field was already byte-identical; TotalRewards is the sole
	// field that changed the footer bank hash from Yx6C... to 7pR5....
	parentBlockhash := base58.MustDecodeFromString("25Nf6yZEJHAGZsg7C7M1G7VZDRtm5zvfgLts7hkz3xXN")
	encoded := encodeEpochRewardsForTest(t, sealevel.SysvarEpochRewards{
		DistributionStartingBlockHeight: 2_409_026,
		NumPartitions:                   1,
		ParentBlockhash:                 parentBlockhash,
		TotalRewards:                    got,
		DistributedRewards:              12_473_161_378_901,
		Active:                          true,
	})
	dataHash := sha256.Sum256(encoded)
	require.Equal(t,
		"8986b3a9662f9f07ed88db0a78cbb6b75150039c3e1b3dfcbc6426b8d485073e",
		hex.EncodeToString(dataHash[:]),
	)
}

func TestPartitionedRewardsBudgetUsesCalculatedFallbackBeforeAlpenglow(t *testing.T) {
	const fallback = uint64(1234)
	got, err := partitionedRewardsBudget(
		nil,
		&sealevel.SysvarEpochSchedule{SlotsPerEpoch: 54_000},
		features.NewFeaturesDefault(),
		45,
		fallback,
	)
	require.NoError(t, err)
	require.Equal(t, fallback, got)
}

func TestPartitionedRewardsBudgetIncludesMigrationEpochAndFailsClosed(t *testing.T) {
	const migrationEpoch = uint64(6)
	state := EpochInflationAccountState{Current: EpochInflationState{
		MaxPossibleValidatorReward: 9876,
		SlotsPerEpoch:              54_000,
		Epoch:                      migrationEpoch,
	}}
	key := VoteRewardAccountAddr()
	parent := &accounts.Account{Key: key, Data: encodeEpochInflationAccountState(state)}
	slotCtx := &sealevel.SlotCtx{
		Accounts:     accounts.NewMemAccounts(),
		Slot:         377_999,
		ParentSlot:   377_998,
		UnrootedRead: rewardAccountReader{acct: parent},
	}
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 54_000}
	f := features.NewFeaturesDefault()
	f.EnableFeature(features.Alpenglow, migrationEpoch*schedule.SlotsPerEpoch)

	got, err := partitionedRewardsBudget(slotCtx, schedule, f, migrationEpoch, 1234)
	require.NoError(t, err)
	require.Equal(t, uint64(9876), got)

	_, err = partitionedRewardsBudget(slotCtx, schedule, f, migrationEpoch+1, 1234)
	require.ErrorContains(t, err, "has no inflation budget for rewarded epoch 7")

	slotCtx.UnrootedRead = rewardAccountReader{}
	_, err = partitionedRewardsBudget(slotCtx, schedule, f, migrationEpoch, 1234)
	require.ErrorContains(t, err, "load recorded inflation budget")
}

func TestStageEpochInflationAccountRollsStateAndCapitalization(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))

	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	t.Cleanup(db.CloseDb)

	previousRent := sealevel.SysvarCache.Rent.Sysvar
	rent := sealevel.NewDefaultRentSysvar()
	sealevel.SysvarCache.Rent.Sysvar = &rent
	t.Cleanup(func() { sealevel.SysvarCache.Rent.Sysvar = previousRent })

	existing := EpochInflationAccountState{Current: EpochInflationState{
		MaxPossibleValidatorReward: 123,
		SlotsPerEpoch:              54000,
		Epoch:                      114,
	}}
	parent := &accounts.Account{
		Key:       VoteRewardAccountAddr(),
		Lamports:  500,
		Data:      encodeEpochInflationAccountState(existing),
		Owner:     a.SystemProgramAddr,
		RentEpoch: 0,
	}
	seedDurableAccounts(t, db, []*accounts.Account{parent}, 10)

	f := features.NewFeaturesDefault()
	f.EnableFeature(features.FullInflationEnable, 0)
	f.EnableFeature(features.FullInflationVote, 0)
	replayCtx := &ReplayCtx{
		Capitalization: 10_000_000_000_000,
		Inflation:      rewards.Inflation{Initial: 0.08, Terminal: 0.015, Taper: 0.15},
		SlotsPerYear:   78_840_000,
	}
	startingCapitalization := replayCtx.Capitalization

	updated, capturedParent, err := stageEpochInflationAccount(
		replayEpochBoundary(db), 10, 11, replayCtx, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 54000}, f,
		115, startingCapitalization, 5_000_000,
	)
	require.NoError(t, err)
	wantParent := parent.Clone()
	wantParent.Slot = 10 // read back from the fold that seeded it
	require.Equal(t, wantParent, capturedParent)
	require.Equal(t, a.SystemProgramAddr, updated.Owner)
	require.Equal(t, rent.MinimumBalance(uint64(len(updated.Data))), updated.Lamports)
	require.Equal(t, startingCapitalization+updated.Lamports-parent.Lamports, replayCtx.Capitalization)

	state, err := decodeEpochInflationAccountState(updated.Data)
	require.NoError(t, err)
	require.Equal(t, uint64(115), state.Current.Epoch)
	require.NotZero(t, state.Current.MaxPossibleValidatorReward)
	require.NotNil(t, state.Prev)
	require.Equal(t, existing.Current, *state.Prev)

	// Staging never writes AccountsDB: the updated account reaches disk only
	// when slot 11's delta is folded.
	stored, err := db.GetAccount(11, VoteRewardAccountAddr())
	require.NoError(t, err)
	require.Equal(t, parent.Data, stored.Data)
	require.Equal(t, parent.Lamports, stored.Lamports)
}

func TestLoadEpochInflationAccountStateForReplayPrefersStagedBoundaryAccount(t *testing.T) {
	const (
		parentSlot   = uint64(7_019_999)
		boundarySlot = uint64(7_020_008)
	)

	parentState := EpochInflationAccountState{
		Current: EpochInflationState{Epoch: 129, SlotsPerEpoch: 54_000},
	}
	stagedState := EpochInflationAccountState{
		Current: EpochInflationState{Epoch: 130, SlotsPerEpoch: 54_000},
		Prev:    &parentState.Current,
	}
	key := VoteRewardAccountAddr()
	parent := &accounts.Account{
		Key:  key,
		Data: encodeEpochInflationAccountState(parentState),
	}
	staged := &accounts.Account{
		Key:  key,
		Data: encodeEpochInflationAccountState(stagedState),
	}

	bankAccounts := accounts.NewMemAccounts()
	require.NoError(t, bankAccounts.SetAccountWithoutLock(key, staged))
	slotCtx := &sealevel.SlotCtx{
		Accounts:     bankAccounts,
		Slot:         boundarySlot,
		ParentSlot:   parentSlot,
		UnrootedRead: rewardAccountReader{acct: parent},
	}

	loaded, err := loadEpochInflationAccountStateForReplay(slotCtx)
	require.NoError(t, err)
	require.Equal(t, stagedState, loaded,
		"the first executed bank after eight boundary skips must see its staged epoch inflation state")
}

func TestLoadEpochInflationAccountStateForReplayFallsBackToSpeculativeParent(t *testing.T) {
	parentState := EpochInflationAccountState{
		Current: EpochInflationState{Epoch: 129, SlotsPerEpoch: 54_000},
	}
	key := VoteRewardAccountAddr()
	parent := &accounts.Account{
		Key:  key,
		Data: encodeEpochInflationAccountState(parentState),
	}
	slotCtx := &sealevel.SlotCtx{
		Accounts:     accounts.NewMemAccounts(),
		Slot:         7_019_999,
		ParentSlot:   7_019_998,
		UnrootedRead: rewardAccountReader{acct: parent},
	}

	loaded, err := loadEpochInflationAccountStateForReplay(slotCtx)
	require.NoError(t, err)
	require.Equal(t, parentState, loaded)
}

func TestEpochInflationBudgetTestnet451964256(t *testing.T) {
	// Frozen inputs at the epoch 1058 -> 1059 boundary and Agave's on-chain
	// vote_reward_account value. A one-ULP pow difference changes this by 1.
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 432000, LeaderScheduleSlotOffset: 432000, Warmup: true, FirstNormalEpoch: 14, FirstNormalSlot: 524256}
	f := features.NewFeaturesDefault()
	f.EnableFeature(features.PicoInflation, 49772256)
	f.EnableFeature(features.ReduceSlotTimeTo350ms, 426476256)
	f.EnableFeature(features.ReduceSlotTimeTo300ms, 427340256)
	f.EnableFeature(features.ReduceSlotTimeTo250ms, 428204256)
	f.EnableFeature(features.ReduceSlotTimeTo200ms, 429068256)
	inflation := rewards.Inflation{Initial: 0.15, Terminal: 0.015, Taper: 0.15}
	// The node may have started before the slot time changed, or after.
	for _, startedWith := range []float64{78892314.984, 157784629.968} {
		got := newEpochInflationState(schedule, &inflation, 2139687087758323546, 387145715402013, 1059, startedWith, f)
		require.Equal(t, uint64(392970281850805), got.MaxPossibleValidatorReward)
		require.Equal(t, uint64(1059), got.Epoch)
	}
}

func TestEpochInflationBudgetFollowsSlotTime(t *testing.T) {
	const slots400, slots200 = 78892314.984, 157784629.968
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 256, LeaderScheduleSlotOffset: 256}
	inflation := rewards.Inflation{Initial: 0.08, Terminal: 0.015, Taper: 0.15, FoundationVal: 0.05, FoundationTerm: 7}
	f := features.NewFeaturesDefault()
	f.EnableFeature(features.ReduceSlotTimeTo200ms, 300) // in epoch 1, so epoch 2 is the first with 200 ms slots
	for epoch, want := range map[uint64]uint64{1: 2762071, 2: 1381034, 3: 1381034} {
		require.Equal(t, want, calculateEpochInflationRewards(schedule, &inflation, 11_199_953_524_641, epoch, slots400, f))
	}
	require.EqualValues(t, 1381034, calculateEpochInflationRewards(schedule, &inflation, 11_199_953_524_641, 3, slots200, f))
}
