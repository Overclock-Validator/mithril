package rewards

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/safemath"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/wide"
	"github.com/dgryski/go-sip13"
	"github.com/gagliardetto/solana-go"
	"github.com/panjf2000/ants/v2"
)

const (
	RewardTypeFee     string = "Fee"
	RewardTypeRent    string = "Rent"
	RewardTypeVoting  string = "Voting"
	RewardTypeStaking string = "Staking"
)

type PartitionedRewardDistributionInfo struct {
	// Plan is shared by speculative banks; only the remaining count is replay-local.
	Plan                         *PartitionedRewardPlan
	TotalStakingRewards          uint64
	FirstStakingRewardSlot       uint64
	NumRewardPartitionsRemaining uint64
	SpoolDir                     string
	SpoolSlot                    uint64
	VoteCommissions              map[solana.PublicKey]uint8
}

type CalculatedStakePoints struct {
	Points                              wide.Uint128
	NewCreditsObserved                  uint64
	ForceCreditsUpdateWithSkippedReward bool
	// Inactive is set by Alpenglow points calculation when the delegation
	// has neither effective nor activating stake in the rewarded epoch.
	Inactive bool
}

const legacyInflationSlotsPerYear = 78_892_314.984

type inflationSlotTimeTransition struct {
	gate         features.FeatureGate
	slotsPerYear float64
}

var inflationSlotTimeTransitions = [...]inflationSlotTimeTransition{
	{gate: features.ReduceSlotTimeTo350ms, slotsPerYear: 90_162_645.696},
	{gate: features.ReduceSlotTimeTo300ms, slotsPerYear: 105_189_753.312},
	{gate: features.ReduceSlotTimeTo250ms, slotsPerYear: 126_227_703.974},
	{gate: features.ReduceSlotTimeTo200ms, slotsPerYear: 157_784_629.968},
}

type effectiveInflationSlotTime struct {
	slot         uint64
	slotsPerYear float64
}

// inflationSlotTimeArchive mirrors Agave's SlotParamsArchive for the values
// that affect inflation. Slot-time gates activate at the following epoch
// boundary, and out-of-order longer-slot transitions are discarded.
func inflationSlotTimeArchive(
	epochSchedule *sealevel.SysvarEpochSchedule,
	restoredSlotsPerYear float64,
	bankEpoch uint64,
	f *features.Features,
) (float64, []effectiveInflationSlotTime) {
	baseline := restoredSlotsPerYear
	if baseline == 0 {
		baseline = legacyInflationSlotsPerYear
	}
	if f == nil {
		return baseline, nil
	}

	type candidate struct {
		effectiveSlot uint64
		slotsPerYear  float64
	}
	candidates := make([]candidate, len(inflationSlotTimeTransitions))
	for i, transition := range inflationSlotTimeTransitions {
		activationSlot, active := f.ActivationSlot(transition.gate)
		if !active {
			continue
		}
		activationEpoch := epochSchedule.GetEpoch(activationSlot)
		candidates[i] = candidate{
			effectiveSlot: epochSchedule.FirstSlotInEpoch(safemath.SaturatingAddU64(activationEpoch, 1)),
			slotsPerYear:  transition.slotsPerYear,
		}
	}

	// Once a reduction is effective, Agave reconstructs the historical archive
	// from the genesis (400 ms) baseline rather than the current snapshot value.
	bankFirstSlot := epochSchedule.FirstSlotInEpoch(bankEpoch)
	for _, candidate := range candidates {
		if candidate.slotsPerYear != 0 && candidate.effectiveSlot <= bankFirstSlot {
			baseline = legacyInflationSlotsPerYear
			break
		}
	}

	archive := make([]effectiveInflationSlotTime, 0, len(candidates))
	earliestSameOrShorter := uint64(math.MaxUint64)
	for i := len(candidates) - 1; i >= 0; i-- {
		candidate := candidates[i]
		if candidate.slotsPerYear == 0 || candidate.effectiveSlot >= earliestSameOrShorter {
			continue
		}
		archive = append(archive, effectiveInflationSlotTime{
			slot: candidate.effectiveSlot, slotsPerYear: candidate.slotsPerYear,
		})
		earliestSameOrShorter = candidate.effectiveSlot
	}
	sort.Slice(archive, func(i, j int) bool { return archive[i].slot < archive[j].slot })
	return baseline, archive
}

func inflationSlotRangeDurationInYears(
	epochSchedule *sealevel.SysvarEpochSchedule,
	restoredSlotsPerYear float64,
	bankEpoch, startSlot, endSlot uint64,
	f *features.Features,
) float64 {
	if startSlot >= endSlot {
		return 0
	}
	baseline, archive := inflationSlotTimeArchive(epochSchedule, restoredSlotsPerYear, bankEpoch, f)
	cursor := startSlot
	currentSlotsPerYear := baseline
	var duration float64
	for _, transition := range archive {
		if transition.slot <= startSlot {
			currentSlotsPerYear = transition.slotsPerYear
			continue
		}
		if transition.slot >= endSlot {
			break
		}
		duration += float64(transition.slot-cursor) / currentSlotsPerYear
		cursor = transition.slot
		currentSlotsPerYear = transition.slotsPerYear
	}
	return duration + float64(endSlot-cursor)/currentSlotsPerYear
}

func inflationSlotsPerYearAtSlot(
	epochSchedule *sealevel.SysvarEpochSchedule,
	restoredSlotsPerYear float64,
	bankEpoch, slot uint64,
	f *features.Features,
) float64 {
	baseline, archive := inflationSlotTimeArchive(epochSchedule, restoredSlotsPerYear, bankEpoch, f)
	slotsPerYear := baseline
	for _, transition := range archive {
		if transition.slot > slot {
			break
		}
		slotsPerYear = transition.slotsPerYear
	}
	return slotsPerYear
}

func SlotInYearForInflation(epochSchedule *sealevel.SysvarEpochSchedule, slotsPerYear float64, epoch uint64, f *features.Features) float64 {
	inflationActivationSlot := GetInflationStartSlot(f)
	inflationStartSlot := epochSchedule.FirstSlotInEpoch(safemath.SaturatingSubU64(epochSchedule.GetEpoch(inflationActivationSlot), 1))
	return inflationSlotRangeDurationInYears(
		epochSchedule, slotsPerYear, epoch, inflationStartSlot,
		epochSchedule.FirstSlotInEpoch(epoch), f,
	)
}

func GetInflationNumSlots(epochSchedule *sealevel.SysvarEpochSchedule, epoch uint64, f *features.Features) uint64 {
	inflationActivationSlot := GetInflationStartSlot(f)
	inflationStartSlot := epochSchedule.FirstSlotInEpoch(safemath.SaturatingSubU64(epochSchedule.GetEpoch(inflationActivationSlot), 1))
	return epochSchedule.FirstSlotInEpoch(epoch) - inflationStartSlot
}

func GetInflationStartSlot(f *features.Features) uint64 {
	fullInflationFeatures := f.FullInflationFeaturesEnabled()
	var activationSlots []uint64

	for _, inflationFeature := range fullInflationFeatures {
		activationSlot, _ := f.ActivationSlot(inflationFeature)
		activationSlots = append(activationSlots, activationSlot)
	}

	sort.Slice(activationSlots, func(i, j int) bool {
		return activationSlots[i] < activationSlots[j]
	})

	if len(activationSlots) == 0 {
		picoActivationSlot, isActivated := f.ActivationSlot(features.PicoInflation)
		if !isActivated {
			return 0
		} else {
			return picoActivationSlot
		}
	} else {
		return activationSlots[0]
	}
}

func CalculatePreviousEpochInflationRewards(epochSchedule *sealevel.SysvarEpochSchedule, inflation *Inflation, prevEpochCapitalization, epoch, prevEpoch uint64, slotsPerYear float64, f *features.Features) uint64 {
	slotInYear := SlotInYearForInflation(epochSchedule, slotsPerYear, epoch, f)
	validatorRate := inflation.Validator(slotInYear)
	prevEpochSlotsPerYear := inflationSlotsPerYearAtSlot(
		epochSchedule, slotsPerYear, epoch,
		epochSchedule.FirstSlotInEpoch(prevEpoch), f,
	)
	prevEpochDurationInYears := float64(epochSchedule.SlotsInEpoch(prevEpoch)) / prevEpochSlotsPerYear

	validatorRewards := validatorRate * float64(prevEpochCapitalization) * prevEpochDurationInYears
	return uint64(validatorRewards)
}

func IsWithinRewardsPeriod(epoch uint64, slot uint64, epochSchedule *sealevel.SysvarEpochSchedule) bool {
	firstSlotInEpoch := epochSchedule.FirstSlotInEpoch(epoch)
	if slot < (firstSlotInEpoch + 243) {
		return true
	} else {
		return false
	}
}

// DeterminePartitionedStakingRewardsInfo calculates the total staking rewards for the epoch.
func DeterminePartitionedStakingRewardsInfo(epochSchedule *sealevel.SysvarEpochSchedule, inflation *Inflation, prevEpochCapitalization uint64, epoch uint64, prevEpoch uint64, slot uint64, slotsPerYear float64, f *features.Features) *PartitionedRewardDistributionInfo {
	firstSlotInEpoch := epochSchedule.FirstSlotInEpoch(epoch)
	totalStakingRewards := CalculatePreviousEpochInflationRewards(epochSchedule, inflation, prevEpochCapitalization, epoch, prevEpoch, slotsPerYear, f)
	return &PartitionedRewardDistributionInfo{TotalStakingRewards: totalStakingRewards, FirstStakingRewardSlot: firstSlotInEpoch + 1}
}

type idxAndRewardNew struct {
	idx     int
	reward  uint64
	voterPk solana.PublicKey
}

// RewardAccountLoader resolves the account state on which a reward mutation
// must build. In rooted-durable replay this is the speculative parent/epoch
// staging overlay rather than AccountsDB, which intentionally contains only
// finalized state.
type RewardAccountLoader func(solana.PublicKey) (*accounts.Account, error)

func loadRewardAccount(acctsDb *accountsdb.AccountsDb, slot uint64, loader RewardAccountLoader, pubkey solana.PublicKey) (*accounts.Account, error) {
	if loader != nil {
		return loader(pubkey)
	}
	return acctsDb.GetAccount(slot, pubkey)
}

// Record the failure before waking the caller. Otherwise the pool can
// recover a panic after Wait has already accepted a partial distribution.
func finishRewardWorker(wg *sync.WaitGroup, fail func(error), slot uint64) {
	if recover() != nil {
		fail(fmt.Errorf("reward worker panicked at slot %d", slot))
	}
	wg.Done()
}

// VotingRewardDistributionConfig carries the distribution bank's collector
// rules. SelfCollectorRewards retains reward provenance: a vote account may
// collect its own commission while being an invalid external collector for a
// different vote account. The latter share must not be paid to it.
type VotingRewardDistributionConfig struct {
	Features             *features.Features
	Rent                 sealevel.SysvarRent
	VoteAccounts         map[solana.PublicKey]*sealevel.VoteStateVersions
	SelfCollectorRewards map[solana.PublicKey]uint64
}

func validExternalVotingCollector(key solana.PublicKey, acct *accounts.Account, before uint64, config VotingRewardDistributionConfig) bool {
	if acct.Owner != a.SystemProgramAddr {
		return false
	}
	_, reserved := sealevel.NewReservedAcctsSet[key]
	if reserved || sealevel.IsNativeProgram(key) || sealevel.IsSysvar(key) || key == a.Secp256r1PrecompileAddr || key == a.FeatureAddr {
		return false
	}
	if key == a.IncineratorAddr {
		return true
	}
	relax := config.Features != nil && config.Features.IsActive(features.RelaxPostExecMinBalanceCheck)
	return config.Rent.IsExempt(acct.Lamports, uint64(len(acct.Data))) || (relax && before != 0)
}

func DistributeVotingRewards(acctsDb *accountsdb.AccountsDb, validatorRewards map[solana.PublicKey]*atomic.Uint64, slot uint64, loader RewardAccountLoader, configs ...VotingRewardDistributionConfig) ([]*accounts.Account, []*accounts.Account, uint64) {
	if len(configs) > 1 {
		panic("voting reward distribution accepts one bank configuration")
	}
	var config VotingRewardDistributionConfig
	if len(configs) == 1 {
		config = configs[0]
	}
	custom := config.Features != nil && config.Features.IsActive(features.CustomCommissionCollector)
	var totalVotingRewards atomic.Uint64

	updatedAccts := make([]*accounts.Account, len(validatorRewards))
	parentUpdatedAccts := make([]*accounts.Account, len(validatorRewards))

	var wg sync.WaitGroup
	var failure error
	var failureOnce sync.Once
	recordFailure := func(err error) { failureOnce.Do(func() { failure = err }) }

	size := runtime.GOMAXPROCS(0) * 2
	workerPool, _ := ants.NewPoolWithFunc(size, func(i interface{}) {
		defer finishRewardWorker(&wg, recordFailure, slot)

		r := i.(idxAndRewardNew)
		reward := r.reward
		voterPk := r.voterPk
		idx := r.idx
		isSelfCollector := !custom
		if custom {
			if config.SelfCollectorRewards != nil {
				if selfReward, ok := config.SelfCollectorRewards[voterPk]; ok {
					if selfReward > reward {
						recordFailure(fmt.Errorf("self-collected voting rewards exceed total at slot %d for %s", slot, voterPk))
						return
					}
					isSelfCollector, reward = true, selfReward
				}
			} else if voteState := config.VoteAccounts[voterPk]; voteState != nil {
				// Compatibility for isolated callers without streaming provenance.
				isSelfCollector = voteInflationRewardsCollector(voterPk, voteState, true) == voterPk
			}
		}

		voteAcct, err := loadRewardAccount(acctsDb, slot, loader, voterPk)
		if err != nil {
			if !errors.Is(err, accountsdb.ErrNoAccount) {
				recordFailure(fmt.Errorf("load voting reward collector %s at slot %d: %w", voterPk, slot, err))
				return
			}
			if !custom {
				return
			}
			// SIMD-0232 permits a commission to create its external collector
			// when the resulting balance satisfies the bank's rent rules.
			voteAcct = &accounts.Account{Key: voterPk, Owner: a.SystemProgramAddr}
		}
		if voteAcct == nil {
			recordFailure(fmt.Errorf("nil voting reward collector %s at slot %d", voterPk, slot))
			return
		}
		if custom && voteAcct.Lamports == 0 {
			// Parent overlays retain closed accounts as tombstones. Agave's
			// account lookup treats those as absent, including any stale bytes.
			voteAcct = &accounts.Account{Key: voterPk, Owner: a.SystemProgramAddr}
		}
		// Loaders may return a retained speculative-overlay value. Reward
		// distribution owns its mutation, so never modify that parent in place.
		voteAcct = voteAcct.Clone()
		parent := voteAcct.Clone()

		voteAcct.Lamports, err = safemath.CheckedAddU64(voteAcct.Lamports, uint64(reward))
		if err != nil {
			// An unpayable commission is consumed by EpochRewards but not
			// capitalized, matching Agave's checked deposit.
			return
		}
		if custom && !isSelfCollector && !validExternalVotingCollector(voterPk, voteAcct, parent.Lamports, config) {
			return
		}

		parentUpdatedAccts[idx] = parent
		updatedAccts[idx] = voteAcct

		new := totalVotingRewards.Add(uint64(reward))
		if new < uint64(reward) {
			recordFailure(fmt.Errorf("overflow in accumulating voting rewards in slot %d", slot))
		}
	})

	var idx int
	for votePk, reward := range validatorRewards {
		if reward == nil {
			recordFailure(fmt.Errorf("missing calculated voting reward for %s at slot %d", votePk, slot))
			idx++
			continue
		}
		r := idxAndRewardNew{idx: idx, reward: reward.Load(), voterPk: votePk}
		wg.Add(1)
		if err := workerPool.Invoke(r); err != nil {
			wg.Done()
			recordFailure(fmt.Errorf("schedule voting reward for %s at slot %d: %w", votePk, slot, err))
		}
		idx++
	}

	wg.Wait()
	workerPool.Release()
	if failure != nil {
		// Propagate storage/invariant failures after joining workers; panicking
		// inside an ants worker would be recovered there and silently lose a payment.
		panic(failure)
	}

	return updatedAccts, parentUpdatedAccts, totalVotingRewards.Load()
}

// StakeRewardDistributionConfig carries the distribution bank's rent rules.
// SIMD-0392 uses current rent, not the reserve recorded in the stake's metadata.
type StakeRewardDistributionConfig struct {
	AdjustDelegationsForRent bool
	Rent                     sealevel.SysvarRent
	RewardedEpoch            uint64
}

func DistributeStakingRewardsFromSpool(acctsDb *accountsdb.AccountsDb, spoolDir string, spoolSlot uint64, partitionIdx uint64, currentSlot uint64, loader RewardAccountLoader, voteCommissions map[solana.PublicKey]uint8, config StakeRewardDistributionConfig) ([]*accounts.Account, []*accounts.Account, uint64, uint64, map[solana.PublicKey]uint8) {
	updated, parents, paid, burned, commissions, err := distributeStakingRewardsFromSpool(acctsDb, spoolDir, spoolSlot, partitionIdx, currentSlot, loader, voteCommissions, config, -1)
	if err != nil {
		panic(err)
	}
	return updated, parents, paid, burned, commissions
}

func distributeStakingRewardsFromSpool(acctsDb *accountsdb.AccountsDb, spoolDir string, spoolSlot uint64, partitionIdx uint64, currentSlot uint64, loader RewardAccountLoader, voteCommissions map[solana.PublicKey]uint8, config StakeRewardDistributionConfig, expectedBytes int64) ([]*accounts.Account, []*accounts.Account, uint64, uint64, map[solana.PublicKey]uint8, error) {
	reader, err := NewPartitionReader(spoolDir, spoolSlot, uint32(partitionIdx))
	if err != nil {
		return nil, nil, 0, 0, nil, err
	}
	if reader == nil {
		if expectedBytes >= 0 {
			return nil, nil, 0, 0, nil, fmt.Errorf("reward partition %d disappeared", partitionIdx)
		}
		return nil, nil, 0, 0, nil, nil
	}
	defer reader.Close()

	var records []*SpoolRecord
	for {
		rec, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, nil, 0, 0, nil, fmt.Errorf("read reward partition %d: %w", partitionIdx, err)
		}
		records = append(records, rec)
	}

	if expectedBytes >= 0 && int64(len(records))*SpoolRecordSize != expectedBytes {
		return nil, nil, 0, 0, nil, fmt.Errorf("reward partition %d changed during read", partitionIdx)
	}
	if len(records) == 0 {
		return nil, nil, 0, 0, nil, nil
	}

	var stakeCommissions map[solana.PublicKey]uint8
	if voteCommissions != nil {
		stakeCommissions = make(map[solana.PublicKey]uint8, len(records))
		for _, record := range records {
			if commission, ok := voteCommissions[record.VotePubkey]; ok {
				stakeCommissions[record.StakePubkey] = commission
			}
		}
	}

	accts := make([]*accounts.Account, len(records))
	parentAccts := make([]*accounts.Account, len(records))
	var distributedLamports atomic.Uint64
	var burnedLamports atomic.Uint64

	var wg sync.WaitGroup
	var failure error
	var once sync.Once
	fail := func(err error) { once.Do(func() { failure = err }) }
	workerPool, err := ants.NewPoolWithFunc(runtime.GOMAXPROCS(0)*8, func(i interface{}) {
		defer finishRewardWorker(&wg, fail, currentSlot)
		idx := i.(int)
		rec := records[idx]

		// Only a missing account burns the reward on lookup. A failed read
		// invalidates the partition; the pool would swallow a worker panic.
		stakeAcct, err := loadRewardAccount(acctsDb, currentSlot, loader, rec.StakePubkey)
		if err != nil {
			if errors.Is(err, accountsdb.ErrNoAccount) {
				// AccountNotFound — matches Agave DistributionError::AccountNotFound
				mlog.Log.Warnf("spool distribution: account %s not found in slot %d, %d lamports burned", rec.StakePubkey, currentSlot, rec.RewardLamports)
				burnedLamports.Add(rec.RewardLamports)
				return
			}
			fail(fmt.Errorf("load staking reward account %s at slot %d: %w", rec.StakePubkey, currentSlot, err))
			return
		}
		if stakeAcct == nil {
			fail(fmt.Errorf("empty staking reward account %s at slot %d", rec.StakePubkey, currentSlot))
			return
		}
		// See DistributeVotingRewards: the speculative parent is immutable.
		stakeAcct = stakeAcct.Clone()
		parentAccts[idx] = stakeAcct.Clone()

		stakeState, err := sealevel.UnmarshalStakeState(stakeAcct.Data)
		if err != nil {
			// Stake state decode failure — matches FD fd_stake_get_state != 0
			mlog.Log.Warnf("spool distribution: stake state decode failed for %s, %d lamports burned: %v", rec.StakePubkey, rec.RewardLamports, err)
			burnedLamports.Add(rec.RewardLamports)
			return
		}

		if stakeState.Status != sealevel.StakeStateV2StatusStake {
			// Non-stake state — matches FD !fd_stake_state_v2_is_stake
			mlog.Log.Warnf("spool distribution: account %s not in Stake state (status=%d), %d lamports burned", rec.StakePubkey, stakeState.Status, rec.RewardLamports)
			burnedLamports.Add(rec.RewardLamports)
			return
		}

		stakeState.Stake.Stake.CreditsObserved = rec.CreditsObserved
		stakeState.Stake.Stake.Delegation.StakeLamports = safemath.SaturatingAddU64(stakeState.Stake.Stake.Delegation.StakeLamports, rec.RewardLamports)

		stakeAcct.Lamports, err = safemath.CheckedAddU64(stakeAcct.Lamports, rec.RewardLamports)
		if err != nil {
			// Arithmetic overflow — matches Agave DistributionError::ArithmeticOverflow
			mlog.Log.Warnf("spool distribution: lamports overflow for %s, %d lamports burned: %v", rec.StakePubkey, rec.RewardLamports, err)
			burnedLamports.Add(rec.RewardLamports)
			return
		}

		if config.AdjustDelegationsForRent {
			// Agave's adjust_delegation_for_rent applies even to credits-only
			// records. A withdrawn, inactive stake may still have a delegation
			// larger than its balance; never count rent as delegated lamports.
			delegation := &stakeState.Stake.Stake.Delegation
			minimumBalance := config.Rent.MinimumBalance(uint64(len(stakeAcct.Data)))
			newDelegation := min(delegation.StakeLamports, safemath.SaturatingSubU64(stakeAcct.Lamports, minimumBalance))
			if newDelegation != delegation.StakeLamports {
				delegation.StakeLamports = newDelegation
				if newDelegation == 0 {
					delegation.DeactivationEpoch = config.RewardedEpoch
				}
			}
		}

		err = sealevel.MarshalStakeStakeInto(stakeState, stakeAcct.Data)
		if err != nil {
			// Re-encode failure — matches Agave DistributionError::UnableToSetState
			mlog.Log.Warnf("spool distribution: stake state encode failed for %s, %d lamports burned: %v", rec.StakePubkey, rec.RewardLamports, err)
			burnedLamports.Add(rec.RewardLamports)
			return
		}

		accts[idx] = stakeAcct
		distributedLamports.Add(rec.RewardLamports)
	})
	if err != nil {
		return nil, nil, 0, 0, nil, err
	}

	for idx := range records {
		wg.Add(1)
		if err := workerPool.Invoke(idx); err != nil {
			wg.Done()
			fail(err)
			break
		}
	}
	wg.Wait()
	workerPool.Release()
	if failure != nil {
		return nil, nil, 0, 0, nil, failure
	}

	return accts, parentAccts, distributedLamports.Load(), burnedLamports.Load(), stakeCommissions, nil
}

func minimumStakeDelegation(slotCtx *sealevel.SlotCtx) uint64 {
	if !slotCtx.Features.IsActive(features.StakeMinimumDelegationForRewards) {
		return 0
	}

	if slotCtx.Features.IsActive(features.StakeRaiseMinimumDelegationTo1Sol) ||
		slotCtx.Features.IsActive(features.UpgradeBpfStakeProgramToV5) {
		return 1000000000
	}

	return 1
}

func buildDelayedCommissionVoteStateCache(
	distributionVoteStates map[solana.PublicKey]*sealevel.VoteStateVersions,
	rewardedEpoch uint64,
) (map[solana.PublicKey]*sealevel.VoteStateVersions, error) {
	if len(distributionVoteStates) == 0 {
		return nil, nil
	}

	// Agave v4.4.0-beta.0 bank.rs:1826-1846 and
	// partitioned_epoch_rewards/calculation.rs:737-754 use epoch-stakes keys
	// E then E+1 when rewarding E. These capture commissions at the starts of
	// E-1 and E respectively. The persisted snapshots also survive restarts.
	older, _ := global.EpochStakesSnapshot(rewardedEpoch)
	newer, _ := global.EpochStakesSnapshot(rewardedEpoch + 1)
	commissionVoteStates := make(map[solana.PublicKey]*sealevel.VoteStateVersions, len(distributionVoteStates))
	for votePubkey, current := range distributionVoteStates {
		commissionVoteStates[votePubkey] = current
		for _, snapshot := range []epochstakes.Snapshot{older, newer} {
			historical, exists := snapshot.VoteAccounts[votePubkey]
			if !exists {
				continue
			}
			// A missing field in an old checkpoint is not an absent vote
			// account. Falling back here silently applies a newer commission.
			if historical == nil || historical.InflationRewardsCommissionBps == nil {
				return nil, fmt.Errorf("missing historical inflation commission for vote account %s in epoch stakes %d; restore this generation from retained snapshot metadata", votePubkey, snapshot.Epoch)
			}
			commissionVoteStates[votePubkey] = &sealevel.VoteStateVersions{
				Type: sealevel.VoteStateVersionV4,
				V4:   sealevel.VoteState4{InflationRewardsCommissionBps: *historical.InflationRewardsCommissionBps},
			}
			break
		}
	}

	return commissionVoteStates, nil
}

func CalculateRewardPartitionForPubkey(pubkey solana.PublicKey, blockhash [32]byte, numPartitions uint64) uint64 {
	var data [64]byte
	copy(data[:32], blockhash[:])
	copy(data[32:], pubkey[:])
	hash := sip13.Sum64(0, 0, data[:])

	ulongMaxPlus1 := wide.Uint128FromUint64(math.MaxUint64).Add(wide.Uint128FromUint64(1))
	partitionIdx := wide.Uint128FromUint64(numPartitions).Mul(wide.Uint128FromUint64(hash)).Div(ulongMaxPlus1)
	partitionIdx64 := partitionIdx.Uint64()

	return partitionIdx64
}

type PointValue struct {
	Rewards uint64
	Points  wide.Uint128
}

type CalculatedStakeRewards struct {
	StakerRewards      uint64
	VoterRewards       uint64
	VoterPubkey        solana.PublicKey
	NewCreditsObserved uint64
}

// RewardCalculationMode selects the credit semantics used for an epoch reward
// calculation.  Tower credits are vote counts and are stake-weighted before
// being scaled by PointValue.  Once Alpenglow is fully active, vote-account
// credits are already lamport-denominated validator rewards; a delegation is
// entitled to its effective-stake fraction of those credits directly.
type RewardCalculationMode struct {
	FullAlpenglow              bool
	RewardEpochDelegatedStakes map[solana.PublicKey]uint64
}

func CalculateStakeRewardsForAcct(pubkey solana.PublicKey, stakePointsResult *CalculatedStakePoints, delegation *sealevel.Delegation, voteState *sealevel.VoteStateVersions, rewardedEpoch uint64, pointValue PointValue, newRateActivationEpoch *uint64) *CalculatedStakeRewards {
	if pointValue.Rewards == 0 || delegation.ActivationEpoch == rewardedEpoch {
		stakePointsResult.ForceCreditsUpdateWithSkippedReward = true
	}

	if stakePointsResult.ForceCreditsUpdateWithSkippedReward {
		result := &CalculatedStakeRewards{NewCreditsObserved: stakePointsResult.NewCreditsObserved}
		return result
	}

	zero128 := wide.Uint128FromUint64(0)
	if stakePointsResult.Points.Eq(zero128) || pointValue.Points.Eq(zero128) {
		//mlog.Log.Debugf("CalculateStakeRewardsForAcct: returning nil for %s. stakePointsResult.Points = %d, pointValue.Points = %d", stakePubkey, stakePointsResult.Points.Uint64(), pointValue.Points.Uint64())
		return nil
	}

	rewards128 := stakePointsResult.Points.Mul(wide.Uint128FromUint64(pointValue.Rewards)).Div(pointValue.Points)
	if !rewards128.IsUint64() {
		//mlog.Log.Debugf("CalculateStakeRewardsForAcct: returning nil for %s. rewards128 not a uint64. %s", stakePubkey, rewards128)
		return nil
	}

	rewards := rewards128.Uint64()
	if rewards == 0 {
		//mlog.Log.Debugf("CalculateStakeRewardsForAcct: returning nil for %s. rewards == 0", stakePubkey)
		return nil
	}

	splitResult := voteCommissionSplit(voteState, rewards, false, false)
	if splitResult.IsSplit && (splitResult.VoterPortion == 0 || splitResult.StakerPortion == 0) {
		//mlog.Log.Debugf("CalculateStakeRewardsForAcct: returning nil for %s. IsSplit = %t, splitResult.VoterPortion = %d, splitResult.StakerPortion = %d", stakePubkey, splitResult.VoterPortion, splitResult.StakerPortion)
		return nil
	}

	result := &CalculatedStakeRewards{StakerRewards: splitResult.StakerPortion,
		VoterRewards: splitResult.VoterPortion, NewCreditsObserved: stakePointsResult.NewCreditsObserved,
		VoterPubkey: delegation.VoterPubkey}

	//mlog.Log.Debugf("returning CalculatedStakeRewards for %s. %+v", stakePubkey, result)

	return result
}

type CommissionSplit struct {
	VoterPortion  uint64
	StakerPortion uint64
	IsSplit       bool
}

func mulDivBPS(on uint64, bps uint64) uint64 {
	// bps must be 0..10_000. Splitting the quotient and remainder avoids a
	// u64 overflow while retaining the exact floor(on*bps/10_000).
	q := on / 10_000
	r := on % 10_000
	return q*bps + (r*bps)/10_000
}

func voteInflationCommissionBPS(voteState *sealevel.VoteStateVersions, useBasisPoints bool) uint16 {
	var commissionBPS uint16

	switch voteState.Type {
	case sealevel.VoteStateVersionCurrent:
		commissionBPS = uint16(voteState.Current.Commission) * 100
	case sealevel.VoteStateVersionV0_23_5:
		commissionBPS = uint16(voteState.V0_23_5.Commission) * 100
	case sealevel.VoteStateVersionV1_14_11:
		commissionBPS = uint16(voteState.V1_14_11.Commission) * 100
	case sealevel.VoteStateVersionV4:
		commissionBPS = voteState.V4.InflationRewardsCommissionBps
	}
	if !useBasisPoints {
		commissionBPS = (commissionBPS / 100) * 100
	}
	return min(commissionBPS, uint16(10_000))
}

func voteCommissionSplit(voteState *sealevel.VoteStateVersions, rewards uint64, preserveLamports, useBasisPoints bool) CommissionSplit {
	commissionBPS := uint64(voteInflationCommissionBPS(voteState, useBasisPoints))

	result := CommissionSplit{}

	switch commissionBPS {
	case 0:
		// no commission, all rewards go to staker
		result.StakerPortion = rewards
	case 10_000:
		// 100% commission, all rewards go to validator
		result.VoterPortion = rewards
	default:
		// Alpenglow assigns the fractional-lamport remainder to the voter so
		// every earned lamport is preserved. Tower retains the historical
		// symmetric truncation behavior.
		if preserveLamports {
			result.StakerPortion = mulDivBPS(rewards, 10_000-commissionBPS)
			result.VoterPortion = rewards - result.StakerPortion
		} else {
			result.VoterPortion = mulDivBPS(rewards, commissionBPS)
			result.StakerPortion = mulDivBPS(rewards, 10_000-commissionBPS)
		}
		result.IsSplit = true
	}

	return result
}

func voteInflationRewardsCollector(votePubkey solana.PublicKey, voteState *sealevel.VoteStateVersions, customCollector bool) solana.PublicKey {
	if customCollector && voteState != nil && voteState.Type == sealevel.VoteStateVersionV4 {
		return voteState.V4.InflationRewardsCollector
	}
	return votePubkey
}

func accumulateVotingReward(validatorRewards map[solana.PublicKey]*atomic.Uint64, votePubkey solana.PublicKey, voteState *sealevel.VoteStateVersions, customCollector bool, amount uint64, selfCollectors ...map[solana.PublicKey]uint64) {
	// Zero commission still produces a vote reward record.
	collector := voteInflationRewardsCollector(votePubkey, voteState, customCollector)
	if len(selfCollectors) != 0 && collector == votePubkey {
		selfRewards := selfCollectors[0]
		var err error
		selfRewards[collector], err = safemath.CheckedAddU64(selfRewards[collector], amount)
		if err != nil {
			panic(fmt.Sprintf("overflow in self-collected voting rewards for %s", collector))
		}
	}
	accumulator := validatorRewards[collector]
	if accumulator == nil {
		accumulator = &atomic.Uint64{}
		validatorRewards[collector] = accumulator
	}
	accumulator.Add(amount)
}

func calculateStakePointsAndCredits(
	pubkey solana.PublicKey,
	stakeHistory *sealevel.SysvarStakeHistory,
	delegation *sealevel.Delegation,
	voteState *sealevel.VoteStateVersions,
	newRateActivationEpoch *uint64,
	rewardedEpoch uint64,
	mode RewardCalculationMode,
) CalculatedStakePoints {
	creditsInStake := delegation.CreditsObserved

	var epochCredits []sealevel.EpochCredits
	switch voteState.Type {
	case sealevel.VoteStateVersionCurrent:
		epochCredits = voteState.Current.EpochCredits
	case sealevel.VoteStateVersionV0_23_5:
		epochCredits = voteState.V0_23_5.EpochCredits
	case sealevel.VoteStateVersionV1_14_11:
		epochCredits = voteState.V1_14_11.EpochCredits
	case sealevel.VoteStateVersionV4:
		epochCredits = voteState.V4.EpochCredits
	default:
		panic("invalid vote state - should be impossible")
	}

	var creditsInVote uint64
	if len(epochCredits) != 0 {
		creditsInVote = epochCredits[len(epochCredits)-1].Credits
	}

	if creditsInVote < creditsInStake {
		return CalculatedStakePoints{
			NewCreditsObserved:                  creditsInVote,
			ForceCreditsUpdateWithSkippedReward: true,
		}
	}

	if creditsInVote == creditsInStake || len(epochCredits) == 0 {
		return CalculatedStakePoints{NewCreditsObserved: creditsInVote}
	}

	if mode.FullAlpenglow {
		latest := epochCredits[len(epochCredits)-1]
		if latest.Epoch != rewardedEpoch {
			return CalculatedStakePoints{NewCreditsObserved: creditsInStake}
		}

		newObserved := creditsInStake
		var earnedCredits uint64
		if creditsInStake < latest.PrevCredits {
			earnedCredits = latest.Credits - latest.PrevCredits
		} else if creditsInStake < latest.Credits {
			earnedCredits = latest.Credits - newObserved
		}
		newObserved = max(newObserved, latest.Credits)

		status := delegation.StakeActivatingAndDeactivating(
			rewardedEpoch, stakeHistory, newRateActivationEpoch,
		)
		if earnedCredits == 0 || status.Effective == 0 {
			return CalculatedStakePoints{
				NewCreditsObserved: newObserved,
				Inactive:           status.Effective == 0 && status.Activating == 0,
			}
		}
		totalStake := mode.RewardEpochDelegatedStakes[delegation.VoterPubkey]
		if totalStake == 0 {
			return CalculatedStakePoints{
				NewCreditsObserved:                  newObserved,
				ForceCreditsUpdateWithSkippedReward: true,
			}
		}
		points := wide.Uint128FromUint64(earnedCredits).
			Mul(wide.Uint128FromUint64(status.Effective)).
			Div(wide.Uint128FromUint64(totalStake))
		return CalculatedStakePoints{Points: points, NewCreditsObserved: newObserved}
	}

	/*start := sort.Search(len(epochCredits), func(i int) bool {
		return epochCredits[i].Credits > creditsInStake
	})
	if start >= len(epochCredits) {
		return CalculatedStakePoints{NewCreditsObserved: creditsInVote}
	}*/

	var points wide.Uint128
	newObserved := creditsInStake

	for _, ec := range epochCredits {
		final := ec.Credits
		initial := ec.PrevCredits

		var earnedCredits uint64
		if creditsInStake < initial {
			earnedCredits = final - initial
		} else if creditsInStake < final {
			earnedCredits = final - newObserved
		}

		if earnedCredits != 0 {
			stakeAmt := delegation.StakeActivatingAndDeactivating(ec.Epoch, stakeHistory, newRateActivationEpoch).Effective
			earnedPoints := wide.Uint128FromUint64(stakeAmt).Mul(wide.Uint128FromUint64(earnedCredits))
			points = points.Add(earnedPoints)

		}

		newObserved = max(newObserved, final)
	}

	return CalculatedStakePoints{
		Points:             points,
		NewCreditsObserved: newObserved,
	}
}

func CalculateNumRewardPartitions(numStakingRewards uint64, f *features.Features, epochSchedule *sealevel.SysvarEpochSchedule, slot uint64) uint64 {
	epoch := epochSchedule.GetEpoch(slot)
	if epochSchedule.Warmup && epoch < epochSchedule.FirstNormalEpoch {
		return 1
	}
	// Agave's SlotParams write budget follows the slot-time regime. A gate
	// takes effect in the epoch AFTER activation, and a later activation of a
	// slower regime must never undo an already effective faster regime.
	target := uint64(4096)
	if f != nil {
		for _, transition := range []struct {
			gate   features.FeatureGate
			target uint64
		}{
			{features.ReduceSlotTimeTo350ms, 3584},
			{features.ReduceSlotTimeTo300ms, 3072},
			{features.ReduceSlotTimeTo250ms, 2560},
			{features.ReduceSlotTimeTo200ms, 2048},
		} {
			if activationSlot, ok := f.ActivationSlot(transition.gate); ok && epochSchedule.GetEpoch(activationSlot) < epoch {
				target = transition.target
			}
		}
	}
	// Divide before rounding up so large counts cannot overflow.
	unclamped := numStakingRewards / target
	if numStakingRewards%target != 0 {
		unclamped++
	}
	cap := max(uint64(1), epochSchedule.SlotsPerEpoch/10)
	// Agave always schedules at least one distribution block, including when
	// there are no eligible stake rewards. The empty partition is what advances
	// EpochRewards from active to inactive on the next block; returning zero here
	// would persist an active sysvar that no distribution slot can ever finish.
	numRewardPartitions := max(uint64(1), min(unclamped, cap))

	return numRewardPartitions
}

// StreamingRewardsResult holds the results from streaming rewards calculation.
type StreamingRewardsResult struct {
	SpoolDir           string // Base directory for per-partition spool files
	SpoolSlot          uint64 // Slot for spool file naming
	TotalPoints        wide.Uint128
	TotalStakerRewards uint64
	ValidatorRewards   map[solana.PublicKey]*atomic.Uint64
	// SelfCollectorRewards distinguishes a vote account's own commission from
	// commissions that other votes sent to that same, invalid external address.
	SelfCollectorRewards map[solana.PublicKey]uint64
	// VoteCommissions records selected legacy percentages. Custom collectors
	// and basis-point commissions do not populate the legacy commission field.
	VoteCommissions map[solana.PublicKey]uint8
	NumStakeRewards uint64
	NumPartitions   uint64
	// Credits-only redemptions can yield a zero commission record, not a payment.
	CreditsOnlySelfCollectors map[solana.PublicKey]struct{}
}

// spoolWriteRequest is sent to the single-writer goroutine for spool writes.
type spoolWriteRequest struct {
	record *SpoolRecord
}

func shouldForceCreditsOnly(
	pcs CalculatedStakePoints,
	pointValueRewards, activationEpoch, rewardedEpoch, creditsObserved uint64,
	mode RewardCalculationMode,
) bool {
	// Agave's skipped-reward credit advance applies only to effective or
	// activating Alpenglow stakes. Fully cooled stakes must retain their
	// account bytes, even though their vote account has earned new credits.
	// The explicit forced-update cases still take precedence.
	return pcs.ForceCreditsUpdateWithSkippedReward ||
		pointValueRewards == 0 ||
		activationEpoch == rewardedEpoch ||
		(mode.FullAlpenglow && !pcs.Inactive && pcs.Points.Eq(wide.Uint128{}) && pcs.NewCreditsObserved != creditsObserved)
}

// CalculateRewardsStreaming performs a streaming calculation of stake rewards.
// Phase 1: Stream parent delegations to calculate total points + write points spool.
// An epoch boundary supplies its captured stream; other callers scan AccountsDB.
// Phase 2: Replay points spool to compute rewards + write temp spool (sequential file I/O only)
// Phase 3: Read temp spool, assign partitions, write per-partition spools
func CalculateRewardsStreaming(
	acctsDb *accountsdb.AccountsDb,
	slot uint64,
	stakeHistory *sealevel.SysvarStakeHistory,
	newWarmupCooldownRateEpoch *uint64,
	voteCache map[solana.PublicKey]*sealevel.VoteStateVersions,
	pointValue PointValue,
	rewardedEpoch uint64,
	blockhash [32]byte,
	slotCtx *sealevel.SlotCtx,
	f *features.Features,
	epochSchedule *sealevel.SysvarEpochSchedule,
	mode RewardCalculationMode,
	stakeSources ...StakeAccountStream,
) (result *StreamingRewardsResult, resultErr error) {
	if len(stakeSources) > 1 {
		return nil, fmt.Errorf("reward calculation requires a single parent stake stream")
	}
	source := StakeAccountStream(func(visit StakeAccountVisitor) (int, error) {
		return global.StreamStakeAccounts(acctsDb, slot, visit)
	})
	if len(stakeSources) == 1 {
		if stakeSources[0] == nil {
			return nil, fmt.Errorf("nil parent stake stream")
		}
		source = stakeSources[0]
	}
	minimum := minimumStakeDelegation(slotCtx)
	removeInactiveStakes := f.IsActive(features.RemoveInactiveStakes)
	// Distinct parent banks can calculate the same boundary slot. Their plans
	// must never share filenames: a later speculative calculation must not
	// truncate partitions retained by another bank.
	spoolDir, err := os.MkdirTemp(filepath.Join(acctsDb.AcctsDir, ".."), fmt.Sprintf("reward-plan-%d-", slot))
	if err != nil {
		return nil, fmt.Errorf("creating reward plan directory: %w", err)
	}
	defer func() {
		if result == nil {
			_ = os.RemoveAll(spoolDir)
		}
	}()

	mlog.Log.Infof("Rewards: voteCache has %d entries, minimum stake delegation=%d", len(voteCache), minimum)

	// ==================== PHASE 1: Calculate total points + write points spool ====================
	pointsWriter, err := NewPointsSpoolWriter(spoolDir, slot)
	if err != nil {
		return nil, fmt.Errorf("creating points spool: %w", err)
	}
	pointsPath := pointsWriter.Path()

	var totalPoints wide.Uint128
	var totalPointsMu sync.Mutex
	var phase1StakeCount atomic.Int64
	var phase1BelowMinimum atomic.Int64
	var phase1NoVoteState atomic.Int64
	var phase1ZeroPoints atomic.Int64
	var phase1TotalStakeLamports atomic.Uint64

	// Channel + single-writer goroutine for points spool writes
	type pointsWriteRequest struct {
		record *PointsSpoolRecord
	}
	pointsWriteChan := make(chan pointsWriteRequest, 10000)
	var pointsWriteErr atomic.Pointer[error]
	var pointsWriterWg sync.WaitGroup
	pointsWriterWg.Add(1)

	go func() {
		defer pointsWriterWg.Done()
		for req := range pointsWriteChan {
			if pointsWriteErr.Load() != nil {
				continue
			}
			if err := pointsWriter.WriteRecord(req.record); err != nil {
				pointsWriteErr.Store(&err)
			}
		}
	}()

	_, err = source(
		func(pk solana.PublicKey, delegation *sealevel.Delegation, creditsObs uint64) {
			if delegation.StakeLamports < minimum {
				phase1BelowMinimum.Add(1)
				return
			}

			// Check the rewarded epoch before calculating points or scheduling
			// credits-only writes. Stake cooling down in that epoch remains eligible.
			if removeInactiveStakes {
				status := delegation.StakeActivatingAndDeactivatingV2(rewardedEpoch, stakeHistory, newWarmupCooldownRateEpoch)
				if status.Effective == 0 && status.Activating == 0 {
					return
				}
			}

			voterPk := delegation.VoterPubkey
			voteState := voteCache[voterPk]
			if voteState == nil {
				phase1NoVoteState.Add(1)
				return
			}

			delegWithCredits := *delegation
			delegWithCredits.CreditsObserved = creditsObs
			pcs := calculateStakePointsAndCredits(pk, stakeHistory, &delegWithCredits, voteState, newWarmupCooldownRateEpoch, rewardedEpoch, mode)

			zero128 := wide.Uint128FromUint64(0)
			if pcs.Points.Eq(zero128) {
				phase1ZeroPoints.Add(1)
			}

			totalPointsMu.Lock()
			totalPoints = totalPoints.Add(pcs.Points)
			totalPointsMu.Unlock()
			phase1StakeCount.Add(1)
			phase1TotalStakeLamports.Add(delegation.StakeLamports)

			// Precompute the full forceCreditsUpdate flag using the same three
			// triggers as CalculateStakeRewardsForAcct:
			forceCredits := shouldForceCreditsOnly(
				pcs, pointValue.Rewards, delegation.ActivationEpoch,
				rewardedEpoch, creditsObs, mode,
			)

			// Only write points records that Phase 2 will actually use:
			// - forceCredits records produce spool records with 0 rewards
			// - Non-zero points records produce actual rewards
			// - Zero points without forceCredits → nil reward → skip
			if pcs.Points.Eq(zero128) && !forceCredits {
				return
			}

			pointsWriteChan <- pointsWriteRequest{record: &PointsSpoolRecord{
				StakePubkey:                         pk,
				VotePubkey:                          delegation.VoterPubkey,
				Points:                              pcs.Points,
				NewCreditsObserved:                  pcs.NewCreditsObserved,
				StakeLamports:                       delegation.StakeLamports,
				ForceCreditsUpdateWithSkippedReward: forceCredits,
			}}
		})

	close(pointsWriteChan)
	pointsWriterWg.Wait()

	if err != nil {
		pointsWriter.Close()
		CleanupPointsSpoolFile(pointsPath)
		return nil, fmt.Errorf("phase 1 streaming stakes for points: %w", err)
	}

	if werr := pointsWriteErr.Load(); werr != nil {
		pointsWriter.Close()
		CleanupPointsSpoolFile(pointsPath)
		return nil, fmt.Errorf("points spool write failed: %w", *werr)
	}

	if err := pointsWriter.Close(); err != nil {
		CleanupPointsSpoolFile(pointsPath)
		return nil, fmt.Errorf("points spool close failed: %w", err)
	}

	mlog.Log.Infof("Rewards Phase 1: %d stakes (belowMin=%d, noVote=%d, zeroPoints=%d), totalStakeLamports=%d, totalPoints=%s, totalRewards=%d, pointsSpoolRecords=%d",
		phase1StakeCount.Load(), phase1BelowMinimum.Load(), phase1NoVoteState.Load(), phase1ZeroPoints.Load(),
		phase1TotalStakeLamports.Load(), totalPoints.String(), pointValue.Rewards, pointsWriter.Count())

	// ==================== PHASE 2: Replay points spool → compute rewards → write temp spool ====================
	pv := PointValue{Rewards: pointValue.Rewards, Points: totalPoints}
	var commissionVoteStates map[solana.PublicKey]*sealevel.VoteStateVersions
	if f.IsActive(features.DelayCommissionUpdates) {
		commissionVoteStates, err = buildDelayedCommissionVoteStateCache(voteCache, rewardedEpoch)
		if err != nil {
			CleanupPointsSpoolFile(pointsPath)
			return nil, err
		}
	}
	var voteCommissions map[solana.PublicKey]uint8
	if !f.IsActive(features.CustomCommissionCollector) && !f.IsActive(features.CommissionRateInBasisPoints) {
		voteCommissions = make(map[solana.PublicKey]uint8, len(voteCache))
		for votePubkey, selected := range voteCache {
			if historical := commissionVoteStates[votePubkey]; historical != nil {
				selected = historical
			}
			if selected != nil {
				voteCommissions[votePubkey] = uint8(voteInflationCommissionBPS(selected, false) / 100)
			}
		}
	}

	tempWriter, err := NewTempSpoolWriter(spoolDir, slot)
	if err != nil {
		CleanupPointsSpoolFile(pointsPath)
		return nil, fmt.Errorf("creating temp spool: %w", err)
	}
	tempPath := tempWriter.Path()

	validatorRewards := make(map[solana.PublicKey]*atomic.Uint64)
	selfCollectorRewards := make(map[solana.PublicKey]uint64)
	creditsOnly := make(map[solana.PublicKey]struct{})

	pointsReader, err := NewPointsSpoolReader(pointsPath)
	if err != nil {
		CleanupPointsSpoolFile(pointsPath)
		tempWriter.Close()
		CleanupTempSpoolFile(tempPath)
		return nil, fmt.Errorf("opening points spool reader: %w", err)
	}

	var phase2SkippedNilReward int64
	var phase2TotalStakerRewards uint64
	zero128 := wide.Uint128FromUint64(0)

	for {
		rec, err := pointsReader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			pointsReader.Close()
			CleanupPointsSpoolFile(pointsPath)
			tempWriter.Close()
			CleanupTempSpoolFile(tempPath)
			return nil, fmt.Errorf("reading points spool: %w", err)
		}

		// ForceCreditsUpdateWithSkippedReward was fully precomputed in Phase 1
		// (covers pcs.ForceCredits, pointValue.Rewards==0, activationEpoch==rewardedEpoch)
		if rec.ForceCreditsUpdateWithSkippedReward {
			// Credits update only — write spool record with 0 rewards
			if err := tempWriter.WriteRecord(&SpoolRecord{
				StakePubkey:     rec.StakePubkey,
				VotePubkey:      rec.VotePubkey,
				StakeLamports:   rec.StakeLamports,
				CreditsObserved: rec.NewCreditsObserved,
				RewardLamports:  0,
			}); err != nil {
				pointsReader.Close()
				CleanupPointsSpoolFile(pointsPath)
				tempWriter.Close()
				CleanupTempSpoolFile(tempPath)
				return nil, fmt.Errorf("temp spool write failed: %w", err)
			}
			if mode.FullAlpenglow && f.IsActive(features.ValidatorAdmissionTicket) {
				vote := voteCache[rec.VotePubkey]
				if vote != nil && voteInflationRewardsCollector(rec.VotePubkey, vote, f.IsActive(features.CustomCommissionCollector)) == rec.VotePubkey {
					creditsOnly[rec.VotePubkey] = struct{}{}
				}
			}
			continue
		}

		// 2. Zero points or zero totalPoints → nil reward
		if rec.Points.Eq(zero128) || pv.Points.Eq(zero128) {
			phase2SkippedNilReward++
			continue
		}

		// 3. Tower points are scaled across the inflation pool. Full
		// Alpenglow points are already the delegation's lamport reward.
		rewards128 := rec.Points
		if !mode.FullAlpenglow {
			rewards128 = rec.Points.Mul(wide.Uint128FromUint64(pv.Rewards)).Div(pv.Points)
		}
		if !rewards128.IsUint64() {
			phase2SkippedNilReward++
			continue
		}
		rewards := rewards128.Uint64()
		if rewards == 0 {
			phase2SkippedNilReward++
			continue
		}

		// 4. Commission split
		voteState := voteCache[rec.VotePubkey]
		if voteState == nil {
			phase2SkippedNilReward++
			continue
		}
		commissionVoteState := voteState
		if commissionVoteStates != nil {
			if historicalVoteState := commissionVoteStates[rec.VotePubkey]; historicalVoteState != nil {
				commissionVoteState = historicalVoteState
			}
		}
		useBasisPoints := f.IsActive(features.CommissionRateInBasisPoints)
		splitResult := voteCommissionSplit(commissionVoteState, rewards, mode.FullAlpenglow, useBasisPoints)
		if !mode.FullAlpenglow && splitResult.IsSplit && (splitResult.VoterPortion == 0 || splitResult.StakerPortion == 0) {
			phase2SkippedNilReward++
			continue
		}

		phase2TotalStakerRewards += splitResult.StakerPortion

		if err := tempWriter.WriteRecord(&SpoolRecord{
			StakePubkey:     rec.StakePubkey,
			VotePubkey:      rec.VotePubkey,
			StakeLamports:   rec.StakeLamports,
			CreditsObserved: rec.NewCreditsObserved,
			RewardLamports:  splitResult.StakerPortion,
		}); err != nil {
			pointsReader.Close()
			CleanupPointsSpoolFile(pointsPath)
			tempWriter.Close()
			CleanupTempSpoolFile(tempPath)
			return nil, fmt.Errorf("temp spool write failed: %w", err)
		}

		accumulateVotingReward(validatorRewards, rec.VotePubkey, voteState,
			f.IsActive(features.CustomCommissionCollector), splitResult.VoterPortion, selfCollectorRewards)
	}

	pointsReader.Close()
	CleanupPointsSpoolFile(pointsPath)

	if err := tempWriter.Close(); err != nil {
		CleanupTempSpoolFile(tempPath)
		return nil, fmt.Errorf("temp spool close failed: %w", err)
	}

	// ==================== Calculate numPartitions from ACTUAL count ====================
	actualRewardCount := uint64(tempWriter.Count())
	numPartitions := CalculateNumRewardPartitions(actualRewardCount, f, epochSchedule, slot)

	var totalVotingRewards uint64
	for _, v := range validatorRewards {
		totalVotingRewards += v.Load()
	}
	mlog.Log.Infof("Rewards Phase 2: %d records (skippedNilReward=%d), totalStakerRewards=%d, totalVotingRewards=%d, validatorCount=%d, numPartitions=%d",
		actualRewardCount, phase2SkippedNilReward,
		phase2TotalStakerRewards, totalVotingRewards, len(validatorRewards), numPartitions)

	// ==================== PHASE 3: Read temp spool, assign partitions, write per-partition spools ====================
	tempReader, err := NewTempSpoolReader(tempPath)
	if err != nil {
		CleanupTempSpoolFile(tempPath)
		return nil, fmt.Errorf("opening temp spool reader: %w", err)
	}

	partitionWriters := NewPartitionedSpoolWriters(spoolDir, slot, numPartitions)

	for {
		rec, err := tempReader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			tempReader.Close()
			partitionWriters.Close()
			CleanupTempSpoolFile(tempPath)
			CleanupPartitionedSpoolFiles(spoolDir, slot, numPartitions)
			return nil, fmt.Errorf("reading temp spool: %w", err)
		}

		rec.PartitionIndex = uint32(CalculateRewardPartitionForPubkey(rec.StakePubkey, blockhash, numPartitions))

		if err := partitionWriters.WriteRecord(rec); err != nil {
			tempReader.Close()
			partitionWriters.Close()
			CleanupTempSpoolFile(tempPath)
			CleanupPartitionedSpoolFiles(spoolDir, slot, numPartitions)
			return nil, fmt.Errorf("partition spool write: %w", err)
		}
	}

	tempReader.Close()
	CleanupTempSpoolFile(tempPath)

	if err := partitionWriters.Close(); err != nil {
		CleanupPartitionedSpoolFiles(spoolDir, slot, numPartitions)
		return nil, fmt.Errorf("partition spool close failed: %w", err)
	}

	reportedPoints := totalPoints
	if mode.FullAlpenglow {
		// Agave records zero total_points for a full Alpenglow epoch. The
		// per-delegation values above are already final lamport rewards.
		reportedPoints = wide.Uint128{}
	}

	return &StreamingRewardsResult{
		SpoolDir:                  spoolDir,
		SpoolSlot:                 slot,
		TotalPoints:               reportedPoints,
		TotalStakerRewards:        phase2TotalStakerRewards,
		ValidatorRewards:          validatorRewards,
		SelfCollectorRewards:      selfCollectorRewards,
		CreditsOnlySelfCollectors: creditsOnly,
		VoteCommissions:           voteCommissions,
		NumStakeRewards:           actualRewardCount,
		NumPartitions:             numPartitions,
	}, nil
}
