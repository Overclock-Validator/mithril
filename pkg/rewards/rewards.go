package rewards

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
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

// SlotsPerYearAt returns the slot rate in force at slot. restored is the rate
// the node started with; f holds the features active at slot or later.
func SlotsPerYearAt(epochSchedule *sealevel.SysvarEpochSchedule, restored float64, slot uint64, f *features.Features) float64 {
	return inflationSlotsPerYearAtSlot(epochSchedule, restored, epochSchedule.GetEpoch(slot), slot, f)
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

// Record a panic inside the task, before wg.Done. The pool's own panic handler
// runs after the task has returned, when the caller may already be using the totals.
func recoverRewardPanic(recordFailure func(error), kind string, key solana.PublicKey, slot uint64) {
	if cause := recover(); cause != nil {
		recordFailure(fmt.Errorf("%s reward worker for %s at slot %d panicked: %v", kind, key, slot, cause))
	}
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
	workerPool, err := ants.NewPoolWithFunc(size, func(i interface{}) {
		defer wg.Done()

		r := i.(idxAndRewardNew)
		defer recoverRewardPanic(recordFailure, "voting", r.voterPk, slot)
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
	if err != nil {
		panic(fmt.Errorf("start voting reward workers: %w", err))
	}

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

// RewardAccountBatchLoader resolves a slice of pubkeys from the same parent/staging
// view as RewardAccountLoader in a single batched lookup. Returned entries align 1:1
// with keys; nil (or a zero-lamport empty placeholder) denotes an absent account.
type RewardAccountBatchLoader func([]solana.PublicKey) ([]*accounts.Account, error)

// StakeRewardDistributionConfig carries the distribution bank's rent rules.
// SIMD-0392 uses current rent, not the reserve recorded in the stake's metadata.
type StakeRewardDistributionConfig struct {
	AdjustDelegationsForRent bool
	Rent                     sealevel.SysvarRent
	RewardedEpoch            uint64
	BatchLoader              RewardAccountBatchLoader
}

// StakeDelegationRecord is a compact, pointer-free stake delegation snapshot
// used by parallel in-memory epoch boundary scans and reward calculations.
type StakeDelegationRecord struct {
	Pubkey          solana.PublicKey
	Delegation      sealevel.Delegation
	CreditsObserved uint64
	AccountLamports uint64
	DataLen         uint64
}

// PartitionRewardRecord is a compact, pointer-free staking reward record held
// in memory for the duration of a single epoch's partitioned distribution.
type PartitionRewardRecord struct {
	StakePubkey     solana.PublicKey
	VotePubkey      solana.PublicKey
	StakeLamports   uint64
	CreditsObserved uint64
	RewardLamports  uint64
}

func DistributeStakingRewardsFromSpool(acctsDb *accountsdb.AccountsDb, spoolDir string, spoolSlot uint64, partitionIdx uint64, currentSlot uint64, loader RewardAccountLoader, voteCommissions map[solana.PublicKey]uint8, config StakeRewardDistributionConfig) ([]*accounts.Account, []*accounts.Account, uint64, uint64, map[solana.PublicKey]uint8) {
	reader, err := NewPartitionReader(spoolDir, spoolSlot, uint32(partitionIdx))
	if err != nil {
		panic(fmt.Sprintf("unable to open partition %d spool for distribution: %s", partitionIdx, err))
	}
	if reader == nil {
		return nil, nil, 0, 0, nil
	}
	defer reader.Close()

	var records []PartitionRewardRecord
	for {
		rec, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			panic(fmt.Sprintf("unable to read partition %d spool record: %s", partitionIdx, err))
		}
		records = append(records, PartitionRewardRecord{
			StakePubkey:     rec.StakePubkey,
			VotePubkey:      rec.VotePubkey,
			StakeLamports:   rec.StakeLamports,
			CreditsObserved: rec.CreditsObserved,
			RewardLamports:  rec.RewardLamports,
		})
	}

	return DistributeStakingRewardsFromRecords(acctsDb, records, currentSlot, loader, voteCommissions, config)
}

func DistributeStakingRewardsFromRecords(acctsDb *accountsdb.AccountsDb, records []PartitionRewardRecord, currentSlot uint64, loader RewardAccountLoader, voteCommissions map[solana.PublicKey]uint8, config StakeRewardDistributionConfig) ([]*accounts.Account, []*accounts.Account, uint64, uint64, map[solana.PublicKey]uint8) {
	if len(records) == 0 {
		return nil, nil, 0, 0, nil
	}

	var stakeCommissions map[solana.PublicKey]uint8
	if voteCommissions != nil {
		stakeCommissions = make(map[solana.PublicKey]uint8, len(records))
		for i := range records {
			if commission, ok := voteCommissions[records[i].VotePubkey]; ok {
				stakeCommissions[records[i].StakePubkey] = commission
			}
		}
	}

	var preloaded []*accounts.Account
	if config.BatchLoader != nil {
		keys := make([]solana.PublicKey, len(records))
		for i := range records {
			keys[i] = records[i].StakePubkey
		}
		// The loader runs on the caller before any distribution worker starts.
		var batchErr error
		preloaded, batchErr = config.BatchLoader(keys)
		if batchErr != nil {
			panic(fmt.Errorf("spool distribution: batch load %d accounts in slot %d failed: %w", len(keys), currentSlot, batchErr))
		}
		if len(preloaded) != len(records) {
			panic(fmt.Errorf("spool distribution: batch load returned %d accounts for %d records in slot %d", len(preloaded), len(records), currentSlot))
		}
	}

	accts := make([]*accounts.Account, len(records))
	parentAccts := make([]*accounts.Account, len(records))
	var distributedLamports atomic.Uint64
	var burnedLamports atomic.Uint64
	var failure error
	var failureOnce sync.Once
	recordFailure := func(err error) { failureOnce.Do(func() { failure = err }) }

	processIdx := func(idx int) {
		rec := &records[idx]
		defer recoverRewardPanic(recordFailure, "staking", rec.StakePubkey, currentSlot)

		// Missing or invalid recipients consume the reward budget without
		// increasing capitalization. Storage and worker failures stop the bank.

		var stakeAcct *accounts.Account
		if preloaded != nil {
			stakeAcct = preloaded[idx]
		} else {
			var err error
			stakeAcct, err = loadRewardAccount(acctsDb, currentSlot, loader, rec.StakePubkey)
			if err != nil {
				if errors.Is(err, accountsdb.ErrNoAccount) {
					// AccountNotFound — matches Agave DistributionError::AccountNotFound
					mlog.Log.Warnf("spool distribution: account %s not found in slot %d, %d lamports burned", rec.StakePubkey, currentSlot, rec.RewardLamports)
					burnedLamports.Add(rec.RewardLamports)
					return
				}
				// Storage/IO error — hard fail, do not burn
				recordFailure(fmt.Errorf("load reward stake %s at slot %d: %w", rec.StakePubkey, currentSlot, err))
				return
			}
		}
		// A closed or reassigned account may still contain valid stake bytes.
		// Match live stake eligibility for both batch and scalar reads.
		if stakeAcct == nil || stakeAcct.Lamports == 0 || stakeAcct.Owner != a.StakeProgramAddr {
			mlog.Log.Warnf("spool distribution: no live stake account %s at slot %d, %d lamports burned", rec.StakePubkey, currentSlot, rec.RewardLamports)
			burnedLamports.Add(rec.RewardLamports)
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
	}

	if preloaded != nil {
		// Accounts are already in memory; partition across GOMAXPROCS workers
		// in contiguous slices to avoid per-item ants/WaitGroup overhead.
		workers := min(len(records), max(1, runtime.GOMAXPROCS(0)))
		if workers == 1 {
			for idx := range records {
				processIdx(idx)
			}
		} else {
			var wg sync.WaitGroup
			wg.Add(workers)
			for w := range workers {
				lo := len(records) * w / workers
				hi := len(records) * (w + 1) / workers
				go func(lo, hi int) {
					defer wg.Done()
					for idx := lo; idx < hi; idx++ {
						processIdx(idx)
					}
				}(lo, hi)
			}
			wg.Wait()
		}
	} else {
		var wg sync.WaitGroup
		workerPool, err := ants.NewPoolWithFunc(runtime.GOMAXPROCS(0)*8, func(i interface{}) {
			defer wg.Done()
			processIdx(i.(int))
		})
		if err != nil {
			panic(fmt.Errorf("start stake reward workers: %w", err))
		}
		for idx := range records {
			wg.Add(1)
			if err := workerPool.Invoke(idx); err != nil {
				wg.Done()
				recordFailure(fmt.Errorf("schedule stake reward at slot %d: %w", currentSlot, err))
				break
			}
		}
		wg.Wait()
		workerPool.Release()
	}

	// ants recovers panics inside workers. Surface failures on the calling
	// goroutine after all workers join, as in DistributeVotingRewards.
	if failure != nil {
		panic(failure)
	}
	return accts, parentAccts, distributedLamports.Load(), burnedLamports.Load(), stakeCommissions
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
	epochStakes func(epoch uint64) (epochstakes.Snapshot, bool),
) (map[solana.PublicKey]*sealevel.VoteStateVersions, error) {
	if epochStakes == nil {
		epochStakes = global.EpochStakesSnapshot
	}
	if len(distributionVoteStates) == 0 {
		return nil, nil
	}

	// Agave v4.4.0-beta.0 bank.rs:1826-1846 and
	// partitioned_epoch_rewards/calculation.rs:737-754 use epoch-stakes keys
	// E then E+1 when rewarding E. These capture commissions at the starts of
	// E-1 and E respectively. The persisted snapshots also survive restarts.
	older, _ := epochStakes(rewardedEpoch)
	newer, _ := epochStakes(rewardedEpoch + 1)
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

	// floor((numPartitions * hash) / 2^64) is exact in the upper 64 bits of the
	// 128-bit product, replacing software 128-bit division with a single MUL.
	hi, _ := bits.Mul64(numPartitions, hash)
	return hi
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
	// EpochStakes looks up the bank's epoch stakes; nil uses the process-wide ones.
	EpochStakes func(epoch uint64) (epochstakes.Snapshot, bool)
	// BoundaryRent is the distribution bank's rent after feature activation.
	// Both commission checks and stake adjustment planning use this value.
	BoundaryRent *sealevel.SysvarRent
	// InMemory retains the computed partitions in StreamingRewardsResult.Partitions
	// without writing temporary spool files to disk.
	InMemory bool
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
	activation sealevel.StakeActivationParams,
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

		status := activation.Status(delegation, rewardedEpoch, stakeHistory)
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
			stakeAmt := activation.Status(delegation, ec.Epoch, stakeHistory).Effective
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
	SpoolDir           string                    // Base directory for per-partition spool files (empty when mode.InMemory)
	SpoolSlot          uint64                    // Slot for spool file naming
	Partitions         [][]PartitionRewardRecord // Populated with all partitioned reward records
	TotalPoints        wide.Uint128
	RewardBudget       uint64 // PointValue.rewards recorded in the EpochRewards sysvar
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
}

type preparedVoteState struct {
	voteState        *sealevel.VoteStateVersions
	epochCredits     []sealevel.EpochCredits
	lastCredits      uint64
	creditsMonotonic bool
	commissionBPS    uint64
	collector        solana.PublicKey
	isSelfCollector  bool
}

func extractVoteEpochCredits(voteState *sealevel.VoteStateVersions) []sealevel.EpochCredits {
	switch voteState.Type {
	case sealevel.VoteStateVersionCurrent:
		return voteState.Current.EpochCredits
	case sealevel.VoteStateVersionV0_23_5:
		return voteState.V0_23_5.EpochCredits
	case sealevel.VoteStateVersionV1_14_11:
		return voteState.V1_14_11.EpochCredits
	case sealevel.VoteStateVersionV4:
		return voteState.V4.EpochCredits
	default:
		panic("invalid vote state - should be impossible")
	}
}

func prepareVoteStatesForPoints(voteCache map[solana.PublicKey]*sealevel.VoteStateVersions) map[solana.PublicKey]*preparedVoteState {
	prepared := make(map[solana.PublicKey]*preparedVoteState, len(voteCache))
	for pk, vs := range voteCache {
		if vs == nil {
			continue
		}
		ec := extractVoteEpochCredits(vs)
		var lastCredits uint64
		if len(ec) > 0 {
			lastCredits = ec[len(ec)-1].Credits
		}
		monotonic := true
		for i := range ec {
			if ec[i].PrevCredits > ec[i].Credits {
				monotonic = false
				break
			}
			if i > 0 && ec[i-1].Credits > ec[i].PrevCredits {
				monotonic = false
				break
			}
		}
		prepared[pk] = &preparedVoteState{
			voteState:        vs,
			epochCredits:     ec,
			lastCredits:      lastCredits,
			creditsMonotonic: monotonic,
		}
	}
	return prepared
}

func calculateStakePointsAndCreditsPrepared(
	stakeHistory *sealevel.SysvarStakeHistory,
	delegation *sealevel.Delegation,
	creditsInStake uint64,
	pv *preparedVoteState,
	activation sealevel.StakeActivationParams,
	rewardedEpoch uint64,
	mode RewardCalculationMode,
) CalculatedStakePoints {
	epochCredits := pv.epochCredits
	creditsInVote := pv.lastCredits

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

		status := activation.Status(delegation, rewardedEpoch, stakeHistory)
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

	start := 0
	if pv.creditsMonotonic {
		n := len(epochCredits)
		if n >= 2 && creditsInStake >= epochCredits[n-2].Credits {
			// Fast path: 99%+ of active stakes only earned credits in the latest epoch.
			start = n - 1
		} else {
			start = sort.Search(n, func(i int) bool {
				return epochCredits[i].Credits > creditsInStake
			})
		}
	}

	var points wide.Uint128
	newObserved := creditsInStake

	for i := start; i < len(epochCredits); i++ {
		ec := epochCredits[i]
		final := ec.Credits
		initial := ec.PrevCredits

		var earnedCredits uint64
		if creditsInStake < initial {
			earnedCredits = final - initial
		} else if creditsInStake < final {
			earnedCredits = final - newObserved
		}

		if earnedCredits != 0 {
			stakeAmt := activation.Status(delegation, ec.Epoch, stakeHistory).Effective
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

func commissionSplitFromBPS(commissionBPS, rewards uint64, preserveLamports bool) CommissionSplit {
	var result CommissionSplit
	switch commissionBPS {
	case 0:
		result.StakerPortion = rewards
	case 10_000:
		result.VoterPortion = rewards
	default:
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

// Keep only the indices into the immutable input shards through payout
// calculation. A deferred reward may still require an account write with the
// original credits. Copying both addresses and both credit counts into every
// intermediate record would duplicate most of the boundary working set.
type stakeRewardPoints struct {
	shard, index int
	points       wide.Uint128
	credits      uint64
	forceCredits bool
	adjustRent   bool
}

// A zero return with ok=false defers the reward and leaves credits unchanged.
// An active delegation can still need a separate rent adjustment in that case.
func splitStakePoints(points wide.Uint128, value PointValue, commissionBPS uint64, fullAlpenglow bool) (split CommissionSplit, ok bool) {
	if points.Eq(wide.Uint128{}) {
		return split, false
	}
	amount := points
	if !fullAlpenglow {
		if value.Points.Eq(wide.Uint128{}) {
			return split, false
		}
		amount = points.Mul(wide.Uint128FromUint64(value.Rewards)).Div(value.Points)
	}
	if !amount.IsUint64() || amount.Uint64() == 0 {
		return split, false
	}
	split = commissionSplitFromBPS(commissionBPS, amount.Uint64(), fullAlpenglow)
	if !fullAlpenglow && split.IsSplit && (split.VoterPortion == 0 || split.StakerPortion == 0) {
		return CommissionSplit{}, false
	}
	return split, true
}

// CalculateRewardsFromShards executes all three reward phases in parallel over
// pre-sharded in-memory stake delegations (e.g. from StakesCache). When
// mode.InMemory is true, no temporary spool files are created on disk.
func CalculateRewardsFromShards(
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
	shards [][]StakeDelegationRecord,
) (*StreamingRewardsResult, error) {
	// Use the distribution bank's features even when the parent SlotCtx
	// predates activation and the vote credits span several epochs.
	activation := sealevel.NewStakeActivationParams(f, newWarmupCooldownRateEpoch)
	minimum := minimumStakeDelegation(slotCtx)
	removeInactiveStakes := f.IsActive(features.RemoveInactiveStakes)
	adjustForRent := f.IsActive(features.RelaxPostExecMinBalanceCheck)
	var rent sealevel.SysvarRent
	if adjustForRent {
		if mode.BoundaryRent != nil {
			rent = *mode.BoundaryRent
		} else {
			// Direct callers may supply a bank with the applicable Rent sysvar.
			var ok bool
			rent, ok = slotCtx.BankSysvars().Rent()
			if !ok {
				return nil, fmt.Errorf("missing boundary rent for stake rewards at slot %d", slot)
			}
		}
	}
	preparedVotes := prepareVoteStatesForPoints(voteCache)

	mlog.Log.Infof("Rewards: voteCache has %d entries, minimum stake delegation=%d", len(voteCache), minimum)

	workers := max(1, runtime.GOMAXPROCS(0))
	if len(shards) > 0 && workers > len(shards) {
		workers = len(shards)
	}

	// ==================== PHASE 1: Parallel points calculation ====================
	workerPoints := make([][]stakeRewardPoints, workers)
	workerErrors := make([]error, workers)
	workerTotalPoints := make([]wide.Uint128, workers)
	var phase1StakeCount atomic.Int64
	var phase1BelowMinimum atomic.Int64
	var phase1NoVoteState atomic.Int64
	var phase1ZeroPoints atomic.Int64
	var phase1TotalStakeLamports atomic.Uint64

	var nextShard atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			var localTotalPoints wide.Uint128
			var localStakeCount, localBelowMin, localNoVote, localZeroPoints int64
			var localStakeLamports uint64
			var localPoints []stakeRewardPoints
			zero128 := wide.Uint128FromUint64(0)

			for {
				idx := int(nextShard.Add(1) - 1)
				if idx >= len(shards) {
					break
				}
				shard := shards[idx]
				for i := range shard {
					rec := &shard[i]
					delegation := &rec.Delegation
					if delegation.StakeLamports < minimum {
						localBelowMin++
						continue
					}
					// Agave delegation_may_need_adjustment and Firedancer
					// fd_rewards.c also consider accounts with no admitted voter.
					// Test the balance first to avoid walking history for funded stakes.
					adjustRent := false
					if adjustForRent {
						if rec.AccountLamports == 0 || rec.DataLen < sealevel.StakeStateV2StakeMinSize {
							workerErrors[workerID] = fmt.Errorf("missing stake account metadata for %s at slot %d", rec.Pubkey, slot)
							return
						}
						available := safemath.SaturatingSubU64(rec.AccountLamports, rent.MinimumBalance(rec.DataLen))
						adjustRent = delegation.StakeLamports > available
					}
					if removeInactiveStakes || adjustRent {
						status := activation.Status(delegation, rewardedEpoch, stakeHistory)
						if status.Effective == 0 && status.Activating == 0 {
							if removeInactiveStakes {
								continue
							}
							adjustRent = false
						}
					}
					pv := preparedVotes[delegation.VoterPubkey]
					if pv == nil {
						localNoVote++
						if adjustRent {
							localPoints = append(localPoints, stakeRewardPoints{shard: idx, index: i, adjustRent: true})
						}
						continue
					}

					pcs := calculateStakePointsAndCreditsPrepared(
						stakeHistory, delegation, rec.CreditsObserved, pv,
						activation, rewardedEpoch, mode,
					)
					if pcs.Points.Eq(zero128) {
						localZeroPoints++
					}
					localTotalPoints = localTotalPoints.Add(pcs.Points)
					localStakeCount++
					localStakeLamports += delegation.StakeLamports

					forceCredits := shouldForceCreditsOnly(
						pcs, pointValue.Rewards, delegation.ActivationEpoch,
						rewardedEpoch, rec.CreditsObserved, mode,
					)
					if pcs.Points.Eq(zero128) && !forceCredits && !adjustRent {
						continue
					}
					localPoints = append(localPoints, stakeRewardPoints{
						shard: idx, index: i, points: pcs.Points, credits: pcs.NewCreditsObserved,
						forceCredits: forceCredits, adjustRent: adjustRent,
					})
				}
			}

			workerPoints[workerID] = localPoints
			workerTotalPoints[workerID] = localTotalPoints
			phase1StakeCount.Add(localStakeCount)
			phase1BelowMinimum.Add(localBelowMin)
			phase1NoVoteState.Add(localNoVote)
			phase1ZeroPoints.Add(localZeroPoints)
			phase1TotalStakeLamports.Add(localStakeLamports)
		}(w)
	}
	wg.Wait()

	var totalPoints wide.Uint128
	totalPointsRecords := 0
	for w := range workers {
		if workerErrors[w] != nil {
			return nil, workerErrors[w]
		}
		totalPoints = totalPoints.Add(workerTotalPoints[w])
		totalPointsRecords += len(workerPoints[w])
	}

	mlog.Log.Infof("Rewards Phase 1: %d stakes (belowMin=%d, noVote=%d, zeroPoints=%d), totalStakeLamports=%d, totalPoints=%s, totalRewards=%d, pointRecords=%d",
		phase1StakeCount.Load(), phase1BelowMinimum.Load(), phase1NoVoteState.Load(), phase1ZeroPoints.Load(),
		phase1TotalStakeLamports.Load(), totalPoints.String(), pointValue.Rewards, totalPointsRecords)

	return finishRewardsFromWorkerPoints(
		acctsDb, slot, voteCache, preparedVotes,
		PointValue{Rewards: pointValue.Rewards, Points: totalPoints},
		rewardedEpoch, blockhash, f, epochSchedule, mode, shards, workerPoints,
	)
}

func finishRewardsFromWorkerPoints(
	acctsDb *accountsdb.AccountsDb,
	slot uint64,
	voteCache map[solana.PublicKey]*sealevel.VoteStateVersions,
	preparedVotes map[solana.PublicKey]*preparedVoteState,
	pv PointValue,
	rewardedEpoch uint64,
	blockhash [32]byte,
	f *features.Features,
	epochSchedule *sealevel.SysvarEpochSchedule,
	mode RewardCalculationMode,
	shards [][]StakeDelegationRecord,
	workerPoints [][]stakeRewardPoints,
) (result *StreamingRewardsResult, resultErr error) {
	// ==================== PHASE 2: Parallel reward & commission calculation ====================
	var commissionVoteStates map[solana.PublicKey]*sealevel.VoteStateVersions
	if f.IsActive(features.DelayCommissionUpdates) {
		var err error
		commissionVoteStates, err = buildDelayedCommissionVoteStateCache(voteCache, rewardedEpoch, mode.EpochStakes)
		if err != nil {
			return nil, err
		}
	}
	useBasisPoints := f.IsActive(features.CommissionRateInBasisPoints)
	customCollector := f.IsActive(features.CustomCommissionCollector)

	var voteCommissions map[solana.PublicKey]uint8
	if !customCollector && !useBasisPoints {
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

	// Precompute per-vote commission BPS and collector once (~2k-5k entries).
	for votePubkey, entry := range preparedVotes {
		commissionVoteState := entry.voteState
		if commissionVoteStates != nil {
			if historical := commissionVoteStates[votePubkey]; historical != nil {
				commissionVoteState = historical
			}
		}
		entry.commissionBPS = uint64(voteInflationCommissionBPS(commissionVoteState, useBasisPoints))
		entry.collector = voteInflationRewardsCollector(votePubkey, entry.voteState, customCollector)
		entry.isSelfCollector = entry.collector == votePubkey
	}

	workers := len(workerPoints)
	workerRewards := make([][]PartitionRewardRecord, workers)
	workerValidatorRewards := make([]map[solana.PublicKey]uint64, workers)
	workerSelfCollectorRewards := make([]map[solana.PublicKey]uint64, workers)
	workerStakerRewards := make([]uint64, workers)
	workerSkippedNil := make([]int64, workers)

	// A Tower epoch with no points has no reward plan. Full Alpenglow
	// uses the vote credits directly and can have only rent adjustments.
	noTowerPoints := !mode.FullAlpenglow && pv.Points.Eq(wide.Uint128{})

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			pts := workerPoints[workerID]
			if len(pts) == 0 || noTowerPoints {
				return
			}
			out := make([]PartitionRewardRecord, 0, len(pts))
			localValRewards := make(map[solana.PublicKey]uint64, min(len(preparedVotes), len(pts)))
			localSelfRewards := make(map[solana.PublicKey]uint64, min(len(preparedVotes), len(pts)))
			var localStakerTotal uint64
			var localSkipped int64

			for i := range pts {
				work := &pts[i]
				stake := &shards[work.shard][work.index]
				record := PartitionRewardRecord{
					StakePubkey:     stake.Pubkey,
					VotePubkey:      stake.Delegation.VoterPubkey,
					StakeLamports:   stake.Delegation.StakeLamports,
					CreditsObserved: work.credits,
				}
				pvs := preparedVotes[record.VotePubkey]
				var splitResult CommissionSplit
				// A forced credit update is a successful zero-lamport reward.
				// Retain the real voter's collector, even when its share is zero.
				payable := work.forceCredits
				if !payable && pvs != nil {
					splitResult, payable = splitStakePoints(work.points, pv, pvs.commissionBPS, mode.FullAlpenglow)
				}
				if !payable {
					if !work.adjustRent {
						localSkipped++
						continue
					}
					// Only schedule a rewrite. Recheck the live balance in the
					// distribution bank in case the stake was topped up meanwhile.
					record.CreditsObserved = stake.CreditsObserved
				}
				record.RewardLamports = splitResult.StakerPortion
				out = append(out, record)
				localStakerTotal += splitResult.StakerPortion
				if pvs == nil {
					continue
				}

				// Zero commission still produces a vote reward record.
				collector := pvs.collector
				if pvs.isSelfCollector {
					var err error
					localSelfRewards[collector], err = safemath.CheckedAddU64(localSelfRewards[collector], splitResult.VoterPortion)
					if err != nil {
						panic(fmt.Sprintf("overflow in self-collected voting rewards for %s", collector))
					}
				}
				localValRewards[collector] += splitResult.VoterPortion
			}

			workerRewards[workerID] = out
			workerValidatorRewards[workerID] = localValRewards
			workerSelfCollectorRewards[workerID] = localSelfRewards
			workerStakerRewards[workerID] = localStakerTotal
			workerSkippedNil[workerID] = localSkipped
			// Release Phase 1 points memory before Phase 3 allocates partition output.
			workerPoints[workerID] = nil
		}(w)
	}
	wg.Wait()

	validatorRewards := make(map[solana.PublicKey]*atomic.Uint64, len(preparedVotes))
	selfCollectorRewards := make(map[solana.PublicKey]uint64, len(preparedVotes))
	var phase2TotalStakerRewards uint64
	var phase2SkippedNilReward int64
	var actualRewardCount uint64

	for w := range workers {
		phase2TotalStakerRewards += workerStakerRewards[w]
		phase2SkippedNilReward += workerSkippedNil[w]
		actualRewardCount += uint64(len(workerRewards[w]))
		for collector, amount := range workerValidatorRewards[w] {
			acc := validatorRewards[collector]
			if acc == nil {
				acc = &atomic.Uint64{}
				validatorRewards[collector] = acc
			}
			acc.Add(amount)
		}
		for collector, amount := range workerSelfCollectorRewards[w] {
			var err error
			selfCollectorRewards[collector], err = safemath.CheckedAddU64(selfCollectorRewards[collector], amount)
			if err != nil {
				panic(fmt.Sprintf("overflow in self-collected voting rewards for %s", collector))
			}
		}
	}

	numPartitions := CalculateNumRewardPartitions(actualRewardCount, f, epochSchedule, slot)

	var totalVotingRewards uint64
	for _, v := range validatorRewards {
		totalVotingRewards += v.Load()
	}
	mlog.Log.Infof("Rewards Phase 2: %d records (skippedNilReward=%d), totalStakerRewards=%d, totalVotingRewards=%d, validatorCount=%d, numPartitions=%d",
		actualRewardCount, phase2SkippedNilReward,
		phase2TotalStakerRewards, totalVotingRewards, len(validatorRewards), numPartitions)

	// ==================== PHASE 3: Parallel partition bucketing ====================
	numPartsInt := int(numPartitions)
	partitions := make([][]PartitionRewardRecord, numPartsInt)

	if actualRewardCount > 0 {
		workerPartIdx := make([][]uint32, workers)
		workerPartCounts := make([][]int, workers)

		wg.Add(workers)
		for w := range workers {
			go func(workerID int) {
				defer wg.Done()
				recs := workerRewards[workerID]
				if len(recs) == 0 {
					return
				}
				pIdxs := make([]uint32, len(recs))
				counts := make([]int, numPartsInt)
				for i := range recs {
					p := uint32(CalculateRewardPartitionForPubkey(recs[i].StakePubkey, blockhash, numPartitions))
					pIdxs[i] = p
					counts[p]++
				}
				workerPartIdx[workerID] = pIdxs
				workerPartCounts[workerID] = counts
			}(w)
		}
		wg.Wait()

		// Prefix-sum partition sizes and per-worker write offsets into one
		// contiguous pointer-free backing slice (zero GC scan overhead).
		backing := make([]PartitionRewardRecord, actualRewardCount)
		workerOffsets := make([][]int, workers)
		for w := range workers {
			if len(workerRewards[w]) > 0 {
				workerOffsets[w] = make([]int, numPartsInt)
			}
		}
		cursor := 0
		for p := range numPartsInt {
			partStart := cursor
			for w := range workers {
				if workerPartCounts[w] == nil {
					continue
				}
				c := workerPartCounts[w][p]
				workerOffsets[w][p] = cursor - partStart
				cursor += c
			}
			if cursor > partStart {
				partitions[p] = backing[partStart:cursor:cursor]
			}
		}

		// Lock-free parallel scatter: each worker writes disjoint index ranges.
		wg.Add(workers)
		for w := range workers {
			go func(workerID int) {
				defer wg.Done()
				recs := workerRewards[workerID]
				if len(recs) == 0 {
					return
				}
				pIdxs := workerPartIdx[workerID]
				offsets := workerOffsets[workerID]
				for i := range recs {
					p := pIdxs[i]
					pos := offsets[p]
					partitions[p][pos] = recs[i]
					offsets[p] = pos + 1
				}
				workerRewards[workerID] = nil
				workerPartIdx[workerID] = nil
			}(w)
		}
		wg.Wait()
	}

	// Optional disk spool materialization for legacy callers/tests that inspect
	// SpoolDir files directly. Production replay sets mode.InMemory=true.
	var spoolDir string
	if !mode.InMemory {
		var err error
		spoolDir, err = os.MkdirTemp(filepath.Join(acctsDb.AcctsDir, ".."), fmt.Sprintf("reward-plan-%d-", slot))
		if err != nil {
			return nil, fmt.Errorf("creating reward plan directory: %w", err)
		}
		defer func() {
			if result == nil {
				_ = os.RemoveAll(spoolDir)
			}
		}()

		if err := writePartitionsToSpoolDir(spoolDir, slot, partitions); err != nil {
			return nil, err
		}
	}

	if noTowerPoints {
		// Agave calculate_validator_rewards returns None and the bank uses
		// the default PointValue (zero points and zero rewards).
		pv = PointValue{}
	} else if mode.FullAlpenglow {
		// Agave records zero total_points for a full Alpenglow epoch. The
		// per-delegation values above are already final lamport rewards.
		pv.Points = wide.Uint128{}
	}

	return &StreamingRewardsResult{
		SpoolDir:             spoolDir,
		SpoolSlot:            slot,
		Partitions:           partitions,
		TotalPoints:          pv.Points,
		RewardBudget:         pv.Rewards,
		TotalStakerRewards:   phase2TotalStakerRewards,
		ValidatorRewards:     validatorRewards,
		SelfCollectorRewards: selfCollectorRewards,
		VoteCommissions:      voteCommissions,
		NumStakeRewards:      actualRewardCount,
		NumPartitions:        numPartitions,
	}, nil
}

func writePartitionsToSpoolDir(spoolDir string, slot uint64, partitions [][]PartitionRewardRecord) error {
	workers := min(len(partitions), max(1, runtime.GOMAXPROCS(0)))
	if workers == 0 {
		return nil
	}
	var nextPart atomic.Uint64
	var firstErr error
	var errOnce sync.Once
	setErr := func(err error) {
		errOnce.Do(func() { firstErr = err })
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			var buf [SpoolRecordSize]byte
			for {
				p := int(nextPart.Add(1) - 1)
				if p >= len(partitions) {
					return
				}
				recs := partitions[p]
				if len(recs) == 0 {
					continue
				}
				path := partitionFilePath(spoolDir, slot, uint32(p))
				f, err := os.Create(path)
				if err != nil {
					setErr(fmt.Errorf("creating partition %d spool file: %w", p, err))
					return
				}
				bw := bufio.NewWriterSize(f, 64<<10)
				for i := range recs {
					r := &recs[i]
					copy(buf[0:32], r.StakePubkey[:])
					copy(buf[32:64], r.VotePubkey[:])
					binary.LittleEndian.PutUint64(buf[64:72], r.StakeLamports)
					binary.LittleEndian.PutUint64(buf[72:80], r.CreditsObserved)
					binary.LittleEndian.PutUint64(buf[80:88], r.RewardLamports)
					if _, err := bw.Write(buf[:]); err != nil {
						f.Close()
						setErr(fmt.Errorf("writing partition %d spool: %w", p, err))
						return
					}
				}
				if err := bw.Flush(); err != nil {
					f.Close()
					setErr(fmt.Errorf("flushing partition %d spool: %w", p, err))
					return
				}
				if err := f.Close(); err != nil {
					setErr(fmt.Errorf("closing partition %d spool: %w", p, err))
					return
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}

// CalculateRewardsStreaming performs a parallel calculation of stake rewards
// from a stake account stream. When mode.InMemory is true, partitions stay in
// memory without creating temporary spool files.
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
		return global.StreamStakeAccountsWithMeta(context.Background(), acctsDb, slot, visit)
	})
	if len(stakeSources) == 1 {
		if stakeSources[0] == nil {
			return nil, fmt.Errorf("nil parent stake stream")
		}
		source = stakeSources[0]
	}

	// Collect into bounded chunks so Phase 1, 2, and 3 execute in parallel across
	// all cores without intermediate disk spools.
	const chunkCap = 4096
	var shardsMu sync.Mutex
	var shards [][]StakeDelegationRecord
	chunk := make([]StakeDelegationRecord, 0, chunkCap)

	_, err := source(func(pk solana.PublicKey, delegation *sealevel.Delegation, creditsObs, lamports, dataLen uint64) {
		rec := StakeDelegationRecord{
			Pubkey:          pk,
			Delegation:      *delegation,
			CreditsObserved: creditsObs,
			AccountLamports: lamports,
			DataLen:         dataLen,
		}
		shardsMu.Lock()
		chunk = append(chunk, rec)
		if len(chunk) == chunkCap {
			shards = append(shards, chunk)
			chunk = make([]StakeDelegationRecord, 0, chunkCap)
		}
		shardsMu.Unlock()
	})
	if err != nil {
		return nil, fmt.Errorf("phase 1 streaming stakes for points: %w", err)
	}
	if len(chunk) > 0 {
		shards = append(shards, chunk)
	}

	return CalculateRewardsFromShards(
		acctsDb, slot, stakeHistory, newWarmupCooldownRateEpoch,
		voteCache, pointValue, rewardedEpoch, blockhash, slotCtx, f, epochSchedule, mode, shards,
	)
}
