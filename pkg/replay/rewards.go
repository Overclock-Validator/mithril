package replay

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/epochrewards"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/fees"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/rpcclient"
	"github.com/Overclock-Validator/mithril/pkg/safemath"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/wide"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
)

func newWarmupCooldownRateEpoch(epochSchedule *sealevel.SysvarEpochSchedule, f *features.Features) *uint64 {
	slot, existed := f.ActivationSlot(features.ReduceStakeWarmupCooldown)
	if !existed {
		return nil
	}
	epoch := epochSchedule.GetEpoch(slot)
	return &epoch
}

type votingRewardEntry struct {
	Pubkey      string  `json:"pubkey"`
	Lamports    int64   `json:"lamports"`
	Commission  *uint8  `json:"commission,omitempty"`
	PostBalance *uint64 `json:"post_balance,omitempty"`
}

type localVotingRewardSnapshot struct {
	TrackedVoteAccounts int                 `json:"tracked_vote_accounts"`
	RewardCount         int                 `json:"reward_count"`
	TotalLamports       int64               `json:"total_lamports"`
	Rewards             []votingRewardEntry `json:"rewards"`
}

type rpcVotingRewardSnapshot struct {
	RewardCount   int                 `json:"reward_count"`
	TotalLamports int64               `json:"total_lamports"`
	Rewards       []votingRewardEntry `json:"rewards"`
}

type votingRewardValue struct {
	Lamports    int64
	Commission  *uint8
	PostBalance *uint64
}

type votingRewardComparisonSummary struct {
	LeftTotalLamports  int64 `json:"left_total_lamports"`
	RightTotalLamports int64 `json:"right_total_lamports"`
	TotalLamportsDelta int64 `json:"total_lamports_delta"`
	MismatchedCount    int   `json:"mismatched_count"`
	MissingInLeft      int   `json:"missing_in_left"`
	MissingInRight     int   `json:"missing_in_right"`
}

type votingRewardMismatchRow struct {
	Pubkey string `json:"pubkey"`

	PresentInLocal        bool   `json:"present_in_local"`
	LocalLamports         int64  `json:"local_lamports"`
	PresentInSourceBlock  bool   `json:"present_in_source_block"`
	SourceBlockLamports   int64  `json:"source_block_lamports"`
	SourceBlockCommission *uint8 `json:"source_block_commission,omitempty"`

	PresentInRPCConfirmed  bool   `json:"present_in_rpc_confirmed"`
	RPCConfirmedLamports   int64  `json:"rpc_confirmed_lamports"`
	RPCConfirmedCommission *uint8 `json:"rpc_confirmed_commission,omitempty"`

	PresentInRPCFinalized  bool   `json:"present_in_rpc_finalized"`
	RPCFinalizedLamports   int64  `json:"rpc_finalized_lamports"`
	RPCFinalizedCommission *uint8 `json:"rpc_finalized_commission,omitempty"`
}

type epochBoundaryVotingRewardArtifact struct {
	Slot       uint64 `json:"slot"`
	Epoch      uint64 `json:"epoch"`
	RewardType string `json:"reward_type"`

	GeneratedAt string `json:"generated_at"`
	RPCEndpoint string `json:"rpc_endpoint,omitempty"`

	Local       localVotingRewardSnapshot `json:"local"`
	SourceBlock rpcVotingRewardSnapshot   `json:"source_block"`

	RPCConfirmed      *rpcVotingRewardSnapshot `json:"rpc_confirmed,omitempty"`
	RPCConfirmedError string                   `json:"rpc_confirmed_error,omitempty"`

	RPCFinalized      *rpcVotingRewardSnapshot `json:"rpc_finalized,omitempty"`
	RPCFinalizedError string                   `json:"rpc_finalized_error,omitempty"`

	LocalVsSource        votingRewardComparisonSummary  `json:"local_vs_source"`
	LocalVsRPCConfirmed  *votingRewardComparisonSummary `json:"local_vs_rpc_confirmed,omitempty"`
	LocalVsRPCFinalized  *votingRewardComparisonSummary `json:"local_vs_rpc_finalized,omitempty"`
	SourceVsRPCConfirmed *votingRewardComparisonSummary `json:"source_vs_rpc_confirmed,omitempty"`
	SourceVsRPCFinalized *votingRewardComparisonSummary `json:"source_vs_rpc_finalized,omitempty"`

	Mismatches []votingRewardMismatchRow `json:"mismatches"`
}

func cloneUint8Ptr(v *uint8) *uint8 {
	if v == nil {
		return nil
	}
	out := *v
	return &out
}

func cloneUint64Ptr(v *uint64) *uint64 {
	if v == nil {
		return nil
	}
	out := *v
	return &out
}

func rewardEntriesFromValues(values map[string]votingRewardValue) []votingRewardEntry {
	entries := make([]votingRewardEntry, 0, len(values))
	for pubkey, reward := range values {
		entries = append(entries, votingRewardEntry{
			Pubkey:      pubkey,
			Lamports:    reward.Lamports,
			Commission:  cloneUint8Ptr(reward.Commission),
			PostBalance: cloneUint64Ptr(reward.PostBalance),
		})
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Pubkey < entries[j].Pubkey
	})
	return entries
}

func collectLocalVotingRewards(validatorRewards map[solana.PublicKey]*atomic.Uint64) (localVotingRewardSnapshot, map[string]votingRewardValue) {
	rewardsByPubkey := make(map[string]votingRewardValue)
	var totalLamports int64

	for votePubkey, reward := range validatorRewards {
		lamports := int64(reward.Load())
		if lamports == 0 {
			continue
		}
		pubkey := votePubkey.String()
		rewardsByPubkey[pubkey] = votingRewardValue{Lamports: lamports}
		totalLamports += lamports
	}

	return localVotingRewardSnapshot{
		TrackedVoteAccounts: len(validatorRewards),
		RewardCount:         len(rewardsByPubkey),
		TotalLamports:       totalLamports,
		Rewards:             rewardEntriesFromValues(rewardsByPubkey),
	}, rewardsByPubkey
}

func collectRPCVotingRewards(blockRewards []rpc.BlockReward) (rpcVotingRewardSnapshot, map[string]votingRewardValue) {
	rewardsByPubkey := make(map[string]votingRewardValue)
	var totalLamports int64

	for _, reward := range blockRewards {
		if string(reward.RewardType) != rewards.RewardTypeVoting {
			continue
		}

		pubkey := reward.Pubkey.String()
		rewardsByPubkey[pubkey] = votingRewardValue{
			Lamports:    reward.Lamports,
			Commission:  cloneUint8Ptr(reward.Commission),
			PostBalance: cloneUint64Ptr(&reward.PostBalance),
		}
		totalLamports += reward.Lamports
	}

	return rpcVotingRewardSnapshot{
		RewardCount:   len(rewardsByPubkey),
		TotalLamports: totalLamports,
		Rewards:       rewardEntriesFromValues(rewardsByPubkey),
	}, rewardsByPubkey
}

func rewardValueEqual(left, right votingRewardValue) bool {
	return left.Lamports == right.Lamports
}

func summarizeVotingRewardComparison(left, right map[string]votingRewardValue) votingRewardComparisonSummary {
	summary := votingRewardComparisonSummary{}

	for _, reward := range left {
		summary.LeftTotalLamports += reward.Lamports
	}
	for _, reward := range right {
		summary.RightTotalLamports += reward.Lamports
	}
	summary.TotalLamportsDelta = summary.LeftTotalLamports - summary.RightTotalLamports

	keys := make(map[string]struct{}, len(left)+len(right))
	for pubkey := range left {
		keys[pubkey] = struct{}{}
	}
	for pubkey := range right {
		keys[pubkey] = struct{}{}
	}

	for pubkey := range keys {
		leftReward, leftOK := left[pubkey]
		rightReward, rightOK := right[pubkey]

		if !leftOK {
			summary.MissingInLeft++
		}
		if !rightOK {
			summary.MissingInRight++
		}
		if leftOK != rightOK || (leftOK && !rewardValueEqual(leftReward, rightReward)) {
			summary.MismatchedCount++
		}
	}

	return summary
}

func buildVotingRewardMismatchRows(local map[string]votingRewardValue, source map[string]votingRewardValue, rpcConfirmed map[string]votingRewardValue, haveRPCConfirmed bool, rpcFinalized map[string]votingRewardValue, haveRPCFinalized bool) []votingRewardMismatchRow {
	keys := make(map[string]struct{}, len(local)+len(source)+len(rpcConfirmed)+len(rpcFinalized))
	for pubkey := range local {
		keys[pubkey] = struct{}{}
	}
	for pubkey := range source {
		keys[pubkey] = struct{}{}
	}
	if haveRPCConfirmed {
		for pubkey := range rpcConfirmed {
			keys[pubkey] = struct{}{}
		}
	}
	if haveRPCFinalized {
		for pubkey := range rpcFinalized {
			keys[pubkey] = struct{}{}
		}
	}

	pubkeys := make([]string, 0, len(keys))
	for pubkey := range keys {
		pubkeys = append(pubkeys, pubkey)
	}
	sort.Strings(pubkeys)

	rows := make([]votingRewardMismatchRow, 0)
	for _, pubkey := range pubkeys {
		localReward, localOK := local[pubkey]
		sourceReward, sourceOK := source[pubkey]
		confirmedReward, confirmedOK := rpcConfirmed[pubkey]
		finalizedReward, finalizedOK := rpcFinalized[pubkey]

		type rewardPresence struct {
			enabled bool
			present bool
			reward  votingRewardValue
		}

		presences := []rewardPresence{
			{enabled: true, present: localOK, reward: localReward},
			{enabled: true, present: sourceOK, reward: sourceReward},
			{enabled: haveRPCConfirmed, present: confirmedOK, reward: confirmedReward},
			{enabled: haveRPCFinalized, present: finalizedOK, reward: finalizedReward},
		}

		var baseline rewardPresence
		var haveBaseline bool
		var mismatch bool
		for _, presence := range presences {
			if !presence.enabled {
				continue
			}
			if !haveBaseline {
				baseline = presence
				haveBaseline = true
				continue
			}
			if baseline.present != presence.present {
				mismatch = true
				break
			}
			if baseline.present && !rewardValueEqual(baseline.reward, presence.reward) {
				mismatch = true
				break
			}
		}
		if !mismatch {
			continue
		}

		rows = append(rows, votingRewardMismatchRow{
			Pubkey: pubkey,

			PresentInLocal:        localOK,
			LocalLamports:         localReward.Lamports,
			PresentInSourceBlock:  sourceOK,
			SourceBlockLamports:   sourceReward.Lamports,
			SourceBlockCommission: cloneUint8Ptr(sourceReward.Commission),

			PresentInRPCConfirmed:  haveRPCConfirmed && confirmedOK,
			RPCConfirmedLamports:   confirmedReward.Lamports,
			RPCConfirmedCommission: cloneUint8Ptr(confirmedReward.Commission),

			PresentInRPCFinalized:  haveRPCFinalized && finalizedOK,
			RPCFinalizedLamports:   finalizedReward.Lamports,
			RPCFinalizedCommission: cloneUint8Ptr(finalizedReward.Commission),
		})
	}

	return rows
}

func writeReplayArtifact(subdir string, filename string, data any) {
	logDir := mlog.GetLogDir()
	if logDir == "" {
		return
	}
	dir := filepath.Join(logDir, subdir)
	if err := os.MkdirAll(dir, 0755); err != nil {
		mlog.Log.Warnf("artifact: failed to create directory %s: %v", dir, err)
		return
	}

	artifactJSON, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		mlog.Log.Warnf("artifact: failed to marshal %s/%s: %v", subdir, filename, err)
		return
	}

	artifactPath := filepath.Join(dir, filename)
	if err := os.WriteFile(artifactPath, artifactJSON, 0644); err != nil {
		mlog.Log.Warnf("artifact: failed to write %s: %v", artifactPath, err)
		return
	}

	mlog.Log.FileOnlyf("artifact written: %s", artifactPath)
}

func maybeDumpEpochVotingRewardDiff(dbgOpts *DebugOptions, rpcc *rpcclient.RpcClient, block *block.Block, epoch uint64, slot uint64, validatorRewards map[solana.PublicKey]*atomic.Uint64) {
	if dbgOpts == nil || !dbgOpts.DumpEpochVotingRewardDiff() {
		return
	}

	localSnapshot, localRewards := collectLocalVotingRewards(validatorRewards)
	sourceSnapshot, sourceRewards := collectRPCVotingRewards(block.Rewards)

	artifact := epochBoundaryVotingRewardArtifact{
		Slot:          slot,
		Epoch:         epoch,
		RewardType:    rewards.RewardTypeVoting,
		GeneratedAt:   time.Now().UTC().Format(time.RFC3339Nano),
		Local:         localSnapshot,
		SourceBlock:   sourceSnapshot,
		LocalVsSource: summarizeVotingRewardComparison(localRewards, sourceRewards),
	}

	var confirmedRewards map[string]votingRewardValue
	var finalizedRewards map[string]votingRewardValue
	haveRPCConfirmed := false
	haveRPCFinalized := false

	if rpcc != nil {
		artifact.RPCEndpoint = rpcc.Endpoint()

		confirmedBlockRewards, err := rpcc.GetRewardsForSlotWithCommitment(slot, rpc.CommitmentConfirmed, 2*time.Second)
		if err != nil {
			artifact.RPCConfirmedError = err.Error()
		} else {
			confirmedSnapshot, rewardsByPubkey := collectRPCVotingRewards(confirmedBlockRewards)
			artifact.RPCConfirmed = &confirmedSnapshot
			artifact.LocalVsRPCConfirmed = ptrToVotingRewardSummary(summarizeVotingRewardComparison(localRewards, rewardsByPubkey))
			artifact.SourceVsRPCConfirmed = ptrToVotingRewardSummary(summarizeVotingRewardComparison(sourceRewards, rewardsByPubkey))
			confirmedRewards = rewardsByPubkey
			haveRPCConfirmed = true
		}

		finalizedBlockRewards, err := rpcc.GetRewardsForSlotWithCommitment(slot, rpc.CommitmentFinalized, 2*time.Second)
		if err != nil {
			artifact.RPCFinalizedError = err.Error()
		} else {
			finalizedSnapshot, rewardsByPubkey := collectRPCVotingRewards(finalizedBlockRewards)
			artifact.RPCFinalized = &finalizedSnapshot
			artifact.LocalVsRPCFinalized = ptrToVotingRewardSummary(summarizeVotingRewardComparison(localRewards, rewardsByPubkey))
			artifact.SourceVsRPCFinalized = ptrToVotingRewardSummary(summarizeVotingRewardComparison(sourceRewards, rewardsByPubkey))
			finalizedRewards = rewardsByPubkey
			haveRPCFinalized = true
		}
	}

	artifact.Mismatches = buildVotingRewardMismatchRows(localRewards, sourceRewards, confirmedRewards, haveRPCConfirmed, finalizedRewards, haveRPCFinalized)

	writeReplayArtifact("rewards", fmt.Sprintf("epoch_boundary_voting_rewards_slot_%d.json", slot), artifact)
}

func ptrToVotingRewardSummary(summary votingRewardComparisonSummary) *votingRewardComparisonSummary {
	return &summary
}

// epochRewardAccountLoader composes same-bank staged epoch writes over the
// speculative parent bank. AccountsDB is only the fallback: in rooted-durable
// mode it deliberately does not contain unrooted writes.
func epochRewardAccountLoader(acctsDb *accountsdb.AccountsDb, slot uint64, parentCtx *sealevel.SlotCtx, staged []*accounts.Account) rewards.RewardAccountLoader {
	stagedByKey := make(map[solana.PublicKey]*accounts.Account, len(staged))
	for _, acct := range staged {
		if acct != nil {
			stagedByKey[acct.Key] = acct
		}
	}
	return func(pubkey solana.PublicKey) (*accounts.Account, error) {
		if acct := stagedByKey[pubkey]; acct != nil {
			return acct.Clone(), nil
		}
		if parentCtx != nil {
			return parentCtx.GetAccountFromAccountsDb(pubkey)
		}
		return acctsDb.GetAccount(slot, pubkey)
	}
}

// capitalizingEpochRewards mirrors Bank::begin_partitioned_rewards' return
// value: commissions paid now plus all calculated staker rewards paid by the
// upcoming partitions. EpochInflationAccountState uses that full eventual
// capitalization increase, not just the boundary-slot commissions.
func capitalizingEpochRewards(votingRewards, stakerRewards uint64) uint64 {
	total, err := safemath.CheckedAddU64(votingRewards, stakerRewards)
	if err != nil {
		panic(fmt.Sprintf("overflow in capitalizing epoch rewards: voting=%d staker=%d", votingRewards, stakerRewards))
	}
	return total
}

// EpochRewards records every calculated commission, including commissions
// whose collector cannot receive a deposit. Agave counts those as consumed
// rewards without minting them. Capitalization and the RPC reward records must
// still use only the deposits that actually succeeded.
func newEpochRewardsForDistribution(block *block.Block, totalRewards uint64, result *rewards.StreamingRewardsResult) (sealevel.SysvarEpochRewards, error) {
	var calculatedVotingRewards uint64
	for key, reward := range result.ValidatorRewards {
		if reward == nil {
			return sealevel.SysvarEpochRewards{}, fmt.Errorf("missing calculated commission for %s", key)
		}
		var err error
		calculatedVotingRewards, err = safemath.CheckedAddU64(calculatedVotingRewards, reward.Load())
		if err != nil {
			return sealevel.SysvarEpochRewards{}, fmt.Errorf("calculated voting reward total overflow: %w", err)
		}
	}
	if calculatedVotingRewards > totalRewards {
		return sealevel.SysvarEpochRewards{}, fmt.Errorf("calculated voting rewards %d exceed epoch reward budget %d", calculatedVotingRewards, totalRewards)
	}
	return sealevel.SysvarEpochRewards{
		DistributionStartingBlockHeight: block.BlockHeight + 1,
		NumPartitions:                   result.NumPartitions,
		ParentBlockhash:                 block.LastBlockhash,
		TotalRewards:                    totalRewards,
		DistributedRewards:              calculatedVotingRewards,
		TotalPoints:                     result.TotalPoints,
		Active:                          true,
	}, nil
}

func beginPartitionedEpochRewardsDistribution(acctsDb *accountsdb.AccountsDb, slotCtx *sealevel.SlotCtx, stakeHistory *sealevel.SysvarStakeHistory, epochCtx *ReplayCtx, epochSchedule *sealevel.SysvarEpochSchedule, block *block.Block, f *features.Features, epoch uint64, slot uint64, rpcc *rpcclient.RpcClient, dbgOpts *DebugOptions, mode rewards.RewardCalculationMode, stagedEpochAccts []*accounts.Account, stakeSources ...rewards.StakeAccountStream) (*rewards.PartitionedRewardDistributionInfo, []*accounts.Account, []*accounts.Account, uint64) {
	partitionedRewardsInfo := rewards.DeterminePartitionedStakingRewardsInfo(epochSchedule, &epochCtx.Inflation, epochCtx.Capitalization, epoch, epoch-1, slot, epochCtx.SlotsPerYear, f)
	totalRewards, err := partitionedRewardsBudget(
		slotCtx, epochSchedule, f, epoch-1, partitionedRewardsInfo.TotalStakingRewards,
	)
	if err != nil {
		panic(err)
	}
	// Keep the distribution descriptor and PointValue/EpochRewards sysvar on
	// the same recorded ceiling.  The calculated stake and voting payouts may
	// be smaller, but they must never redefine the epoch's original budget.
	partitionedRewardsInfo.TotalStakingRewards = totalRewards

	newWarmupCooldownRateEpoch := newWarmupCooldownRateEpoch(epochSchedule, f)
	voteCacheSnapshot := global.VoteCacheSnapshot()
	if f.IsActive(features.ValidatorAdmissionTicket) {
		admitted := global.EpochStakes(epochSchedule.LeaderScheduleEpoch(block.Slot))
		for votePubkey := range voteCacheSnapshot {
			if _, ok := admitted[votePubkey]; !ok {
				delete(voteCacheSnapshot, votePubkey)
			}
		}
	}

	pointValue := rewards.PointValue{Rewards: totalRewards, Points: wide.Uint128{}}
	streamResult, streamErr := rewards.CalculateRewardsStreaming(
		acctsDb, slot, stakeHistory, newWarmupCooldownRateEpoch,
		voteCacheSnapshot, pointValue, epoch-1, slotCtx.Blockhash, slotCtx, f, epochSchedule, mode, stakeSources...)
	if streamErr != nil {
		panic(fmt.Sprintf("streaming rewards calculation failed: %s", streamErr))
	}
	// An active EpochRewards sysvar must always have at least one partition so
	// the distribution loop has a block on which to deactivate it. The reward
	// calculator follows Agave and returns one empty partition for zero rewards;
	// keep this check before any reward-account mutation as a fail-closed guard.
	if streamResult.NumPartitions == 0 {
		panic("streaming rewards calculation returned zero partitions")
	}

	partitionedRewardsInfo.SpoolDir = streamResult.SpoolDir
	partitionedRewardsInfo.SpoolSlot = streamResult.SpoolSlot
	partitionedRewardsInfo.VoteCommissions = streamResult.VoteCommissions
	partitionedRewardsInfo.NumRewardPartitionsRemaining = streamResult.NumPartitions

	maybeDumpEpochCalculatedRewards(dbgOpts, epoch, slot, streamResult)
	maybeDumpEpochVotingRewardDiff(dbgOpts, rpcc, block, epoch, slot, streamResult.ValidatorRewards)

	newEpochRewards, err := newEpochRewardsForDistribution(block, totalRewards, streamResult)
	if err != nil {
		panic(fmt.Errorf("initialize epoch rewards for epoch %d at slot %d (rewarded epoch %d): %w", epoch, slot, epoch-1, err))
	}
	rewardLoader := epochRewardAccountLoader(acctsDb, slot, slotCtx, stagedEpochAccts)
	updatedAccts, parentUpdatedAccts, voteRewardsDistributed := rewards.DistributeVotingRewards(acctsDb, streamResult.ValidatorRewards, slot, rewardLoader,
		rewards.VotingRewardDistributionConfig{Features: f, Rent: fees.RentForSlot(slotCtx), VoteAccounts: voteCacheSnapshot, SelfCollectorRewards: streamResult.SelfCollectorRewards})
	capitalizingVotingRewards := capitalizingVotingRewardDeposits(updatedAccts, parentUpdatedAccts, voteRewardsDistributed)
	if err := recordVotingRewards(block, updatedAccts, parentUpdatedAccts, streamResult); err != nil {
		panic(err)
	}

	partitionedRewardsInfo.Plan, err = rewards.NewPartitionedRewardPlan(streamResult.SpoolDir, streamResult.SpoolSlot, newEpochRewards, streamResult.VoteCommissions)
	if err != nil {
		panic(fmt.Sprintf("create partitioned reward plan: %s", err))
	}

	epochRewardsAcct, err := rewardLoader(sealevel.SysvarEpochRewardsAddr)
	if err != nil {
		panic(fmt.Sprintf("unable to get EpochRewards from acctsdb: %s", err))
	}
	epochRewardsAcct = epochRewardsAcct.Clone()
	parentUpdatedAccts = append(parentUpdatedAccts, epochRewardsAcct.Clone())

	writer := new(bytes.Buffer)
	encoder := bin.NewBinEncoder(writer)
	newEpochRewards.MustMarshalWithEncoder(encoder)
	copy(epochRewardsAcct.Data, writer.Bytes())

	sealevel.SysvarCache.EpochRewards.Acct = epochRewardsAcct
	sealevel.SysvarCache.EpochRewards.Sysvar = &newEpochRewards

	updatedAccts = append(updatedAccts, epochRewardsAcct.Clone())
	if voteRewardsDistributed > math.MaxUint64-epochCtx.Capitalization {
		epochCtx.rpcCapitalizationKnown = false
	}
	epochCtx.Capitalization += voteRewardsDistributed

	return partitionedRewardsInfo, updatedAccts, parentUpdatedAccts,
		capitalizingEpochRewards(capitalizingVotingRewards, streamResult.TotalStakerRewards)
}

func distributePartitionedEpochRewardsForSlot(acctsDb *accountsdb.AccountsDb, parentCtx *sealevel.SlotCtx, stagedEpochAccts []*accounts.Account, epochCtx *ReplayCtx, info *rewards.PartitionedRewardDistributionInfo, currentSlot uint64, currentBlockHeight uint64, currentEpoch uint64) ([]*accounts.Account, []*accounts.Account, map[solana.PublicKey]uint8) {
	loader := epochRewardAccountLoader(acctsDb, currentSlot, parentCtx, stagedEpochAccts)
	if info.Plan == nil {
		// Compatibility for callers constructing a descriptor directly. Production
		// initializes the plan once at the boundary before publishing any bank.
		acct, err := loader(sealevel.SysvarEpochRewardsAddr)
		if err != nil {
			panic(fmt.Sprintf("load reward plan sysvar: %s", err))
		}
		var initial sealevel.SysvarEpochRewards
		initial.MustUnmarshalWithDecoder(bin.NewBinDecoder(acct.Data))
		info.Plan, err = rewards.NewPartitionedRewardPlan(info.SpoolDir, info.SpoolSlot, initial, info.VoteCommissions)
		if err != nil {
			panic(fmt.Sprintf("create reward plan: %s", err))
		}
	}
	result, err := distributeBankRewardPartition(acctsDb, loader, info.Plan, epochCtx.CurrentFeatures, currentSlot, currentBlockHeight, currentEpoch)
	if err != nil {
		panic(err)
	}
	// Only ordered replay advances these scalars. A leader preparing the same
	// partition in parallel has private account images and no effect here.
	info.NumRewardPartitionsRemaining = result.remaining
	if len(result.updated) == 0 {
		return nil, nil, nil
	}
	epochCtx.Capitalization, err = safemath.CheckedAddU64(epochCtx.Capitalization, result.paid)
	if err != nil {
		panic("reward distribution capitalization overflow")
	}
	epochAcct := result.updated[len(result.updated)-1]
	sealevel.SysvarCache.EpochRewards.Acct = epochAcct.Clone()
	epochRewards := result.epochRewards
	sealevel.SysvarCache.EpochRewards.Sysvar = &epochRewards
	if result.remaining == 0 {
		mlog.Log.Infof("epoch rewards distribution complete: slot=%d partitions=%d active=%t sysvar_distributed_rewards=%d sysvar_total_rewards=%d", currentSlot, epochRewards.NumPartitions, epochRewards.Active, epochRewards.DistributedRewards, epochRewards.TotalRewards)
	}
	if result.burned > 0 {
		mlog.Log.Warnf("partition %d: distributed=%d burned=%d", currentBlockHeight-epochRewards.DistributionStartingBlockHeight, result.paid, result.burned)
	}
	return result.updated, result.parents, result.commissions
}

const rewardTypeVATDebit rpc.RewardType = "VATDebit"

// Source rewards aren't evidence of a local balance change. Boundary votes survive
// only for the diagnostic comparison, then replay replaces them before publication.
func discardImportedInflation(block *block.Block, boundary bool) {
	block.NumRewardPartitions = 0
	block.Rewards = slices.DeleteFunc(block.Rewards, func(row rpc.BlockReward) bool {
		return row.RewardType == rewardTypeVATDebit || epochrewards.IsStakingReward(row.RewardType) ||
			(!boundary && row.RewardType == rpc.RewardTypeVoting)
	})
}

// Capture balances before voting commissions can change the same accounts.
func recordVATDebits(block *block.Block, updated []*accounts.Account, burn uint64) {
	if burn > math.MaxInt64 {
		panic(fmt.Sprintf("recordVATDebits at slot %d: burn %d overflows int64", block.Slot, burn))
	}
	for _, acct := range updated {
		if acct.Key != a.IncineratorAddr {
			block.Rewards = append(block.Rewards, rpc.BlockReward{
				Pubkey: acct.Key, RewardType: rewardTypeVATDebit, Lamports: -int64(burn), PostBalance: acct.Lamports,
			})
		}
	}
}

func recordVotingRewards(block *block.Block, updated, parents []*accounts.Account, calc *rewards.StreamingRewardsResult) error {
	if err := replaceInflationRewardRecords(block, updated, parents, rpc.RewardTypeVoting, calc.VoteCommissions, nil); err != nil {
		return err
	}
	block.NumRewardPartitions = calc.NumPartitions
	emittedVoting := make(map[solana.PublicKey]struct{}, len(updated))
	for _, acct := range updated {
		if acct != nil && acct.Key != sealevel.SysvarEpochRewardsAddr {
			emittedVoting[acct.Key] = struct{}{}
		}
	}
	// An admitted self-collector with a credits-only redemption has a known
	// post-debit balance. Don't create an account write just to report zero.
	for _, row := range block.Rewards {
		if _, ok := calc.CreditsOnlySelfCollectors[row.Pubkey]; !ok || row.RewardType != rewardTypeVATDebit {
			continue
		}
		if _, emitted := emittedVoting[row.Pubkey]; emitted {
			continue
		}
		reward := rpc.BlockReward{Pubkey: row.Pubkey, RewardType: rpc.RewardTypeVoting, PostBalance: row.PostBalance}
		if value, ok := calc.VoteCommissions[row.Pubkey]; ok {
			reward.Commission = &value
		}
		block.Rewards = append(block.Rewards, reward)
	}
	return nil
}

func replaceInflationRewardRecords(block *block.Block, updated, parents []*accounts.Account, rewardType rpc.RewardType, commissions map[solana.PublicKey]uint8, bank *sealevel.BankSysvars) error {
	if block == nil {
		return fmt.Errorf("record %s rewards: nil block", rewardType)
	}
	if len(updated) != len(parents) {
		return fmt.Errorf("record %s rewards at slot %d: %d updated accounts, %d parents", rewardType, block.Slot, len(updated), len(parents))
	}
	history, hasHistory := bank.StakeHistory()
	var rateEpoch *uint64
	records := make([]rpc.BlockReward, 0, len(updated))
	for index, account := range updated {
		if account == nil || account.Key == sealevel.SysvarEpochRewardsAddr {
			continue
		}
		parent := parents[index]
		if parent == nil {
			return fmt.Errorf("record %s rewards at slot %d: account %s has no parent", rewardType, block.Slot, account.Key)
		}
		if account.Lamports < parent.Lamports {
			return fmt.Errorf("record %s rewards at slot %d: account %s balance decreased from %d to %d", rewardType, block.Slot, account.Key, parent.Lamports, account.Lamports)
		}
		amount := account.Lamports - parent.Lamports
		if amount > math.MaxInt64 {
			return fmt.Errorf("record %s rewards at slot %d: account %s reward %d overflows int64", rewardType, block.Slot, account.Key, amount)
		}
		kind := rewardType
		if rewardType == rpc.RewardTypeStaking {
			if amount == 0 {
				continue
			}
			if !hasHistory {
				return fmt.Errorf("record staking rewards at slot %d: missing stake history", block.Slot)
			}
			if len(records) == 0 && block.Features.IsActive(features.ReduceStakeWarmupCooldown) {
				schedule, ok := bank.EpochSchedule()
				if !ok || schedule.SlotsPerEpoch == 0 {
					return fmt.Errorf("record staking rewards at slot %d: missing epoch schedule", block.Slot)
				}
				rateEpoch = newWarmupCooldownRateEpoch(&schedule, block.Features)
			}
			// Classify the credited delegation, not its state in the rewarded epoch.
			state, err := sealevel.UnmarshalStakeState(account.Data)
			if err != nil || state.Status != sealevel.StakeStateV2StatusStake {
				return fmt.Errorf("record staking rewards at slot %d: invalid stake account %s", block.Slot, account.Key)
			}
			if state.Stake.Stake.Delegation.StakeActivatingAndDeactivatingV2(block.Epoch, &history, rateEpoch).Effective == 0 {
				kind = epochrewards.RewardTypeDeactivatedStake
			}
		}
		var commission *uint8
		if value, ok := commissions[account.Key]; ok {
			commission = &value
		}
		records = append(records, rpc.BlockReward{
			Pubkey: account.Key, Lamports: int64(amount), PostBalance: account.Lamports, RewardType: kind, Commission: commission,
		})
	}
	kept := slices.DeleteFunc(block.Rewards, func(row rpc.BlockReward) bool {
		return row.RewardType == rewardType || rewardType == rpc.RewardTypeStaking && epochrewards.IsStakingReward(row.RewardType)
	})
	block.Rewards = append(kept, records...)
	return nil
}
