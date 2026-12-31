package replay

import (
	"bytes"
	"context"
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
	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/features"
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
	MetadataReported bool                `json:"reward_metadata_reported"`
	RewardCount      int                 `json:"reward_count"`
	TotalLamports    int64               `json:"total_lamports"`
	Rewards          []votingRewardEntry `json:"rewards"`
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

	LocalVsSource        *votingRewardComparisonSummary `json:"local_vs_source,omitempty"`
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
	// A nil map means this source did not supply a rewards list, not that nobody earned voting rewards.
	var rewardsByPubkey map[string]votingRewardValue
	if blockRewards != nil {
		rewardsByPubkey = make(map[string]votingRewardValue)
	}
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
		MetadataReported: blockRewards != nil,
		RewardCount:      len(rewardsByPubkey),
		TotalLamports:    totalLamports,
		Rewards:          rewardEntriesFromValues(rewardsByPubkey),
	}, rewardsByPubkey
}

func rewardValueEqual(left, right votingRewardValue) bool {
	return left.Lamports == right.Lamports
}

func summarizeVotingRewardComparison(left, right map[string]votingRewardValue) *votingRewardComparisonSummary {
	if left == nil || right == nil {
		return nil
	}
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

	return &summary
}

func buildVotingRewardMismatchRows(local, source, rpcConfirmed, rpcFinalized map[string]votingRewardValue) []votingRewardMismatchRow {
	keys := make(map[string]struct{}, len(local)+len(source)+len(rpcConfirmed)+len(rpcFinalized))
	for _, snapshot := range []map[string]votingRewardValue{local, source, rpcConfirmed, rpcFinalized} {
		for pubkey := range snapshot {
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
			{enabled: source != nil, present: sourceOK, reward: sourceReward},
			{enabled: rpcConfirmed != nil, present: confirmedOK, reward: confirmedReward},
			{enabled: rpcFinalized != nil, present: finalizedOK, reward: finalizedReward},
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

			PresentInRPCConfirmed:  confirmedOK,
			RPCConfirmedLamports:   confirmedReward.Lamports,
			RPCConfirmedCommission: cloneUint8Ptr(confirmedReward.Commission),

			PresentInRPCFinalized:  finalizedOK,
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
	file, err := openPrivateArtifact(artifactPath)
	if err != nil {
		mlog.Log.Warnf("artifact: failed to write %s: %v", artifactPath, err)
		return
	}
	defer discardPrivateArtifact(file)
	if _, err := file.Write(artifactJSON); err != nil {
		mlog.Log.Warnf("artifact: failed to write %s: %v", artifactPath, err)
		return
	}
	if err := publishPrivateArtifact(file, artifactPath); err != nil {
		mlog.Log.Warnf("artifact: failed to publish %s: %v", artifactPath, err)
		return
	}

	mlog.Log.FileOnlyf("artifact written: %s", artifactPath)
}

func openPrivateArtifact(path string) (*os.File, error) {
	file, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return nil, err
	}
	if err := file.Chmod(0600); err != nil {
		name := file.Name()
		_ = file.Close()
		_ = os.Remove(name)
		return nil, err
	}
	return file, nil
}

func publishPrivateArtifact(file *os.File, path string) error {
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

func discardPrivateArtifact(file *os.File) {
	_ = file.Close()
	_ = os.Remove(file.Name())
}

func maybeDumpEpochVotingRewardDiff(dbgOpts *DebugOptions, rpcc *rpcclient.RpcClient, block *block.Block, epoch uint64, slot uint64, validatorRewards map[solana.PublicKey]*atomic.Uint64) {
	if dbgOpts == nil || !dbgOpts.DumpEpochVotingRewardDiff() {
		return
	}

	localSnapshot, localRewards := collectLocalVotingRewards(validatorRewards)
	// Shred streams and local production do not supply an independent payout list.
	sourceRows := block.Rewards
	if block.FromLiveStream || block.FromLocalProduction {
		sourceRows = nil
	}
	sourceSnapshot, sourceRewards := collectRPCVotingRewards(sourceRows)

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

	if rpcc != nil {
		artifact.RPCEndpoint = rpcc.EndpointForDisplay()

		confirmedBlockRewards, err := rpcc.GetRewardsForSlotWithCommitment(slot, rpc.CommitmentConfirmed, 2*time.Second)
		if err != nil {
			artifact.RPCConfirmedError = rpcclient.SanitizeErrorForDisplay(err)
		} else {
			confirmedSnapshot, rewardsByPubkey := collectRPCVotingRewards(confirmedBlockRewards)
			artifact.RPCConfirmed = &confirmedSnapshot
			artifact.LocalVsRPCConfirmed = summarizeVotingRewardComparison(localRewards, rewardsByPubkey)
			artifact.SourceVsRPCConfirmed = summarizeVotingRewardComparison(sourceRewards, rewardsByPubkey)
			confirmedRewards = rewardsByPubkey
		}

		finalizedBlockRewards, err := rpcc.GetRewardsForSlotWithCommitment(slot, rpc.CommitmentFinalized, 2*time.Second)
		if err != nil {
			artifact.RPCFinalizedError = rpcclient.SanitizeErrorForDisplay(err)
		} else {
			finalizedSnapshot, rewardsByPubkey := collectRPCVotingRewards(finalizedBlockRewards)
			artifact.RPCFinalized = &finalizedSnapshot
			artifact.LocalVsRPCFinalized = summarizeVotingRewardComparison(localRewards, rewardsByPubkey)
			artifact.SourceVsRPCFinalized = summarizeVotingRewardComparison(sourceRewards, rewardsByPubkey)
			finalizedRewards = rewardsByPubkey
		}
	}

	artifact.Mismatches = buildVotingRewardMismatchRows(localRewards, sourceRewards, confirmedRewards, finalizedRewards)

	writeReplayArtifact("rewards", fmt.Sprintf("epoch_boundary_voting_rewards_slot_%d.json", slot), artifact)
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

// boundaryRewardRent resolves the distribution bank's Rent. The feature scan
// runs before reward calculation but its writes are staged on the block later.
// Without a child update the same loader reads the selected parent's bank or
// durable state on restart, never another fork's global sysvar cache.
func (ctx *ReplayCtx) boundaryRewardRent(slot uint64, staged []*accounts.Account, explicit *sealevel.SysvarRent, loader rewards.RewardAccountLoader) (sealevel.SysvarRent, error) {
	if !slices.ContainsFunc(staged, func(acct *accounts.Account) bool {
		return acct != nil && acct.Key == sealevel.SysvarRentAddr
	}) {
		if explicit != nil {
			return *explicit, nil
		}
		if activation := ctx.activatedRent; activation != nil && activation.slot == slot {
			return activation.rent, nil
		}
	}
	acct, err := loader(sealevel.SysvarRentAddr)
	if err != nil {
		return sealevel.SysvarRent{}, fmt.Errorf("load boundary Rent at slot %d: %w", slot, err)
	}
	if acct == nil {
		return sealevel.SysvarRent{}, fmt.Errorf("missing boundary Rent at slot %d", slot)
	}
	var rent sealevel.SysvarRent
	if err := rent.UnmarshalWithDecoder(bin.NewBinDecoder(acct.Data)); err != nil {
		return sealevel.SysvarRent{}, fmt.Errorf("decode boundary Rent at slot %d: %w", slot, err)
	}
	return rent, nil
}

// epochRewardAccountBatchLoader resolves a partition's stake keys in a single
// batched read over the same staged + parent-overlay view as epochRewardAccountLoader.
func epochRewardAccountBatchLoader(acctsDb *accountsdb.AccountsDb, slot uint64, parentCtx *sealevel.SlotCtx, staged []*accounts.Account) rewards.RewardAccountBatchLoader {
	stagedByKey := make(map[solana.PublicKey]*accounts.Account, len(staged))
	for _, acct := range staged {
		if acct != nil {
			stagedByKey[acct.Key] = acct
		}
	}
	var batchSrc interface {
		GetAccountsBatchShared(context.Context, uint64, []solana.PublicKey) ([]*accounts.Account, error)
	}
	if parentCtx != nil && parentCtx.UnrootedRead != nil {
		if s, ok := parentCtx.UnrootedRead.(interface {
			GetAccountsBatchShared(context.Context, uint64, []solana.PublicKey) ([]*accounts.Account, error)
		}); ok {
			batchSrc = s
		}
	}
	if batchSrc == nil && (parentCtx == nil || parentCtx.UnrootedRead == nil) && acctsDb != nil && acctsDb.Index != nil {
		batchSrc = acctsDb
	}
	if batchSrc == nil {
		return nil
	}
	readSlot := slot
	if parentCtx != nil {
		readSlot = parentCtx.Slot
	}
	return func(keys []solana.PublicKey) ([]*accounts.Account, error) {
		out := make([]*accounts.Account, len(keys))
		var missKeys []solana.PublicKey
		var missIdx []int
		for i, pk := range keys {
			if acct := stagedByKey[pk]; acct != nil {
				out[i] = acct.Clone()
				continue
			}
			missKeys = append(missKeys, pk)
			missIdx = append(missIdx, i)
		}
		if len(missKeys) == 0 {
			return out, nil
		}
		loaded, err := batchSrc.GetAccountsBatchShared(context.Background(), readSlot, missKeys)
		if err != nil {
			return nil, err
		}
		if len(loaded) != len(missKeys) {
			return nil, fmt.Errorf("batch reward account load returned %d accounts for %d keys", len(loaded), len(missKeys))
		}
		for j, acct := range loaded {
			out[missIdx[j]] = acct
		}
		return out, nil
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
	return beginPartitionedEpochRewardsDistributionCore(
		acctsDb, slotCtx, stakeHistory, epochCtx, epochSchedule,
		block, f, epoch, slot, rpcc, dbgOpts, mode, stagedEpochAccts, nil, stakeSources...,
	)
}

func beginPartitionedEpochRewardsDistributionFromShards(acctsDb *accountsdb.AccountsDb, slotCtx *sealevel.SlotCtx, stakeHistory *sealevel.SysvarStakeHistory, epochCtx *ReplayCtx, epochSchedule *sealevel.SysvarEpochSchedule, block *block.Block, f *features.Features, epoch uint64, slot uint64, rpcc *rpcclient.RpcClient, dbgOpts *DebugOptions, mode rewards.RewardCalculationMode, stagedEpochAccts []*accounts.Account, shards [][]rewards.StakeDelegationRecord) (*rewards.PartitionedRewardDistributionInfo, []*accounts.Account, []*accounts.Account, uint64) {
	mode.InMemory = true
	return beginPartitionedEpochRewardsDistributionCore(
		acctsDb, slotCtx, stakeHistory, epochCtx, epochSchedule,
		block, f, epoch, slot, rpcc, dbgOpts, mode, stagedEpochAccts, shards,
	)
}

func beginPartitionedEpochRewardsDistributionCore(acctsDb *accountsdb.AccountsDb, slotCtx *sealevel.SlotCtx, stakeHistory *sealevel.SysvarStakeHistory, epochCtx *ReplayCtx, epochSchedule *sealevel.SysvarEpochSchedule, block *block.Block, f *features.Features, epoch uint64, slot uint64, rpcc *rpcclient.RpcClient, dbgOpts *DebugOptions, mode rewards.RewardCalculationMode, stagedEpochAccts []*accounts.Account, shards [][]rewards.StakeDelegationRecord, stakeSources ...rewards.StakeAccountStream) (*rewards.PartitionedRewardDistributionInfo, []*accounts.Account, []*accounts.Account, uint64) {
	partitionedRewardsInfo := rewards.DeterminePartitionedStakingRewardsInfo(epochSchedule, &epochCtx.Inflation, epochCtx.Capitalization, epoch, epoch-1, slot, epochCtx.SlotsPerYear, f)
	totalRewards, err := partitionedRewardsBudget(
		slotCtx, epochSchedule, f, epoch-1, partitionedRewardsInfo.TotalStakingRewards,
	)
	if err != nil {
		panic(err)
	}
	rewardLoader := epochRewardAccountLoader(acctsDb, slot, slotCtx, stagedEpochAccts)
	var rent sealevel.SysvarRent
	if f.IsActive(features.CustomCommissionCollector) || f.IsActive(features.RelaxPostExecMinBalanceCheck) {
		rent, err = epochCtx.boundaryRewardRent(slot, stagedEpochAccts, mode.BoundaryRent, rewardLoader)
		if err != nil {
			panic(err)
		}
		mode.BoundaryRent = &rent
	}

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
	var streamResult *rewards.StreamingRewardsResult
	var streamErr error
	if shards != nil {
		streamResult, streamErr = rewards.CalculateRewardsFromShards(
			acctsDb, slot, stakeHistory, newWarmupCooldownRateEpoch,
			voteCacheSnapshot, pointValue, epoch-1, slotCtx.Blockhash, slotCtx, f, epochSchedule, mode, shards)
	} else {
		streamResult, streamErr = rewards.CalculateRewardsStreaming(
			acctsDb, slot, stakeHistory, newWarmupCooldownRateEpoch,
			voteCacheSnapshot, pointValue, epoch-1, slotCtx.Blockhash, slotCtx, f, epochSchedule, mode, stakeSources...)
	}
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

	// Use the calculator's PointValue for both the descriptor and sysvar.
	// Only a Tower epoch with no points drops the original reward ceiling.
	partitionedRewardsInfo.TotalStakingRewards = streamResult.RewardBudget
	partitionedRewardsInfo.SpoolDir = streamResult.SpoolDir
	partitionedRewardsInfo.SpoolSlot = streamResult.SpoolSlot
	partitionedRewardsInfo.VoteCommissions = streamResult.VoteCommissions
	partitionedRewardsInfo.NumRewardPartitionsRemaining = streamResult.NumPartitions

	maybeDumpEpochCalculatedRewards(dbgOpts, epoch, slot, streamResult)
	maybeDumpEpochVotingRewardDiff(dbgOpts, rpcc, block, epoch, slot, streamResult.ValidatorRewards)

	newEpochRewards, err := newEpochRewardsForDistribution(block, streamResult.RewardBudget, streamResult)
	if err != nil {
		panic(fmt.Errorf("initialize epoch rewards for epoch %d at slot %d (rewarded epoch %d): %w", epoch, slot, epoch-1, err))
	}
	updatedAccts, parentUpdatedAccts, voteRewardsDistributed := rewards.DistributeVotingRewards(acctsDb, streamResult.ValidatorRewards, slot, rewardLoader,
		rewards.VotingRewardDistributionConfig{Features: f, Rent: rent, VoteAccounts: voteCacheSnapshot, SelfCollectorRewards: streamResult.SelfCollectorRewards})
	capitalizingVotingRewards := capitalizingVotingRewardDeposits(updatedAccts, parentUpdatedAccts, voteRewardsDistributed)
	if err := replaceInflationRewardRecords(block, updatedAccts, parentUpdatedAccts, rpc.RewardTypeVoting, streamResult.VoteCommissions); err != nil {
		panic(err)
	}

	if mode.InMemory {
		partitionedRewardsInfo.Plan, err = rewards.NewInMemoryPartitionedRewardPlan(streamResult.Partitions, newEpochRewards, streamResult.VoteCommissions)
	} else {
		partitionedRewardsInfo.Plan, err = rewards.NewPartitionedRewardPlan(streamResult.SpoolDir, streamResult.SpoolSlot, newEpochRewards, streamResult.VoteCommissions)
	}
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
	batchLoader := epochRewardAccountBatchLoader(acctsDb, currentSlot, parentCtx, stagedEpochAccts)
	result, err := distributeBankRewardPartitionWithBatch(acctsDb, loader, batchLoader, info.Plan, epochCtx.CurrentFeatures, currentSlot, currentBlockHeight, currentEpoch)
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

func replaceInflationRewardRecords(block *block.Block, updated, parents []*accounts.Account, rewardType rpc.RewardType, commissions map[solana.PublicKey]uint8) error {
	if block == nil {
		return fmt.Errorf("record %s rewards: nil block", rewardType)
	}
	if len(updated) != len(parents) {
		return fmt.Errorf("record %s rewards at slot %d: %d updated accounts, %d parents", rewardType, block.Slot, len(updated), len(parents))
	}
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
		if rewardType == rpc.RewardTypeStaking && amount == 0 {
			continue
		}
		var commission *uint8
		if value, ok := commissions[account.Key]; ok {
			commission = &value
		}
		records = append(records, rpc.BlockReward{
			Pubkey: account.Key, Lamports: int64(amount), PostBalance: account.Lamports, RewardType: rewardType, Commission: commission,
		})
	}
	kept := block.Rewards[:0]
	for _, reward := range block.Rewards {
		if reward.RewardType != rewardType {
			kept = append(kept, reward)
		}
	}
	block.Rewards = append(kept, records...)
	return nil
}
