package replay

import (
	"context"
	"math"
	"sync"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/bankhash"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/epochrewards"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

type rewardBankReader map[solana.PublicKey]*accounts.Account

func (r rewardBankReader) GetAccount(_ uint64, key solana.PublicKey) (*accounts.Account, error) {
	if acct := r[key]; acct != nil {
		return acct.Clone(), nil
	}
	return nil, accountsdb.ErrNoAccount
}

func rewardBankFixture(t *testing.T) (*sealevel.SlotCtx, rewardBankReader, *rewards.PartitionedRewardDistributionInfo, solana.PublicKey) {
	t.Helper()
	stakeKey := solana.PublicKey{41}
	state := &sealevel.StakeStateV2{Status: sealevel.StakeStateV2StatusStake}
	state.Stake.Stake.Delegation = sealevel.Delegation{StakeLamports: 1000, ActivationEpoch: 1, DeactivationEpoch: math.MaxUint64}
	state.Stake.Stake.CreditsObserved = 7
	stake := &accounts.Account{Key: stakeKey, Owner: addresses.StakeProgramAddr, Lamports: 2000, Data: make([]byte, 200)}
	require.NoError(t, sealevel.MarshalStakeStakeInto(state, stake.Data))
	sysvar := sealevel.SysvarEpochRewards{Active: true, NumPartitions: 2, DistributionStartingBlockHeight: 501, ParentBlockhash: [32]byte{9}, TotalRewards: 53, DistributedRewards: 20}
	epochAcct := &accounts.Account{Key: sealevel.SysvarEpochRewardsAddr, Owner: addresses.SysvarOwnerAddr, Lamports: 1, Data: encodeEpochRewardsForTest(t, sysvar)}
	reader := rewardBankReader{stakeKey: stake, epochAcct.Key: epochAcct}
	spool := rewards.NewPartitionedSpoolWriters(t.TempDir(), 100, 2)
	require.NoError(t, spool.WriteRecord(&rewards.SpoolRecord{StakePubkey: stakeKey, VotePubkey: solana.PublicKey{55}, RewardLamports: 11, CreditsObserved: 9}))
	// A closed stake burns the reward: sysvar progress includes it, capitalization does not.
	require.NoError(t, spool.WriteRecord(&rewards.SpoolRecord{StakePubkey: solana.PublicKey{42}, RewardLamports: 9, CreditsObserved: 9}))
	require.NoError(t, spool.WriteRecord(&rewards.SpoolRecord{StakePubkey: stakeKey, RewardLamports: 13, CreditsObserved: 10, PartitionIndex: 1}))
	require.NoError(t, spool.Close())
	plan, err := rewards.NewPartitionedRewardPlan(spool.SpoolDir(), spool.Slot(), sysvar, map[solana.PublicKey]uint8{{55}: 5})
	require.NoError(t, err)
	f := &features.Features{}
	f.EnableFeature(features.AccountsLtHash, 0)
	f.EnableFeature(features.RemoveAccountsDeltaHash, 0)
	parent := &sealevel.SlotCtx{Slot: 100, Features: f, UnrootedRead: reader, Accounts: accounts.NewMemAccounts()}
	bank, err := sealevel.NewBankSysvars(100, epochAcct,
		&accounts.Account{Key: sealevel.SysvarStakeHistoryAddr, Lamports: 1, Data: marshalStakeHistoryForParentLoader(t, &sealevel.SysvarStakeHistory{})})
	require.NoError(t, err)
	require.NoError(t, parent.PublishBankSysvars(bank))
	return parent, reader, &rewards.PartitionedRewardDistributionInfo{Plan: plan, SpoolDir: spool.SpoolDir(), SpoolSlot: spool.Slot(), NumRewardPartitionsRemaining: 2}, stakeKey
}

func newRewardLeaderChild(t *testing.T, parent *sealevel.SlotCtx, slot uint64) *sealevel.SlotCtx {
	t.Helper()
	child := &sealevel.SlotCtx{Slot: slot, ParentSlot: parent.Slot, Epoch: 12, Features: parent.Features.Clone(),
		UnrootedRead: parent.UnrootedRead, Accounts: accounts.NewMemAccounts(), ParentAccts: accounts.NewMemAccounts(),
		AcctMapsMu: &sync.Mutex{}, ModifiedAccts: make(map[solana.PublicKey]bool), WritableAccts: make(map[solana.PublicKey]bool), AcctsLtHash: new(lthash.LtHash)}
	bank, err := parent.BankSysvars().Derive(slot)
	require.NoError(t, err)
	require.NoError(t, child.PublishBankSysvars(bank))
	return child
}

func TestLeaderRewardPartitionReplayParityAndDiscard(t *testing.T) {
	oldCache := sealevel.SysvarCache
	t.Cleanup(func() { sealevel.SysvarCache = oldCache; ResetLocalLeaderCommits() })
	parent, reader, info, key := rewardBankFixture(t)
	original := reader[key].Clone()
	originalEpoch := reader[sealevel.SysvarEpochRewardsAddr].Clone()
	child := newRewardLeaderChild(t, parent, 105) // skipped slots do not skip partition zero
	block := &b.Block{Slot: 105, ParentSlot: 100, BlockHeight: 501, Epoch: 12, FromLocalProduction: true}
	receipt, err := PrepareLeaderEpochRewards(child, block, info.Plan)
	require.NoError(t, err)
	require.NotNil(t, receipt)
	require.Equal(t, uint64(2), info.NumRewardPartitionsRemaining, "speculative production cannot advance replay progress")
	require.Equal(t, oldCache, sealevel.SysvarCache, "producer cannot publish the global sysvar cache")
	paid, err := child.GetAccount(key)
	require.NoError(t, err)
	require.Equal(t, uint64(2011), paid.Lamports, "transactions must see rewards before they execute")
	state, err := sealevel.UnmarshalStakeState(paid.Data)
	require.NoError(t, err)
	require.Equal(t, uint64(9), state.Stake.Stake.CreditsObserved)
	bankRewards, ok := child.BankSysvars().EpochRewards()
	require.True(t, ok)
	require.True(t, bankRewards.Active)
	require.Equal(t, uint64(40), bankRewards.DistributedRewards)
	require.Equal(t, original, reader[key])
	require.Equal(t, originalEpoch, reader[sealevel.SysvarEpochRewardsAddr])

	// Abandoning the first bank and constructing a sibling reuses partition zero.
	sibling := newRewardLeaderChild(t, parent, 108)
	siblingReceipt, err := PrepareLeaderEpochRewards(sibling, &b.Block{Slot: 108, BlockHeight: 501, Epoch: 12}, info.Plan)
	require.NoError(t, err)
	require.Equal(t, receipt.updated, siblingReceipt.updated)

	replayCtx := &ReplayCtx{CurrentFeatures: parent.Features, Capitalization: 5000}
	updated, parents, _ := distributePartitionedEpochRewardsForSlot(nil, parent, nil, replayCtx, info, 105, 501, 12)
	require.Equal(t, uint64(5011), replayCtx.Capitalization, "burned rewards must not capitalize")
	require.Equal(t, uint64(1), info.NumRewardPartitionsRemaining)
	block.EpochUpdatedAccts, block.ParentEpochUpdatedAccts = coalesceEpochAccountUpdates(updated, parents)
	require.NoError(t, receipt.validate(block))

	// Model a transaction changing the rewarded stake after preparation. Both
	// finalizers must use its final image but subtract the original parent image.
	paid.Lamports += 3
	require.NoError(t, child.SetAccount(key, paid))
	produced := &b.Block{Slot: 105}
	receipt.Attach(produced)
	writable, modified := compileLeaderAccounts(child, produced, nil)
	require.NoError(t, ensureParentAccountsForModified(child, modified))
	gotHash := bankhash.CalculateBankHash(child, writable, modified, [32]byte{1}, 0, [32]byte{2})
	remote := newRewardLeaderChild(t, parent, 105)
	var expectedModified []*accounts.Account
	for i, account := range updated {
		if account == nil {
			continue
		}
		account = account.Clone()
		if account.Key == key {
			account.Lamports += 3
		}
		require.NoError(t, remote.ParentAccts.SetAccountWithoutLock(account.Key, parents[i].Clone()))
		expectedModified = append(expectedModified, account)
	}
	wantHash := bankhash.CalculateBankHash(remote, nil, expectedModified, [32]byte{1}, 0, [32]byte{2})
	require.Equal(t, wantHash, gotHash, "leader/replay LtHash and bank hash must agree")
	require.Equal(t, remote.AcctsLtHash.Hash(), child.AcctsLtHash.Hash())
	child.FinalBankhash = gotHash
	RegisterLocalLeaderCommit(child, receipt)
	adopted, err := adoptLocalLeaderBlock(block, nil, NewTransactionStatusCache(), nil)
	require.NoError(t, err)
	require.Same(t, child, adopted)
	got, err := adopted.GetAccount(key)
	require.NoError(t, err)
	require.Equal(t, uint64(2014), got.Lamports, "handoff cannot apply the reward again")
	require.Equal(t, uint64(5011), replayCtx.Capitalization)
}

func TestRewardPlanCompletesByBankHeightAndSurvivesUntilDurability(t *testing.T) {
	oldCache := sealevel.SysvarCache
	t.Cleanup(func() { sealevel.SysvarCache = oldCache })
	parent, _, info, _ := rewardBankFixture(t)
	ctx := &ReplayCtx{CurrentFeatures: parent.Features}
	first, _, _ := distributePartitionedEpochRewardsForSlot(nil, parent, nil, ctx, info, 105, 501, 12)
	values := rewardBankReader{}
	for _, acct := range first {
		if acct != nil {
			values[acct.Key] = acct
		}
	}
	parent = newRewardLeaderChild(t, parent, 105)
	parent.UnrootedRead = values
	bank, err := parent.BankSysvars().WithAccounts(values[sealevel.SysvarEpochRewardsAddr])
	require.NoError(t, err)
	require.NoError(t, parent.PublishBankSysvars(bank))
	last, _, _ := distributePartitionedEpochRewardsForSlot(nil, parent, nil, ctx, info, 130, 502, 12)
	require.Zero(t, info.NumRewardPartitionsRemaining)
	require.Equal(t, uint64(24), ctx.Capitalization)
	completed := decodeEpochRewardsForTest(t, last[len(last)-1].Data)
	require.False(t, completed.Active)
	require.Equal(t, uint64(53), completed.DistributedRewards)
	// A sibling of the completing bank can still read the final partition.
	sibling := newRewardLeaderChild(t, parent, 131)
	_, err = PrepareLeaderEpochRewards(sibling, &b.Block{Slot: 131, BlockHeight: 502, Epoch: 12}, info.Plan)
	require.NoError(t, err)
	bank, err = sealevel.NewBankSysvars(130, last[len(last)-1])
	require.NoError(t, err)
	var completion partitionedRewardsCompletion
	completion.observeBank(info, bank)
	require.False(t, completion.retire(&info, 129))
	plan := info.Plan
	require.True(t, completion.retire(&info, 130))
	require.Nil(t, info)
	_, err = PrepareLeaderEpochRewards(newRewardLeaderChild(t, parent, 132), &b.Block{Slot: 132, BlockHeight: 502, Epoch: 12}, plan)
	require.ErrorContains(t, err, "unavailable reward partition")
}

func TestLeaderRewardsRejectMissingOrMismatchedPlanAndHandoff(t *testing.T) {
	parent, _, info, _ := rewardBankFixture(t)
	child := newRewardLeaderChild(t, parent, 105)
	block := &b.Block{Slot: 105, ParentSlot: 100, BlockHeight: 501, Epoch: 12}
	_, err := PrepareLeaderEpochRewards(child, block, nil)
	require.ErrorContains(t, err, "no matching partition plan")
	require.Empty(t, child.ModifiedAccts)
	_, err = PrepareLeaderEpochRewards(child, &b.Block{Slot: 105, BlockHeight: 503, Epoch: 12}, info.Plan)
	require.ErrorContains(t, err, "beyond")
	require.Empty(t, child.ModifiedAccts)
	receipt, err := PrepareLeaderEpochRewards(child, block, info.Plan)
	require.NoError(t, err)
	receipt.Attach(block)
	block.ParentEpochUpdatedAccts[0].Lamports++
	require.ErrorContains(t, receipt.validate(block), "differs")
	child.FinalBankhash = make([]byte, 32)
	RegisterLocalLeaderCommit(child, receipt)
	t.Cleanup(ResetLocalLeaderCommits)
	_, err = adoptLocalLeaderBlock(block, nil, NewTransactionStatusCache(), nil)
	require.ErrorContains(t, err, "differs")
}

func TestStakeRewardTypeAtDistribution(t *testing.T) {
	parent, reader, info, key := rewardBankFixture(t)
	state, err := sealevel.UnmarshalStakeState(reader[key].Data)
	require.NoError(t, err)
	state.Stake.Stake.Delegation.DeactivationEpoch = 11
	require.NoError(t, sealevel.MarshalStakeStakeInto(state, reader[key].Data))
	for _, tc := range []struct {
		name         string
		deactivating uint64
		reducedRate  bool
		want         string
	}{
		{"fully cooled", 1000, false, "DeactivatedStake"},
		{"still cooling", 100000, false, "Staking"},
		{"reduced cooldown", 1000, true, "Staking"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			child := newRewardLeaderChild(t, parent, 105)
			if tc.reducedRate {
				child.Features.EnableFeature(features.ReduceStakeWarmupCooldown, 0)
			}
			history := sealevel.SysvarStakeHistory{{Epoch: 11, Entry: sealevel.StakeHistoryEntry{Effective: 10000, Deactivating: tc.deactivating}}}
			bank, err := child.BankSysvars().WithAccounts(
				&accounts.Account{Key: sealevel.SysvarStakeHistoryAddr, Lamports: 1, Data: marshalStakeHistoryForParentLoader(t, &history)},
				&accounts.Account{Key: sealevel.SysvarEpochScheduleAddr, Lamports: 1, Data: marshalEpochScheduleForParentLoader(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 100})})
			require.NoError(t, err)
			require.NoError(t, child.PublishBankSysvars(bank))
			block := &b.Block{Slot: 105, BlockHeight: 501, Epoch: 12}
			receipt, err := PrepareLeaderEpochRewards(child, block, info.Plan)
			require.NoError(t, err)
			receipt.Attach(block)
			require.Len(t, block.Rewards, 1)
			require.Equal(t, tc.want, string(block.Rewards[0].RewardType))
			require.Equal(t, int64(11), block.Rewards[0].Lamports)
			store, err := epochrewards.Open(t.TempDir(), 512)
			require.NoError(t, err)
			require.NoError(t, store.RecordBlock(block))
			store.Publish(block.Slot)
			reward, ok := store.GetPublished(11, key.String())
			require.True(t, ok)
			require.Equal(t, uint64(11), reward.Amount)
		})
	}
}

func TestPrivateReplayRewardPartition(t *testing.T) {
	env := newLifecycleEnv(t)
	parent, reader, info, key := rewardBankFixture(t)
	clock := sealevel.SysvarClock{Slot: parent.Slot, Epoch: env.epochSchedule.GetEpoch(parent.Slot)}
	sysvars, err := env.parent.Derive(parent.Slot, reader[sealevel.SysvarEpochRewardsAddr],
		&accounts.Account{Key: sealevel.SysvarClockAddr, Lamports: 1, Data: clock.MustMarshal()})
	require.NoError(t, err)
	txs := transferTransactions(t, 1, 7)
	txs[0].Message.AccountKeys = append(txs[0].Message.AccountKeys, key)
	txs[0].Message.Header.NumReadonlyUnsignedAccounts++
	resignTransferWithPayer(t, txs[0])
	block := env.block(txs)
	block.Slot, block.ParentSlot, block.SourceParentSlot = 105, parent.Slot, parent.Slot
	block.PrivateNoBankhash = true
	bank := &ChainTipSnapshot{Slot: parent.Slot, BlockHeight: 499, Features: env.feats, PrevFeeGovernor: block.PrevFeeRateGovernor,
		LastBlockhash: block.LastBlockhash, BankSysvars: sysvars}
	tail := &checkpointTail{overlay: accounts.NewWorkingSet(), preloaded: reader, load: func(ctx context.Context, keys []solana.PublicKey) ([]*accounts.Account, error) {
		return (&lifecycleTail{durable: env.durable}).GetAccountsBatch(ctx, parent.Slot, keys)
	}}
	// Skipped slots cannot pull a partition forward: only the child height matters.
	require.NotNil(t, NextBlockBank(bank, block.Slot, env.epochSchedule))
	bank.BlockHeight++
	require.Nil(t, NextBlockBank(bank, block.Slot, env.epochSchedule), "advancing the clock cannot apply staking rewards")
	r := newReplayOnBank(env.acctsDb, tail, env.epochSchedule, 1, bank, clock.Epoch, 0)
	_, err = r.partial(block, nil, &blockCone{})
	require.ErrorIs(t, err, ErrSlotNotCheckpointed)
	_, err = r.Next(block)
	require.ErrorIs(t, err, ErrSlotNotCheckpointed)
	require.Equal(t, parent.Slot, r.Slot())

	bank.EpochRewardPlan = info.Plan
	// A failed stake lookup is not a closed account with a burned reward.
	read := tail.load
	tail.load = func(context.Context, []solana.PublicKey) ([]*accounts.Account, error) { return nil, context.Canceled }
	require.ErrorIs(t, r.prepareBlock(block), context.Canceled)
	tail.load = func(context.Context, []solana.PublicKey) ([]*accounts.Account, error) { panic("stake read") }
	require.ErrorContains(t, r.prepareBlock(block), "reward worker panicked")
	tail.load = read
	var capture blockMetadataCapture
	child, err := r.next(block, &capture, nil)
	require.NoError(t, err)
	var result BlockReplay
	require.NoError(t, result.fill(block, child, &capture))
	require.Len(t, result.Records, 1)
	require.Equal(t, uint64(2011), capture.Record.Transactions[0].PreBalances[3], "transaction zero sees the paid stake")
	require.NotEmpty(t, result.Rewards)
	require.Equal(t, int64(11), result.Rewards[0].Lamports)
	paid, err := tail.GetAccount(block.Slot, key)
	require.NoError(t, err)
	require.Equal(t, uint64(2011), paid.Lamports)
	progress, ok := child.BankSysvars().EpochRewards()
	require.True(t, ok)
	require.Equal(t, uint64(40), progress.DistributedRewards) // 11 paid, 9 burned
	require.Equal(t, uint64(2000), reader[key].Lamports)
}
