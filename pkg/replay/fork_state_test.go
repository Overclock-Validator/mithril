package replay

import (
	"math"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestBankViewCapitalizationFollowsFork(t *testing.T) {
	manifest := &state.MithrilState{ManifestCapitalization: 1000}
	rc := forkTestContext(7)
	rc.Capitalization = 100
	resume, err := ResumeStateFromRootedContext(rc, nil)
	require.NoError(t, err)
	ctx, err := newReplayCtx(manifest, resume)
	require.NoError(t, err)
	b := &block.Block{Slot: 8, ParentSlot: 7}
	slot := &sealevel.SlotCtx{Slot: 8, FinalBankhash: testHashBytes(8), LamportsBurnt: 9}
	ctx.Capitalization += 5 // rewards already credited
	v := newBankView(b, slot, 0, ctx)
	require.True(t, v.CapitalizationKnown)
	require.EqualValues(t, 96, v.Capitalization)
	require.EqualValues(t, 105, ctx.Capitalization, "publication must not deduct the burn from replay")
	ctx.Capitalization, ctx.rpcCapitalizationKnown = ctx.postBurnCapitalization(slot)
	parent := captureReplayForkState(0, ctx, false, nil, partitionedRewardsCompletion{}, 0, 0)
	var views bankview.Publisher
	views.Reset(bankview.DurableAccounts{})
	views.PublishProcessed(v)
	views.MarkDurable(8)

	b = &block.Block{Slot: 9, ParentSlot: 8}
	slot = &sealevel.SlotCtx{Slot: 9, FinalBankhash: testHashBytes(9), LamportsBurnt: 97}
	bad := newBankView(b, slot, 0, ctx)
	require.False(t, bad.CapitalizationKnown)
	require.Zero(t, bad.Capitalization)
	views.PublishProcessed(bad)
	ctx.Capitalization, ctx.rpcCapitalizationKnown = ctx.postBurnCapitalization(slot)
	descendant := newBankView(&block.Block{Slot: 10, ParentSlot: 9}, &sealevel.SlotCtx{Slot: 10, FinalBankhash: testHashBytes(10)}, 0, ctx)
	require.False(t, descendant.CapitalizationKnown, "never expose a wrapped total")
	views.Abandon(9)
	parent.restore(ctx)
	kept, _, err := views.Current(bankview.Processed)
	require.NoError(t, err)
	require.Same(t, v, kept)
	slot.LamportsBurnt = 96
	sibling := newBankView(b, slot, 0, ctx)
	require.True(t, sibling.CapitalizationKnown)
	require.Zero(t, sibling.Capitalization)
	slot.PrivateReplay = true
	require.False(t, newBankView(b, slot, 0, ctx).CapitalizationKnown)
	slot.PrivateReplay = false
	slot.RPCSupplyUncertain = true
	require.False(t, newBankView(b, slot, 0, ctx).CapitalizationKnown)
	slot.RPCSupplyUncertain = false
	fresh, err := newReplayCtx(manifest, nil)
	require.NoError(t, err)
	require.EqualValues(t, 904, newBankView(b, slot, 0, fresh).Capitalization)
}

func TestCapitalizationSecondResumeWithoutBankViews(t *testing.T) {
	for _, tc := range []struct {
		name             string
		start, want      uint64
		uncertain, known bool
	}{
		{"valid", 100, 91, false, true},
		{"manifest fallback", 0, 991, false, false},
		{"burn underflow", 8, math.MaxUint64, false, false},
		{"untracked balance change", 100, 91, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := t.TempDir()
			s := &state.MithrilState{ManifestCapitalization: 1000, LastRootedSlot: 8, LastRootedContext: forkTestContext(8)}
			ctx, err := newReplayCtx(s, &ResumeState{ParentSlot: 7, Capitalization: tc.start})
			require.NoError(t, err)
			// Advance without publishing a view, then reopen the actual state file.
			ctx.Capitalization, ctx.rpcCapitalizationKnown = ctx.postBurnCapitalization(&sealevel.SlotCtx{LamportsBurnt: 9, RPCSupplyUncertain: tc.uncertain})
			ctx.checkpointCapitalization(s.LastRootedContext)
			require.NoError(t, s.UpdateOnShutdown(db, 8, testHashBytes(8), &state.ShutdownContext{
				Capitalization: ctx.Capitalization, CapitalizationUnknown: !ctx.rpcCapitalizationKnown,
			}))
			s, err = state.LoadState(db)
			require.NoError(t, err)
			require.Equal(t, !tc.known, s.LastCapitalizationUnknown)
			rs, err := ResumeStateFromRootedContext(s.LastRootedContext, nil)
			require.NoError(t, err)
			ctx, err = newReplayCtx(s, rs)
			require.NoError(t, err)
			require.Equal(t, tc.want, ctx.Capitalization, "replay arithmetic is unchanged")
			v := newBankView(&block.Block{Slot: 9, ParentSlot: 8}, &sealevel.SlotCtx{Slot: 9, FinalBankhash: testHashBytes(9)}, 0, ctx)
			require.Equal(t, tc.known, v.CapitalizationKnown)
			if !tc.known {
				require.Zero(t, v.Capitalization)
			}
		})
	}
}

func TestEpochAccountCapitalizationSaturation(t *testing.T) {
	for _, limit := range []uint64{0, math.MaxUint64} {
		ctx := &ReplayCtx{Capitalization: 1, rpcCapitalizationKnown: true}
		ctx.adjustEpochAccountCapitalization(1, limit)
		require.True(t, ctx.rpcCapitalizationKnown, "exact boundary value")
		ctx.adjustEpochAccountCapitalization(1, limit)
		require.False(t, ctx.rpcCapitalizationKnown)
		require.Equal(t, limit, ctx.Capitalization, "the replay total still saturates")
	}
}

func TestReplayForkStateOwnsRewardCursor(t *testing.T) {
	ctx := &ReplayCtx{Capitalization: 100, EpochAcctsHash: []byte{1}, HasEpochAcctsHash: true, CurrentFeatures: features.NewFeaturesDefault()}
	info := &rewards.PartitionedRewardDistributionInfo{NumRewardPartitionsRemaining: 3}
	snapshot := captureReplayForkState(9, ctx, true, info, partitionedRewardsCompletion{}, 100, 4)
	ctx.Capitalization, ctx.EpochAcctsHash[0], info.NumRewardPartitionsRemaining = 200, 2, 0
	restored, completion := snapshot.restore(ctx)
	require.Equal(t, uint64(100), ctx.Capitalization)
	require.Equal(t, []byte{1}, ctx.EpochAcctsHash)
	require.Equal(t, uint64(3), restored.NumRewardPartitionsRemaining)
	require.Same(t, restored, completion.info)
	restored.NumRewardPartitionsRemaining, ctx.EpochAcctsHash[0] = 1, 8
	second, _ := snapshot.restore(ctx)
	require.Equal(t, uint64(3), second.NumRewardPartitionsRemaining, "another sibling starts from the same parent cursor")
	require.Equal(t, []byte{1}, ctx.EpochAcctsHash)
}

func TestForkUnwindAcrossEpochRestoresBankOwnedState(t *testing.T) {
	resetVoteStakeDirty()
	t.Cleanup(resetVoteStakeDirty)
	oldCaches := global.CaptureEpochCaches()
	t.Cleanup(func() { global.RestoreEpochCaches(oldCaches) })
	key := solana.PublicKey{0xea, 1}
	global.PutEpochStakes(1, map[solana.PublicKey]uint64{key: 100}, nil, 100)
	tail := newUnrootedTail(&fakeDurable{}, &fakeCommitter{durable: accounts.NewMemAccounts()}, 512, 1, "")
	parentCtx := &ReplayCtx{Capitalization: 1000, CurrentFeatures: features.NewFeaturesDefault()}
	tail.Add(9, []*accounts.Account{testAccount(1, 9)}, testHashBytes(9))
	tail.SetContext(9, forkTestContext(9), testUnwindBankSysvars(t, 9, 0))
	tail.SetForkState(9, captureReplayForkState(0, parentCtx, true, nil, partitionedRewardsCompletion{}, 0, 0))
	_, _, err := tail.flush(9)
	require.NoError(t, err)
	global.PutEpochStakes(2, map[solana.PublicKey]uint64{key: 200}, nil, 200)
	tail.Add(10, []*accounts.Account{testAccount(1, 10)}, testHashBytes(10))
	tail.SetContext(10, forkTestContext(10), testUnwindBankSysvars(t, 10, 100))
	active := &rewards.PartitionedRewardDistributionInfo{NumRewardPartitionsRemaining: 3}
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 10, LeaderScheduleSlotOffset: 10}
	snapshot := tail.retainedForkState(10)
	rs, bank, reason := tryInLoopUnwind(&CertifiedSwitch{Slot: 10}, tail, &state.MithrilState{LastRootedSlot: 9}, schedule, 1, active, nil)
	require.Empty(t, reason)
	require.Equal(t, uint64(9), rs.ParentSlot)
	require.Equal(t, uint64(9), bank.Slot())
	require.Equal(t, uint64(100), global.EpochTotalStake(1))
	_, exists := global.EpochStakesSnapshot(2)
	require.False(t, exists, "discarded future generation is not retained by replay")
	restored, completion := snapshot.restore(parentCtx)
	require.Nil(t, restored)
	require.Zero(t, completion.slot)
	require.Equal(t, uint64(1000), parentCtx.Capitalization)
}

func TestRestoredForkParentReadsRetainedAccountsAndSysvars(t *testing.T) {
	oldCaches := global.CaptureEpochCaches()
	t.Cleanup(func() { global.RestoreEpochCaches(oldCaches) })
	key := solana.PublicKey{0xec, 1}
	global.PutEpochStakes(1, map[solana.PublicKey]uint64{key: 123}, nil, 123)
	tail := newUnrootedTail(&fakeDurable{}, &fakeCommitter{durable: accounts.NewMemAccounts()}, 512, 1, "")
	acct := testAccount(1, 700)
	tail.Add(7, []*accounts.Account{acct}, testHashBytes(7))
	bank := testUnwindBankSysvars(t, 7, 456)
	rs := &ResumeState{ParentSlot: 7, LamportsPerSignature: 5000, PrevLamportsPerSignature: 4500, NumSignatures: 12}
	parent, err := restoredParentSlotCtx(rs, bank, tail, nil, &state.MithrilState{ManifestFeeRateGovernor: &state.ManifestFeeRateGovernorSeed{}}, 0, &ReplayCtx{CurrentFeatures: features.NewFeaturesDefault()})
	require.NoError(t, err)
	require.Same(t, bank, parent.BankSysvars())
	loaded, err := parent.GetAccountFromAccountsDb(acct.Key)
	require.NoError(t, err)
	require.Equal(t, uint64(700), loaded.Lamports, "must read retained overlay, without a durable DB")
	epochAcct, err := epochRewardAccountLoader(nil, 8, parent, nil)(sealevel.SysvarEpochRewardsAddr)
	require.NoError(t, err)
	expected, ok := bank.CloneAccount(sealevel.SysvarEpochRewardsAddr)
	require.True(t, ok)
	require.Equal(t, expected.Data, epochAcct.Data)
	require.Equal(t, uint64(123), parent.TotalEpochStake)
	require.Equal(t, uint64(5000), parent.FeeRateGovernor.LamportsPerSignature)
}
