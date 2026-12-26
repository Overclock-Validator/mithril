package blockprod

import (
	"bytes"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/tpu/txfixture"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLeaderLoopWaitsForParentBlockID(t *testing.T) {
	global.ResetAlpenglowChainMetadata()
	bc := &captureBroadcaster{}
	controller := NewController()
	leader := txfixture.PayerPubkey()

	const slot = uint64(210)
	const parentSlot = slot - 1
	var wallSlot atomic.Uint64
	wallSlot.Store(slot)
	loop := NewLeaderLoop(LeaderLoopConfig{
		Controller:  controller,
		Identity:    identityHolder(txfixture.PayerPrivateKey()),
		Broadcaster: bc,
		CurrentSlot: wallSlot.Load,
		LeaderForSlot: func(s uint64) (solana.PublicKey, bool) {
			if s == slot {
				return leader, true
			}
			return solana.PublicKey{}, false
		},
		ParentContext: func(uint64) ParentContext {
			return coherentTestParentContext(parentSlot, solana.Hash{9})
		},
		ParentBlockID: func(uint64) (solana.Hash, bool) {
			return global.AlpenglowBlockID(parentSlot)
		},
		PollInterval: 5 * time.Millisecond,
	})

	global.SetReplayFrontier(parentSlot)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		loop.Run(stop)
	}()
	t.Cleanup(func() {
		close(stop)
		<-done
	})
	time.Sleep(25 * time.Millisecond)
	assert.Nil(t, controller.WorkingBank())
	assert.Equal(t, 0, bc.count())

	global.SetAlpenglowBlockID(parentSlot, solana.Hash{7})
	global.SetAlpenglowChainedMerkleRoot(parentSlot, solana.Hash{8})
	require.Eventually(t, func() bool { return controller.WorkingBank() != nil }, time.Second, 5*time.Millisecond)
	assert.Greater(t, bc.count(), 0)
}

func epochTransitionTestLoop(t *testing.T, parent *ParentContext) *LeaderLoop {
	t.Helper()
	global.ResetAlpenglowChainMetadata()
	t.Cleanup(global.ResetAlpenglowChainMetadata)
	global.SetReplayFrontier(9)
	global.SetAlpenglowBlockID(9, solana.Hash{1})
	global.SetAlpenglowChainedMerkleRoot(9, solana.Hash{2})
	*parent = coherentTestParentContext(9, solana.Hash{3})
	schedule := sealevel.SysvarEpochSchedule{SlotsPerEpoch: 10, LeaderScheduleSlotOffset: 10}
	var epochRewards bytes.Buffer
	require.NoError(t, (&sealevel.SysvarEpochRewards{}).MarshalWithEncoder(bin.NewBinEncoder(&epochRewards)))
	parent.BankSysvars = completeTestBankSysvars(t, 9, schedule, epochRewards.Bytes())
	return NewLeaderLoop(LeaderLoopConfig{
		Identity: identityHolder(txfixture.PayerPrivateKey()), AccountsDb: &accountsdb.AccountsDb{},
		Broadcaster: &captureBroadcaster{}, EpochSchedule: &schedule,
		ParentContext: func(uint64) ParentContext { return *parent },
	})
}

func TestLeaderProductionFailsClosedAtEpochTransition(t *testing.T) {
	var parent ParentContext
	loop := epochTransitionTestLoop(t, &parent)
	require.ErrorIs(t, loop.startSlotLocked(10), errEpochTransitionProductionUnsupported,
		"a parent without its epoch state cannot open the next epoch")
	require.Nil(t, loop.activeBank)
	require.Nil(t, loop.epochBoundary)
}

func TestLeaderComputesEpochTransitionBesideTheLoop(t *testing.T) {
	var parent ParentContext
	loop := epochTransitionTestLoop(t, &parent)
	parent.Runtime = &replay.ReplayCtx{}

	// The computation starts in the background; the slot stays retryable.
	require.ErrorIs(t, loop.startSlotLocked(10), errParentNotReady)
	first := loop.epochBoundary
	require.NotNil(t, first)
	select {
	case <-loop.epochBoundaryDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the finished computation did not wake the loop")
	}

	// This parent has no feature set, so its result is an error, and final.
	require.ErrorIs(t, loop.startSlotLocked(10), errEpochTransitionProductionUnsupported)
	require.Same(t, first, loop.epochBoundary)
	require.Nil(t, loop.activeBank)

	// A result belongs to one replay tip. Another tip needs its own.
	parent.ReplayGeneration++
	require.ErrorIs(t, loop.startSlotLocked(10), errParentNotReady)
	require.NotSame(t, first, loop.epochBoundary)

	loop.stopEpochBoundary()
	require.Nil(t, loop.epochBoundary)
}

func TestLeaderProductionFailsClosedDuringPartitionedRewards(t *testing.T) {
	global.SetReplayFrontier(8)
	loop := NewLeaderLoop(LeaderLoopConfig{
		Identity:      identityHolder(txfixture.PayerPrivateKey()),
		EpochSchedule: &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 10},
		ParentContext: func(uint64) ParentContext {
			return ParentContext{ParentSlot: 8, ParentBankhash: solana.Hash{1}, EpochRewardsActive: true}
		},
	})

	err := loop.startSlotLocked(9)
	require.ErrorIs(t, err, errEpochRewardsProductionUnsupported)
	require.Nil(t, loop.activeBank)
}

func TestLeaderProductionRequiresCompleteTransactionStatuses(t *testing.T) {
	incomplete, err := replay.NewTransactionStatusCacheFromSnapshot(nil)
	require.NoError(t, err)
	tests := []struct {
		name     string
		statuses *replay.TransactionStatusView
	}{
		{name: "missing"},
		{name: "incomplete", statuses: incomplete.View()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			global.SetReplayFrontier(8)
			loop := NewLeaderLoop(LeaderLoopConfig{
				Identity: identityHolder(txfixture.PayerPrivateKey()),
				ParentContext: func(uint64) ParentContext {
					return ParentContext{
						ParentSlot:          8,
						ParentBankhash:      solana.Hash{1},
						TransactionStatuses: tt.statuses,
					}
				},
			})

			err := loop.startSlotLocked(9)
			require.ErrorIs(t, err, errParentNotReady)
			require.ErrorContains(t, err, "complete transaction-status view missing")
			require.Nil(t, loop.activeBank)
		})
	}
}
