package replay

import (
	"math"
	"testing"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/blockhistory"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestFreshBlockHistoryPreservesSnapshotParentHash(t *testing.T) {
	const epoch, parentSlot = uint64(100_000), uint64(800_000)
	vote := solana.PublicKey{249}
	db := epochBoundaryStakeDB(t, parentSlot, []sealevel.Delegation{{
		VoterPubkey: vote, StakeLamports: 1,
		ActivationEpoch: math.MaxUint64, DeactivationEpoch: math.MaxUint64,
	}})
	for _, stakesEpoch := range []uint64{epoch, epoch + 1} {
		require.False(t, global.HasEpochStakes(stakesEpoch))
		global.PutEpochStakes(stakesEpoch, map[solana.PublicKey]uint64{vote: 1}, map[solana.PublicKey]*epochstakes.VoteAccount{vote: {NodePubkey: vote}}, 1)
		t.Cleanup(func() { global.ClearEpochStakes(stakesEpoch) })
	}
	t.Cleanup(func() { global.SetLeaderScheduleForEpoch(epoch, nil) })
	previousManage := global.ManageLeaderSchedule()
	global.SetManageLeaderSchedule(true)
	t.Cleanup(func() { global.SetManageLeaderSchedule(previousManage) })
	parentHash := solana.Hash{77}
	firstHash := solana.Hash{88}
	manifestState := &state.MithrilState{
		ManifestParentSlot:        parentSlot,
		ManifestParentBankhash:    (solana.Hash{66}).String(),
		ManifestEvictedBlockhash:  (solana.Hash{55}).String(),
		ManifestFeeRateGovernor:   &state.ManifestFeeRateGovernorSeed{},
		ManifestRecentBlockhashes: []state.BlockhashEntry{{Blockhash: parentHash.String()}},
	}
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 8, LeaderScheduleSlotOffset: 8}
	// The first executed block can follow skipped slots; its parent remains the snapshot.
	first := turbine.BlockFromEntries(parentSlot+4, parentSlot, []turbine.Entry{{Hash: firstHash}})
	first.Epoch = epoch
	require.NoError(t, configureInitialBlock(db, first, manifestState, schedule))
	require.Equal(t, [32]byte(parentHash), first.LastBlockhash, "startup must inherit the snapshot nonce context")
	executionParentHash := first.LastBlockhash
	second := &b.Block{Slot: parentSlot + 5, Epoch: epoch, Blockhash: solana.Hash{99}}
	require.NoError(t, configureBlock(second, &sealevel.SlotCtx{Slot: first.Slot, Epoch: epoch, Blockhash: first.Blockhash}, schedule))
	require.Equal(t, [32]byte(firstHash), second.LastBlockhash)
	dir := t.TempDir()
	store, err := blockhistory.Open(dir, 100)
	require.NoError(t, err)
	require.NoError(t, store.RecordBlock(blockForHistory(first, parentHash)))
	require.NoError(t, store.RecordBlock(blockForHistory(second, firstHash)))
	require.Equal(t, executionParentHash, first.LastBlockhash, "history must not alter the execution block's nonce context")
	require.NoError(t, store.Prepare(second.Slot))
	require.NoError(t, store.SetRooted(second.Slot))
	reopened, err := blockhistory.Open(dir, 100)
	require.NoError(t, err)
	require.NoError(t, reopened.SetRooted(second.Slot))
	firstAvailable, err := reopened.FirstAvailableBlock()
	require.NoError(t, err)
	require.Equal(t, first.Slot, firstAvailable)
	secondRecord, err := reopened.Get(second.Slot)
	require.NoError(t, err)
	require.Equal(t, firstHash.String(), secondRecord.PreviousBlockhash)
	firstRecord, err := reopened.Get(firstAvailable)
	require.NoError(t, err)
	require.Equal(t, parentHash.String(), firstRecord.PreviousBlockhash,
		"fresh snapshot parent hash must survive first replay block recording, persistence and restart")
}
