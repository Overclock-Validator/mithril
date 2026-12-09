package replay

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestEpochBoundaryStakesCompletesHistoryBeforeWarmupAndCooldown(t *testing.T) {
	const oldEpoch, newEpoch = uint64(33), uint64(34)
	const parentSlot = newEpoch*54_000 - 1
	base, warming, cooling := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{3}
	db := epochBoundaryStakeDB(t, parentSlot, []sealevel.Delegation{
		{VoterPubkey: base, StakeLamports: 1_000, ActivationEpoch: math.MaxUint64, DeactivationEpoch: math.MaxUint64},
		{VoterPubkey: warming, StakeLamports: 1_000, ActivationEpoch: oldEpoch, DeactivationEpoch: math.MaxUint64},
		{VoterPubkey: cooling, StakeLamports: 1_000, ActivationEpoch: math.MaxUint64, DeactivationEpoch: oldEpoch},
	})
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 54_000, LeaderScheduleSlotOffset: 54_000}

	for _, test := range []struct {
		name        string
		reducedRate bool
		wantWarming uint64
		wantCooling uint64
	}{
		{name: "legacy 25 percent", wantWarming: 500, wantCooling: 500},
		{name: "reduced 9 percent", reducedRate: true, wantWarming: 180, wantCooling: 820},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := features.NewFeaturesDefault()
			if test.reducedRate {
				f.EnableFeature(features.ReduceStakeWarmupCooldown, 0)
			}
			history := sealevel.SysvarStakeHistory{{Epoch: oldEpoch - 1, Entry: sealevel.StakeHistoryEntry{Effective: 2_000}}}
			parentHistory := append(sealevel.SysvarStakeHistory(nil), history...)

			got := scanStakesForEpochBoundary(db, parentSlot, oldEpoch, newEpoch, &history, schedule, f)

			// The completed epoch had 2,000 effective lamports, 1,000 warming
			// and 1,000 cooling. Each transition gets its share of the epoch's
			// 25% (or 9%) limit. Without the new history entry these incorrectly
			// jump straight to 1,000 warming / 0 cooling.
			require.Equal(t, uint64(2_000), got.StakeHistoryEffective)
			require.Equal(t, uint64(1_000), got.StakeHistoryActivating)
			require.Equal(t, uint64(1_000), got.StakeHistoryDeactivating)
			require.Equal(t, map[solana.PublicKey]uint64{
				base: 1_000, warming: test.wantWarming, cooling: test.wantCooling,
			}, got.EffectiveStakes)
			require.Equal(t, uint64(2_000), got.TotalEffectiveStake)
			require.Equal(t, map[solana.PublicKey]uint64{base: 1_000, cooling: 1_000}, got.RewardEpochEffectiveStakes)
			require.Equal(t, map[solana.PublicKey]uint64{base: 1_000, warming: 1_000, cooling: 1_000}, got.VoteAcctStakes)
			require.Equal(t, parentHistory, history, "scanning must preserve the parent bank's history")
		})
	}
}

func TestEpochBoundaryStakesUsesEnteredEpochAcrossScheduleOffsets(t *testing.T) {
	const slotsPerEpoch = uint64(54_000)
	const boundarySlot = uint64(34) * slotsPerEpoch
	base, newlyActivated, futureDeactivation := solana.PublicKey{1}, solana.PublicKey{2}, solana.PublicKey{3}
	db := epochBoundaryStakeDB(t, boundarySlot-1, []sealevel.Delegation{
		{VoterPubkey: base, StakeLamports: 1_000, ActivationEpoch: math.MaxUint64, DeactivationEpoch: math.MaxUint64},
		{VoterPubkey: newlyActivated, StakeLamports: 1_000, ActivationEpoch: 34, DeactivationEpoch: math.MaxUint64},
		{VoterPubkey: futureDeactivation, StakeLamports: 1_000, ActivationEpoch: math.MaxUint64, DeactivationEpoch: 35},
	})

	for _, offset := range []uint64{slotsPerEpoch / 2, slotsPerEpoch, 2 * slotsPerEpoch} {
		t.Run(fmt.Sprintf("offset_%d", offset), func(t *testing.T) {
			schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: slotsPerEpoch, LeaderScheduleSlotOffset: offset}
			newEpoch := schedule.GetEpoch(boundarySlot)
			history := sealevel.SysvarStakeHistory{{Epoch: newEpoch - 2, Entry: sealevel.StakeHistoryEntry{Effective: 2_000}}}
			got := scanStakesForEpochBoundary(db, boundarySlot-1, newEpoch-1, newEpoch, &history, schedule, features.NewFeaturesDefault())

			// This is the epoch-34 stake distribution even when saved for a
			// leader schedule in epoch 35 or 36. Stake activated in epoch 34
			// is not effective yet; a future deactivation still counts fully.
			require.Equal(t, map[solana.PublicKey]uint64{base: 1_000, futureDeactivation: 1_000}, got.EffectiveStakes)
			require.Equal(t, uint64(2_000), got.TotalEffectiveStake)
			require.Equal(t, got.EffectiveStakes, got.RewardEpochEffectiveStakes)

			leaderScheduleEpoch := schedule.LeaderScheduleEpoch(boundarySlot)
			global.ClearEpochStakes(leaderScheduleEpoch)
			t.Cleanup(func() { global.ClearEpochStakes(leaderScheduleEpoch) })
			b := &block.Block{Slot: boundarySlot}
			updateEpochStakesAndRefreshVoteCache(leaderScheduleEpoch, b, db, boundarySlot-1, got, features.NewFeaturesDefault(), schedule)
			require.Equal(t, got.EffectiveStakes, global.EpochStakes(leaderScheduleEpoch), "future schedules must use the newly entered epoch's distribution")
			require.Equal(t, got.EffectiveStakes, b.EpochStakesPerVoteAcct)
			require.Equal(t, got.TotalEffectiveStake, global.EpochTotalStake(leaderScheduleEpoch))
		})
	}
}

func epochBoundaryStakeDB(t *testing.T, slot uint64, delegations []sealevel.Delegation) *accountsdb.AccountsDb {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	t.Cleanup(db.CloseDb)

	global.ClearPendingStakePubkeys()
	var accts []*accounts.Account
	for i, delegation := range delegations {
		key := solana.PublicKey{0xa0, byte(i + 1)}
		stake := &sealevel.StakeStateV2{Status: sealevel.StakeStateV2StatusStake}
		stake.Stake.Stake.Delegation = delegation
		data, err := sealevel.MarshalStakeStake(stake)
		require.NoError(t, err)
		accts = append(accts, &accounts.Account{Key: key, Owner: addresses.StakeProgramAddr, Lamports: delegation.StakeLamports, Data: data})
		global.EnqueuePendingStakePubkey(slot, key)

		voteKey := delegation.VoterPubkey
		previousVoteState := global.VoteCacheItem(voteKey)
		t.Cleanup(func() {
			if previousVoteState == nil {
				global.DeleteVoteCacheItem(voteKey)
			} else {
				global.PutVoteCacheItem(voteKey, previousVoteState)
			}
		})
		voteState := &sealevel.VoteStateVersions{Type: sealevel.VoteStateVersionV4, V4: sealevel.VoteState4{NodePubkey: voteKey}}
		voteData, err := sealevel.MarshalVersionedVoteState(voteState)
		require.NoError(t, err)
		accts = append(accts, &accounts.Account{Key: voteKey, Owner: addresses.VoteProgramAddr, Lamports: 1_000_000_000, Data: voteData})
	}
	seedDurableAccounts(t, db, accts, slot)
	_, err = global.FlushPendingStakePubkeys(dir)
	require.NoError(t, err)
	t.Cleanup(func() {
		// Flushing invalidates the global index cache so later tests cannot
		// retain this temporary database's entries.
		global.EnqueuePendingStakePubkey(slot, accts[0].Key)
		_, err := global.FlushPendingStakePubkeys(dir)
		require.NoError(t, err)
		global.ClearPendingStakePubkeys()
	})
	return db
}

func TestEpochBoundaryRestoresCommissionInPreviouslyAttemptedGeneration(t *testing.T) {
	const newEpoch = uint64(91040)
	const slot = newEpoch * 54000
	key := solana.PublicKey{40}
	db := epochBoundaryStakeDB(t, slot-1, []sealevel.Delegation{{VoterPubkey: key, StakeLamports: 1000, ActivationEpoch: math.MaxUint64, DeactivationEpoch: math.MaxUint64}})
	vote, err := db.GetAccount(slot-1, key)
	require.NoError(t, err)
	vote = vote.Clone()
	vs, err := sealevel.UnmarshalVersionedVoteState(vote.Data)
	require.NoError(t, err)
	vs.V4.InflationRewardsCommissionBps = 1234
	vote.Data, err = sealevel.MarshalVersionedVoteState(vs)
	require.NoError(t, err)
	seedDurableAccounts(t, db, []*accounts.Account{vote}, slot-1)
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 54000, LeaderScheduleSlotOffset: 54000}
	cacheEpoch := schedule.LeaderScheduleEpoch(slot)
	t.Cleanup(func() { global.ClearEpochStakes(cacheEpoch) })
	// A failed attempt on the older binary persisted stake weights but omitted
	// commissions. This new generation is reproducible from the durable parent.
	global.PutEpochStakes(cacheEpoch, map[solana.PublicKey]uint64{key: 1000}, map[solana.PublicKey]*epochstakes.VoteAccount{key: {NodePubkey: key}}, 1000)
	old, _ := global.EpochStakesSnapshot(cacheEpoch)
	scan := &BoundaryStakeScanResult{VoteAcctStakes: map[solana.PublicKey]uint64{key: 1000}, EffectiveStakes: map[solana.PublicKey]uint64{key: 1000}, TotalEffectiveStake: 1000}
	b := &block.Block{Slot: slot}
	updateEpochStakesAndRefreshVoteCache(cacheEpoch, b, db, slot-1, scan, features.NewFeaturesDefault(), schedule)
	got, _ := global.EpochStakesSnapshot(cacheEpoch)
	require.Greater(t, got.Generation, old.Generation)
	require.Equal(t, uint16(1234), *got.VoteAccounts[key].InflationRewardsCommissionBps)
	require.Equal(t, old.Stakes, got.Stakes)
	require.Equal(t, got.Stakes, b.EpochStakesPerVoteAcct)
	// Once complete, this generation must stay immutable on another attempt.
	updateEpochStakesAndRefreshVoteCache(cacheEpoch, b, db, slot-1, scan, features.NewFeaturesDefault(), schedule)
	again, _ := global.EpochStakesSnapshot(cacheEpoch)
	require.Equal(t, got.Generation, again.Generation)
}

func TestEpochBoundaryRebuildsCompleteButStaleCandidateStakes(t *testing.T) {
	// A failed epoch-1083 attempt persisted cache1084 with complete vote
	// metadata but omitted four newly activating1SOL stakes. Fixing the durable
	// index corrected StakeHistory while blind cache reuse still returned the
	// wrong total from sol_get_epoch_stake in a later bank.
	const newEpoch = uint64(91050)
	const slot = newEpoch * 54000
	const baseStake = uint64(100_000_000_000)
	const correctedStake = baseStake + 4_000_000_000
	voter := solana.PublicKey{51}
	delegations := []sealevel.Delegation{{VoterPubkey: voter, StakeLamports: baseStake, ActivationEpoch: math.MaxUint64, DeactivationEpoch: math.MaxUint64}}
	for range 4 {
		delegations = append(delegations, sealevel.Delegation{VoterPubkey: voter, StakeLamports: 1_000_000_000, ActivationEpoch: newEpoch - 1, DeactivationEpoch: math.MaxUint64})
	}
	db := epochBoundaryStakeDB(t, slot-1, delegations)
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 54000, LeaderScheduleSlotOffset: 54000}
	f := features.NewFeaturesDefault()
	cacheEpoch := schedule.LeaderScheduleEpoch(slot)
	for _, epoch := range []uint64{newEpoch, cacheEpoch} {
		global.ClearEpochStakes(epoch)
		t.Cleanup(func() { global.ClearEpochStakes(epoch) })
	}
	global.PutEpochStakes(newEpoch, map[solana.PublicKey]uint64{voter: 77}, nil, 77)
	historical, _ := global.EpochStakesSnapshot(newEpoch)

	for _, persisted := range []bool{false, true} {
		t.Run(fmt.Sprintf("persisted_%v", persisted), func(t *testing.T) {
			incompleteScan := &BoundaryStakeScanResult{VoteAcctStakes: map[solana.PublicKey]uint64{voter: baseStake}, EffectiveStakes: map[solana.PublicKey]uint64{voter: baseStake}, TotalEffectiveStake: baseStake}
			updateEpochStakesAndRefreshVoteCache(cacheEpoch, &block.Block{Slot: slot}, db, slot-1, incompleteScan, f, schedule)
			stale, _ := global.EpochStakesSnapshot(cacheEpoch)
			require.NotNil(t, stale.VoteAccounts[voter].InflationRewardsCommissionBps, "the stale candidate already has complete metadata")
			if persisted {
				encoded, err := global.SerializeEpochStakes(cacheEpoch)
				require.NoError(t, err)
				global.ClearEpochStakes(cacheEpoch)
				_, err = global.DeserializeAndLoadEpochStakes(encoded)
				require.NoError(t, err)
			}

			history := sealevel.SysvarStakeHistory{}
			scan := scanStakesForEpochBoundary(db, slot-1, newEpoch-1, newEpoch, &history, schedule, f)
			require.Equal(t, correctedStake, scan.TotalEffectiveStake)
			b := &block.Block{Slot: slot, Epoch: newEpoch}
			updateEpochStakesAndRefreshVoteCache(cacheEpoch, b, db, slot-1, scan, f, schedule)
			fresh, _ := global.EpochStakesSnapshot(cacheEpoch)
			require.Equal(t, correctedStake, fresh.TotalStake)
			require.Equal(t, correctedStake, fresh.Stakes[voter])
			require.Equal(t, correctedStake, b.TotalEpochStake)
			require.Equal(t, fresh.Stakes, b.EpochStakesPerVoteAcct)
			afterHistorical, _ := global.EpochStakesSnapshot(newEpoch)
			require.Equal(t, historical, afterHistorical, "consensus and historical reward generation must remain unchanged")

			// A later bank must inherit the repaired execution generation too.
			child := &block.Block{Slot: slot + 1531, Epoch: newEpoch}
			require.NoError(t, seedEpochStakesForExecution(child, newEpoch))
			require.Equal(t, correctedStake, child.TotalEpochStake)
			require.Equal(t, correctedStake, child.EpochStakesPerVoteAcct[voter])
			updateEpochStakesAndRefreshVoteCache(cacheEpoch, b, db, slot-1, scan, f, schedule)
			again, _ := global.EpochStakesSnapshot(cacheEpoch)
			require.Equal(t, fresh.Generation, again.Generation, "an independently verified identical retry keeps its generation")
		})
	}
}

func TestEpochBoundaryPublishesSelectionWithoutUpgradingCachedUnknown(t *testing.T) {
	const newEpoch = uint64(91041)
	const slotsPerEpoch = uint64(54000)
	slot := newEpoch * slotsPerEpoch
	voteKey := solana.PublicKey{41}
	db := epochBoundaryStakeDB(t, slot-1, []sealevel.Delegation{{
		VoterPubkey: voteKey, StakeLamports: 1000,
		ActivationEpoch: math.MaxUint64, DeactivationEpoch: math.MaxUint64,
	}})
	vote, err := db.GetAccount(slot-1, voteKey)
	require.NoError(t, err)
	vote = vote.Clone()
	state, err := sealevel.UnmarshalVersionedVoteState(vote.Data)
	require.NoError(t, err)
	bls := [48]byte{1}
	state.V4.BlsPubkeyCompressed = &bls
	vote.Data, err = sealevel.MarshalVersionedVoteState(state)
	require.NoError(t, err)
	seedDurableAccounts(t, db, []*accounts.Account{vote}, slot-1)

	previousRent := sealevel.SysvarCache.Rent.Sysvar
	zeroRent := sealevel.SysvarRent{}
	sealevel.SysvarCache.Rent.Sysvar = &zeroRent
	t.Cleanup(func() { sealevel.SysvarCache.Rent.Sysvar = previousRent })

	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: slotsPerEpoch, LeaderScheduleSlotOffset: slotsPerEpoch}
	cacheEpoch := schedule.LeaderScheduleEpoch(slot)
	global.ClearEpochStakes(cacheEpoch)
	t.Cleanup(func() { global.ClearEpochStakes(cacheEpoch) })
	scan := &BoundaryStakeScanResult{
		VoteAcctStakes:      map[solana.PublicKey]uint64{voteKey: 1000},
		EffectiveStakes:     map[solana.PublicKey]uint64{voteKey: 1000},
		TotalEffectiveStake: 1000,
	}
	bank := &block.Block{Slot: slot}

	updateEpochStakesAndRefreshVoteCache(cacheEpoch, bank, db, slot-1, scan, features.NewFeaturesDefault(), schedule)
	unfiltered, ok := global.EpochStakesSnapshot(cacheEpoch)
	require.True(t, ok)
	require.Equal(t, epochstakes.SelectionUnfiltered, unfiltered.Selection)

	unknownGeneration := global.PutEpochStakes(cacheEpoch, unfiltered.Stakes, unfiltered.VoteAccounts, unfiltered.TotalStake)
	vat := features.NewFeaturesDefault()
	vat.EnableFeature(features.ValidatorAdmissionTicket, 0)
	updateEpochStakesAndRefreshVoteCache(cacheEpoch, bank, db, slot-1, scan, vat, schedule)
	cached, ok := global.EpochStakesSnapshot(cacheEpoch)
	require.True(t, ok)
	require.Equal(t, unknownGeneration, cached.Generation)
	require.Equal(t, epochstakes.SelectionUnknown, cached.Selection)

	global.ClearEpochStakes(cacheEpoch)
	updateEpochStakesAndRefreshVoteCache(cacheEpoch, bank, db, slot-1, scan, vat, schedule)
	filtered, ok := global.EpochStakesSnapshot(cacheEpoch)
	require.True(t, ok)
	require.Equal(t, epochstakes.SelectionVATFiltered, filtered.Selection)
	require.Equal(t, uint64(1000), filtered.Stakes[voteKey])
}
