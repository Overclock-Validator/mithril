package replay

import (
	"context"
	"math"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// Use the full state decoder on the last stored image as an independent oracle.
// Comparing only vote totals misses stale credits and re-created accounts.
func requireCacheImage(t *testing.T, c *StakesCache, slot uint64, acct *accounts.Account) {
	t.Helper()
	shards, err := c.SnapshotShards(slot)
	require.NoError(t, err)
	var got []rewards.StakeDelegationRecord
	for _, shard := range shards {
		for _, rec := range shard {
			if rec.Pubkey == acct.Key {
				got = append(got, rec)
			}
		}
	}
	state, err := sealevel.UnmarshalStakeState(acct.Data)
	if acct.Lamports == 0 || acct.Owner != addresses.StakeProgramAddr || err != nil || state.Status != sealevel.StakeStateV2StatusStake {
		require.Empty(t, got, "unexpected stake at slot %d", slot)
		return
	}
	require.Equal(t, []rewards.StakeDelegationRecord{{Pubkey: acct.Key, Delegation: state.Stake.Stake.Delegation, CreditsObserved: state.Stake.Stake.CreditsObserved,
		AccountLamports: acct.Lamports, DataLen: uint64(len(acct.Data))}}, got)
}

func TestStakeCacheFinalOwnerAfterDuplicateWrite(t *testing.T) {
	key := solana.PublicKey{39}
	parent := &accounts.Account{Key: key, Owner: addresses.SystemProgramAddr, Lamports: 1}
	parents := accounts.NewMemAccounts()
	require.NoError(t, parents.SetAccountWithoutLock(key, parent))
	mid := makeTestStakeAccount(t, key, solana.PublicKey{8}, 2_000_000_000, 1_000_000_000, 1, math.MaxUint64, 9)
	for _, tc := range []struct {
		name  string
		final *accounts.Account
	}{
		{"closed", &accounts.Account{Key: key, Owner: addresses.SystemProgramAddr}},
		{"other-program", &accounts.Account{Key: key, Owner: solana.PublicKey{71}, Lamports: 7}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newReadyStakesCache()
			c.RecordSlot(10, &sealevel.SlotCtx{Slot: 10, ParentAccts: parents}, []*accounts.Account{mid, nil, tc.final})
			requireCacheImage(t, c, 10, tc.final)
			c.CommitThrough(10)
			requireCacheImage(t, c, 10, tc.final)
		})
	}
}

func TestStakeCacheLifecycleAgainstAccountsDB(t *testing.T) {
	db, _, _ := epochScanReuseFixture(t, 1)
	key := solana.PublicKey{0xa0}
	prev, err := db.GetAccount(100, key)
	require.NoError(t, err)
	c := StartStakesCacheHydration(context.Background(), db)
	defer c.Close()
	require.NoError(t, c.WaitHydrated())
	requireCacheImage(t, c, 100, prev)
	live := makeTestStakeAccount(t, key, solana.PublicKey{23}, 8_000_000_000, 6_000_000_000, 35, math.MaxUint64, 27)
	drained := live.Clone()
	drained.Lamports = 0
	reassigned := live.Clone()
	reassigned.Owner = solana.PublicKey{91}
	cleared := live.Clone()
	cleared.Data = make([]byte, 200)
	malformed := live.Clone()
	malformed.Data = malformed.Data[:196]
	initialized := live.Clone()
	initialized.Data, err = sealevel.MarshalStakeStake(&sealevel.StakeStateV2{Status: sealevel.StakeStateV2StatusInitialized})
	require.NoError(t, err)
	other := makeTestStakeAccount(t, key, solana.PublicKey{24}, 6_000_000_000, 5_000_000_000, 38, 44, 109)
	zeroDelegation := makeTestStakeAccount(t, key, solana.PublicKey{24}, 2_000_000, 0, 38, 44, 109)
	closed := &accounts.Account{Key: key, Owner: addresses.SystemProgramAddr}
	for i, final := range []*accounts.Account{drained, live, reassigned, other, initialized, live, cleared, live, malformed, other, zeroDelegation, closed, live} {
		slot := 101 + uint64(i)
		parents := accounts.NewMemAccounts()
		require.NoError(t, parents.SetAccountWithoutLock(key, prev.Clone()))
		sc := &sealevel.SlotCtx{Slot: slot, ParentAccts: parents}
		c.RecordSlot(slot, sc, []*accounts.Account{other})
		c.DropFrom(slot)
		requireCacheImage(t, c, slot, prev)
		c.RecordSlot(slot, sc, []*accounts.Account{final})
		requireCacheImage(t, c, slot-1, prev)
		requireCacheImage(t, c, slot, final)
		delta := []accounts.SlotDelta{{Slot: slot, Delta: []*accounts.Account{final}}}
		_, err = global.FlushPendingStakePubkeysThrough(filepath.Dir(db.AcctsDir), slot, foldStakePubkeys(delta)...)
		require.NoError(t, err)
		_, err = db.CommitBatch(delta, slot, map[uint64][32]byte{slot: {byte(slot)}}, []byte("{}"))
		require.NoError(t, err)
		c.CommitThrough(slot)
		requireCacheImage(t, c, slot, final)
		global.ResetStakePubkeyIndexCache()
		fresh := StartStakesCacheHydration(context.Background(), db)
		require.NoError(t, fresh.WaitHydrated())
		requireCacheImage(t, fresh, slot, final)
		fresh.Close()
		prev = final
	}
}

func TestStakeCacheVerificationChecksIdentityAndCredits(t *testing.T) {
	a := rewards.StakeDelegationRecord{Pubkey: solana.PublicKey{1}, CreditsObserved: 17}
	a.Delegation.WarmupCooldownRate = math.Float64frombits(0x7ff8000000000032)
	b := a
	b.Pubkey[0] = 2
	got, want := make([][]rewards.StakeDelegationRecord, stakesCacheShards), make([][]rewards.StakeDelegationRecord, stakesCacheShards)
	got[0], want[0] = []rewards.StakeDelegationRecord{b, a}, []rewards.StakeDelegationRecord{a, b}
	require.NoError(t, verifyStakeRecords(got, want))
	got[0][1].AccountLamports++
	require.ErrorContains(t, verifyStakeRecords(got, want), "balance")
	got[0][1] = a
	got[0][1].DataLen++
	require.ErrorContains(t, verifyStakeRecords(got, want), "length")
	got[0][1] = a
	got[0][1].CreditsObserved++
	require.Error(t, verifyStakeRecords(got, want))
	got[0][1] = b
	require.Error(t, verifyStakeRecords(got, want))
	got[0][1] = a
	got[0][1].Delegation.WarmupCooldownRate = math.Float64frombits(0x7ff8000000000033)
	require.Error(t, verifyStakeRecords(got, want))
}

func TestStakeCachePreVATExcludesAbsentVoteFromExecutionTotal(t *testing.T) {
	const epoch = 91120
	const slot = epoch * 54000
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 54000, LeaderScheduleSlotOffset: 54000}
	voter, missing := solana.PublicKey{61}, solana.PublicKey{62}
	db := epochBoundaryStakeDB(t, slot-1, []sealevel.Delegation{{VoterPubkey: voter, StakeLamports: 100, ActivationEpoch: math.MaxUint64, DeactivationEpoch: math.MaxUint64}})
	scan := &BoundaryStakeScanResult{VoteAcctStakes: map[solana.PublicKey]uint64{voter: 100, missing: 1}, EffectiveStakes: map[solana.PublicKey]uint64{voter: 100, missing: 1}, TotalEffectiveStake: 101}
	b := &block.Block{Slot: slot}
	t.Cleanup(func() { global.ClearEpochStakes(epoch + 1) })
	updateEpochStakesAndRefreshVoteCache(epoch+1, b, replayEpochBoundary(db), slot-1, scan, &features.Features{}, schedule)
	require.Equal(t, map[solana.PublicKey]uint64{voter: 100}, b.EpochStakesPerVoteAcct)
	require.Equal(t, uint64(101), scan.TotalEffectiveStake, "the raw stake calculation must remain intact")
	require.Equal(t, uint64(100), b.TotalEpochStake)
}

func TestStakeCachePlaceholderParentAndReplacement(t *testing.T) {
	key := solana.PublicKey{39}
	live := makeTestStakeAccount(t, key, solana.PublicKey{8}, 2_000_000_000, 1_000_000_000, 1, math.MaxUint64, 9)
	c := newReadyStakesCache()
	c.RecordSlot(10, nil, []*accounts.Account{live})
	c.CommitThrough(10)
	parents := accounts.NewMemAccounts()
	require.NoError(t, parents.SetAccountWithoutLock(key, &accounts.Account{Key: key}))
	sc := &sealevel.SlotCtx{Slot: 11, ParentAccts: parents}
	closed := &accounts.Account{Key: key}
	c.RecordSlot(11, sc, []*accounts.Account{closed})
	requireCacheImage(t, c, 11, closed)
	c.RecordSlot(11, sc, nil)
	requireCacheImage(t, c, 11, live)
	c.RecordSlot(11, sc, []*accounts.Account{closed})
	c.CommitThrough(11)
	requireCacheImage(t, c, 11, closed)
}
