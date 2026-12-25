package sealevel

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestUnmarshalStakeDelegationMatchesUnmarshalStakeState(t *testing.T) {
	// Valid Stake account (standard 200-byte layout with trailing padding and exact 197-byte layout).
	stake := &StakeStateV2{
		Status: StakeStateV2StatusStake,
		Stake: StakeStateV2Stake{
			Meta: Meta{
				RentExemptReserve: 2282880,
				Authorized: Authorized{
					Staker:     solana.PublicKey{1, 2, 3},
					Withdrawer: solana.PublicKey{4, 5, 6},
				},
				Lockup: StakeLockup{
					UnixTimeStamp: 123456,
					Epoch:         42,
					Custodian:     solana.PublicKey{7, 8, 9},
				},
			},
			Stake: Stake{
				Delegation: Delegation{
					VoterPubkey:        solana.PublicKey{10, 11, 12, 13},
					StakeLamports:      9876543210,
					ActivationEpoch:    500,
					DeactivationEpoch:  math.MaxUint64,
					WarmupCooldownRate: 0.25,
				},
				CreditsObserved: 42424242,
			},
			StakeFlags: StakeFlags{Bits: 1},
		},
	}
	raw, err := MarshalStakeStake(stake)
	require.NoError(t, err)
	require.Len(t, raw, StakeStateV2StakeMinSize)

	padded := make([]byte, 200)
	copy(padded, raw)

	// Test NaN / arbitrary bit pattern preservation in WarmupCooldownRate.
	nanBits := uint64(0x7ff8000000001234)
	withNaN := append([]byte(nil), padded...)
	binary.LittleEndian.PutUint64(withNaN[180:188], nanBits)

	initStake := &StakeStateV2{Status: StakeStateV2StatusInitialized}
	initRaw, err := MarshalStakeStake(initStake)
	require.NoError(t, err)

	uninitRaw := make([]byte, 4)
	binary.LittleEndian.PutUint32(uninitRaw, StakeStateV2StatusUninitialized)

	poolRaw := make([]byte, 4)
	binary.LittleEndian.PutUint32(poolRaw, StakeStateV2StatusRewardsPool)

	invalidStatusRaw := make([]byte, 200)
	binary.LittleEndian.PutUint32(invalidStatusRaw, 99)

	cases := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"short_header", []byte{1, 2, 3}},
		{"uninitialized", uninitRaw},
		{"rewards_pool", poolRaw},
		{"initialized_valid", initRaw},
		{"initialized_short", initRaw[:123]},
		{"stake_exact_197", raw},
		{"stake_padded_200", padded},
		{"stake_short_196", raw[:196]},
		{"stake_nan_bits", withNaN},
		{"invalid_status", invalidStatusRaw},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want, wantErr := UnmarshalStakeState(tc.data)
			gotDel, gotCredits, gotIsStake, gotErr := UnmarshalStakeDelegation(tc.data)
			if wantErr != nil {
				require.ErrorIs(t, gotErr, wantErr)
				require.False(t, gotIsStake)
				return
			}
			require.NoError(t, gotErr)
			if want.Status != StakeStateV2StatusStake {
				require.False(t, gotIsStake)
				return
			}
			require.True(t, gotIsStake)
			require.Equal(t, want.Stake.Stake.Delegation.VoterPubkey, gotDel.VoterPubkey)
			require.Equal(t, want.Stake.Stake.Delegation.StakeLamports, gotDel.StakeLamports)
			require.Equal(t, want.Stake.Stake.Delegation.ActivationEpoch, gotDel.ActivationEpoch)
			require.Equal(t, want.Stake.Stake.Delegation.DeactivationEpoch, gotDel.DeactivationEpoch)
			require.Equal(t, math.Float64bits(want.Stake.Stake.Delegation.WarmupCooldownRate), math.Float64bits(gotDel.WarmupCooldownRate))
			require.Equal(t, want.Stake.Stake.CreditsObserved, gotCredits)
		})
	}
}

func TestStakeHistoryGetMatchesLinearScan(t *testing.T) {
	linearGet := func(sh SysvarStakeHistory, epoch uint64) *StakeHistoryEntry {
		for i := range sh {
			if sh[i].Epoch == epoch {
				return &sh[i].Entry
			}
		}
		return nil
	}

	// 1. Empty history
	var empty SysvarStakeHistory
	require.Nil(t, empty.Get(0))
	require.Nil(t, empty.Get(100))

	// 2. Full 512-entry contiguous descending history (mainnet layout)
	var full SysvarStakeHistory
	for ep := uint64(400); ep < 912; ep++ {
		full.Update(ep, StakeHistoryEntry{Effective: ep * 1000, Activating: ep * 10, Deactivating: ep * 5})
	}
	require.Len(t, full, SysvarStakeHistoryMaxEntries)
	for _, q := range []uint64{0, 1, 399, 400, 401, 650, 910, 911, 912, 1000, math.MaxUint64} {
		require.Equal(t, linearGet(full, q), full.Get(q), "epoch %d", q)
	}

	// 3. Gapped descending history
	gapped := SysvarStakeHistory{
		{Epoch: 500, Entry: StakeHistoryEntry{Effective: 500}},
		{Epoch: 450, Entry: StakeHistoryEntry{Effective: 450}},
		{Epoch: 400, Entry: StakeHistoryEntry{Effective: 400}},
		{Epoch: 10, Entry: StakeHistoryEntry{Effective: 10}},
	}
	for _, q := range []uint64{0, 9, 10, 11, 399, 400, 425, 450, 499, 500, 501} {
		require.Equal(t, linearGet(gapped, q), gapped.Get(q), "gapped epoch %d", q)
	}
}
