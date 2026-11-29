package rpcserver

import (
	"encoding/binary"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"

	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func simulationBankFixture(t *testing.T) *replay.ChainTipSnapshot {
	return simulationBankFixtureAt(t, 42, solana.Hash{3}, 6000)
}

func simulationBankFixtureAt(t *testing.T, slot uint64, hash solana.Hash, fee uint64) *replay.ChainTipSnapshot {
	t.Helper()
	clock := sealevel.SysvarClock{Slot: slot, Epoch: slot / 100}
	rent := sealevel.SysvarRent{LamportsPerUint8Year: 3480, ExemptionThreshold: 2}
	recent := sealevel.SysvarRecentBlockhashes{{Blockhash: [32]byte(hash), FeeCalculator: sealevel.FeeCalculator{LamportsPerSignature: fee}}}
	history := sealevel.SysvarSlotHistory{NextSlot: slot + 1}
	schedule := make([]byte, 33)
	binary.LittleEndian.PutUint64(schedule[:8], 100)
	bankSysvars, err := sealevel.NewBankSysvars(slot,
		&accounts.Account{Key: sealevel.SysvarClockAddr, Lamports: 1, Data: clock.MustMarshal()},
		&accounts.Account{Key: sealevel.SysvarRentAddr, Lamports: 1, Data: rent.MustMarshal()},
		&accounts.Account{Key: sealevel.SysvarEpochScheduleAddr, Lamports: 1, Data: schedule},
		&accounts.Account{Key: sealevel.SysvarSlotHashesAddr, Lamports: 1, Data: make([]byte, 8)},
		&accounts.Account{Key: sealevel.SysvarStakeHistoryAddr, Lamports: 1, Data: make([]byte, 8)},
		&accounts.Account{Key: sealevel.SysvarLastRestartSlotAddr, Lamports: 1, Data: make([]byte, 8)},
		&accounts.Account{Key: sealevel.SysvarRecentBlockHashesAddr, Lamports: 1, Data: recent.MustMarshal()},
		&accounts.Account{Key: sealevel.SysvarSlotHistoryAddr, Lamports: 1, Data: history.MustMarshal()},
	)
	require.NoError(t, err)
	require.NoError(t, bankSysvars.ValidateForExecution())
	return &replay.ChainTipSnapshot{
		Slot: slot, Bankhash: solana.Hash{0xb0}, LastBlockhash: hash, LatestEvictedBlockhash: [32]byte{2},
		Features: features.NewFeaturesDefault(), BankSysvars: bankSysvars,
		PrevFeeGovernor: &sealevel.FeeRateGovernor{LamportsPerSignature: fee, PrevLamportsPerSignature: 5000},
		EpochStakes:     map[solana.PublicKey]uint64{{1}: 9}, TotalEpochStake: 9,
	}
}
