package snapshot

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/state"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestSnapshotManifestMarshalRoundTrip(t *testing.T) {
	votePK := solana.PublicKey{1, 2, 3}
	nodePK := solana.PublicKey{4, 5, 6}
	revPK := solana.PublicKey{7, 8, 9}
	bls := [48]byte{0x42}
	comm := uint16(500)
	hpt := uint64(0)
	lh := new(lthash.LtHash)
	rawLt := make([]byte, 2048)
	rawLt[0], rawLt[2047] = 0xAA, 0xBB
	lh.InitWithHash(rawLt)

	ages := make([]HashAgePair, 151)
	for i := range ages {
		var k [32]byte
		k[0] = byte(i + 1)
		ages[i] = HashAgePair{
			Key: k,
			Val: HashAge{FeeCalculator: sealevel.FeeCalculator{LamportsPerSignature: 5000}, HashIndex: uint64(i + 1), Timestamp: uint64(100 + i)},
		}
	}
	lastHash := ages[150].Key
	in := &SnapshotManifest{
		Bank: &DeserializableVersionedBank{
			BlockhashQueue: BlockHashVec{
				LastHashIndex: 151,
				LastHash:      &lastHash,
				HashAndAge:    ages,
				MaxAge:        300,
			},
			Hash:             [32]byte{0x22},
			ParentHash:       [32]byte{0x21},
			ParentSlot:       472666112,
			TransactionCount: 123456,
			SignatureCount:   420,
			Capitalization:   999000111,
			HashesPerTick:    &hpt,
			TicksPerSlot:     64,
			SlotsPerYear:     78_892_314.984,
			Slot:             472666113,
			Epoch:            1094,
			BlockHeight:      450679728,
			CollectorId:      solana.PublicKey{9},
			FeeCalculator:    sealevel.FeeCalculator{LamportsPerSignature: 5000},
			FeeRateGovernor: sealevel.FeeRateGovernor{
				TargetLamportsPerSignature: 10000,
				TargetSignaturesPerSlot:    20000,
				MinLamportsPerSignature:    5000,
				MaxLamportsPerSignature:    100000,
				BurnPercent:                50,
			},
			EpochSchedule: sealevel.SysvarEpochSchedule{
				SlotsPerEpoch:            432000,
				LeaderScheduleSlotOffset: 432000,
				FirstNormalEpoch:         0,
				FirstNormalSlot:          0,
			},
			Inflation: rewards.Inflation{Initial: 0.08, Terminal: 0.015, Taper: 0.15, FoundationVal: 0.05, FoundationTerm: 7},
			IsDelta:   true,
		},
		AccountsDb: &AccountsDbFields{
			Storages: map[uint64]SlotAcctVecs{
				472666113: {Slot: 472666113, AcctVecs: []AcctVec{{Id: 1, FileSize: 1024}}},
			},
			Slot: 472666113,
		},
		LamportsPerSignature: 5000,
		BankIncrementalSnapshotPersistence: &BankIncrementalSnapshotPersistence{
			FullSlot:                  472665985,
			FullHash:                  solana.PublicKey{0x33},
			FullCapitalization:        999000000,
			IncrementalHash:           solana.PublicKey{0x44},
			IncrementalCapitalization: 999000111,
		},
		EpochAccountHash: [32]byte{0x55},
		VersionedEpochStakes: []VersionedEpochStakesPair{
			{
				Epoch: 1094,
				Val: VersionedEpochStakes{
					TotalStake: 42000,
					Stakes: Stake{
						Epoch: 1094,
						VoteAccounts: []VoteAccountsPair{
							{
								Key:   votePK,
								Stake: 42000,
								Value: VoteAccount{
									Lamports:                      1000000,
									NodePubkey:                    nodePK,
									BlsPubkeyCompressed:           &bls,
									BlockRevenueCollector:         &revPK,
									InflationRewardsCommissionBps: &comm,
									LastTimestampTs:               1700000000,
									LastTimestampSlot:             472666112,
									Owner:                         solana.PublicKey{0x07},
									RentEpoch:                     100,
								},
							},
						},
					},
				},
			},
		},
		LtHash:  lh,
		BlockId: &[32]byte{0x66},
	}

	raw, err := in.MarshalBinary()
	require.NoError(t, err)

	dec := bin.NewBinDecoder(raw)
	var out SnapshotManifest
	require.NoError(t, out.UnmarshalWithDecoder(dec))
	require.Zero(t, dec.Remaining(), "every encoded byte must be consumed cleanly")

	require.Equal(t, in.Bank.Slot, out.Bank.Slot)
	require.Equal(t, in.Bank.Hash, out.Bank.Hash)
	require.Equal(t, in.Bank.BlockHeight, out.Bank.BlockHeight)
	require.Equal(t, in.Bank.TransactionCount, out.Bank.TransactionCount)
	require.Equal(t, in.Bank.Capitalization, out.Bank.Capitalization)
	require.Equal(t, in.LamportsPerSignature, out.LamportsPerSignature)
	require.NotNil(t, out.BankIncrementalSnapshotPersistence)
	require.Equal(t, in.BankIncrementalSnapshotPersistence.FullSlot, out.BankIncrementalSnapshotPersistence.FullSlot)
	require.Equal(t, in.EpochAccountHash, out.EpochAccountHash)
	require.NotNil(t, out.LtHash)
	require.Equal(t, in.LtHash.Hash(), out.LtHash.Hash())
	require.Equal(t, in.BlockId, out.BlockId)
	require.Len(t, out.AccountsDb.Storages, 1)
	require.Len(t, out.VersionedEpochStakes, 1)
	va := out.VersionedEpochStakes[0].Val.Stakes.VoteAccounts[0]
	require.Equal(t, votePK, va.Key)
	require.Equal(t, nodePK, va.Value.NodePubkey)
	require.NotNil(t, va.Value.BlsPubkeyCompressed)
	require.Equal(t, bls, *va.Value.BlsPubkeyCompressed)
	require.NotNil(t, va.Value.BlockRevenueCollector)
	require.Equal(t, revPK, *va.Value.BlockRevenueCollector)
	require.NotNil(t, va.Value.InflationRewardsCommissionBps)
	require.Equal(t, comm, *va.Value.InflationRewardsCommissionBps)

	// A manifest that ends with the accounts hash is one from before block IDs.
	var older SnapshotManifest
	require.NoError(t, older.UnmarshalWithDecoder(bin.NewBinDecoder(raw[:len(raw)-33])))
	require.Nil(t, older.BlockId)
	require.Equal(t, in.LtHash.Hash(), older.LtHash.Hash())

	s := state.NewReadyState(out.Bank.Slot, out.Bank.Epoch, "test", "mainnet", 0, 0)
	PopulateManifestSeed(s, &out)
	require.Len(t, s.ManifestRecentBlockhashes, 150)
	require.NotEmpty(t, s.ManifestEvictedBlockhash)
	require.Contains(t, s.ManifestEpochStakes, uint64(1094))
}
