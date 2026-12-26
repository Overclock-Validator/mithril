package snapshot

import (
	"bytes"
	"fmt"
	"sort"

	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

// MarshalBinary encodes SnapshotManifest using Solana's snapshot bincode wire
// layout so UnmarshalManifestFromSnapshot / UnmarshalWithDecoder decode it.
func (m *SnapshotManifest) MarshalBinary() ([]byte, error) {
	if m == nil {
		return nil, fmt.Errorf("snapshot: cannot marshal nil manifest")
	}
	var buf bytes.Buffer
	enc := bin.NewBinEncoder(&buf)
	if err := m.MarshalWithEncoder(enc); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// MarshalWithEncoder writes SnapshotManifest in exact bincode order matching UnmarshalWithDecoder.
func (m *SnapshotManifest) MarshalWithEncoder(encoder *bin.Encoder) error {
	if m == nil || m.Bank == nil {
		return fmt.Errorf("snapshot: manifest or manifest.Bank is nil")
	}
	if err := m.Bank.MarshalWithEncoder(encoder); err != nil {
		return fmt.Errorf("marshal manifest.Bank: %w", err)
	}
	acctsDb := m.AccountsDb
	if acctsDb == nil {
		acctsDb = &AccountsDbFields{Slot: m.Bank.Slot}
	}
	if err := acctsDb.MarshalWithEncoder(encoder); err != nil {
		return fmt.Errorf("marshal manifest.AccountsDb: %w", err)
	}
	if err := encoder.WriteUint64(m.LamportsPerSignature, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteBool(m.BankIncrementalSnapshotPersistence != nil); err != nil {
		return err
	}
	if m.BankIncrementalSnapshotPersistence != nil {
		if err := m.BankIncrementalSnapshotPersistence.MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	hasEpochAcctHash := m.EpochAccountHash != [32]byte{}
	if err := encoder.WriteBool(hasEpochAcctHash); err != nil {
		return err
	}
	if hasEpochAcctHash {
		if err := encoder.WriteBytes(m.EpochAccountHash[:], false); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(uint64(len(m.VersionedEpochStakes)), bin.LE); err != nil {
		return err
	}
	for i := range m.VersionedEpochStakes {
		if err := m.VersionedEpochStakes[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	if err := encoder.WriteBool(m.LtHash != nil); err != nil {
		return err
	}
	if m.LtHash != nil {
		ltBytes := m.LtHash.Hash()
		if len(ltBytes) != 2048 {
			return fmt.Errorf("snapshot: unexpected LtHash length %d (want 2048)", len(ltBytes))
		}
		if err := encoder.WriteBytes(ltBytes, false); err != nil {
			return err
		}
	}
	if err := encoder.WriteBool(m.BlockId != nil); err != nil || m.BlockId == nil {
		return err
	}
	return encoder.WriteBytes(m.BlockId[:], false)
}

func (bhv *BlockHashVec) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint64(bhv.LastHashIndex, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteBool(bhv.LastHash != nil); err != nil {
		return err
	}
	if bhv.LastHash != nil {
		if err := encoder.WriteBytes(bhv.LastHash[:], false); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(uint64(len(bhv.HashAndAge)), bin.LE); err != nil {
		return err
	}
	for i := range bhv.HashAndAge {
		if err := bhv.HashAndAge[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	return encoder.WriteUint64(bhv.MaxAge, bin.LE)
}

func (pair *HashAgePair) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteBytes(pair.Key[:], false); err != nil {
		return err
	}
	if err := encoder.WriteUint64(pair.Val.FeeCalculator.LamportsPerSignature, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(pair.Val.HashIndex, bin.LE); err != nil {
		return err
	}
	return encoder.WriteUint64(pair.Val.Timestamp, bin.LE)
}

func (sp *SlotPair) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint64(sp.Slot, bin.LE); err != nil {
		return err
	}
	return encoder.WriteUint64(sp.Val, bin.LE)
}

func (dsv *DeserializableVersionedBank) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := dsv.BlockhashQueue.MarshalWithEncoder(encoder); err != nil {
		return err
	}
	if err := encoder.WriteUint64(uint64(len(dsv.Ancestors)), bin.LE); err != nil {
		return err
	}
	for i := range dsv.Ancestors {
		if err := dsv.Ancestors[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	if err := encoder.WriteBytes(dsv.Hash[:], false); err != nil {
		return err
	}
	if err := encoder.WriteBytes(dsv.ParentHash[:], false); err != nil {
		return err
	}
	if err := encoder.WriteUint64(dsv.ParentSlot, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(uint64(len(dsv.HardForks)), bin.LE); err != nil {
		return err
	}
	for i := range dsv.HardForks {
		if err := dsv.HardForks[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(dsv.TransactionCount, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(dsv.TickHeight, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(dsv.SignatureCount, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(dsv.Capitalization, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(dsv.MaxTickHeight, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteBool(dsv.HashesPerTick != nil); err != nil {
		return err
	}
	if dsv.HashesPerTick != nil {
		if err := encoder.WriteUint64(*dsv.HashesPerTick, bin.LE); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(dsv.TicksPerSlot, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint128(dsv.NsPerSlot, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(dsv.GenesisCreationTime, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteFloat64(dsv.SlotsPerYear, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(dsv.AccountsDataLen, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(dsv.Slot, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(dsv.Epoch, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(dsv.BlockHeight, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteBytes(dsv.CollectorId[:], false); err != nil {
		return err
	}
	if err := encoder.WriteUint64(dsv.CollectorFees, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(dsv.FeeCalculator.LamportsPerSignature, bin.LE); err != nil {
		return err
	}
	if err := marshalFeeRateGovernor(encoder, &dsv.FeeRateGovernor); err != nil {
		return err
	}
	if err := encoder.WriteUint64(dsv.CollectedRent, bin.LE); err != nil {
		return err
	}
	if err := dsv.RentCollector.MarshalWithEncoder(encoder); err != nil {
		return err
	}
	if err := marshalEpochSchedule(encoder, &dsv.EpochSchedule); err != nil {
		return err
	}
	if err := marshalInflation(encoder, &dsv.Inflation); err != nil {
		return err
	}
	if err := dsv.Stakes.MarshalWithEncoder(encoder); err != nil {
		return err
	}
	if err := dsv.UnusedAccounts.MarshalWithEncoder(encoder); err != nil {
		return err
	}
	if err := encoder.WriteUint64(uint64(len(dsv.EpochStakes)), bin.LE); err != nil {
		return err
	}
	for i := range dsv.EpochStakes {
		if err := dsv.EpochStakes[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	return encoder.WriteBool(dsv.IsDelta)
}

func marshalFeeRateGovernor(encoder *bin.Encoder, fg *sealevel.FeeRateGovernor) error {
	if err := encoder.WriteUint64(fg.TargetLamportsPerSignature, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(fg.TargetSignaturesPerSlot, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(fg.MinLamportsPerSignature, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(fg.MaxLamportsPerSignature, bin.LE); err != nil {
		return err
	}
	return encoder.WriteByte(fg.BurnPercent)
}

func marshalEpochSchedule(encoder *bin.Encoder, es *sealevel.SysvarEpochSchedule) error {
	if err := encoder.WriteUint64(es.SlotsPerEpoch, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(es.LeaderScheduleSlotOffset, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteBool(es.Warmup); err != nil {
		return err
	}
	if err := encoder.WriteUint64(es.FirstNormalEpoch, bin.LE); err != nil {
		return err
	}
	return encoder.WriteUint64(es.FirstNormalSlot, bin.LE)
}

func marshalInflation(encoder *bin.Encoder, inf *rewards.Inflation) error {
	if err := encoder.WriteFloat64(inf.Initial, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteFloat64(inf.Terminal, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteFloat64(inf.Taper, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteFloat64(inf.FoundationVal, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteFloat64(inf.FoundationTerm, bin.LE); err != nil {
		return err
	}
	return encoder.WriteFloat64(inf.Unused, bin.LE)
}

func (rc *RentCollector) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint64(rc.Epoch, bin.LE); err != nil {
		return err
	}
	if err := marshalEpochSchedule(encoder, &rc.EpochSchedule); err != nil {
		return err
	}
	if err := encoder.WriteFloat64(rc.SlotsPerYear, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(rc.Rent.LamportsPerUint8Year, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteFloat64(rc.Rent.ExemptionThreshold, bin.LE); err != nil {
		return err
	}
	return encoder.WriteByte(rc.Rent.BurnPercent)
}

func (va *VoteAccount) MarshalWithEncoder(encoder *bin.Encoder) error {
	data := va.Data
	if data == nil {
		var err error
		if data, err = va.essentialVoteState(); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(va.Lamports, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(uint64(len(data)), bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteBytes(data, false); err != nil {
		return err
	}
	if err := encoder.WriteBytes(va.Owner[:], false); err != nil {
		return err
	}
	if err := encoder.WriteByte(va.Executable); err != nil {
		return err
	}
	return encoder.WriteUint64(va.RentEpoch, bin.LE)
}

// essentialVoteState returns a vote state with only the fields Mithril reads
// from an epoch's stakes.
func (va *VoteAccount) essentialVoteState() ([]byte, error) {
	if va.BlockRevenueCollector == nil {
		return nil, fmt.Errorf("manifest encoder: missing historical BlockRevenueCollector for vote node %s", va.NodePubkey)
	}
	if va.InflationRewardsCommissionBps == nil {
		return nil, fmt.Errorf("manifest encoder: missing historical InflationRewardsCommissionBps for vote node %s", va.NodePubkey)
	}
	vs := sealevel.VoteStateVersions{
		Type: sealevel.VoteStateVersionV4,
		V4: sealevel.VoteState4{
			NodePubkey:                    va.NodePubkey,
			BlockRevenueCollector:         *va.BlockRevenueCollector,
			InflationRewardsCommissionBps: *va.InflationRewardsCommissionBps,
			BlsPubkeyCompressed:           va.BlsPubkeyCompressed,
			LastTimestamp: sealevel.BlockTimestamp{
				Slot:      va.LastTimestampSlot,
				Timestamp: va.LastTimestampTs,
			},
		},
	}
	var buf bytes.Buffer
	if err := vs.MarshalWithEncoder(bin.NewBinEncoder(&buf)); err != nil {
		return nil, fmt.Errorf("marshal synthetic vote state: %w", err)
	}
	return buf.Bytes(), nil
}

func (vap *VoteAccountsPair) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteBytes(vap.Key[:], false); err != nil {
		return err
	}
	if err := encoder.WriteUint64(vap.Stake, bin.LE); err != nil {
		return err
	}
	return vap.Value.MarshalWithEncoder(encoder)
}

func (del *Delegation) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteBytes(del.VoterPubkey[:], false); err != nil {
		return err
	}
	if err := encoder.WriteUint64(del.Stake, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(del.ActivationEpoch, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(del.DeactivationEpoch, bin.LE); err != nil {
		return err
	}
	return encoder.WriteFloat64(del.WarmupCooldownRate, bin.LE)
}

func (dp *DelegationPair) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteBytes(dp.Account[:], false); err != nil {
		return err
	}
	return dp.Delegation.MarshalWithEncoder(encoder)
}

func (s *Stakes) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint64(uint64(len(s.VoteAccounts)), bin.LE); err != nil {
		return err
	}
	for i := range s.VoteAccounts {
		if err := s.VoteAccounts[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(uint64(len(s.Delegations)), bin.LE); err != nil {
		return err
	}
	for i := range s.Delegations {
		if err := s.Delegations[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(s.Unused, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(s.Epoch, bin.LE); err != nil {
		return err
	}
	return s.StakeHistory.MarshalWithEncoder(encoder)
}

func (s *Stake) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint64(uint64(len(s.VoteAccounts)), bin.LE); err != nil {
		return err
	}
	for i := range s.VoteAccounts {
		if err := s.VoteAccounts[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	keys := make([]solana.PublicKey, 0, len(s.StakeDelegations))
	for k := range s.StakeDelegations {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i][:], keys[j][:]) < 0 })
	if err := encoder.WriteUint64(uint64(len(keys)), bin.LE); err != nil {
		return err
	}
	for _, k := range keys {
		sp := s.StakeDelegations[k]
		if err := encoder.WriteBytes(k[:], false); err != nil {
			return err
		}
		if err := sp.Stake.Delegation.MarshalWithEncoder(encoder); err != nil {
			return err
		}
		if err := encoder.WriteUint64(sp.Stake.CreditsObserved, bin.LE); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(s.Unused, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(s.Epoch, bin.LE); err != nil {
		return err
	}
	return s.StakeHistory.MarshalWithEncoder(encoder)
}

func (u *UnusedAccounts) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint64(uint64(len(u.Unused1)), bin.LE); err != nil {
		return err
	}
	for i := range u.Unused1 {
		if err := encoder.WriteBytes(u.Unused1[i][:], false); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(uint64(len(u.Unused2)), bin.LE); err != nil {
		return err
	}
	for i := range u.Unused2 {
		if err := encoder.WriteBytes(u.Unused2[i][:], false); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(uint64(len(u.Unused3)), bin.LE); err != nil {
		return err
	}
	for i := range u.Unused3 {
		if err := encoder.WriteBytes(u.Unused3[i]._0[:], false); err != nil {
			return err
		}
		if err := encoder.WriteUint64(u.Unused3[i]._1, bin.LE); err != nil {
			return err
		}
	}
	return nil
}

func (nva *NodeVoteAccountsPair) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteBytes(nva.Key[:], false); err != nil {
		return err
	}
	if err := encoder.WriteUint64(uint64(len(nva.Val.VoteAccounts)), bin.LE); err != nil {
		return err
	}
	for i := range nva.Val.VoteAccounts {
		if err := encoder.WriteBytes(nva.Val.VoteAccounts[i][:], false); err != nil {
			return err
		}
	}
	return encoder.WriteUint64(nva.Val.TotalStake, bin.LE)
}

func (pp *PubkeyPair) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteBytes(pp.Key[:], false); err != nil {
		return err
	}
	return encoder.WriteBytes(pp.Val[:], false)
}

func (es *EpochStakes) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := es.Stakes.MarshalWithEncoder(encoder); err != nil {
		return err
	}
	if err := encoder.WriteUint64(es.TotalStake, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(uint64(len(es.NodeIdToVoteAccounts)), bin.LE); err != nil {
		return err
	}
	for i := range es.NodeIdToVoteAccounts {
		if err := es.NodeIdToVoteAccounts[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(uint64(len(es.EpochAuthorizedVoters)), bin.LE); err != nil {
		return err
	}
	for i := range es.EpochAuthorizedVoters {
		if err := es.EpochAuthorizedVoters[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	return nil
}

func (esp *EpochStakesPair) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint64(esp.Key, bin.LE); err != nil {
		return err
	}
	return esp.Val.MarshalWithEncoder(encoder)
}

func (ves *VersionedEpochStakes) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint32(0, bin.LE); err != nil {
		return err
	}
	if err := ves.Stakes.MarshalWithEncoder(encoder); err != nil {
		return err
	}
	if err := encoder.WriteUint64(ves.TotalStake, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(uint64(len(ves.NodeIdToVoteAccounts)), bin.LE); err != nil {
		return err
	}
	for i := range ves.NodeIdToVoteAccounts {
		if err := ves.NodeIdToVoteAccounts[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(uint64(len(ves.EpochAuthorizedVoters)), bin.LE); err != nil {
		return err
	}
	for i := range ves.EpochAuthorizedVoters {
		if err := ves.EpochAuthorizedVoters[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	return nil
}

func (vesp *VersionedEpochStakesPair) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint64(vesp.Epoch, bin.LE); err != nil {
		return err
	}
	return vesp.Val.MarshalWithEncoder(encoder)
}

func (av *AcctVec) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint64(av.Id, bin.LE); err != nil {
		return err
	}
	return encoder.WriteUint64(av.FileSize, bin.LE)
}

func (sav *SlotAcctVecs) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint64(sav.Slot, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(uint64(len(sav.AcctVecs)), bin.LE); err != nil {
		return err
	}
	for i := range sav.AcctVecs {
		if err := sav.AcctVecs[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	return nil
}

func (bhs *BankHashStats) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint64(bhs.NumUpdatedAccts, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(bhs.NumRemovedAccts, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(bhs.NumLamportsStored, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(bhs.TotalDataLen, bin.LE); err != nil {
		return err
	}
	return encoder.WriteUint64(bhs.NumExecutableAccts, bin.LE)
}

func (bhi *BankHashInfo) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteBytes(bhi.Hash[:], false); err != nil {
		return err
	}
	if err := encoder.WriteBytes(bhi.SnapshotHash[:], false); err != nil {
		return err
	}
	return bhi.Stats.MarshalWithEncoder(encoder)
}

func (smp *SlotMapPair) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint64(smp.Slot, bin.LE); err != nil {
		return err
	}
	return encoder.WriteBytes(smp.Hash[:], false)
}

func (bisp *BankIncrementalSnapshotPersistence) MarshalWithEncoder(encoder *bin.Encoder) error {
	if err := encoder.WriteUint64(bisp.FullSlot, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteBytes(bisp.FullHash[:], false); err != nil {
		return err
	}
	if err := encoder.WriteUint64(bisp.FullCapitalization, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteBytes(bisp.IncrementalHash[:], false); err != nil {
		return err
	}
	return encoder.WriteUint64(bisp.IncrementalCapitalization, bin.LE)
}

func (adbf *AccountsDbFields) MarshalWithEncoder(encoder *bin.Encoder) error {
	slots := make([]uint64, 0, len(adbf.Storages))
	for s := range adbf.Storages {
		slots = append(slots, s)
	}
	sort.Slice(slots, func(i, j int) bool { return slots[i] < slots[j] })
	if err := encoder.WriteUint64(uint64(len(slots)), bin.LE); err != nil {
		return err
	}
	for _, s := range slots {
		sv := adbf.Storages[s]
		if sv.Slot == 0 {
			sv.Slot = s
		}
		if err := sv.MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(adbf.Version, bin.LE); err != nil {
		return err
	}
	if err := encoder.WriteUint64(adbf.Slot, bin.LE); err != nil {
		return err
	}
	if err := adbf.BankHashInfo.MarshalWithEncoder(encoder); err != nil {
		return err
	}
	if err := encoder.WriteUint64(uint64(len(adbf.HistoricalRoots)), bin.LE); err != nil {
		return err
	}
	for _, r := range adbf.HistoricalRoots {
		if err := encoder.WriteUint64(r, bin.LE); err != nil {
			return err
		}
	}
	if err := encoder.WriteUint64(uint64(len(adbf.HistoricalRootsWithHash)), bin.LE); err != nil {
		return err
	}
	for i := range adbf.HistoricalRootsWithHash {
		if err := adbf.HistoricalRootsWithHash[i].MarshalWithEncoder(encoder); err != nil {
			return err
		}
	}
	return nil
}
