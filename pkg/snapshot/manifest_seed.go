package snapshot

import (
	"encoding/base64"
	"encoding/json"
	"sort"

	"github.com/Overclock-Validator/mithril/pkg/base58"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/state"
)

// PopulateManifestSeed copies manifest data to state file for replay context.
// Called ONCE after AccountsDB build completes, before writing state file.
// This eliminates the need to read the manifest at runtime.
// OnIncrementalManifestParsed, when set, fires the moment an incremental
// snapshot manifest is decoded — the earliest point current-epoch stakes
// exist during a snapshot bootstrap. The turbine prewarm hooks here to start
// collecting live shreds while the AccountsDB is still building.
var OnIncrementalManifestParsed func(m *SnapshotManifest)

// OnFullSnapshotManifestParsed fires as soon as the FULL snapshot manifest is
// decoded — in the incremental flow, minutes before the incremental manifest
// (the whole full-archive build sits between them). Its epoch stakes usually
// already cover the live tip's leader schedule, letting the turbine prewarm
// join that much earlier; every second of earlier collection is thousands of
// shreds repair never has to fetch one-per-round-trip. If the full is stale
// past its schedule horizon, the receiver just drops shreds as
// missing-leader until the incremental hook loads fresh stakes — no worse
// than not starting early at all.
var OnFullSnapshotManifestParsed func(m *SnapshotManifest)

func PopulateManifestSeed(s *state.MithrilState, m *SnapshotManifest) {
	// Block config
	s.ManifestParentSlot = m.Bank.Slot
	s.ManifestParentBankhash = base58.Encode(m.Bank.Hash[:])
	s.ManifestBlockHeight = m.Bank.BlockHeight

	// LtHash: use Hash() method, encode as base64
	if m.LtHash != nil {
		s.ManifestAcctsLtHash = base64.StdEncoding.EncodeToString(m.LtHash.Hash())
	}

	// Fee rate governor (static fields only)
	s.ManifestFeeRateGovernor = &state.ManifestFeeRateGovernorSeed{
		TargetLamportsPerSignature: m.Bank.FeeRateGovernor.TargetLamportsPerSignature,
		TargetSignaturesPerSlot:    m.Bank.FeeRateGovernor.TargetSignaturesPerSlot,
		MinLamportsPerSignature:    m.Bank.FeeRateGovernor.MinLamportsPerSignature,
		MaxLamportsPerSignature:    m.Bank.FeeRateGovernor.MaxLamportsPerSignature,
		BurnPercent:                m.Bank.FeeRateGovernor.BurnPercent,
	}

	// Signature/fee state
	s.ManifestSignatureCount = m.Bank.SignatureCount
	s.ManifestLamportsPerSignature = m.LamportsPerSignature

	// Blockhash context (sort by hash_index descending)
	ages := make([]HashAgePair, len(m.Bank.BlockhashQueue.HashAndAge))
	copy(ages, m.Bank.BlockhashQueue.HashAndAge)
	sort.Slice(ages, func(i, j int) bool {
		return ages[i].Val.HashIndex > ages[j].Val.HashIndex
	})

	// Store top 150 blockhashes
	numBlockhashes := min(150, len(ages))
	s.ManifestRecentBlockhashes = make([]state.BlockhashEntry, numBlockhashes)
	for i := 0; i < numBlockhashes; i++ {
		s.ManifestRecentBlockhashes[i] = state.BlockhashEntry{
			Blockhash:            base58.Encode(ages[i].Key[:]),
			LamportsPerSignature: ages[i].Val.FeeCalculator.LamportsPerSignature,
		}
	}

	// Guard: only access ages[150] if we have at least 151 entries
	if len(ages) > 150 {
		s.ManifestEvictedBlockhash = base58.Encode(ages[150].Key[:])
	}

	// ReplayCtx seed
	s.ManifestCapitalization = m.Bank.Capitalization
	s.ManifestSlotsPerYear = m.Bank.SlotsPerYear
	s.ManifestInflationInitial = m.Bank.Inflation.Initial
	s.ManifestInflationTerminal = m.Bank.Inflation.Terminal
	s.ManifestInflationTaper = m.Bank.Inflation.Taper
	s.ManifestInflationFoundation = m.Bank.Inflation.FoundationVal
	s.ManifestInflationFoundationTerm = m.Bank.Inflation.FoundationTerm
	s.ManifestEpochSchedule = &state.ManifestEpochScheduleSeed{
		SlotsPerEpoch:            m.Bank.EpochSchedule.SlotsPerEpoch,
		LeaderScheduleSlotOffset: m.Bank.EpochSchedule.LeaderScheduleSlotOffset,
		Warmup:                   m.Bank.EpochSchedule.Warmup,
		FirstNormalEpoch:         m.Bank.EpochSchedule.FirstNormalEpoch,
		FirstNormalSlot:          m.Bank.EpochSchedule.FirstNormalSlot,
	}

	// Epoch account hash (base64 for consistency with LtHash)
	if m.EpochAccountHash != [32]byte{} {
		s.ManifestEpochAcctsHash = base64.StdEncoding.EncodeToString(m.EpochAccountHash[:])
	}

	settings := &state.ManifestBankSettings{GenesisCreationTime: int64(m.Bank.GenesisCreationTime)}
	for _, fork := range m.Bank.HardForks {
		settings.HardForks = append(settings.HardForks, state.HardFork{Slot: fork.Slot, Count: fork.Val})
	}
	s.ManifestBankSettings = settings

	// Transaction count at snapshot
	s.ManifestTransactionCount = m.Bank.TransactionCount

	// Epoch stakes: convert VersionedEpochStakes to PersistedEpochStakes format
	// This stores ONLY vote-account aggregates, NOT full stake account data
	s.ManifestEpochStakes = convertVersionedEpochStakesToPersisted(m.VersionedEpochStakes)
}

// SaveEpochVotes records the vote accounts behind m's epoch stakes in the
// AccountsDB at root, for the snapshots this node will make. It replaces what
// an earlier store left there.
func SaveEpochVotes(root string, m *SnapshotManifest) error {
	if err := epochstakes.RemoveVoteContents(root); err != nil {
		return err
	}
	for _, epoch := range m.VersionedEpochStakes {
		votes := make(epochstakes.VoteContents, len(epoch.Val.Stakes.VoteAccounts))
		for _, account := range epoch.Val.Stakes.VoteAccounts {
			votes[account.Key] = account.Value.Data
		}
		if err := epochstakes.SaveVoteContents(root, epoch.Epoch, votes); err != nil {
			return err
		}
	}
	return nil
}

func convertVersionedEpochStakesToPersisted(stakes []VersionedEpochStakesPair) map[uint64]string {
	result := make(map[uint64]string, len(stakes))

	for _, epochStake := range stakes {
		// Build PersistedEpochStakes from manifest data
		persisted := epochstakes.PersistedEpochStakes{
			Epoch:      epochStake.Epoch,
			TotalStake: epochStake.Val.TotalStake,
			Stakes:     make(map[string]uint64),
			VoteAccts:  make(map[string]*epochstakes.VoteAccountJSON),
		}

		// Extract vote accounts from Stakes.VoteAccounts (aggregated data)
		for _, va := range epochStake.Val.Stakes.VoteAccounts {
			pkStr := base58.Encode(va.Key[:])
			persisted.Stakes[pkStr] = va.Stake
			var bls []byte
			if va.Value.BlsPubkeyCompressed != nil {
				bls = append([]byte(nil), va.Value.BlsPubkeyCompressed[:]...)
			}
			var collector string
			if va.Value.BlockRevenueCollector != nil {
				collector = va.Value.BlockRevenueCollector.String()
			}
			persisted.VoteAccts[pkStr] = &epochstakes.VoteAccountJSON{
				BlockRevenueCollector:         collector,
				InflationRewardsCommissionBps: va.Value.InflationRewardsCommissionBps,
				Lamports:                      va.Value.Lamports,
				NodePubkey:                    base58.Encode(va.Value.NodePubkey[:]),
				BlsPubkeyCompressed:           bls,
				LastTimestampTs:               va.Value.LastTimestampTs,
				LastTimestampSlot:             va.Value.LastTimestampSlot,
				Owner:                         base58.Encode(va.Value.Owner[:]),
				Executable:                    va.Value.Executable,
				RentEpoch:                     va.Value.RentEpoch,
			}
		}

		data, err := json.Marshal(persisted)
		if err != nil {
			continue
		}
		result[epochStake.Epoch] = string(data)
	}
	return result
}
