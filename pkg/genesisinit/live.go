package genesisinit

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/genesis"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/gagliardetto/solana-go"
)

// PromoteToLive hands a completed genesis store to live replay. It verifies the
// whole store as Open does, then replaces the slot-0 marker with a state that
// carries the replay seed a snapshot manifest would otherwise provide. Saving
// that state is the only change, so an interruption leaves one or the other.
func PromoteToLive(ctx context.Context, root, cluster string) (_ *state.MithrilState, retErr error) {
	db, metadata, err := Open(ctx, root)
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, db.Shutdown(context.Background())) }()
	g, _, err := genesis.ReadGenesisFromFile(filepath.Join(root, "genesis.bin"))
	if err != nil {
		return nil, err
	}
	config, err := genesis.ValidateProfile(ctx, g)
	if err != nil {
		return nil, err
	}
	if config.Profile != genesis.MainnetProfile {
		return nil, fmt.Errorf("genesis profile %q cannot run live: it predates the deployed Alpenglow feature; create the genesis with profile %q", config.Profile, genesis.MainnetProfile)
	}
	s, err := state.LoadState(root)
	if err != nil {
		return nil, err
	}
	s.StateSchemaVersion = state.GenesisLiveStateSchemaVersion
	s.Cluster = cluster
	if err := seedLiveState(s, metadata, config); err != nil {
		return nil, err
	}
	if err := s.ValidateGenesisLive(); err != nil {
		return nil, err
	}
	if err := saveEpochVotes(root, g, metadata); err != nil {
		return nil, err
	}
	if err := s.Save(root); err != nil {
		return nil, err
	}
	return s, nil
}

func seedLiveState(s *state.MithrilState, m *genesis.BankMetadata, config genesis.Config) error {
	s.ManifestParentBankhash = m.BankHash
	s.ManifestBlockHeight = m.BlockHeight
	s.ManifestAcctsLtHash = base64.StdEncoding.EncodeToString(m.AccountsLtHash)
	s.ManifestFeeRateGovernor = &state.ManifestFeeRateGovernorSeed{
		TargetLamportsPerSignature: m.Fees.TargetLamportsPerSig,
		TargetSignaturesPerSlot:    m.Fees.TargetSigsPerSlot,
		MinLamportsPerSignature:    m.Fees.MinLamportsPerSig,
		MaxLamportsPerSignature:    m.Fees.MaxLamportsPerSig,
		BurnPercent:                m.Fees.BurnPercent,
	}
	s.ManifestSignatureCount = m.SignatureCount
	s.ManifestLamportsPerSignature = m.LamportsPerSignature
	s.ManifestTransactionCount = m.TransactionCount
	// No blockhash has been evicted yet, so ManifestEvictedBlockhash stays empty.
	for _, h := range m.RecentBlockhashes {
		s.ManifestRecentBlockhashes = append(s.ManifestRecentBlockhashes, state.BlockhashEntry{Blockhash: h.Hash, LamportsPerSignature: h.LamportsPerSignature})
	}
	s.ManifestCapitalization = m.Capitalization
	s.ManifestSlotsPerYear = m.SlotsPerYear
	s.ManifestInflationInitial = m.Inflation.Initial
	s.ManifestInflationTerminal = m.Inflation.Terminal
	s.ManifestInflationTaper = m.Inflation.Taper
	s.ManifestInflationFoundation = m.Inflation.Foundation
	s.ManifestInflationFoundationTerm = m.Inflation.FoundationTerm
	s.ManifestEpochSchedule = &state.ManifestEpochScheduleSeed{
		SlotsPerEpoch:            m.EpochSchedule.SlotPerEpoch,
		LeaderScheduleSlotOffset: m.EpochSchedule.LeaderScheduleSlotOffset,
		Warmup:                   m.EpochSchedule.Warmup,
		FirstNormalEpoch:         m.EpochSchedule.FirstNormalEpoch,
		FirstNormalSlot:          m.EpochSchedule.FirstNormalSlot,
	}

	s.ManifestBankSettings = &state.ManifestBankSettings{GenesisCreationTime: m.CreationTime}

	validators := make(map[string]genesis.Validator, len(config.Validators))
	for _, v := range config.Validators {
		validators[v.VoteAccount] = v
	}
	s.ManifestEpochStakes = make(map[uint64]string, len(m.EpochStakes))
	for _, epoch := range m.EpochStakes {
		out := epochstakes.PersistedEpochStakes{
			Epoch:      epoch.Epoch,
			TotalStake: epoch.TotalStake,
			Stakes:     make(map[string]uint64, len(epoch.Votes)),
			VoteAccts:  make(map[string]*epochstakes.VoteAccountJSON, len(epoch.Votes)),
		}
		for _, vote := range epoch.Votes {
			v, ok := validators[vote.VoteAccount]
			if !ok {
				return fmt.Errorf("genesis epoch stakes name unknown vote account %s", vote.VoteAccount)
			}
			bls, err := hex.DecodeString(v.BLSPublicKey)
			if err != nil {
				return err
			}
			commission := v.InflationCommissionBPS
			out.Stakes[vote.VoteAccount] = vote.Stake
			out.VoteAccts[vote.VoteAccount] = &epochstakes.VoteAccountJSON{
				Lamports:                      vote.Lamports,
				NodePubkey:                    vote.Node,
				BlsPubkeyCompressed:           bls,
				BlockRevenueCollector:         v.BlockRevenueCollector,
				InflationRewardsCommissionBps: &commission,
				Owner:                         solana.PublicKey(addresses.VoteProgramAddr).String(),
			}
		}
		raw, err := json.Marshal(out)
		if err != nil {
			return err
		}
		s.ManifestEpochStakes[epoch.Epoch] = string(raw)
	}
	return nil
}

// saveEpochVotes records the vote accounts behind the first epochs' stakes,
// for the snapshots this node will make.
func saveEpochVotes(root string, g *genesis.Genesis, m *genesis.BankMetadata) error {
	data := make(map[solana.PublicKey][]byte)
	for _, account := range g.Accounts {
		if account.Owner == solana.VoteProgramID {
			data[account.Pubkey] = account.Data
		}
	}
	for _, epoch := range m.EpochStakes {
		votes := make(epochstakes.VoteContents, len(epoch.Votes))
		for _, vote := range epoch.Votes {
			key, err := solana.PublicKeyFromBase58(vote.VoteAccount)
			if err != nil {
				return err
			}
			votes[key] = data[key]
		}
		if err := epochstakes.SaveVoteContents(root, epoch.Epoch, votes); err != nil {
			return err
		}
	}
	return nil
}
