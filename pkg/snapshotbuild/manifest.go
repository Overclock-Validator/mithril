package snapshotbuild

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"sort"

	"github.com/Overclock-Validator/mithril/pkg/base58"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/snapshot"
	"github.com/Overclock-Validator/mithril/pkg/state"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

// Chain holds the bank settings that stay the same for the life of a chain.
type Chain struct {
	EpochSchedule sealevel.SysvarEpochSchedule
	FeeRate       sealevel.FeeRateGovernor
}

// ChainFromState reads the settings this node itself started from.
func ChainFromState(s *state.MithrilState) (Chain, error) {
	var c Chain
	if s == nil || s.ManifestEpochSchedule == nil || s.ManifestEpochSchedule.SlotsPerEpoch == 0 {
		return c, errors.New("the state file has no epoch schedule")
	}
	if s.ManifestFeeRateGovernor == nil {
		return c, errors.New("the state file has no fee settings")
	}
	e, f := s.ManifestEpochSchedule, s.ManifestFeeRateGovernor
	c.EpochSchedule = sealevel.SysvarEpochSchedule{
		SlotsPerEpoch: e.SlotsPerEpoch, LeaderScheduleSlotOffset: e.LeaderScheduleSlotOffset, Warmup: e.Warmup,
		FirstNormalEpoch: e.FirstNormalEpoch, FirstNormalSlot: e.FirstNormalSlot,
	}
	c.FeeRate = sealevel.FeeRateGovernor{
		TargetLamportsPerSignature: f.TargetLamportsPerSignature, TargetSignaturesPerSlot: f.TargetSignaturesPerSlot,
		MinLamportsPerSignature: f.MinLamportsPerSignature, MaxLamportsPerSignature: f.MaxLamportsPerSignature, BurnPercent: f.BurnPercent,
	}
	return c, nil
}

// buildManifest describes the bank at the end of ctx.Slot. It fills in
// everything snapshot.PopulateManifestSeed reads. Stake delegations and the
// list of account files are left empty: Mithril finds both in the account
// files, while an Agave validator needs them here and so cannot start from
// this archive.
func buildManifest(chain Chain, ctx *state.ResumeContext, stakes []epochstakes.Snapshot, base *baseSnapshot) (*snapshot.SnapshotManifest, error) {
	bankHash, err := base58.DecodeFromString(ctx.Bankhash)
	if err != nil {
		return nil, fmt.Errorf("bank hash: %w", err)
	}
	lattice, err := base64.StdEncoding.DecodeString(ctx.AcctsLtHash)
	if err != nil || len(lattice) != 2048 {
		return nil, fmt.Errorf("accounts hash of slot %d is %d bytes (%v)", ctx.Slot, len(lattice), err)
	}
	if ctx.TransactionCount == nil {
		return nil, fmt.Errorf("the transaction count at slot %d is not known", ctx.Slot)
	}
	hashes, err := blockhashQueue(ctx)
	if err != nil {
		return nil, err
	}
	epochStakes, err := epochStakesForManifest(stakes)
	if err != nil {
		return nil, err
	}
	var parent state.SlotHashEntry
	var parentHash [32]byte
	if len(ctx.SlotHashes) > 0 {
		// Newest first. The entry for this slot is only added by the next one.
		parent = ctx.SlotHashes[0]
		if parentHash, err = base58.DecodeFromString(parent.Hash); err != nil {
			return nil, fmt.Errorf("parent bank hash: %w", err)
		}
	}

	epoch := chain.EpochSchedule.GetEpoch(ctx.Slot)
	feeRate := chain.FeeRate
	feeRate.LamportsPerSignature, feeRate.PrevLamportsPerSignature = ctx.LamportsPerSignature, ctx.PrevLamportsPerSig
	const ticksPerSlot = 64
	hash := new(lthash.LtHash).InitWithHash(lattice)
	m := &snapshot.SnapshotManifest{
		Bank: &snapshot.DeserializableVersionedBank{
			BlockhashQueue:   hashes,
			Hash:             bankHash,
			ParentHash:       parentHash,
			ParentSlot:       parent.Slot,
			TransactionCount: *ctx.TransactionCount,
			TickHeight:       (ctx.Slot + 1) * ticksPerSlot,
			MaxTickHeight:    (ctx.Slot + 1) * ticksPerSlot,
			TicksPerSlot:     ticksPerSlot,
			NsPerSlot:        bin.Uint128{Lo: 400_000_000},
			SignatureCount:   ctx.NumSignatures,
			Capitalization:   ctx.Capitalization,
			SlotsPerYear:     ctx.SlotsPerYear,
			Slot:             ctx.Slot,
			Epoch:            epoch,
			BlockHeight:      ctx.BlockHeight,
			FeeCalculator:    sealevel.FeeCalculator{LamportsPerSignature: ctx.LamportsPerSignature},
			FeeRateGovernor:  feeRate,
			RentCollector:    snapshot.RentCollector{Epoch: epoch, EpochSchedule: chain.EpochSchedule, SlotsPerYear: ctx.SlotsPerYear},
			EpochSchedule:    chain.EpochSchedule,
			Inflation: rewards.Inflation{
				Initial: ctx.InflationInitial, Terminal: ctx.InflationTerminal, Taper: ctx.InflationTaper,
				FoundationVal: ctx.InflationFoundation, FoundationTerm: ctx.InflationFoundationTerm,
			},
			Stakes:  snapshot.Stakes{Epoch: epoch},
			IsDelta: true,
		},
		AccountsDb: &snapshot.AccountsDbFields{
			Slot:         ctx.Slot,
			BankHashInfo: snapshot.BankHashInfo{Hash: bankHash, SnapshotHash: [32]byte(hash.Checksum())},
		},
		LamportsPerSignature: ctx.LamportsPerSignature,
		VersionedEpochStakes: epochStakes,
		LtHash:               hash,
	}
	if base != nil {
		baseHash, err := base58.DecodeFromString(base.Hash)
		if err != nil {
			return nil, fmt.Errorf("base snapshot hash: %w", err)
		}
		m.BankIncrementalSnapshotPersistence = &snapshot.BankIncrementalSnapshotPersistence{
			FullSlot:                  base.Slot,
			FullHash:                  solana.PublicKey(baseHash),
			FullCapitalization:        base.Capitalization,
			IncrementalHash:           solana.PublicKey(hash.Checksum()),
			IncrementalCapitalization: ctx.Capitalization,
		}
	}
	return m, nil
}

// blockhashQueue rebuilds the queue whose newest 150 entries, and the one just
// before them, are what a restored node reads back.
func blockhashQueue(ctx *state.ResumeContext) (snapshot.BlockHashVec, error) {
	n := uint64(len(ctx.RecentBlockhashes))
	queue := snapshot.BlockHashVec{LastHashIndex: n, MaxAge: 300}
	add := func(hash string, fee, index uint64) error {
		key, err := base58.DecodeFromString(hash)
		if err != nil {
			return fmt.Errorf("recent blockhash %d: %w", index, err)
		}
		if queue.LastHash == nil {
			queue.LastHash = &key
		}
		queue.HashAndAge = append(queue.HashAndAge, snapshot.HashAgePair{
			Key: key, Val: snapshot.HashAge{FeeCalculator: sealevel.FeeCalculator{LamportsPerSignature: fee}, HashIndex: index},
		})
		return nil
	}
	for i, entry := range ctx.RecentBlockhashes { // newest first
		if err := add(entry.Blockhash, entry.LamportsPerSignature, n-uint64(i)); err != nil {
			return queue, err
		}
	}
	return queue, add(ctx.EvictedBlockhash, ctx.LamportsPerSignature, 0)
}

// hasEvictedBlockhash reports whether the chain is long enough (151 blocks) to
// have dropped a blockhash. Restore needs that hash, and refuses a snapshot
// without one.
func hasEvictedBlockhash(ctx *state.ResumeContext) bool {
	if ctx.EvictedBlockhash == "" {
		return false
	}
	hash, err := base58.DecodeFromString(ctx.EvictedBlockhash)
	return err == nil && hash != [32]byte{}
}

func epochStakesForManifest(snaps []epochstakes.Snapshot) ([]snapshot.VersionedEpochStakesPair, error) {
	if len(snaps) == 0 {
		return nil, errors.New("no epoch stakes are loaded")
	}
	snaps = slices.Clone(snaps)
	sort.Slice(snaps, func(i, j int) bool { return snaps[i].Epoch < snaps[j].Epoch })
	out := make([]snapshot.VersionedEpochStakesPair, 0, len(snaps))
	for _, es := range snaps {
		votes := make([]snapshot.VoteAccountsPair, 0, len(es.VoteAccounts))
		nodes := make(map[solana.PublicKey]*snapshot.NodeVoteAccounts)
		for _, key := range sortedKeys(es.VoteAccounts) {
			va := es.VoteAccounts[key]
			if va == nil || va.BlockRevenueCollector == nil || va.InflationRewardsCommissionBps == nil {
				// A guess here would give the restored node other rewards.
				return nil, fmt.Errorf("epoch %d: vote account %s has no recorded commission or fee collector", es.Epoch, key)
			}
			stake := es.Stakes[key]
			node := nodes[va.NodePubkey]
			if node == nil {
				node = new(snapshot.NodeVoteAccounts)
				nodes[va.NodePubkey] = node
			}
			node.VoteAccounts = append(node.VoteAccounts, key)
			node.TotalStake += stake
			votes = append(votes, snapshot.VoteAccountsPair{Key: key, Stake: stake, Value: snapshot.VoteAccount{
				Lamports: va.Lamports, NodePubkey: va.NodePubkey, BlsPubkeyCompressed: va.BlsPubkeyCompressed,
				BlockRevenueCollector: va.BlockRevenueCollector, InflationRewardsCommissionBps: va.InflationRewardsCommissionBps,
				LastTimestampTs: va.LastTimestampTs, LastTimestampSlot: va.LastTimestampSlot,
				Owner: va.Owner, Executable: va.Executable, RentEpoch: va.RentEpoch,
			}})
		}
		pairs := make([]snapshot.NodeVoteAccountsPair, 0, len(nodes))
		for _, key := range sortedKeys(nodes) {
			pairs = append(pairs, snapshot.NodeVoteAccountsPair{Key: key, Val: *nodes[key]})
		}
		out = append(out, snapshot.VersionedEpochStakesPair{Epoch: es.Epoch, Val: snapshot.VersionedEpochStakes{
			TotalStake:           es.TotalStake,
			Stakes:               snapshot.Stake{Epoch: es.Epoch, VoteAccounts: votes},
			NodeIdToVoteAccounts: pairs,
		}})
	}
	return out, nil
}

func sortedKeys[V any](m map[solana.PublicKey]V) []solana.PublicKey {
	keys := make([]solana.PublicKey, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i][:], keys[j][:]) < 0 })
	return keys
}
