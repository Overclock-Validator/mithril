package snapshotbuild

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"slices"
	"sort"

	"github.com/Overclock-Validator/mithril/pkg/base58"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/snapshot"
	"github.com/Overclock-Validator/mithril/pkg/state"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

// Chain holds the bank settings that stay the same for the life of a chain.
type Chain struct {
	EpochSchedule       sealevel.SysvarEpochSchedule
	FeeRate             sealevel.FeeRateGovernor
	GenesisCreationTime int64
	HardForks           []state.HardFork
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
	if s.ManifestBankSettings == nil {
		return c, errors.New("the state file has no genesis time")
	}
	c.GenesisCreationTime, c.HardForks = s.ManifestBankSettings.GenesisCreationTime, s.ManifestBankSettings.HardForks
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

// ticksPerSlot is fixed by every cluster's genesis.
const ticksPerSlot = 64

// buildManifest describes the bank at the end of bank.Context.Slot, for
// Mithril and for other validators. votes returns the vote accounts behind an
// epoch's stakes, or nil if this node does not have them. missing lists the
// epochs for which it did not: only Mithril can start from that snapshot.
//
// Some parts stay empty because no validator reads them any more: the list of
// account files, and the bank's own stakes and stake history, which are
// rebuilt from the accounts.
func buildManifest(chain Chain, bank Bank, votes func(epochstakes.Snapshot) epochstakes.VoteContents, base *baseSnapshot) (_ *snapshot.SnapshotManifest, missing []uint64, err error) {
	ctx := bank.Context
	fail := func(err error) (*snapshot.SnapshotManifest, []uint64, error) { return nil, nil, err }
	bankHash, err := base58.DecodeFromString(ctx.Bankhash)
	if err != nil {
		return fail(fmt.Errorf("bank hash: %w", err))
	}
	lattice, err := base64.StdEncoding.DecodeString(ctx.AcctsLtHash)
	if err != nil || len(lattice) != 2048 {
		return fail(fmt.Errorf("accounts hash of slot %d is %d bytes (%v)", ctx.Slot, len(lattice), err))
	}
	if ctx.TransactionCount == nil {
		return fail(fmt.Errorf("the transaction count at slot %d is not known", ctx.Slot))
	}
	hashes, err := blockhashQueue(ctx)
	if err != nil {
		return fail(err)
	}
	epochStakes, missing, err := epochStakesForManifest(chain, ctx.Slot, bank.EpochStakes, votes)
	if err != nil {
		return fail(err)
	}
	var parent state.SlotHashEntry
	var parentHash [32]byte
	if len(ctx.SlotHashes) > 0 {
		// Newest first. The entry for this slot is only added by the next one.
		parent = ctx.SlotHashes[0]
		if parentHash, err = base58.DecodeFromString(parent.Hash); err != nil {
			return fail(fmt.Errorf("parent bank hash: %w", err))
		}
	}

	epoch := chain.EpochSchedule.GetEpoch(ctx.Slot)
	feeRate := chain.FeeRate
	feeRate.LamportsPerSignature, feeRate.PrevLamportsPerSignature = ctx.LamportsPerSignature, ctx.PrevLamportsPerSig
	slotsPerYear := rewards.SlotsPerYearAt(&chain.EpochSchedule, ctx.SlotsPerYear, ctx.Slot, bank.Features)
	hardForks := make([]snapshot.SlotPair, len(chain.HardForks))
	for i, fork := range chain.HardForks {
		hardForks[i] = snapshot.SlotPair{Slot: fork.Slot, Val: fork.Count}
	}
	hash := new(lthash.LtHash).InitWithHash(lattice)
	m := &snapshot.SnapshotManifest{
		Bank: &snapshot.DeserializableVersionedBank{
			BlockhashQueue:      hashes,
			Hash:                bankHash,
			ParentHash:          parentHash,
			ParentSlot:          parent.Slot,
			TransactionCount:    *ctx.TransactionCount,
			TickHeight:          (ctx.Slot + 1) * ticksPerSlot,
			MaxTickHeight:       (ctx.Slot + 1) * ticksPerSlot,
			TicksPerSlot:        ticksPerSlot,
			NsPerSlot:           bin.Uint128{Lo: nanosPerSlot(slotsPerYear)},
			GenesisCreationTime: uint64(chain.GenesisCreationTime),
			HardForks:           hardForks,
			CollectorId:         bank.Leader,
			SignatureCount:      ctx.NumSignatures,
			Capitalization:      ctx.Capitalization,
			SlotsPerYear:        slotsPerYear,
			Slot:                ctx.Slot,
			Epoch:               epoch,
			BlockHeight:         ctx.BlockHeight,
			FeeCalculator:       sealevel.FeeCalculator{LamportsPerSignature: ctx.LamportsPerSignature},
			FeeRateGovernor:     feeRate,
			RentCollector:       snapshot.RentCollector{Epoch: epoch, EpochSchedule: chain.EpochSchedule, SlotsPerYear: slotsPerYear},
			EpochSchedule:       chain.EpochSchedule,
			Inflation: rewards.Inflation{
				Initial: ctx.InflationInitial, Terminal: ctx.InflationTerminal, Taper: ctx.InflationTaper,
				FoundationVal: ctx.InflationFoundation, FoundationTerm: ctx.InflationFoundationTerm,
			},
			Stakes:  snapshot.Stakes{Epoch: epoch},
			IsDelta: true,
			// HashesPerTick stays empty: Alpenglow has no proof of history.
		},
		AccountsDb: &snapshot.AccountsDbFields{
			Slot:         ctx.Slot,
			BankHashInfo: snapshot.BankHashInfo{Hash: bankHash, SnapshotHash: [32]byte(hash.Checksum())},
		},
		LamportsPerSignature: ctx.LamportsPerSignature,
		VersionedEpochStakes: epochStakes,
		LtHash:               hash,
	}
	if ctx.AlpenglowBlockID != "" {
		id, err := base58.DecodeFromString(ctx.AlpenglowBlockID)
		if err != nil {
			return fail(fmt.Errorf("block ID: %w", err))
		}
		if id != [32]byte{} {
			m.BlockId = &id
		}
	}
	if base != nil {
		baseHash, err := base58.DecodeFromString(base.Hash)
		if err != nil {
			return fail(fmt.Errorf("base snapshot hash: %w", err))
		}
		m.BankIncrementalSnapshotPersistence = &snapshot.BankIncrementalSnapshotPersistence{
			FullSlot:                  base.Slot,
			FullHash:                  solana.PublicKey(baseHash),
			FullCapitalization:        base.Capitalization,
			IncrementalHash:           solana.PublicKey(hash.Checksum()),
			IncrementalCapitalization: ctx.Capitalization,
		}
	}
	return m, missing, nil
}

// nanosPerSlot returns the slot time behind slotsPerYear, which Agave derives
// from it with the same year.
func nanosPerSlot(slotsPerYear float64) uint64 {
	return uint64(math.Round(365.242199 * 24 * 60 * 60 * 1e9 / slotsPerYear))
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

// olderEpochs is how many epochs before the current one a manifest describes.
// Rewards look back at most that far, and Agave writes as many.
const olderEpochs = 3

// epochStakesForManifest describes the stakes from a few epochs back to the
// last epoch whose leaders are known at slot. A validator refuses a manifest
// with a gap up to there, or with anything later.
func epochStakesForManifest(chain Chain, slot uint64, snaps []epochstakes.Snapshot, contents func(epochstakes.Snapshot) epochstakes.VoteContents) (out []snapshot.VersionedEpochStakesPair, missing []uint64, err error) {
	current, last := chain.EpochSchedule.GetEpoch(slot), chain.EpochSchedule.LeaderScheduleEpoch(slot)
	snaps = slices.Clone(snaps)
	sort.Slice(snaps, func(i, j int) bool { return snaps[i].Epoch < snaps[j].Epoch })
	next := current
	for _, es := range snaps {
		if es.Epoch+olderEpochs < current || es.Epoch > last {
			continue
		}
		if es.Epoch >= current {
			if es.Epoch != next {
				break
			}
			next++
		}
		data := contents(es)
		if data == nil {
			missing = append(missing, es.Epoch)
		}
		pair, err := epochForManifest(es, data)
		if err != nil {
			return nil, nil, err
		}
		out = append(out, pair)
	}
	if next != last+1 {
		return nil, nil, fmt.Errorf("the stakes of epoch %d are not loaded", next)
	}
	return out, missing, nil
}

func epochForManifest(es epochstakes.Snapshot, data epochstakes.VoteContents) (pair snapshot.VersionedEpochStakesPair, err error) {
	votes := make([]snapshot.VoteAccountsPair, 0, len(es.VoteAccounts))
	nodes := make(map[solana.PublicKey]*snapshot.NodeVoteAccounts)
	var voters []snapshot.PubkeyPair
	for _, key := range sortedKeys(es.VoteAccounts) {
		va, stake := es.VoteAccounts[key], es.Stakes[key]
		if va == nil || va.BlockRevenueCollector == nil || va.InflationRewardsCommissionBps == nil {
			// A guess here would give the restored node other rewards.
			return pair, fmt.Errorf("epoch %d: vote account %s has no recorded commission or fee collector", es.Epoch, key)
		}
		votes = append(votes, snapshot.VoteAccountsPair{Key: key, Stake: stake, Value: snapshot.VoteAccount{
			Lamports: va.Lamports, NodePubkey: va.NodePubkey, BlsPubkeyCompressed: va.BlsPubkeyCompressed,
			BlockRevenueCollector: va.BlockRevenueCollector, InflationRewardsCommissionBps: va.InflationRewardsCommissionBps,
			LastTimestampTs: va.LastTimestampTs, LastTimestampSlot: va.LastTimestampSlot,
			Owner: va.Owner, Executable: va.Executable, RentEpoch: va.RentEpoch, Data: data[key],
		}})
		// As Agave does, leave out accounts that cannot vote in this epoch.
		if stake == 0 {
			continue
		}
		if data != nil {
			voter, ok := authorizedVoter(data[key], es.Epoch)
			if !ok {
				continue
			}
			voters = append(voters, snapshot.PubkeyPair{Key: key, Val: voter})
		}
		node := nodes[va.NodePubkey]
		if node == nil {
			node = new(snapshot.NodeVoteAccounts)
			nodes[va.NodePubkey] = node
		}
		node.VoteAccounts = append(node.VoteAccounts, key)
		node.TotalStake += stake
	}
	pairs := make([]snapshot.NodeVoteAccountsPair, 0, len(nodes))
	for _, key := range sortedKeys(nodes) {
		pairs = append(pairs, snapshot.NodeVoteAccountsPair{Key: key, Val: *nodes[key]})
	}
	return snapshot.VersionedEpochStakesPair{Epoch: es.Epoch, Val: snapshot.VersionedEpochStakes{
		TotalStake:            es.TotalStake,
		Stakes:                snapshot.Stake{Epoch: es.Epoch - min(es.Epoch, 1), VoteAccounts: votes}, // the epoch they were taken in
		NodeIdToVoteAccounts:  pairs,
		EpochAuthorizedVoters: voters,
	}}, nil
}

func authorizedVoter(data []byte, epoch uint64) (solana.PublicKey, bool) {
	vote, err := sealevel.UnmarshalVersionedVoteState(data)
	if err != nil {
		return solana.PublicKey{}, false
	}
	var voters *sealevel.AuthorizedVoters
	switch vote.Type {
	case sealevel.VoteStateVersionV4:
		voters = &vote.V4.AuthorizedVoters
	case sealevel.VoteStateVersionCurrent:
		voters = &vote.Current.AuthorizedVoters
	case sealevel.VoteStateVersionV1_14_11:
		voters = &vote.V1_14_11.AuthorizedVoters
	default:
		return solana.PublicKey{}, false
	}
	voter, _, err := voters.GetOrCalculateAuthorizedVoterForEpoch(epoch)
	return voter, err == nil
}

// voteContents returns the vote accounts behind es: from the boundary that
// computed them if this run crossed it, and otherwise from the file kept in
// the AccountsDB at root. The stakes have some fields of every account, and a
// file that does not agree with them belongs to other stakes.
func voteContents(root string, es epochstakes.Snapshot) epochstakes.VoteContents {
	data := es.Contents()
	if data == nil {
		var err error
		if data, err = epochstakes.LoadVoteContents(root, es.Epoch); err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				mlog.Log.Warnf("snapshot: %v", err)
			}
			return nil
		}
	}
	for key, want := range es.VoteAccounts {
		vote, err := sealevel.UnmarshalVersionedVoteState(data[key])
		if err != nil || want == nil || !matches(vote, want) {
			mlog.Log.Warnf("snapshot: the recorded vote account %s does not match the stakes of epoch %d", key, es.Epoch)
			return nil
		}
	}
	return data
}

func matches(vote *sealevel.VoteStateVersions, want *epochstakes.VoteAccount) bool {
	bls, collector, commission := vote.BlsPubkeyCompressed(), vote.BlockRevenueCollector(), vote.InflationRewardsCommissionBps()
	return vote.NodePubkey() == want.NodePubkey &&
		(bls == nil) == (want.BlsPubkeyCompressed == nil) && (bls == nil || *bls == *want.BlsPubkeyCompressed) &&
		(want.BlockRevenueCollector == nil || collector == *want.BlockRevenueCollector) &&
		(want.InflationRewardsCommissionBps == nil || commission == *want.InflationRewardsCommissionBps)
}

func sortedKeys[V any](m map[solana.PublicKey]V) []solana.PublicKey {
	keys := make([]solana.PublicKey, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i][:], keys[j][:]) < 0 })
	return keys
}
