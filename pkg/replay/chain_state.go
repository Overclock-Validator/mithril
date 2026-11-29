package replay

import (
	"sync"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

// ChainTipSnapshot carries replay chain metadata for local block production.
type ChainTipSnapshot struct {
	Generation                    uint64
	Slot                          uint64
	Bankhash                      solana.Hash
	AlpenglowBlockID              solana.Hash
	HasAlpenglowBlockID           bool
	AlpenglowChainedMerkleRoot    solana.Hash
	HasAlpenglowChainedMerkleRoot bool
	AcctsLtHash                   *lthash.LtHash
	Features                      *features.Features
	TransactionStatuses           *TransactionStatusView
	PrevNumSigs                   uint64
	PrevFeeGovernor               *sealevel.FeeRateGovernor
	LastEntryHash                 solana.Hash
	LastBlockhash                 solana.Hash
	BlockHeight                   uint64
	LatestEvictedBlockhash        [32]byte
	EpochRewardPlan               *rewards.PartitionedRewardPlan
	EpochRewardsActive            bool
	BankSysvars                   *sealevel.BankSysvars
	EpochStakes                   map[solana.PublicKey]uint64 // immutable for the published epoch
	TotalEpochStake               uint64
	NanosecondClockAccount        *accounts.Account
	HasNanosecondClockAccount     bool
	UnrootedRead                  sealevel.AccountReader
	AccountVersion                uint64
	UnrootedVersion               uint64
	AccountVersionsReady          bool
}

// ChainTipBankMetadata contains replay-bank scalars that are not carried by
// SlotCtx but must be published in the same generation as its account state.
type ChainTipBankMetadata struct {
	EpochRewardPlan *rewards.PartitionedRewardPlan
	BlockHeight     uint64
}

// ChainTipIdentity is the Alpenglow identity committed by the same replay
// transition as the parent bank, accounts view, and transaction-status view.
// A producer must never recover these fields from process-wide maps after it
// has selected a ChainTipSnapshot: those maps may already describe another
// fork generation.
type ChainTipIdentity struct {
	AlpenglowBlockID              solana.Hash
	HasAlpenglowBlockID           bool
	AlpenglowChainedMerkleRoot    solana.Hash
	HasAlpenglowChainedMerkleRoot bool
}

var (
	chainTipMu                            sync.RWMutex
	chainTipGeneration                    uint64
	chainTipSlot                          uint64
	chainTipBankhash                      solana.Hash
	chainTipAlpenglowBlockID              solana.Hash
	chainTipHasAlpenglowBlockID           bool
	chainTipAlpenglowChainedMerkleRoot    solana.Hash
	chainTipHasAlpenglowChainedMerkleRoot bool
	chainTipAcctsLtHash                   *lthash.LtHash
	chainTipFeatures                      *features.Features
	chainTipTransactionStatuses           *TransactionStatusView
	chainTipPrevNumSigs                   uint64
	chainTipLastEntryHash                 solana.Hash
	chainTipLastBlockhash                 solana.Hash
	chainTipBlockHeight                   uint64
	chainTipLatestEvictedBlockhash        [32]byte
	chainTipEpochRewardPlan               *rewards.PartitionedRewardPlan
	chainTipEpochRewardsActive            bool
	chainTipBankSysvars                   *sealevel.BankSysvars
	chainTipEpochStakes                   map[solana.PublicKey]uint64
	chainTipTotalEpochStake               uint64
	chainTipNanosecondClockAccount        *accounts.Account
	chainTipHasNanosecondClockAccount     bool
	chainTipPrevFeeGovernor               *sealevel.FeeRateGovernor
	chainTipUnrootedRead                  sealevel.AccountReader
	chainTipAccountVersion                uint64
	chainTipUnrootedVersion               uint64
	chainTipAccountVersionsReady          bool
)

// InitChainTip seeds blockprod parent context before the first ProcessBlock.
func InitChainTip(acctsLtHash *lthash.LtHash, f *features.Features, prevNumSigs uint64, lastEntryHash solana.Hash, statusViews ...*TransactionStatusView) {
	chainTipMu.Lock()
	defer chainTipMu.Unlock()
	clearChainTipParentLocked()
	chainTipFeatures = nil
	if acctsLtHash != nil {
		chainTipAcctsLtHash = acctsLtHash.Clone()
	}
	if f != nil {
		chainTipFeatures = f.Clone()
	}
	chainTipPrevNumSigs = prevNumSigs
	if lastEntryHash != (solana.Hash{}) {
		chainTipLastEntryHash = lastEntryHash
		chainTipLastBlockhash = lastEntryHash
	}
	if len(statusViews) > 0 {
		chainTipTransactionStatuses = statusViews[0]
	}
}

// clearChainTipParentLocked invalidates producer readiness while keeping the
// last accepted feature set available to independent TPU admission readers.
// Caller holds chainTipMu exclusively.
func clearChainTipParentLocked() {
	chainTipGeneration++
	chainTipSlot = 0
	chainTipBankhash = solana.Hash{}
	chainTipAlpenglowBlockID = solana.Hash{}
	chainTipHasAlpenglowBlockID = false
	chainTipAlpenglowChainedMerkleRoot = solana.Hash{}
	chainTipHasAlpenglowChainedMerkleRoot = false
	chainTipAcctsLtHash = nil
	chainTipTransactionStatuses = nil
	chainTipPrevNumSigs = 0
	chainTipLastEntryHash = solana.Hash{}
	chainTipLastBlockhash = solana.Hash{}
	chainTipBlockHeight = 0
	chainTipLatestEvictedBlockhash = [32]byte{}
	chainTipEpochRewardsActive = false
	chainTipEpochRewardPlan = nil
	chainTipBankSysvars = nil
	chainTipEpochStakes = nil
	chainTipTotalEpochStake = 0
	chainTipNanosecondClockAccount = nil
	chainTipHasNanosecondClockAccount = false
	chainTipPrevFeeGovernor = nil
	chainTipUnrootedRead = nil
	chainTipAccountVersion = 0
	chainTipUnrootedVersion = 0
	chainTipAccountVersionsReady = false
}

// ResetChainTip invalidates producer parent state while replay is rewinding or
// restarting. The next successfully replayed block installs a fresh snapshot.
func ResetChainTip() {
	InitChainTip(nil, nil, 0, solana.Hash{})
	// Generation invalidation joins any footer publication lease. Clear its
	// local handoff only afterward, so an old publisher cannot register late.
	ResetLocalLeaderCommits()
}

// InvalidateChainTipForReplay closes production on the old parent before replay
// changes any shared account/cache state for its accepted child. Keep local
// commits: this child may be the producer's already-frozen bank awaiting adopt.
// The next completed bank publishes a fresh generation through UpdateChainTip.
// TPU admission continues using the last accepted features during execution;
// clearing them temporarily would reject enabled transaction versions each slot.
func InvalidateChainTipForReplay() {
	chainTipMu.Lock()
	defer chainTipMu.Unlock()
	clearChainTipParentLocked()
}

// AcquireChainTipGeneration serializes the producer's final network publication
// against replay replacing or invalidating its parent generation. The release
// must run before handing the block to replay: that handoff can block while
// replay itself is waiting to invalidate the parent. Do not call another chain
// tip reader while holding the lease (RWMutex readers are not reentrant).
func AcquireChainTipGeneration(generation uint64) (release func(), ok bool) {
	chainTipMu.RLock()
	if generation == 0 || generation != chainTipGeneration {
		chainTipMu.RUnlock()
		return nil, false
	}
	return chainTipMu.RUnlock, true
}

// UpdateChainTipFromSlotCtx refreshes blockprod parent context from replay progress.
func UpdateChainTipFromSlotCtx(slotCtx *sealevel.SlotCtx, f *features.Features, statuses *TransactionStatusView, identity ChainTipIdentity, readers ...sealevel.AccountReader) {
	UpdateChainTipFromSlotCtxWithBankMetadata(slotCtx, f, statuses, identity, ChainTipBankMetadata{}, readers...)
}

// UpdateChainTipFromSlotCtxWithBankMetadata atomically publishes a complete
// replay-parent generation for block production.
func UpdateChainTipFromSlotCtxWithBankMetadata(slotCtx *sealevel.SlotCtx, f *features.Features, statuses *TransactionStatusView, identity ChainTipIdentity, metadata ChainTipBankMetadata, readers ...sealevel.AccountReader) {
	if slotCtx == nil {
		return
	}
	chainTipMu.Lock()
	defer chainTipMu.Unlock()
	chainTipGeneration++
	chainTipSlot = slotCtx.Slot
	chainTipBankhash = solana.Hash{}
	if len(slotCtx.FinalBankhash) == 32 {
		chainTipBankhash = solana.HashFromBytes(slotCtx.FinalBankhash)
	}
	chainTipAlpenglowBlockID = identity.AlpenglowBlockID
	chainTipHasAlpenglowBlockID = identity.HasAlpenglowBlockID
	chainTipAlpenglowChainedMerkleRoot = identity.AlpenglowChainedMerkleRoot
	chainTipHasAlpenglowChainedMerkleRoot = identity.HasAlpenglowChainedMerkleRoot
	chainTipUnrootedRead = nil
	chainTipAcctsLtHash = nil
	chainTipFeatures = nil
	chainTipLastEntryHash = solana.Hash{}
	chainTipLastBlockhash = solana.Hash{}
	chainTipBlockHeight = metadata.BlockHeight
	chainTipEpochRewardPlan = metadata.EpochRewardPlan
	chainTipLatestEvictedBlockhash = slotCtx.LatestEvictedBlockhash
	chainTipBankSysvars = slotCtx.BankSysvars()
	// VoteAccts is bank-owned epoch stake state. Replay replaces the map when
	// entering a new epoch and execution never mutates it, so sharing the
	// immutable map avoids copying the full validator set on every slot.
	chainTipEpochStakes = slotCtx.VoteAccts
	chainTipTotalEpochStake = slotCtx.TotalEpochStake
	chainTipNanosecondClockAccount = nil
	chainTipHasNanosecondClockAccount = false
	chainTipPrevFeeGovernor = nil
	if len(readers) > 0 {
		chainTipUnrootedRead = readers[0]
	} else if slotCtx.UnrootedRead != nil {
		chainTipUnrootedRead = slotCtx.UnrootedRead
	}
	// Bind account versions while replay still owns this completed bank.
	// Sampling the reader's current revision only when an RPC starts would
	// accept unpublished same-slot fork replacements with the old parameters.
	chainTipAccountVersionsReady = false
	chainTipAccountVersion, chainTipUnrootedVersion = 0, 0
	if slotCtx.AccountsDb != nil {
		chainTipAccountVersion, chainTipAccountVersionsReady = slotCtx.AccountsDb.CommittedAccountVersion()
		if chainTipUnrootedRead != nil {
			if reader, ok := chainTipUnrootedRead.(interface{ AccountReadVersion() uint64 }); ok {
				chainTipUnrootedVersion = reader.AccountReadVersion()
			} else {
				chainTipAccountVersionsReady = false
			}
		}
	}
	if slotCtx.AcctsLtHash != nil {
		chainTipAcctsLtHash = slotCtx.AcctsLtHash.Clone()
	}
	if f != nil {
		chainTipFeatures = f.Clone()
	}
	// TransactionStatusView is immutable after publication. Retain this exact
	// parent-lineage view so a concurrently opened producer bank is insulated
	// from subsequent replay commits or fork unwinds.
	chainTipTransactionStatuses = statuses
	chainTipPrevNumSigs = slotCtx.NumSignatures
	if slotCtx.Blockhash != ([32]byte{}) {
		chainTipLastEntryHash = solana.Hash(slotCtx.Blockhash)
		chainTipLastBlockhash = solana.Hash(slotCtx.Blockhash)
	}
	if slotCtx.Accounts != nil {
		if nanoClock, err := slotCtx.GetAccount(NanosecondClockAccountAddr()); err == nil && nanoClock != nil && nanoClock.Lamports > 0 {
			chainTipNanosecondClockAccount = nanoClock.Clone()
			chainTipHasNanosecondClockAccount = true
		}
	}
	if chainTipBankSysvars != nil {
		if rewards, ok := chainTipBankSysvars.EpochRewards(); ok {
			chainTipEpochRewardsActive = rewards.Active
		} else {
			chainTipEpochRewardsActive = false
		}
	} else {
		chainTipEpochRewardsActive = false
	}
	// Carry the parent slot's fully-populated (derived) fee rate governor so the
	// next leader block derives the correct lamports_per_signature for the head
	// RecentBlockhashes entry. A partial governor with zeroed Target* fields would
	// derive lamports_per_signature=0 and diverge from Agave's bank hash.
	if slotCtx.FeeRateGovernor != nil {
		gov := *slotCtx.FeeRateGovernor
		chainTipPrevFeeGovernor = &gov
	}
}

// ChainTipParentContext returns a snapshot of replay chain metadata for leader forging.
func ChainTipParentContext() ChainTipSnapshot {
	chainTipMu.RLock()
	defer chainTipMu.RUnlock()
	ctx := ChainTipSnapshot{
		Generation:                    chainTipGeneration,
		Slot:                          chainTipSlot,
		Bankhash:                      chainTipBankhash,
		AlpenglowBlockID:              chainTipAlpenglowBlockID,
		HasAlpenglowBlockID:           chainTipHasAlpenglowBlockID,
		AlpenglowChainedMerkleRoot:    chainTipAlpenglowChainedMerkleRoot,
		HasAlpenglowChainedMerkleRoot: chainTipHasAlpenglowChainedMerkleRoot,
		PrevNumSigs:                   chainTipPrevNumSigs,
		LastEntryHash:                 chainTipLastEntryHash,
		LastBlockhash:                 chainTipLastBlockhash,
		BlockHeight:                   chainTipBlockHeight,
		LatestEvictedBlockhash:        chainTipLatestEvictedBlockhash,
		EpochRewardsActive:            chainTipEpochRewardsActive,
		EpochRewardPlan:               chainTipEpochRewardPlan,
		BankSysvars:                   chainTipBankSysvars,
		EpochStakes:                   chainTipEpochStakes,
		TotalEpochStake:               chainTipTotalEpochStake,
		HasNanosecondClockAccount:     chainTipHasNanosecondClockAccount,
		UnrootedRead:                  chainTipUnrootedRead,
		TransactionStatuses:           chainTipTransactionStatuses,
		AccountVersion:                chainTipAccountVersion,
		UnrootedVersion:               chainTipUnrootedVersion,
		AccountVersionsReady:          chainTipAccountVersionsReady,
	}
	if chainTipAcctsLtHash != nil {
		ctx.AcctsLtHash = chainTipAcctsLtHash.Clone()
	}
	if chainTipFeatures != nil {
		ctx.Features = chainTipFeatures.Clone()
	}
	if chainTipPrevFeeGovernor != nil {
		gov := *chainTipPrevFeeGovernor
		ctx.PrevFeeGovernor = &gov
	}
	if chainTipNanosecondClockAccount != nil {
		ctx.NanosecondClockAccount = chainTipNanosecondClockAccount.Clone()
	}
	return ctx
}

// ChainTipBankSysvars returns the immutable sysvar snapshot published with the
// current replay tip, without cloning unrelated leader construction state.
func ChainTipBankSysvars() *sealevel.BankSysvars {
	chainTipMu.RLock()
	defer chainTipMu.RUnlock()
	return chainTipBankSysvars
}

// refreshChainTipAccountVersionsAfterFold is called by replay after applying a
// successful forward fold, before another fold is queued. Moving a prefix from
// the tail to disk changes both storage versions, but not the surviving tip.
func refreshChainTipAccountVersionsAfterFold(completed *sealevel.SlotCtx, tail *unrootedTail, through uint64) {
	if completed == nil || completed.AccountsDb == nil || tail == nil || tail.rootContext == nil || tail.rootContext.Slot != through || completed.Slot <= through {
		return
	}
	db, sysvars := completed.AccountsDb, completed.BankSysvars()
	if tail.durable != db || sysvars == nil || tail.bankSysvars[completed.Slot] != sysvars {
		return
	}
	chainTipMu.Lock()
	defer chainTipMu.Unlock()
	if chainTipUnrootedRead != tail || !chainTipMatchesCompletedLocked(completed, sysvars) {
		return
	}
	version, stable := db.CommittedAccountVersion()
	if !stable || db.DurableThrough() != through || db.CommittedAccountSlot() != through {
		return
	}
	revision := tail.AccountReadVersion()
	if latest, stable := db.CommittedAccountVersion(); !stable || latest != version {
		return
	}
	chainTipAccountVersion, chainTipUnrootedVersion = version, revision
	chainTipAccountVersionsReady = true
}

func chainTipMatchesCompletedLocked(completed *sealevel.SlotCtx, sysvars *sealevel.BankSysvars) bool {
	return chainTipSlot == completed.Slot && chainTipBankSysvars == sysvars && chainTipLastBlockhash == solana.Hash(completed.Blockhash)
}

// rpcExecutionBankContext retains only execution parameters from the completed
// bank. Accounts, producer state and transaction-status lineage are not retained.
func rpcExecutionBankContext(completed *sealevel.SlotCtx) *ChainTipSnapshot {
	if completed == nil {
		return nil
	}
	sysvars := completed.BankSysvars()
	if sysvars == nil {
		return nil
	}
	chainTipMu.RLock()
	defer chainTipMu.RUnlock()
	if !chainTipMatchesCompletedLocked(completed, sysvars) {
		return nil
	}
	// These parameter objects are immutable after chain-tip publication; later
	// banks replace them. The RPC factory copies writable features and fees.
	return &ChainTipSnapshot{
		Generation: chainTipGeneration, Slot: chainTipSlot, Bankhash: chainTipBankhash,
		Features: chainTipFeatures, PrevFeeGovernor: chainTipPrevFeeGovernor,
		LastBlockhash: chainTipLastBlockhash, BlockHeight: chainTipBlockHeight,
		LatestEvictedBlockhash: chainTipLatestEvictedBlockhash, BankSysvars: chainTipBankSysvars,
		EpochStakes: chainTipEpochStakes, TotalEpochStake: chainTipTotalEpochStake,
	}
}

// ChainTipFeatureActive reports the current replay tip's feature state without
// cloning the full producer context. It is intended for hot admission paths,
// such as TPU sigverify, that must follow bank feature activation even outside
// this validator's leader windows.
func ChainTipFeatureActive(gate features.FeatureGate) bool {
	chainTipMu.RLock()
	defer chainTipMu.RUnlock()
	return chainTipFeatures != nil && chainTipFeatures.IsActive(gate)
}

// ChainTipFeatures returns an independent feature snapshot for queued transaction
// preparation. Bank admission checks compatibility again before reuse.
func ChainTipFeatures() *features.Features {
	chainTipMu.RLock()
	defer chainTipMu.RUnlock()
	if chainTipFeatures == nil {
		return nil
	}
	return chainTipFeatures.Clone()
}
