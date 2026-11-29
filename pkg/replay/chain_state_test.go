package replay

import (
	"encoding/binary"
	"sync"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestChainTipTracksReplayedSlot(t *testing.T) {
	t.Cleanup(ResetChainTip)
	parentLtHash := new(lthash.LtHash).InitWithHash(make([]byte, 2048))
	feats := features.NewFeaturesDefault()
	feats.EnableFeature(features.AccountsLtHash, 1)
	InitChainTip(parentLtHash, feats, 10, solana.Hash{})
	initialGeneration := ChainTipParentContext().Generation

	updated := new(lthash.LtHash).InitWithHash(make([]byte, 2048))
	updated.Add(parentLtHash)
	epochStakeKey := solana.PublicKey{8}
	nanoClock := &accounts.Account{Key: NanosecondClockAccountAddr(), Lamports: 1, Data: make([]byte, 8)}
	binary.LittleEndian.PutUint64(nanoClock.Data, 1234)
	clock := sealevel.SysvarClock{Slot: 200, UnixTimestamp: 5678}
	bankSysvars, err := sealevel.NewBankSysvars(200, &accounts.Account{
		Key:      sealevel.SysvarClockAddr,
		Lamports: 1,
		Data:     clock.MustMarshal(),
	})
	require.NoError(t, err)
	slotCtx := &sealevel.SlotCtx{
		Slot:                   200,
		Accounts:               accounts.NewMemAccounts(),
		NumSignatures:          11,
		AcctsLtHash:            updated,
		Features:               feats,
		FinalBankhash:          append([]byte{7}, make([]byte, 31)...),
		Blockhash:              solana.Hash{9},
		LatestEvictedBlockhash: [32]byte{6},
		VoteAccts:              map[solana.PublicKey]uint64{epochStakeKey: 55},
		TotalEpochStake:        99,
		FeeRateGovernor:        &sealevel.FeeRateGovernor{LamportsPerSignature: 6000, PrevLamportsPerSignature: 5000},
	}
	require.NoError(t, slotCtx.PublishBankSysvars(bankSysvars))
	require.NoError(t, slotCtx.SetAccount(nanoClock.Key, nanoClock))
	statuses := NewTransactionStatusCache().View()
	identity := ChainTipIdentity{
		AlpenglowBlockID:              solana.Hash{3},
		HasAlpenglowBlockID:           true,
		AlpenglowChainedMerkleRoot:    solana.Hash{4},
		HasAlpenglowChainedMerkleRoot: true,
	}
	UpdateChainTipFromSlotCtxWithBankMetadata(slotCtx, feats, statuses, identity, ChainTipBankMetadata{BlockHeight: 190})
	binary.LittleEndian.PutUint64(nanoClock.Data, 9999)

	tip := ChainTipParentContext()
	require.Greater(t, tip.Generation, initialGeneration)
	require.Equal(t, uint64(200), tip.Slot)
	require.Equal(t, solana.Hash{7}, tip.Bankhash)
	require.Equal(t, identity.AlpenglowBlockID, tip.AlpenglowBlockID)
	require.True(t, tip.HasAlpenglowBlockID)
	require.Equal(t, identity.AlpenglowChainedMerkleRoot, tip.AlpenglowChainedMerkleRoot)
	require.True(t, tip.HasAlpenglowChainedMerkleRoot)
	require.Equal(t, solana.Hash{9}, tip.LastEntryHash)
	require.Equal(t, solana.Hash{9}, tip.LastBlockhash)
	require.Equal(t, uint64(190), tip.BlockHeight)
	require.Equal(t, [32]byte{6}, tip.LatestEvictedBlockhash)
	require.Equal(t, uint64(55), tip.EpochStakes[epochStakeKey])
	require.Equal(t, uint64(99), tip.TotalEpochStake)
	require.True(t, tip.HasNanosecondClockAccount)
	require.NotNil(t, tip.NanosecondClockAccount)
	require.Equal(t, uint64(1234), binary.LittleEndian.Uint64(tip.NanosecondClockAccount.Data))
	require.Same(t, bankSysvars, tip.BankSysvars)
	gotClock, ok := tip.BankSysvars.Clock()
	require.True(t, ok)
	require.Equal(t, clock, gotClock)
	require.Equal(t, uint64(11), tip.PrevNumSigs)
	require.NotNil(t, tip.AcctsLtHash)
	require.True(t, tip.AcctsLtHash.Equals(updated))
	require.True(t, tip.Features.IsActive(features.AccountsLtHash))
	require.Same(t, statuses, tip.TransactionStatuses)

	rpcBank := rpcExecutionBankContext(slotCtx)
	require.NotNil(t, rpcBank)
	require.Equal(t, tip.Slot, rpcBank.Slot)
	require.Equal(t, tip.LastBlockhash, rpcBank.LastBlockhash)
	require.Equal(t, tip.LatestEvictedBlockhash, rpcBank.LatestEvictedBlockhash)
	require.Equal(t, tip.BlockHeight, rpcBank.BlockHeight)
	require.Equal(t, tip.TotalEpochStake, rpcBank.TotalEpochStake)
	require.Same(t, bankSysvars, rpcBank.BankSysvars)
	require.Nil(t, rpcBank.UnrootedRead)
	require.Nil(t, rpcBank.AcctsLtHash)
	require.Nil(t, rpcBank.TransactionStatuses)
	require.Nil(t, rpcBank.NanosecondClockAccount)
	slotCtx.Features.DisableFeature(features.AccountsLtHash)
	slotCtx.FeeRateGovernor.PrevLamportsPerSignature = 9999
	require.True(t, rpcBank.Features.IsActive(features.AccountsLtHash))
	require.Equal(t, uint64(5000), rpcBank.PrevFeeGovernor.PrevLamportsPerSignature)
	require.Equal(t, uint64(6000), rpcBank.PrevFeeGovernor.LamportsPerSignature)

	otherBank, err := sealevel.NewBankSysvars(slotCtx.Slot)
	require.NoError(t, err)
	require.NoError(t, slotCtx.PublishBankSysvars(otherBank))
	require.Nil(t, rpcExecutionBankContext(slotCtx), "same-slot snapshots from different banks cannot be paired")
	require.Nil(t, rpcExecutionBankContext(nil))
}

func TestResetChainTipClearsTransactionStatuses(t *testing.T) {
	statuses := NewTransactionStatusCache().View()
	UpdateChainTipFromSlotCtx(&sealevel.SlotCtx{Slot: 1}, nil, statuses, ChainTipIdentity{
		AlpenglowBlockID:              solana.Hash{1},
		HasAlpenglowBlockID:           true,
		AlpenglowChainedMerkleRoot:    solana.Hash{2},
		HasAlpenglowChainedMerkleRoot: true,
	})
	before := ChainTipParentContext()
	require.Same(t, statuses, before.TransactionStatuses)

	ResetChainTip()
	after := ChainTipParentContext()
	require.Greater(t, after.Generation, before.Generation)
	require.Nil(t, after.TransactionStatuses)
	require.False(t, after.HasAlpenglowBlockID)
	require.False(t, after.HasAlpenglowChainedMerkleRoot)
	require.Nil(t, after.BankSysvars)
	require.Nil(t, after.EpochStakes)
	require.Zero(t, after.TotalEpochStake)
	require.Zero(t, after.BlockHeight)
	require.Zero(t, after.LastBlockhash)
	require.Zero(t, after.LatestEvictedBlockhash)
	require.False(t, after.HasNanosecondClockAccount)
	require.Nil(t, after.NanosecondClockAccount)
}

func TestChainTipBindsAccountVersionsBeforeSameSlotReplacement(t *testing.T) {
	t.Cleanup(ResetChainTip)
	fc := &fakeCommitter{durable: accounts.NewMemAccounts()}
	tail := asyncTestTail(fc, 5)
	db := &accountsdb.AccountsDb{}
	ctx := &sealevel.SlotCtx{Slot: 5, AccountsDb: db, UnrootedRead: tail}
	UpdateChainTipFromSlotCtx(ctx, nil, nil, ChainTipIdentity{})
	published := ChainTipParentContext()
	require.True(t, published.AccountVersionsReady)
	require.Equal(t, tail.AccountReadVersion(), published.UnrootedVersion)
	version, stable := db.CommittedAccountVersion()
	require.True(t, stable)
	require.Equal(t, version, published.AccountVersion)
	tail.Add(5, []*accounts.Account{{Key: solana.PublicKey{1}, Lamports: 77}}, nil)
	require.Greater(t, tail.AccountReadVersion(), published.UnrootedVersion)
	require.Equal(t, published.UnrootedVersion, ChainTipParentContext().UnrootedVersion,
		"reading the publication must not substitute the new fork's current revision")
	ResetChainTip()
	require.False(t, ChainTipParentContext().AccountVersionsReady)
}

func TestChainTipRefreshesOnlyAppliedForwardFold(t *testing.T) {
	t.Cleanup(ResetChainTip)
	db, _ := rpcRootedBankFixture(t)
	tail := newUnrootedTail(db, db, 4, 1, "")
	prefix := &accounts.Account{Key: solana.PublicKey{1}, Lamports: 20}
	tip := &accounts.Account{Key: solana.PublicKey{2}, Lamports: 21}
	tail.Add(200, []*accounts.Account{prefix}, nil)
	tail.Add(201, []*accounts.Account{tip}, nil)
	root := &state.ResumeContext{Slot: 200}
	tail.SetContext(200, root)
	ctx := &sealevel.SlotCtx{Slot: 201, Blockhash: solana.Hash{9}, AccountsDb: db}
	sysvars := testUnwindBankSysvars(t, ctx.Slot, 0)
	require.NoError(t, ctx.PublishBankSysvars(sysvars))
	tail.SetContext(ctx.Slot, &state.ResumeContext{Slot: ctx.Slot}, sysvars)
	UpdateChainTipFromSlotCtx(ctx, nil, nil, ChainTipIdentity{}, tail)
	published := ChainTipParentContext()
	require.True(t, published.AccountVersionsReady)

	storeRPCRootedAccounts(t, db, 200, []*accounts.Account{prefix})
	refreshChainTipAccountVersionsAfterFold(ctx, tail, 200)
	require.Equal(t, published.AccountVersion, ChainTipParentContext().AccountVersion, "commit without prefix application must not refresh")
	tail.applyFoldJob(&foldJob{through: 200, ctx: root})
	other := &sealevel.SlotCtx{Slot: ctx.Slot, Blockhash: solana.Hash{8}, AccountsDb: db}
	require.NoError(t, other.PublishBankSysvars(sysvars))
	refreshChainTipAccountVersionsAfterFold(other, tail, 200)
	require.Equal(t, published.AccountVersion, ChainTipParentContext().AccountVersion, "a different bank at the same slot must not refresh")

	refreshChainTipAccountVersionsAfterFold(ctx, tail, 200)
	refreshed := ChainTipParentContext()
	version, stable := db.CommittedAccountVersion()
	require.True(t, stable)
	require.Greater(t, version, published.AccountVersion)
	require.True(t, refreshed.AccountVersionsReady)
	require.Equal(t, version, refreshed.AccountVersion)
	require.Equal(t, tail.AccountReadVersion(), refreshed.UnrootedVersion)
	require.Greater(t, refreshed.UnrootedVersion, published.UnrootedVersion)
	require.Equal(t, published.Generation, refreshed.Generation, "unchanged processed bank must keep its producer generation")
	require.Same(t, published.BankSysvars, refreshed.BankSysvars)
	for _, want := range []*accounts.Account{prefix, tip} {
		got, err := refreshed.UnrootedRead.GetAccount(ctx.Slot, want.Key)
		require.NoError(t, err)
		require.Equal(t, want.Lamports, got.Lamports)
	}

	ResetChainTip()
	refreshChainTipAccountVersionsAfterFold(ctx, tail, 200)
	require.False(t, ChainTipParentContext().AccountVersionsReady, "an invalidated bank must not be resurrected by a fold")
}

func TestChainTipPreservesPrefundedNanosecondClockAccount(t *testing.T) {
	t.Cleanup(ResetChainTip)
	nanoClock := &accounts.Account{
		Key:      NanosecondClockAccountAddr(),
		Lamports: 42,
		Owner:    [32]byte{7},
		// An empty data payload is valid before the first footer populates the
		// known PDA and is still part of the AccountsLtHash before-image.
	}
	slotCtx := &sealevel.SlotCtx{Slot: 12, Accounts: accounts.NewMemAccounts()}
	require.NoError(t, slotCtx.SetAccount(nanoClock.Key, nanoClock))
	UpdateChainTipFromSlotCtx(slotCtx, nil, nil, ChainTipIdentity{})

	tip := ChainTipParentContext()
	require.True(t, tip.HasNanosecondClockAccount)
	require.NotNil(t, tip.NanosecondClockAccount)
	require.Equal(t, nanoClock.Lamports, tip.NanosecondClockAccount.Lamports)
	require.Equal(t, nanoClock.Owner, tip.NanosecondClockAccount.Owner)
	require.Empty(t, tip.NanosecondClockAccount.Data)
}

func TestInitChainTipFailsClosedWithoutCompleteReplayParent(t *testing.T) {
	t.Cleanup(ResetChainTip)
	statuses := NewTransactionStatusCache().View()
	InitChainTip(nil, nil, 0, solana.Hash{}, statuses)

	tip := ChainTipParentContext()
	require.NotZero(t, tip.Generation)
	require.Same(t, statuses, tip.TransactionStatuses)
	require.Zero(t, tip.Slot)
	require.Zero(t, tip.Bankhash)
	require.False(t, tip.HasAlpenglowBlockID)
	require.False(t, tip.HasAlpenglowChainedMerkleRoot)
	require.Nil(t, tip.PrevFeeGovernor)
}

func TestChainTipFeatureActiveTracksPublishedTip(t *testing.T) {
	t.Cleanup(ResetChainTip)
	ResetChainTip()
	require.False(t, ChainTipFeatureActive(features.EnableTxV1))

	feats := features.NewFeaturesDefault()
	feats.EnableFeature(features.EnableTxV1, 42)
	InitChainTip(nil, feats, 0, solana.Hash{})
	require.True(t, ChainTipFeatureActive(features.EnableTxV1))

	feats.DisableFeature(features.EnableTxV1)
	// InitChainTip publishes a clone, so caller mutation cannot race with or
	// alter the admission view.
	require.True(t, ChainTipFeatureActive(features.EnableTxV1))
	ResetChainTip()
	require.False(t, ChainTipFeatureActive(features.EnableTxV1))
}

func TestChainTipFeatureActiveConcurrentPublication(t *testing.T) {
	t.Cleanup(ResetChainTip)
	active := features.NewFeaturesDefault()
	active.EnableFeature(features.EnableTxV1, 1)
	inactive := features.NewFeaturesDefault()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 1_000; i++ {
			if i%2 == 0 {
				InitChainTip(nil, active, 0, solana.Hash{})
			} else {
				InitChainTip(nil, inactive, 0, solana.Hash{})
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 10_000; i++ {
			_ = ChainTipFeatureActive(features.EnableTxV1)
		}
	}()
	wg.Wait()
}
