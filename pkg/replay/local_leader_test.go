package replay

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/fees"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestRegisterTakeLocalLeaderCommit(t *testing.T) {
	t.Cleanup(ResetLocalLeaderCommits)
	slotCtx := &sealevel.SlotCtx{Slot: 7, FinalBankhash: []byte{1, 2, 3}}
	RegisterLocalLeaderCommit(slotCtx)

	got, ok := TakeLocalLeaderCommit(7)
	require.True(t, ok)
	require.Same(t, slotCtx, got.SlotCtx)

	_, ok = TakeLocalLeaderCommit(7)
	require.False(t, ok)
}

func TestResetChainTipDropsLocalLeaderCommits(t *testing.T) {
	t.Cleanup(ResetChainTip)
	RegisterLocalLeaderCommit(&sealevel.SlotCtx{Slot: 9})
	ResetChainTip()
	_, ok := TakeLocalLeaderCommit(9)
	require.False(t, ok)
}

func TestAdoptLocalLeaderBlockUsesProducerSlotCtx(t *testing.T) {
	t.Cleanup(ResetLocalLeaderCommits)

	key := solana.PublicKey{0x11}
	acct := &accounts.Account{Key: key, Lamports: 42, Data: []byte{9}}
	slotCtx := &sealevel.SlotCtx{
		Slot:              20,
		ParentSlot:        19,
		TransactionCounts: sealevel.BankTransactionCounts{Total: 1, NonVote: 1, ComputeUnits: 150},
		Accounts:          accounts.NewMemAccounts(),
		ModifiedAccts:     map[solana.PublicKey]bool{key: true},
		FinalBankhash:     append([]byte{8}, make([]byte, 31)...),
	}
	require.NoError(t, slotCtx.SetAccount(key, acct))
	bankSysvars, err := sealevel.NewBankSysvars(20, &accounts.Account{
		Key:      sealevel.SysvarClockAddr,
		Lamports: 1,
		Data:     (&sealevel.SysvarClock{Slot: 20}).MustMarshal(),
	})
	require.NoError(t, err)
	require.NoError(t, slotCtx.PublishBankSysvars(bankSysvars))
	block := &b.Block{Slot: 20, ParentSlot: 19, FromLocalProduction: true,
		HasAlpenglowBlockID: true, AlpenglowBlockID: [32]byte{3}, HasExpectedBankhash: true, ExpectedBankhash: [32]byte{8}}
	RegisterLocalLeaderBlockCommit(slotCtx, block)
	cost := b.SelectedNativeCost{BlockCost: 9, BlockCostLimit: 20}
	block.EnableSelectedLocalEconomics()
	require.True(t, block.SealSelectedLocalEconomics(block.Slot, block.ExpectedBankhash, 0, cost))
	subject := solana.PublicKey{7}
	block.EnableCertificateObservation(subject)
	observation := b.CertificateObservation{VoteAccount: subject, Reward: b.CertificateMembership{Included: true}}
	block.RecordCertificateObservation(observation)
	persisted := &persistedTracker{}
	var tail *unrootedTail // classic replay passes a typed nil through the interface
	got, err := adoptLocalLeaderOrReplay(block, tail, NewTransactionStatusCache(), persisted, true)
	require.NoError(t, err)
	require.Same(t, slotCtx, got)
	require.Equal(t, uint64(150), got.TransactionCounts.ComputeUnits, "adoption retains actual producer execution work")
	require.Zero(t, got.TotalComputeUnitsConsumed, "the older replay-only field is not populated by production")
	captured, ok := block.CertificateObservation()
	require.True(t, ok)
	require.Equal(t, observation, captured, "adoption must not clear the producer's compact result")

	slot, hash := persisted.Get()
	require.Equal(t, uint64(20), slot)
	require.Equal(t, slotCtx.FinalBankhash, hash)

	_, ok = TakeLocalLeaderCommit(20)
	require.False(t, ok, "adopt must consume the registered SlotCtx")

	recovered := *block // the encoded block survives removal of its producer bank
	got, err = adoptLocalLeaderOrReplay(&recovered, tail, nil, persisted, true)
	require.NoError(t, err)
	require.Nil(t, got)
	require.False(t, recovered.FromLocalProduction)
	require.NoError(t, distributeBlockTxFees(nil, &recovered, new(fees.TxFeeInfoAccumulator)))
	economics, _ := recovered.SelectedEconomicsFor(20, recovered.AlpenglowBlockID, recovered.ExpectedBankhash, 0)
	require.Equal(t, b.SelectedEconomics{FeesKnown: true, FeeBurnKnown: true}, economics)
	producer, _ := block.SelectedEconomicsFor(20, block.AlpenglowBlockID, block.ExpectedBankhash, 0)
	require.Equal(t, b.SelectedEconomics{NativeCostKnown: true, NativeCost: cost}, producer)
}

func TestAdoptLocalLeaderBlockFailsClosedWithoutCommit(t *testing.T) {
	t.Cleanup(ResetLocalLeaderCommits)
	_, err := adoptLocalLeaderBlock(&b.Block{Slot: 3, FromLocalProduction: true}, nil, NewTransactionStatusCache(), nil)
	require.Error(t, err)
	require.ErrorContains(t, err, "missing producer SlotCtx")
	require.ErrorIs(t, err, ErrLocalLeaderCommitMissing)
	disabled := &b.Block{Slot: 3, FromLocalProduction: true}
	_, err = adoptLocalLeaderOrReplay(disabled, nil, nil, nil, false)
	require.NoError(t, err)
	_, enabled := disabled.SelectedEconomics()
	require.False(t, enabled)
}

func TestAdoptLocalLeaderBlockFailsClosedWithoutBankSysvars(t *testing.T) {
	t.Cleanup(ResetLocalLeaderCommits)
	RegisterLocalLeaderCommit(&sealevel.SlotCtx{Slot: 4})
	_, err := adoptLocalLeaderBlock(&b.Block{Slot: 4, FromLocalProduction: true}, nil, NewTransactionStatusCache(), nil)
	require.Error(t, err)
	require.ErrorContains(t, err, "missing bank sysvars")
}

func TestAdoptLocalLeaderBlockRejectsStaleBankBeforePublication(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*b.Block)
	}{
		{"parent slot", func(block *b.Block) { block.ParentSlot-- }},
		{"source parent slot", func(block *b.Block) { block.SourceParentSlot = 18 }},
		{"same slot sibling parent", func(block *b.Block) { block.ParentBankhash[0]++ }},
		{"block identity", func(block *b.Block) { block.AlpenglowBlockID[0]++ }},
		{"parent identity", func(block *b.Block) { block.AlpenglowParentBlockID[0]++ }},
		{"footer hash", func(block *b.Block) { block.ExpectedBankhash[0]++ }},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Cleanup(ResetLocalLeaderCommits)
			resetVoteStakeDirty()
			t.Cleanup(resetVoteStakeDirty)
			key := solana.PublicKey{0xEF, 11}
			before := global.VoteCacheItem(key)
			bank := &sealevel.SlotCtx{Slot: 20, ParentSlot: 19, Accounts: accounts.NewMemAccounts(),
				ModifiedAccts: map[solana.PublicKey]bool{}, FinalBankhash: append([]byte{8}, make([]byte, 31)...),
				DeferVoteCachePublication: true}
			require.NoError(t, bank.PublishBankSysvars(testUnwindBankSysvars(t, 20, 0)))
			putVoteCacheItem(bank, key, &sealevel.VoteStateVersions{})
			produced := &b.Block{Slot: 20, ParentSlot: 19, ParentBankhash: [32]byte{1},
				HasAlpenglowBlockID: true, AlpenglowBlockID: [32]byte{2},
				HasAlpenglowParentBlockID: true, AlpenglowParentBlockID: [32]byte{3},
				HasExpectedBankhash: true, ExpectedBankhash: [32]byte{8}, FromLocalProduction: true}
			RegisterLocalLeaderBlockCommit(bank, produced)
			test.change(produced) // replay reconfiguration must not rewrite the receipt
			tail := newUnrootedTail(&fakeDurable{}, &fakeCommitter{durable: accounts.NewMemAccounts()}, 512, 1, "")
			_, err := adoptLocalLeaderBlock(produced, tail, NewTransactionStatusCache(), nil)
			require.ErrorIs(t, err, ErrLocalLeaderCommitMismatch)
			require.Empty(t, tail.bankhashes)
			require.Equal(t, before, global.VoteCacheItem(key))
			require.Contains(t, bank.PendingVoteCache, key)
		})
	}
}
