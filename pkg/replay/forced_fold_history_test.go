package replay

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// stagingCommitter is a committer with account history on: it records the
// bank data staged before each commit, as AccountsDb consumes it.
type stagingCommitter struct {
	fakeCommitter
	staged []*history.BankData
	// stagedAtCommit holds, per commit, how many banks had been staged.
	stagedAtCommit []int
}

func (c *stagingCommitter) HistoryEnabled() bool { return true }
func (c *stagingCommitter) StageHistoryBank(b *history.BankData) {
	c.staged = append(c.staged, b)
}
func (c *stagingCommitter) CommitBatch(deltas []accounts.SlotDelta, through uint64, bankhashes map[uint64][32]byte, ctx []byte) (accountsdb.BatchCommitResult, error) {
	c.stagedAtCommit = append(c.stagedAtCommit, len(c.staged))
	return c.fakeCommitter.CommitBatch(deltas, through, bankhashes, ctx)
}

// A fold made on the replay thread (the forced flush at an epoch boundary
// and at shutdown) stages account history's bank records and signature index
// for each chunk before committing it, like the fold worker. Before, those
// slots had accounts in history and nothing else: getTransaction answered
// null for their transactions.
func TestForcedFoldStagesHistoryBank(t *testing.T) {
	committer := &stagingCommitter{fakeCommitter: fakeCommitter{durable: accounts.NewMemAccounts()}}
	tail := newUnrootedTail(&fakeDurable{}, committer, 512, 2, "")
	for slot := uint64(5); slot <= 9; slot++ {
		tail.Add(slot, []*accounts.Account{testAccount(byte(slot), slot*10)}, testHashBytes(byte(slot)))
		tail.SetContext(slot, &state.ResumeContext{Slot: slot, Bankhash: solana.Hash{byte(slot)}.String(), Blockhash: solana.Hash{byte(slot + 100)}.String()}, testUnwindBankSysvars(t, slot, slot*10))
		tx := &solana.Transaction{Signatures: []solana.Signature{{byte(slot), 1, 2, 3, 4, 5, 6, 7}}}
		tail.SetSignatures(slot, []*solana.Transaction{tx})
	}

	through, _, err := tail.flush(9)
	require.NoError(t, err)
	require.EqualValues(t, 9, through)
	// Five slots in chunks of two: three commits, each with its bank staged
	// first.
	require.Equal(t, []int{1, 2, 3}, committer.stagedAtCommit)
	var slots []uint64
	for _, bank := range committer.staged {
		require.NotNil(t, bank)
		require.NotNil(t, bank.Signatures, "the chunk's transactions are in the signature index")
		for _, indexed := range bank.Signatures {
			slots = append(slots, indexed.Slot)
			require.Len(t, indexed.Prefixes, 1)
		}
	}
	require.Equal(t, []uint64{5, 6, 7, 8, 9}, slots)
}
