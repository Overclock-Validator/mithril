package replay

import (
	"testing"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	consensusengine "github.com/Overclock-Validator/mithril/pkg/consensus"

	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"

	"github.com/stretchr/testify/require"
)

type historySessionEngine struct {
	consensusengine.Engine
	voting bool
}

func (e historySessionEngine) Snapshot() consensusengine.Snapshot {
	var snapshot consensusengine.Snapshot
	if e.voting {
		snapshot.Voting = &consensusengine.VotingStats{}
	}
	return snapshot
}

func TestTransactionHistorySessionRejectsWrongAcceptedIdentity(t *testing.T) {
	for _, block := range []*b.Block{nil, {Slot: 9, Blockhash: [32]byte{1}}, {Slot: 8, Blockhash: [32]byte{2}}} {
		session := &TransactionHistorySession{write: func(transactionhistory.Block) error {
			t.Error("mismatched block must not be written")
			return nil
		}}
		capture := session.begin()
		capture.Record = &blockMetadata{Slot: 8, Blockhash: [32]byte{1}}
		session.acceptBlock(block)
		require.Nil(t, session.pending)
		require.Nil(t, session.current)
		require.Nil(t, session.begin())
		require.ErrorContains(t, session.poll(), "does not match accepted block")
	}
}
