package rpcserver

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReplayedTransactionForm(t *testing.T) {
	tx := historyTransactionResponse{}
	tx.Meta.LogMessages = []string{"from the record"}

	finishReplayedTransaction(&tx, []string{"Program log: replayed"})
	require.Equal(t, []string{"Program log: replayed"}, tx.Meta.LogMessages)

	// No logs from the replay: the record's stay.
	kept := historyTransactionResponse{}
	kept.Meta.LogMessages = []string{"from the record"}
	finishReplayedTransaction(&kept, nil)
	require.Equal(t, []string{"from the record"}, kept.Meta.LogMessages)
}
