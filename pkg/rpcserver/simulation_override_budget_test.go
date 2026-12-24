package rpcserver

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// An override's data takes the place of the data captured for the account,
// so the simulation's data budget is charged for the new data only, and going
// over it is a bad request.
func TestOverrideDataReplacesCapturedDataInBudget(t *testing.T) {
	key := solana.PublicKey{1}
	captured := &accounts.Account{Key: key, Owner: addresses.SystemProgramAddr, Lamports: 5, Data: make([]byte, 600)}
	view := &simulationAccounts{accounts: map[solana.PublicKey]*accounts.Account{key: captured}, remaining: 400} // 1000 at the start, 600 captured
	view.override(key, map[solana.PublicKey]accountOverride{key: {data: make([]byte, 900), hasData: true}})
	require.NoError(t, view.err, "900 bytes fit a budget of 1000 once the 600 they replace are given back")
	require.EqualValues(t, 100, view.remaining)
	require.Len(t, view.accounts[key].Data, 900)

	over := &simulationAccounts{accounts: map[solana.PublicKey]*accounts.Account{key: captured}, remaining: 400}
	over.override(key, map[solana.PublicKey]accountOverride{key: {data: make([]byte, 1001), hasData: true}})
	require.ErrorIs(t, over.err, accountsdb.ErrAccountDataLimit)
	var invalid *InvalidParamsError
	require.ErrorAs(t, simulationViewError(over.err), &invalid)
	require.Contains(t, invalid.Message, "80 MiB")

	// An account carried whole from an earlier transaction: the same, once.
	lamports, owner, executable := uint64(9), solana.PublicKey(addresses.SystemProgramAddr), false
	carried := &simulationAccounts{accounts: map[solana.PublicKey]*accounts.Account{key: captured}, remaining: 400}
	carried.override(key, map[solana.PublicKey]accountOverride{key: {lamports: &lamports, data: make([]byte, 900), hasData: true, owner: &owner, executable: &executable, whole: true}})
	require.NoError(t, carried.err)
	require.EqualValues(t, 100, carried.remaining)
}
