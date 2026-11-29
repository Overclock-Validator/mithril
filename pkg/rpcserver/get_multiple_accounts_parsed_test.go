package rpcserver

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestGetMultipleAccountsParsedOutputBudget(t *testing.T) {
	key := solana.PublicKey{17}
	state := sealevel.VoteStateVersions{Type: sealevel.VoteStateVersionV4}
	state.V4.EpochCredits = make([]sealevel.EpochCredits, 8192)
	for i := range state.V4.EpochCredits {
		state.V4.EpochCredits[i] = sealevel.EpochCredits{Epoch: math.MaxUint64, Credits: math.MaxUint64, PrevCredits: math.MaxUint64}
	}
	account := voteAccountForRPC(t, key, &state)
	const count = 40
	require.Less(t, count*len(account.Data), maxMultipleAccountsDataBytes)
	server, endpoint, _, wait := multipleAccountsFixtureWithCompletion(t, account)
	keys := strings.TrimSuffix(strings.Repeat(fmt.Sprintf(`%q,`, key), count), ",")
	body := getBlockHistoryHTTPCall(t, endpoint, "getMultipleAccounts", fmt.Sprintf(`[[%s],{"encoding":"jsonParsed"}]`, keys))
	requireGetBlockHistoryError(t, body, -32602, "getMultipleAccounts exceeds 32 MiB parsed response budget")
	wait()
	require.Zero(t, len(server.queryResponses))
	// Rejection releases admission and does not change the rooted account.
	body = getBlockHistoryHTTPCall(t, endpoint, "getMultipleAccounts", fmt.Sprintf(`[[%q],{"encoding":"jsonParsed"}]`, key))
	require.NotContains(t, body, "error")
	var values []json.RawMessage
	require.NoError(t, json.Unmarshal(historyResponseObject(t, body["result"])["value"], &values))
	require.Len(t, values, 1)
	require.JSONEq(t, `"vote"`, string(historyResponseObject(t, historyResponseObject(t, values[0])["data"])["program"]))
}
