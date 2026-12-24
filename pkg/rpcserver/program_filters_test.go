package rpcserver

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/stretchr/testify/require"
)

func TestProgramFilters(t *testing.T) {
	parse := func(raw string) []programFilter {
		t.Helper()
		filters, err := parseProgramFilters(json.RawMessage(raw))
		require.NoError(t, err)
		return filters
	}
	a := &accounts.Account{Lamports: 1, Data: []byte{1, 2, 3}}
	filters := parse(`[{"dataSize":3},
		{"memcmp":{"offset":0,"bytes":"2","encoding":"bytes"}},
		{"memcmp":{"offset":1,"bytes":"Ag==","encoding":"base64"}},
		{"memcmp":{"offset":2,"bytes":[3],"encoding":"base64"}}]`)
	require.True(t, matchesProgramFilters(filters, a))
	for i := range a.Data {
		a.Data[i]++
		require.False(t, matchesProgramFilters(filters, a))
		a.Data[i]--
	}
	a.Data = append(a.Data, 4)
	require.False(t, matchesProgramFilters(filters, a))
	require.True(t, matchesProgramFilters(parse(`[{"memcmp":{"offset":4,"bytes":""}}]`), a))
	require.False(t, matchesProgramFilters(parse(`[{"memcmp":{"offset":18446744073709551615,"bytes":[1]}}]`), a))

	a.Data = make([]byte, 128)
	require.True(t, matchesProgramFilters(parse(`[{"memcmp":{"offset":0,"bytes":"`+strings.Repeat("1", 128)+`"}}]`), a))
	token := parse(`["tokenAccountState"]`)
	a.Data = make([]byte, 165)
	require.False(t, matchesProgramFilters(token, a))
	a.Data[108] = 1
	require.True(t, matchesProgramFilters(token, a))
	a.Data = append(a.Data, 2)
	require.True(t, matchesProgramFilters(parse(`[{"tokenAccountState":null}]`), a))
	a.Data[165] = 1
	require.False(t, matchesProgramFilters(token, a))
}

func TestInvalidProgramFilters(t *testing.T) {
	for _, tc := range []struct{ name, filter string }{
		{"too many", strings.Repeat(`{"dataSize":0},`, 4) + `{"dataSize":0}`},
		{"ambiguous", `{"dataSize":2,"memcmp":{"offset":1,"bytes":[0]}}`},
		{"missing size", `{"dataSize":null}`},
		{"no offset", `{"memcmp":{"bytes":[0]}}`},
		{"no bytes", `{"memcmp":{"offset":0}}`},
		{"null byte", `{"memcmp":{"offset":0,"bytes":[null]}}`},
		{"invalid byte", `{"memcmp":{"offset":0,"bytes":[256]}}`},
		{"encoding", `{"memcmp":{"offset":0,"bytes":[],"encoding":"binary"}}`},
		{"base58", `{"memcmp":{"offset":0,"bytes":"0"}}`},
		{"base64", `{"memcmp":{"offset":0,"bytes":"AR==","encoding":"base64"}}`},
		{"long array", `{"memcmp":{"offset":0,"bytes":[` + strings.Repeat("0,", 128) + `0]}}`},
		{"long base58", `{"memcmp":{"offset":0,"bytes":"` + strings.Repeat("1", 129) + `"}}`},
		{"long base64", `{"memcmp":{"offset":0,"encoding":"base64","bytes":"` + base64.StdEncoding.EncodeToString(make([]byte, 129)) + `"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseProgramFilters(json.RawMessage("[" + tc.filter + "]"))
			var invalid *InvalidParamsError
			require.ErrorAs(t, err, &invalid)
		})
	}
}
