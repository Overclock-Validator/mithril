package rpcserver

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A request over the size limit, or a batch over the call limit, is refused
// before the JSON-RPC server reads it; one within the limits passes with its
// body intact.
func TestRequestLimits(t *testing.T) {
	server := &RpcServer{}
	bytesLimit, calls := server.requestLimits()
	require.EqualValues(t, 16<<20, bytesLimit)
	require.Equal(t, 100, calls)

	try := func(body string) (refused bool, status int, reply string, left string) {
		request := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body))
		recorder := httptest.NewRecorder()
		refused = server.limitRequest(recorder, request)
		rest, _ := io.ReadAll(request.Body)
		return refused, recorder.Code, recorder.Body.String(), string(rest)
	}
	one := `{"jsonrpc":"2.0","id":1,"method":"getSlot"}`
	refused, _, _, left := try(one)
	require.False(t, refused)
	require.Equal(t, one, left)

	server.SetRequestLimits(1, 3)
	refused, status, reply, _ := try(strings.Repeat("x", 1<<20+1))
	require.True(t, refused)
	require.Equal(t, http.StatusRequestEntityTooLarge, status)
	require.Contains(t, reply, "larger than 1 MiB")
	require.Contains(t, reply, "-32600")

	// A chunked body carries no length: the read itself stops it.
	chunked := httptest.NewRequest(http.MethodPost, "/", io.MultiReader(bytes.NewReader(bytes.Repeat([]byte("x"), 1<<20)), strings.NewReader("more")))
	chunked.ContentLength = -1
	recorder := httptest.NewRecorder()
	require.True(t, server.limitRequest(recorder, chunked))
	require.Equal(t, http.StatusRequestEntityTooLarge, recorder.Code)

	batch := func(n int) string { return "[" + strings.TrimSuffix(strings.Repeat(one+",", n), ",") + "]" }
	refused, _, _, left = try(batch(3))
	require.False(t, refused)
	require.Equal(t, batch(3), left)
	refused, status, reply, _ = try(" " + batch(4))
	require.True(t, refused)
	require.Equal(t, http.StatusBadRequest, status)
	require.Contains(t, reply, "batch of more than 3 calls is over the limit")

	// The JSON-RPC server's decoder acts on a leading batch and ignores what
	// follows: a batch with trailing input must not slip past the count.
	for _, body := range []string{batch(4) + "x", batch(4) + "]", batch(2) + " " + batch(2), batch(4)[:len(batch(4))-1], "[" + one + ",,]"} {
		refused, status, _, _ = try(body)
		require.True(t, refused, body)
		require.Equal(t, http.StatusBadRequest, status, body)
	}
	refused, _, _, _ = try(batch(3) + "\n")
	require.False(t, refused)

	// No limits: nothing is read or refused.
	server.SetRequestLimits(-1, -1)
	refused, _, _, left = try(batch(500))
	require.False(t, refused)
	require.Equal(t, batch(500), left)
	get := httptest.NewRequest(http.MethodGet, "/", nil)
	require.False(t, (&RpcServer{}).limitRequest(httptest.NewRecorder(), get))
}
