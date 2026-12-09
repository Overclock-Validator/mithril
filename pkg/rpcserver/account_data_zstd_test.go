package rpcserver

import (
	"bytes"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

// base64+zstd account data decodes back to the account's bytes, and empty
// data is still a whole zstd frame: a client's decoder fails on no input.
func TestAccountDataZstdRoundTrip(t *testing.T) {
	decoder, err := zstd.NewReader(nil)
	require.NoError(t, err)
	defer decoder.Close()
	for _, data := range [][]byte{nil, {}, {7}, bytes.Repeat([]byte{1, 2, 3}, 5000)} {
		encoded := accountDataZstd.EncodeAll(data, nil)
		require.NotEmpty(t, encoded)
		decoded, err := decoder.DecodeAll(encoded, nil)
		require.NoError(t, err)
		require.True(t, bytes.Equal(data, decoded))
	}
}
