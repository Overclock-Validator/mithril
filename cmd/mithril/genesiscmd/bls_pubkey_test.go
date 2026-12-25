package genesiscmd

import (
	"bytes"
	"crypto/ed25519"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBLSPubkey(t *testing.T) {
	run := func(contents []byte) (string, error) {
		path := filepath.Join(t.TempDir(), "key.json")
		require.NoError(t, os.WriteFile(path, contents, 0o600))
		var out bytes.Buffer
		cmd := NewCommand()
		cmd.SetArgs([]string{"bls-pubkey", path})
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		err := cmd.Execute()
		return out.String(), err
	}
	_, err := run([]byte("[1,2,3]"))
	require.Error(t, err)

	// The Agave vector in pkg/alpenglow, from the seed [7; 32].
	var ints []int
	for _, b := range ed25519.NewKeyFromSeed(bytes.Repeat([]byte{7}, ed25519.SeedSize)) {
		ints = append(ints, int(b))
	}
	keypair, err := json.Marshal(ints)
	require.NoError(t, err)
	out, err := run(keypair)
	require.NoError(t, err)
	require.Equal(t, "a55384b86c60c0e2a13ffdf9087c94495455083acf06ff23d8e7416ee1df1cafccfaad802b527ade7dfe1b02a6bfd79a\n", out)
}
