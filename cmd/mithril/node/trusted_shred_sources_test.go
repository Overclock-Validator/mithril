package node

import (
	"net/netip"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseTrustedShredSources(t *testing.T) {
	got, err := parseTrustedShredSources("k", []string{" 10.0.0.5 ", "10.0.0.6:8001", "", "[::ffff:10.0.0.7]:9000"})
	require.NoError(t, err)
	require.Equal(t, []netip.AddrPort{
		netip.MustParseAddrPort("10.0.0.5:0"),
		netip.MustParseAddrPort("10.0.0.6:8001"),
		netip.MustParseAddrPort("10.0.0.7:9000"),
	}, got)
	for _, bad := range []string{"0.0.0.0", "10.0.0.5:0", "validator.example:8001", "10.0.0.5:x"} {
		_, err := parseTrustedShredSources("k", []string{bad})
		require.Error(t, err, bad)
	}
}
