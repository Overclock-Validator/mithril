package configcmd

import (
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/config"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

func TestStarterConfigSignatureVerification(t *testing.T) {
	for _, validator := range []bool{false, true} {
		v := viper.New()
		v.SetConfigType("toml")
		require.NoError(t, v.ReadConfig(strings.NewReader(generateStarterConfig(validator))))
		for _, key := range []string{"validator.wait_to_vote_slot", "validator.tpu_max_buffered_transactions", "validator.block_completion_reserve_ms"} {
			require.True(t, v.IsSet(key), key)
			require.Zero(t, v.GetInt(key), key)
		}
		require.Equal(t, "auto", v.GetString("sigverify.backend"))
		require.True(t, v.IsSet("sigverify.workers"))
		require.Zero(t, v.GetInt("sigverify.workers"))
		require.Equal(t, 8, v.GetInt("sigverify.batch_target"))
		require.True(t, v.IsSet("sigverify.disable_shred_overlap"))
		require.False(t, v.GetBool("sigverify.disable_shred_overlap"))
		require.False(t, v.IsSet("tuning.sigverify_backend"))
	}
}

func TestStarterConfigNamesAnAlpenglowCluster(t *testing.T) {
	for _, validator := range []bool{false, true} {
		v := viper.New()
		v.SetConfigType("toml")
		require.NoError(t, v.ReadConfig(strings.NewReader(generateStarterConfig(validator))))
		cluster, err := config.ResolveCluster(v.GetString("network.cluster"), v.GetString("network.genesis_hash"))
		require.NoError(t, err)
		require.Equal(t, "mainnet", cluster.Name)
		require.Equal(t, "turbine", v.GetString("block.source"))
	}
}

func TestEditClusterMenu(t *testing.T) {
	v := viper.New()
	v.Set("network.cluster", "mainnet-beta")
	m := newEditModel("config.toml", v)
	require.Equal(t, "mainnet", m.cluster)
	m.screen = edScrCluster
	var values []string
	for _, item := range m.currentItems() {
		values = append(values, item.value)
	}
	require.Equal(t, []string{"mainnet", "testnet", "devnet", "", "_back"}, values)

	v.Set("network.cluster", "private-one")
	m = newEditModel("config.toml", v)
	m.screen = edScrCluster
	require.Equal(t, "private-one", m.currentItems()[0].value, "a custom cluster stays selectable")
}

func TestFormatTOMLValueTypes(t *testing.T) {
	require.Equal(t, `"3.0.0"`, formatTOMLValue("3.0.0"))
	require.Equal(t, `400`, formatTOMLValue("400"))
	require.Equal(t, `-1`, formatTOMLValue("-1"))
	require.Equal(t, `0.75`, formatTOMLValue("0.75"))
	require.Equal(t, `true`, formatTOMLValue("true"))
	require.Equal(t, `false`, formatTOMLValue("false"))
	require.Equal(t, `["a", "b"]`, formatTOMLValue(`["a", "b"]`))
	require.Equal(t, `"line1\nline2"`, formatTOMLValue("line1\nline2"))
}

func TestConfigTOMLSafetyAndHeaderParsing(t *testing.T) {
	for _, badKey := range []string{"bad]sec.k", "sec.bad\nk", "sec.k=1", "sec.k#c", "no_dot"} {
		_, _, err := parseConfigKey(badKey)
		require.Error(t, err, badKey)
	}
	sec, fld, err := parseConfigKey("snapshot.export.throttle_mbps")
	require.NoError(t, err)
	require.Equal(t, "snapshot.export", sec)
	require.Equal(t, "throttle_mbps", fld)

	hdr, ok := parseTOMLSectionHeader("[snapshot.export] # inline comment")
	require.True(t, ok)
	require.Equal(t, "snapshot.export", hdr)

	// Array-of-tables headers must terminate the preceding section (M20).
	hdr, ok = parseTOMLSectionHeader("[[peer]]")
	require.True(t, ok)
	require.Equal(t, "", hdr)

	require.Equal(t, `'abc#def'`, stripTOMLInlineComment(`'abc#def' # trailing`))
	require.Equal(t, `"abc#def"`, stripTOMLInlineComment(`"abc#def" # trailing`))
	require.Equal(t, `400`, stripTOMLInlineComment(`400 # comment`))

	// Invalid TOML numbers/arrays must be safely quoted as strings.
	require.Equal(t, `"007"`, formatTOMLValue("007"))
	require.Equal(t, `".5"`, formatTOMLValue(".5"))
	require.Equal(t, `"1."`, formatTOMLValue("1."))
	require.Equal(t, `"0x1p2"`, formatTOMLValue("0x1p2"))
	require.Equal(t, `"[broken\nsection]"`, formatTOMLValue("[broken\nsection]"))
	require.Equal(t, `"[unclosed"`, formatTOMLValue("[unclosed"))
}
