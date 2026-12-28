package node

import (
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/config"
	"github.com/gagliardetto/solana-go"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// loadJito loads a [jito] section of the given keys, whose values are TOML
// literals, under the given flag values.
func loadJito(t *testing.T, values map[string]string, flagValues map[string]string) (jitoSettings, error) {
	t.Helper()
	var toml strings.Builder
	toml.WriteString("[jito]\n")
	for key, value := range values {
		fmt.Fprintf(&toml, "%s = %s\n", key, value)
	}
	viper.Reset()
	t.Cleanup(viper.Reset)
	config.ApplyDefaults(viper.GetViper())
	viper.SetConfigType("toml")
	require.NoError(t, viper.ReadConfig(strings.NewReader(toml.String())))
	flags := pflag.NewFlagSet("run", pflag.ContinueOnError)
	registerJitoFlags(flags)
	for name, value := range flagValues {
		require.NoError(t, flags.Set(name, value))
	}
	return loadJitoSettings(flagsThenConfig(flags))
}

// enabledJito is a minimal enabled [jito] section with overrides.
func enabledJito(overrides map[string]string) map[string]string {
	values := map[string]string{
		"enabled":                      "true",
		"block_engine_url":             `"https://be.example.com"`,
		"tip_payment_program":          `"T1pyyaTNZsKv2WcRAB8oVnk93mLJw2XzjtVYqCsaHqt"`,
		"tip_distribution_program":     `"4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7"`,
		"merkle_root_upload_authority": `"8F4jGUmxF36vQ6yabnsxX6AQVXdKBhs8kGSUuRKSg8Xt"`,
	}
	maps.Copy(values, overrides)
	return values
}

func TestJitoDisabledIgnoresItsKeys(t *testing.T) {
	s, err := loadJito(t, enabledJito(map[string]string{"enabled": "false", "block_engine_url": `"not a url"`}), nil)
	require.NoError(t, err)
	assert.False(t, s.enabled)
	assert.Zero(t, s.tips.TipPaymentProgram, "a disabled [jito] blocks no TPU transaction")
}

func TestJitoIsOffByDefault(t *testing.T) {
	s, err := loadJito(t, nil, nil)
	require.NoError(t, err)
	assert.False(t, s.enabled)
}

func TestJitoEnabled(t *testing.T) {
	s, err := loadJito(t, enabledJito(map[string]string{"commission_bps": "800", "block_engine_tls_domain": `"be.internal"`}), nil)
	require.NoError(t, err)
	assert.True(t, s.enabled)
	assert.False(t, s.insecureSkipVerify)
	assert.Equal(t, "be.internal", s.blockEngine.ServerName)
	assert.Equal(t, solana.MustPublicKeyFromBase58("T1pyyaTNZsKv2WcRAB8oVnk93mLJw2XzjtVYqCsaHqt"), s.tips.TipPaymentProgram)
	assert.Equal(t, solana.MustPublicKeyFromBase58("4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7"), s.tips.TipDistributionProgram)
	assert.Equal(t, solana.MustPublicKeyFromBase58("8F4jGUmxF36vQ6yabnsxX6AQVXdKBhs8kGSUuRKSg8Xt"), s.tips.MerkleRootUploadAuthority)
	assert.Equal(t, uint16(800), s.tips.CommissionBps)
}

func TestJitoFlagsOverrideConfig(t *testing.T) {
	s, err := loadJito(t, enabledJito(map[string]string{"enabled": "false"}),
		map[string]string{"jito-enabled": "true", "jito-tls-cert-verify": "false", "jito-commission-bps": "10"})
	require.NoError(t, err)
	assert.True(t, s.enabled)
	assert.True(t, s.insecureSkipVerify)
	assert.Equal(t, uint16(10), s.tips.CommissionBps)
}

func TestJitoRejectsInvalidSettings(t *testing.T) {
	for name, values := range map[string]map[string]string{
		"no block engine":       {"block_engine_url": `""`},
		"bad url":               {"block_engine_url": `"ftp://be.example.com"`},
		"no tip payment":        {"tip_payment_program": `""`},
		"bad tip distribution":  {"tip_distribution_program": `"nope"`},
		"no merkle authority":   {"merkle_root_upload_authority": `""`},
		"commission over 10000": {"commission_bps": "10001"},
		"negative commission":   {"commission_bps": "-1"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := loadJito(t, enabledJito(values), nil)
			assert.Error(t, err)
		})
	}
}
