package genesis

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func mainnetTestConfig() Config {
	c := testConfig()
	c.Profile = MainnetProfile
	return c
}

func TestMainnetProfileUsesDeployedAlpenglowAccounts(t *testing.T) {
	c := mainnetTestConfig()
	c.TestSlotsPerEpoch = 64
	g, resolved, err := Build(t.Context(), c)
	require.NoError(t, err)
	require.Equal(t, MainnetProfile, resolved.Profile)

	rows := map[solana.PublicKey]AccountEntry{}
	active := 0
	for _, a := range g.Accounts {
		rows[a.Pubkey] = a
		if a.Owner == addresses.FeatureAddr {
			active++
		}
	}
	require.Len(t, mainnetProfileFeatures(), active)
	require.Contains(t, rows, solana.PublicKey(features.Alpenglow.Address))
	require.Contains(t, rows, solana.PublicKey(features.ReduceSlotTimeTo200ms.Address))
	require.NotContains(t, rows, solana.PublicKey(features.AlpenglowGenesisV1.Address))
	require.NotContains(t, rows, solana.PublicKey(features.AlpenglowDevContext.Address))
	require.NotContains(t, rows, solana.PublicKey(features.SetLamportsPerByteTo2575.Address))
	require.Contains(t, rows, genesisCertificateAddr)
	require.NotContains(t, rows, alpenglowPDA("carlgration", features.AlpenglowGenesisV1))
	require.Equal(t, uint64(0), rows[nanosecondClockAddr].Lamports, "the first block footer creates the clock")
	reward := rows[voteRewardAddr]
	require.Equal(t, voteRewardState(64), reward.Data, "the budget account repeats the epoch length")
	require.Equal(t, uint64(1_064_880), reward.Lamports)

	// The wire form identifies its own profile and rebuilds to the same bytes.
	raw, err := Encode(g)
	require.NoError(t, err)
	decoded, _, err := Decode(raw)
	require.NoError(t, err)
	again, err := ValidateProfile(t.Context(), decoded)
	require.NoError(t, err)
	require.Equal(t, resolved, again)
	bank, err := ConstructInitialBank(t.Context(), decoded)
	require.NoError(t, err)
	require.Equal(t, MainnetProfile, bank.Frozen.Metadata.Profile)
	require.Equal(t, mainnetProfileFeatures(), bank.Frozen.Metadata.Features)
}

func TestProfileDefaultAndTampering(t *testing.T) {
	c := mainnetTestConfig()
	c.Profile = ""
	g, resolved, err := Build(t.Context(), c)
	require.NoError(t, err)
	require.Equal(t, MainnetProfile, resolved.Profile)

	for _, key := range []solana.PublicKey{genesisCertificateAddr, voteRewardAddr, solana.PublicKey(features.VoteStateV4.Address)} {
		bad := *g
		bad.Accounts = cloneEntries(g.Accounts)
		for i := range bad.Accounts {
			if bad.Accounts[i].Pubkey == key {
				bad.Accounts[i].Lamports++
			}
		}
		_, err = ValidateProfile(t.Context(), &bad)
		require.Error(t, err, key.String())
	}
	c.Accounts[0].Address = nanosecondClockAddr.String()
	_, _, err = Build(t.Context(), c)
	require.ErrorContains(t, err, "reserved")
}
