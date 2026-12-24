package replay

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// Of the feature accounts read once per epoch, only the activated ones are
// kept to preload and to build the feature set: they can no longer change. A
// pending or absent gate can change within the epoch, so a replay must read
// it as of its own slot; an account at a gate's address that is not a
// feature account is not one.
func TestFeaturePreloadKeepsOnlyActivatedFeatures(t *testing.T) {
	gates := []features.FeatureGate{
		{Name: "active", Address: solana.PublicKey{1}},
		{Name: "pending", Address: solana.PublicKey{2}},
		{Name: "absent", Address: solana.PublicKey{3}},
		{Name: "foreign", Address: solana.PublicKey{4}},
		{Name: "empty", Address: solana.PublicKey{5}},
	}
	activated := append([]byte{1}, 9, 0, 0, 0, 0, 0, 0, 0) // Some(slot 9)
	loaded := []*accounts.Account{
		{Key: gates[0].Address, Owner: addresses.FeatureAddr, Lamports: 1, Data: activated},
		{Key: gates[1].Address, Owner: addresses.FeatureAddr, Lamports: 1, Data: []byte{0, 0, 0, 0, 0, 0, 0, 0, 0}},
		nil,
		{Key: gates[3].Address, Owner: addresses.SystemProgramAddr, Lamports: 1, Data: activated},
		{Key: gates[4].Address, Owner: addresses.FeatureAddr, Lamports: 0, Data: activated},
	}
	kept, err := settledFeatures(gates, loaded)
	require.NoError(t, err)
	require.Equal(t, []solana.PublicKey{gates[0].Address}, kept.settledKeys)
	require.Equal(t, []*accounts.Account{loaded[0]}, kept.settledAccts)
	require.Len(t, kept.activated, 1)
	require.Equal(t, "active", kept.activated[0].gate.Name)
	require.EqualValues(t, 9, kept.activated[0].activatedAt)

	// A feature account that does not decode is an error, not a skipped gate.
	loaded[1] = &accounts.Account{Key: gates[1].Address, Owner: addresses.FeatureAddr, Lamports: 1, Data: []byte{1, 2}}
	_, err = settledFeatures(gates, loaded)
	require.Error(t, err)
}
