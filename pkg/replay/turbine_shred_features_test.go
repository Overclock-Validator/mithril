package replay

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/stretchr/testify/require"
)

func TestSIMD0317RootedActivation(t *testing.T) {
	const proofActivation = uint64(476928000)
	const proofEnforcement = uint64(477360000)
	const fixedEnforcement = uint64(404352000)
	fixedActivation := uint64(403920000)
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 432000}
	inactiveData := make([]byte, 9)
	fixedData, err := features.MarshalFeatureAcct(&features.FeatureAcct{ActivatedAt: &fixedActivation})
	require.NoError(t, err)
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	t.Cleanup(db.CloseDb)
	seedDurableAccounts(t, db, []*accounts.Account{
		{Key: features.EnforceFixedFECSet.Address, Owner: addresses.FeatureAddr, Lamports: 1, Data: fixedData},
		{Key: features.EnforceCorrectProofSize.Address, Owner: addresses.FeatureAddr, Lamports: 1, Data: inactiveData},
	}, proofActivation-1)

	var policy rootedShredFeatures
	require.NoError(t, policy.refresh(db, schedule, proofActivation-1))
	require.Equal(t, turbine.ShredFeatures{}, policy.atSlot(fixedEnforcement-1))
	require.True(t, policy.atSlot(fixedEnforcement).EnforceFixedFECSet)
	require.False(t, policy.atSlot(proofEnforcement).EnforceCorrectProofSize)

	// An abandoned bank and its retry must both stage the activation from
	// the same inactive parent. Only the durable child enables wire checks.
	var writes []*accounts.Account
	for range 2 {
		active, modified, parents := scanAndEnableFeatures(db, &ReplayCtx{}, proofActivation, true)
		require.True(t, active.IsActive(features.EnforceCorrectProofSize))
		require.Len(t, modified, 1)
		require.Len(t, parents, 1)
		require.Equal(t, inactiveData, parents[0].Data)
		require.Equal(t, []byte{1, 0, 0x58, 0x6d, 0x1c, 0, 0, 0, 0}, modified[0].Data)
		require.NoError(t, policy.refresh(db, schedule, proofActivation-1))
		require.False(t, policy.atSlot(proofEnforcement).EnforceCorrectProofSize)
		writes = modified
	}
	seedDurableAccounts(t, db, writes, proofActivation)
	require.NoError(t, policy.refresh(db, schedule, proofActivation))
	require.False(t, policy.atSlot(proofEnforcement-1).EnforceCorrectProofSize)
	require.True(t, policy.atSlot(proofEnforcement).EnforceCorrectProofSize)
	require.True(t, policy.atSlot(proofEnforcement).EnforceFixedFECSet)
}

func TestDiscardUnexpectedDataCompleteStartsTheEpochAfterActivation(t *testing.T) {
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 432000}
	activation := uint64(434160000) // mainnet
	const enforcement = uint64(434592000)
	data, err := features.MarshalFeatureAcct(&features.FeatureAcct{ActivatedAt: &activation})
	require.NoError(t, err)
	dir := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	t.Cleanup(db.CloseDb)

	var policy rootedShredFeatures
	require.NoError(t, policy.refresh(db, schedule, activation-1))
	require.Equal(t, turbine.ShredFeatures{}, policy.atSlot(enforcement))

	seedDurableAccounts(t, db, []*accounts.Account{
		{Key: features.DiscardUnexpectedDataCompleteShreds.Address, Owner: addresses.FeatureAddr, Lamports: 1, Data: data},
	}, activation)
	require.NoError(t, policy.refresh(db, schedule, activation))
	require.Equal(t, turbine.ShredFeatures{}, policy.atSlot(enforcement-1))
	require.Equal(t, turbine.ShredFeatures{DiscardUnexpectedDataComplete: true}, policy.atSlot(enforcement))
}
