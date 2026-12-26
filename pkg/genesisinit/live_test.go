package genesisinit

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/genesis"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/stretchr/testify/require"
)

func TestPromoteToLive(t *testing.T) {
	root := filepath.Join(t.TempDir(), "db")
	metadata, err := initialize(t.Context(), genesisFixtureFor(t, genesis.MainnetProfile), root, nil)
	require.NoError(t, err)
	kind, err := state.InspectGenesisLaunch(root)
	require.NoError(t, err)
	require.Equal(t, state.GenesisStoreReady, kind)

	s, err := PromoteToLive(t.Context(), root, "localtest")
	require.NoError(t, err)
	require.True(t, s.IsGenesisLive())
	kind, err = state.InspectGenesisLaunch(root)
	require.NoError(t, err)
	require.Equal(t, state.GenesisStoreLive, kind)
	require.ErrorContains(t, state.RejectGenesisLaunch(root), "preserved")

	loaded, err := state.CheckAndLoadValidState(root)
	require.NoError(t, err)
	require.Equal(t, uint32(state.GenesisLiveStateSchemaVersion), loaded.StateSchemaVersion)
	require.Equal(t, "localtest", loaded.Cluster)
	require.Equal(t, uint64(1), loaded.GetResumeSlot())
	require.Equal(t, metadata.BankHash, loaded.ManifestParentBankhash)

	// A live store is no longer the untouched slot-0 store.
	_, err = PromoteToLive(t.Context(), root, "localtest")
	require.Error(t, err)
	// It still needs the files that prove its origin.
	require.NoError(t, os.Remove(filepath.Join(root, state.GenesisBankFileName)))
	_, err = state.CheckAndLoadValidState(root)
	require.Error(t, err)
}

func TestPromoteToLiveRefusesDevelopmentProfile(t *testing.T) {
	root := filepath.Join(t.TempDir(), "db")
	_, err := initialize(t.Context(), genesisFixture(t), root, nil)
	require.NoError(t, err)
	_, err = PromoteToLive(t.Context(), root, "localtest")
	require.ErrorContains(t, err, "cannot run live")
	kind, err := state.InspectGenesisLaunch(root)
	require.NoError(t, err)
	require.Equal(t, state.GenesisStoreReady, kind, "a refused promotion must leave the store unchanged")
}
