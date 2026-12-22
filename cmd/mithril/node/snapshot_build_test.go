package node

import (
	"path/filepath"
	"testing"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

func TestSnapshotBuildSettings(t *testing.T) {
	old := storageMinFreeBytes
	t.Cleanup(func() { viper.Reset(); storageMinFreeBytes = old })
	storageMinFreeBytes = 32 << 30
	read := func(values map[string]any) (snapshotSettings, error) {
		viper.Reset()
		for key, v := range values {
			viper.Set("snapshot.build."+key, v)
		}
		return snapshotSettingsFromConfig("/snaps")
	}

	s, err := read(nil)
	require.NoError(t, err)
	require.False(t, s.building())
	require.False(t, s.serve)
	b, err := s.open(nil, nil, "G")
	require.NoError(t, err)
	require.Nil(t, b, "off by default")

	s, err = read(map[string]any{"full_interval_slots": 25000, "incremental_interval_slots": 500, "serve": true})
	require.NoError(t, err)
	require.Equal(t, uint64(25000), s.build.FullInterval)
	require.Equal(t, uint64(500), s.build.IncrementalInterval)
	require.Equal(t, filepath.Join("/snaps", "built", "G"), s.dir("G"))
	require.Equal(t, int64(200<<20), s.build.BytesPerSecond)
	require.Greater(t, s.build.MinFreeBytes, storageMinFreeBytes, "a snapshot stops before the node would")

	s, err = read(map[string]any{"full_interval_slots": 25000})
	require.NoError(t, err)
	require.Zero(t, s.build.IncrementalInterval, "full snapshots only")
	_, err = read(map[string]any{"incremental_interval_slots": 500})
	require.Error(t, err, "an incremental snapshot needs a full one")
	_, err = read(map[string]any{"full_interval_slots": -1})
	require.ErrorContains(t, err, "full_interval_slots must not be negative")

	viper.Reset()
	viper.Set("snapshot.build.serve", true)
	_, err = snapshotSettingsFromConfig("")
	require.ErrorContains(t, err, "must name a directory")
}
