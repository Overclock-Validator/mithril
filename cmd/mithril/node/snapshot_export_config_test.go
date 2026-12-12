package node

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/snapshot"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

func TestResolveSnapshotExportSettingsDefaults(t *testing.T) {
	viper.Reset()
	t.Cleanup(viper.Reset)

	origOverride := backtestSnapshotOverride
	origFlag := snapshotExportFlag
	origDir := snapshotExportDir
	t.Cleanup(func() {
		backtestSnapshotOverride = origOverride
		snapshotExportFlag = origFlag
		snapshotExportDir = origDir
	})
	backtestSnapshotOverride = nil

	outDir := t.TempDir()

	// Disabled by default
	snapshotExportFlag = false
	_, ok := resolveSnapshotExportSettings(outDir)
	require.False(t, ok)

	// CLI --snapshot-export applies 25k/1k Agave slot cadence + tandem 200 MiB/s defaults into <snapshots>/exports
	snapshotExportFlag = true
	snapshotExportDir = ""
	cfg, ok := resolveSnapshotExportSettings(outDir)
	require.True(t, ok)
	require.Equal(t, filepath.Join(outDir, "exports"), cfg.outputDir)
	require.Equal(t, uint64(25000), cfg.fullIntervalSlots)
	require.Equal(t, uint64(1000), cfg.incrIntervalSlots)
	require.Equal(t, replay.SnapshotTimingTandem, cfg.timingMode)
	require.Equal(t, int64(200), cfg.throttleMBps)

	svc, err := configureSnapshotService(t.Context(), nil, nil, nil, outDir)
	require.NoError(t, err)
	require.NotNil(t, svc)
	svc.Drain()
	require.DirExists(t, svc.OutputDir())

	// Invalid timing warns and falls back to tandem
	viper.Set("snapshot.export.timing", "bogus")
	viper.Set("snapshot.export.throttle_mbps", 0)
	cfg, ok = resolveSnapshotExportSettings(outDir)
	require.True(t, ok)
	require.Equal(t, replay.SnapshotTimingTandem, cfg.timingMode)
	require.Equal(t, int64(0), cfg.throttleMBps, "explicit throttle_mbps=0 must remain unthrottled")

	// Negative throttle_mbps in TOML must warn and keep tandem 200 MiB/s default rather than unthrottling
	viper.Set("snapshot.export.throttle_mbps", -10)
	cfg, ok = resolveSnapshotExportSettings(outDir)
	require.True(t, ok)
	require.Equal(t, int64(200), cfg.throttleMBps)

	// Case-insensitive timing & worker/throttle caps (L3/M22)
	viper.Set("snapshot.export.timing", " STAGGERED ")
	viper.Set("snapshot.export.zstd_concurrency", 99)
	viper.Set("snapshot.export.read_workers", 99)
	viper.Set("snapshot.export.throttle_mbps", int64(1)<<50)
	cfg, ok = resolveSnapshotExportSettings(outDir)
	require.True(t, ok)
	require.Equal(t, replay.SnapshotTimingStaggered, cfg.timingMode)
	require.Equal(t, 16, cfg.zstdConc)
	require.Equal(t, 16, cfg.readWorkers)
	require.LessOrEqual(t, cfg.throttleMBps, int64(1<<43))

	// Unbounded live incremental-only without max_incr_base_age_slots is refused (H9)
	viper.Set("snapshot.export.full_interval_slots", 0)
	viper.Set("snapshot.export.incr_interval_slots", 1000)
	viper.Set("snapshot.export.max_incr_base_age_slots", 0)
	_, ok = resolveSnapshotExportSettings(outDir)
	require.False(t, ok)

	viper.Set("snapshot.export.max_incr_base_age_slots", 5000)
	cfg, ok = resolveSnapshotExportSettings(outDir)
	require.True(t, ok)
	require.Equal(t, uint64(5000), cfg.maxIncrAgeSlots)
}

func TestValidateBacktestOptionsSnapshotFlags(t *testing.T) {
	origBt := bt
	t.Cleanup(func() { bt = origBt })

	bt.capture = "cap.zst"
	bt.snapshot = "snap.tar.zst"
	bt.accounts = ""
	bt.incremental = ""
	bt.foldBatchSlots = 0
	bt.cache = cacheNormal
	bt.txpar = 1
	bt.snapshotEmitMode = "invalid_mode"
	require.ErrorContains(t, validateBacktestOptions(), "--snapshot-emit-mode")

	bt.snapshotEmitMode = "full"
	bt.snapshotThrottleMBps = -5
	require.ErrorContains(t, validateBacktestOptions(), "non-negative")

	bt.snapshotThrottleMBps = 0
	bt.snapshotZstdConc = 32
	require.ErrorContains(t, validateBacktestOptions(), "<= 16")
	bt.snapshotZstdConc = 0

	bt.foldBatchSlots = 10
	require.ErrorContains(t, validateBacktestOptions(), "--fold-batch-slots")
	bt.foldBatchSlots = 128

	// Incr-only cannot start on incremental snapshot or --accounts without full schedule (M3).
	bt.snapshotEmitMode = "incr"
	bt.incremental = "incr.tar.zst"
	require.ErrorContains(t, validateBacktestOptions(), "incremental-only")
	bt.incremental = ""
	bt.snapshot = ""
	bt.accounts = "/tmp/accounts"
	require.ErrorContains(t, validateBacktestOptions(), "incremental-only")

	// Mode "both" defaults full=2, incr=1 and tandem throttle=200 (M2, M10).
	bt.accounts = ""
	bt.snapshot = "snap.tar.zst"
	bt.snapshotEmitMode = "both"
	bt.snapshotTiming = " TANDEM "
	bt.snapshotThrottleMBps = 0
	bt.snapshotFullEveryFolds = 0
	bt.snapshotIncrEveryFolds = 0
	require.NoError(t, validateBacktestOptions())
	ov := buildBacktestSnapshotOverride("/tmp/wd")
	require.NotNil(t, ov)
	require.Equal(t, 2, ov.fullEveryFolds)
	require.Equal(t, 1, ov.incrEveryFolds)
	require.Equal(t, replay.SnapshotTimingTandem, ov.timingMode)
	require.Equal(t, int64(200), ov.throttleMBps)
}

func TestSaveReadyStateForBootstrapRecordsIncrementalProvenance(t *testing.T) {
	dir := t.TempDir()
	man := &snapshot.SnapshotManifest{
		Bank: &snapshot.DeserializableVersionedBank{
			Slot:    472665985,
			Epoch:   1094,
			IsDelta: true,
		},
		BootstrapFullSlot:        472586129,
		BootstrapIncrementalPath: "/tmp/incremental-472586129-472665985.tar.zst",
	}
	st, err := saveReadyStateForBootstrap(dir, man, "snapshot", "mainnet", "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d")
	require.NoError(t, err)
	require.NotNil(t, st.IncrSnapshot)
	require.Equal(t, uint64(472586129), st.IncrSnapshot.BaseSlot)
	require.Equal(t, uint64(472665985), st.IncrSnapshot.Slot)

	reloaded, err := state.LoadState(dir)
	require.NoError(t, err)
	require.NotNil(t, reloaded.IncrSnapshot)
	seed := replay.NewSnapshotSeedTemplate(man, reloaded)
	require.True(t, seed.InitialBaseIsDelta)
	require.Equal(t, man.BootstrapIncrementalPath, reloaded.IncrSnapshot.Path)

	man.BootstrapIncrementalPath = "https://example.test/private/token?key=sentinel"
	_, err = saveReadyStateForBootstrap(dir, man, "snapshot", "mainnet", st.GenesisHash)
	require.NoError(t, err)
	reloaded, err = state.LoadState(dir)
	require.NoError(t, err)
	require.Equal(t, "https://example.test", reloaded.IncrSnapshot.Path)
}

func TestParseSlotNamesSupportsGenesisSlotZero(t *testing.T) {
	slot, ok := parseSlotFromSnapshotNameOK("snapshot-0-5vm6Pn5MXnkWtsQwxMu11XMmfDFLM9cjqQMhYVz3dR8J.tar.zst")
	require.True(t, ok)
	require.Equal(t, uint64(0), slot)

	base, end, ok := parseSlotsFromIncrementalNameOK("incremental-snapshot-0-42-9nEd5NpwPu4QuWdVaVKbWiUa632hLrUCsmofo7CmeZ8b.tar.zst")
	require.True(t, ok)
	require.Equal(t, uint64(0), base)
	require.Equal(t, uint64(42), end)

	_, ok = parseSlotFromSnapshotNameOK("snapshot-invalid.tar.zst")
	require.False(t, ok)
	_, ok = parseSlotFromSnapshotNameOK("snapshot-0-.tar.zst")
	require.False(t, ok)
	_, _, ok = parseSlotsFromIncrementalNameOK("incremental-snapshot-bad.tar.zst")
	require.False(t, ok)
	_, _, ok = parseSlotsFromIncrementalNameOK("incremental-snapshot-0-42-.tar.zst")
	require.False(t, ok)

	snapDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, "snapshot-corrupt.tar.zst"), nil, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, "snapshot-0-5vm6Pn5MXnkWtsQwxMu11XMmfDFLM9cjqQMhYVz3dR8J.tar.zst"), nil, 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, "incremental-snapshot-bad.tar.zst"), nil, 0o644))
	detected := detectExistingSnapshots(snapDir)
	require.Len(t, detected, 1)
	require.Equal(t, uint64(0), detected[0].slot)
	require.Equal(t, "snapshot-0-5vm6Pn5MXnkWtsQwxMu11XMmfDFLM9cjqQMhYVz3dR8J.tar.zst", detected[0].filename)

	// H4: matching local incremental pairs with its base slot; unrelated export subdir stays isolated.
	incrFile := "incremental-snapshot-0-42-9nEd5NpwPu4QuWdVaVKbWiUa632hLrUCsmofo7CmeZ8b.tar.zst"
	require.NoError(t, os.WriteFile(filepath.Join(snapDir, incrFile), nil, 0o644))
	matched := findMatchingIncremental(snapDir, 0)
	require.NotNil(t, matched)
	require.Equal(t, incrFile, matched.filename)
	require.Nil(t, findMatchingIncremental(snapDir, 999))
}

func TestIsLocalIncrementalFresh(t *testing.T) {
	require.True(t, isLocalIncrementalFresh(1000, 900, 200, nil))
	require.True(t, isLocalIncrementalFresh(1000, 1000, 200, nil))
	require.True(t, isLocalIncrementalFresh(1000, 1050, 200, nil), "slight RPC lag should still reuse fresh local incremental")
	require.False(t, isLocalIncrementalFresh(1000, 799, 200, nil))
	require.False(t, isLocalIncrementalFresh(1000, 1201, 200, nil), "far-ahead local incremental should not be reused")
	require.False(t, isLocalIncrementalFresh(1000, 1000, 200, os.ErrDeadlineExceeded))
}
