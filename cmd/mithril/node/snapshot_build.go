package node

import (
	"fmt"
	"path/filepath"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/config"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/snapshotbuild"
	"github.com/Overclock-Validator/mithril/pkg/state"
)

var snapshotCfg snapshotSettings

// snapshotSettings is the [snapshot.build] section.
type snapshotSettings struct {
	build     snapshotbuild.Config
	serve     bool
	downloads int
	serveRate int64
	parentDir string
}

const (
	defaultSnapshotReadMBs   = 200
	defaultSnapshotServeMBs  = 100
	defaultSnapshotDownloads = 4
	defaultSnapshotsKept     = 2
	// A build stops this far above the reserve at which the node itself stops.
	snapshotSpaceMargin = 1 << 30
)

func snapshotSettingsFromConfig(snapshotsDir string) (snapshotSettings, error) {
	const section = "snapshot.build."
	var firstErr error
	number := func(key string, fallback int64) int64 {
		if !config.IsSet(section + key) {
			return fallback
		}
		v := config.GetInt64(section + key)
		if v < 0 && firstErr == nil {
			firstErr = fmt.Errorf("%s%s must not be negative", section, key)
		}
		return v
	}
	s := snapshotSettings{
		build: snapshotbuild.Config{
			FullInterval:        uint64(number("full_interval_slots", 0)),
			IncrementalInterval: uint64(number("incremental_interval_slots", 0)),
			KeepFull:            int(number("max_full_snapshots", defaultSnapshotsKept)),
			BytesPerSecond:      number("max_read_mbs", defaultSnapshotReadMBs) << 20,
			MinFreeBytes:        storageMinFreeBytes + snapshotSpaceMargin,
		},
		serve:     config.GetBool(section + "serve"),
		downloads: int(number("serve_max_downloads", defaultSnapshotDownloads)),
		serveRate: number("serve_max_mbs", defaultSnapshotServeMBs) << 20,
		parentDir: config.GetString(section + "path"),
	}
	if firstErr != nil {
		return s, firstErr
	}
	if err := s.build.Validate(); err != nil {
		return s, fmt.Errorf("[snapshot.build]: %w", err)
	}
	if s.parentDir == "" && snapshotsDir != "" {
		s.parentDir = filepath.Join(snapshotsDir, "built")
	}
	if (s.building() || s.serve) && s.parentDir == "" {
		return s, fmt.Errorf("%spath or storage.snapshots must name a directory", section)
	}
	return s, nil
}

func (s *snapshotSettings) building() bool { return s.build.FullInterval > 0 }

// dir keeps each chain's archives apart, and apart from downloaded ones.
func (s *snapshotSettings) dir(genesisHash string) string {
	return filepath.Join(s.parentDir, genesisHash)
}

// open returns nil when building is off.
func (s *snapshotSettings) open(db *accountsdb.AccountsDb, st *state.MithrilState, genesisHash string) (*snapshotbuild.Builder, error) {
	if !s.building() {
		return nil, nil
	}
	chain, err := snapshotbuild.ChainFromState(st)
	if err != nil {
		return nil, err
	}
	cfg := s.build
	cfg.Dir = s.dir(genesisHash)
	b, err := snapshotbuild.Open(db, cfg, chain, st.LastRootedSlot)
	if err != nil {
		return nil, err
	}
	incremental := "no incremental ones"
	if cfg.IncrementalInterval > 0 {
		incremental = fmt.Sprintf("an incremental one every %d slots", cfg.IncrementalInterval)
	}
	mlog.Log.Infof("snapshot: building a full snapshot every %d slots and %s in %s", cfg.FullInterval, incremental, cfg.Dir)
	return b, nil
}
