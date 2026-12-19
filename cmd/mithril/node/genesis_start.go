package node

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/Overclock-Validator/mithril/pkg/genesis"
	"github.com/Overclock-Validator/mithril/pkg/genesisinit"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/snapshot"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/gagliardetto/solana-go"
)

// genesisStart is set when storage.accounts holds a store made by
// `mithril genesis init`. Such a node needs no snapshot, and its first
// validator needs neither an RPC endpoint nor a gossip entrypoint: the store
// already names the chain, and there is nobody to ask yet.
var genesisStart *genesisNode

type genesisNode struct {
	hash     string
	schedule sealevel.SysvarEpochSchedule
	parent   *replay.GenesisReplayBootstrap
	ready    bool // completed by `genesis init`, not yet taken over
}

func loadGenesisStart(ctx context.Context, root string) (*genesisNode, error) {
	kind, err := state.InspectGenesisLaunch(root)
	if err != nil || kind == state.NoGenesisStore {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s, err := state.LoadState(root)
	if err != nil {
		return nil, err
	}
	g, hash, err := genesis.ReadGenesisFromFile(filepath.Join(root, "genesis.bin"))
	if err != nil {
		return nil, err
	}
	name := solana.Hash(*hash).String()
	if name != s.GenesisHash {
		return nil, fmt.Errorf("AccountsDB %s holds genesis %s but its state names %s", root, name, s.GenesisHash)
	}
	parent, err := replay.NewGenesisReplayBootstrap(ctx, g)
	if err != nil {
		return nil, err
	}
	return &genesisNode{
		hash:   name,
		parent: parent,
		ready:  kind == state.GenesisStoreReady,
		schedule: sealevel.SysvarEpochSchedule{
			SlotsPerEpoch:            g.EpochSchedule.SlotPerEpoch,
			LeaderScheduleSlotOffset: g.EpochSchedule.LeaderScheduleSlotOffset,
			Warmup:                   g.EpochSchedule.Warmup,
			FirstNormalEpoch:         g.EpochSchedule.FirstNormalEpoch,
			FirstNormalSlot:          g.EpochSchedule.FirstNormalSlot,
		},
	}, nil
}

// takeOver makes the store this node's live store and pins the bootstrap mode:
// every other mode could replace the store with a snapshot.
func (g *genesisNode) takeOver(ctx context.Context, root, cluster string) error {
	switch bootstrapMode {
	case "auto", "accountsdb":
		bootstrapMode = "accountsdb"
	default:
		return fmt.Errorf("bootstrap.mode=%q would replace the genesis store in %s; use auto, or point storage.accounts at another directory", bootstrapMode, root)
	}
	if g.ready {
		if _, err := genesisinit.PromoteToLive(ctx, root, cluster); err != nil {
			return err
		}
		g.ready = false
		mlog.Log.Infof("starting cluster %s from genesis %s", cluster, g.hash)
	}
	replay.SetLiveGenesisParent(g.parent)
	return nil
}

func (g *genesisNode) shredVersion(configured int) (int, error) {
	derived := int(turbine.ShredVersionFromGenesisHash(solana.MustHashFromBase58(g.hash)))
	if configured != 0 && configured != derived {
		return 0, fmt.Errorf("turbine.shred_version is %d, but genesis %s has shred version %d", configured, g.hash, derived)
	}
	return derived, nil
}

// manifest stands in for the snapshot manifest. Startup reads only the base
// slot and its epoch from it; the replay seed is in the state file.
func (g *genesisNode) manifest() *snapshot.SnapshotManifest {
	return &snapshot.SnapshotManifest{Bank: &snapshot.DeserializableVersionedBank{EpochSchedule: g.schedule}}
}
