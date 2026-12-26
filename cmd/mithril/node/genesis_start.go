package node

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/alpenglow"
	"github.com/Overclock-Validator/mithril/pkg/genesis"
	"github.com/Overclock-Validator/mithril/pkg/genesisinit"
	"github.com/Overclock-Validator/mithril/pkg/global"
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

// votingResume is what a validator's own files prove about its earlier votes.
type votingResume struct {
	exactHistory bool   // every vote it ever published is known
	leaderFrom   uint64 // first slot it may lead; 0 is no limit
	lastSlot     uint64 // last slot it is known to have reached
}

// advance moves slot to the newest leader window consensus has opened. A window
// whose slots were all skipped leaves no block for replay to follow.
func (r *votingResume) advance(slot uint64, parent func(uint64) alpenglow.BlockProductionParent) uint64 {
	window := slot - slot%alpenglow.LeaderWindowSlots
	for parent(window).Kind == alpenglow.BlockProductionParentMissedWindow {
		window += alpenglow.LeaderWindowSlots
	}
	return max(slot, window)
}

// votingResume decides how a validator rejoins a network that may have stopped
// as a whole. The ordinary startup cutoff skips about two leader windows, which
// is fine while others keep voting. If everyone stopped, nobody would ever
// vote on the slots inside the cutoff and the network could not continue.
//
// The default vote history is synced to disk before a vote leaves the node, so
// an intact file already rules out a conflicting vote. Without one, only a node
// that starts at genesis may skip the cutoff. Reserved histories keep it: they
// may lose votes, and have their own recovery rule.
//
// Blocks are broadcast before the vote on them, so the history cannot say which
// leader slots were started. The window after its last slot is left alone.
func (g *genesisNode) votingResume(historyDir string, identity solana.PublicKey, root uint64) (*votingResume, error) {
	history, err := alpenglow.LoadVoteHistory(historyDir, identity)
	if errors.Is(err, alpenglow.ErrVoteHistoryNotFound) {
		return &votingResume{exactHistory: root == 0, lastSlot: root}, nil
	}
	if err != nil {
		return nil, err
	}
	last := max(history.Root, root)
	for slot := range history.VotesCast {
		last = max(last, slot)
	}
	next := last + 1
	return &votingResume{
		exactHistory: !history.ReservationRequired,
		lastSlot:     last,
		leaderFrom:   next - next%alpenglow.LeaderWindowSlots + alpenglow.LeaderWindowSlots,
	}, nil
}

// replayStoredBlocks sends the shreds this node kept for slots after root to
// its own shred port, where they are verified like any others. A node usually
// repairs those blocks from its peers, but after a full stop there may be no
// peer that has them, least of all the blocks this node produced last.
func (g *genesisNode) replayStoredBlocks(ctx context.Context, spoolDir, shredAddr string, root uint64) {
	files := storedShredFiles(spoolDir, root)
	if len(files) == 0 {
		return
	}
	conn, err := net.Dial("udp", shredAddr)
	if err != nil {
		mlog.Log.Warnf("stored blocks after slot %d are not replayed: %v", root, err)
		return
	}
	defer conn.Close()
	mlog.Log.Infof("replaying %d stored slots after slot %d", len(files), root)
	// The shred port opens later in startup and a burst can overflow it, so
	// repeat what replay has not reached yet.
	for range 15 {
		for _, file := range files {
			if file.slot <= global.ReplayFrontier() {
				continue
			}
			packets, _, err := turbine.ReadSpoolFileIntact(file.path)
			if err != nil {
				mlog.Log.FileOnlyf("stored slot %d: %v", file.slot, err)
				continue
			}
			for i, packet := range packets {
				_, _ = conn.Write(packet)
				if i%64 == 63 {
					time.Sleep(time.Millisecond)
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
		if global.ReplayFrontier() >= files[len(files)-1].slot {
			return
		}
	}
}

type storedSlot struct {
	slot uint64
	path string
}

// storedShredFiles lists the slots after root in the shred spool and in the
// repair history, which holds the blocks this node produced.
func storedShredFiles(spoolDir string, root uint64) []storedSlot {
	var files []storedSlot
	for _, dir := range []string{spoolDir, turbine.RepairHistoryDir(spoolDir)} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, entry := range entries {
			if slot, ok := turbine.SpoolSlotFromName(entry.Name()); ok && slot > root {
				files = append(files, storedSlot{slot: slot, path: filepath.Join(dir, entry.Name())})
			}
		}
	}
	slices.SortFunc(files, func(a, b storedSlot) int { return int(int64(a.slot) - int64(b.slot)) })
	return files
}
