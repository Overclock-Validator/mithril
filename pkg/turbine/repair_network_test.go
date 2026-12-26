package turbine

import (
	"context"
	"crypto/ed25519"
	"net"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/gossip"
	"github.com/gagliardetto/solana-go"
)

type testNode struct {
	receiver *UDPReceiver
	gossip   *gossip.Client
	history  *RepairHistory
	stop     func()
}

func freeUDPAddr(t *testing.T) string {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	return conn.LocalAddr().String()
}

// startTestNode runs gossip and a receiver that repairs from, and serves, the
// nodes gossip finds. The first node passes no entrypoint.
func startTestNode(t *testing.T, entrypoint string) *testNode {
	t.Helper()
	_, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	holder := identityHolder(t, key)
	tvu, serve := freeUDPAddr(t), freeUDPAddr(t)
	cfg := gossip.Config{Entrypoint: entrypoint, BindAddr: "127.0.0.1:0", TVUAddr: tvu, ServeRepairAddr: serve, Identity: holder,
		PushInterval: 100 * time.Millisecond, PingInterval: 100 * time.Millisecond}
	if entrypoint == "" {
		cfg.AdvertisedIP, cfg.ShredVersion = "127.0.0.1", 7
	}
	client, err := gossip.NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	spool, err := OpenShredSpool(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	node := &testNode{receiver: NewUDPReceiver(tvu), gossip: client, history: openTestHistory(t, t.TempDir(), 1<<30)}
	leader := testShredLeader(t).PublicKey()
	node.receiver.SetShredVersion(7)
	node.receiver.SetLeaderForSlot(func(uint64) (solana.PublicKey, bool) { return leader, true })
	node.receiver.SetShredSpool(spool)
	if err := node.receiver.SetServeRepair(ServeRepairConfig{Addr: serve, Identity: holder, History: node.history}); err != nil {
		t.Fatal(err)
	}
	if err := node.receiver.SetRepairPeerSource(holder, client.RepairPeers); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 2)
	go func() { done <- client.Run(ctx) }()
	go func() { done <- node.receiver.Run(ctx) }()
	stopped := false
	node.stop = func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		for range 2 {
			if err := <-done; err != nil && ctx.Err() == nil {
				t.Error(err)
			}
		}
	}
	t.Cleanup(node.stop)
	if err := <-node.receiver.Ready(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "gossip to start", func() bool { return client.AdvertisedGossipAddr() != nil })
	return node
}

func (n *testNode) repair(t *testing.T, want map[uint64]solana.Hash) {
	t.Helper()
	first, last := ^uint64(0), uint64(0)
	for slot := range want {
		first, last = min(first, slot), max(last, slot)
	}
	n.receiver.SetRetentionFloor(first)
	n.receiver.PrioritizeRepairRange(first, last)
	timeout := time.After(20 * time.Second)
	for got := 0; got < len(want); got++ {
		select {
		case blk := <-n.receiver.Blocks():
			if id, ok := want[blk.Slot]; !ok || blk.AlpenglowBlockID != id {
				t.Fatalf("slot %d arrived with block ID %s, want %s", blk.Slot, solana.Hash(blk.AlpenglowBlockID), id)
			}
			n.receiver.AcknowledgeBlockDelivery(blk.Slot)
		case <-timeout:
			t.Fatalf("repaired %d of %d slots: %+v", got, len(want), n.receiver.Stats().Repair)
		}
	}
}

// A node that missed whole blocks finds their producer through gossip and
// repairs them from it. A third node then gets them from the second, after the
// producer has left.
func TestNodesRepairBlocksFromEachOther(t *testing.T) {
	producer := startTestNode(t, "")
	want := make(map[uint64]solana.Hash)
	parent := solana.Hash{1}
	for slot := uint64(200); slot < 204; slot++ {
		parent, _ = produceBlock(t, slot, slot-1, parent, producer.history)
		want[slot] = parent
	}

	second := startTestNode(t, producer.gossip.AdvertisedGossipAddr().String())
	second.repair(t, want)
	if served := producer.receiver.Stats().ServeRepair.Served; served == 0 {
		t.Fatal("the blocks did not come from the producer")
	}

	third := startTestNode(t, second.gossip.AdvertisedGossipAddr().String())
	producer.stop()
	third.repair(t, want)
	if served := second.receiver.Stats().ServeRepair.Served; served == 0 {
		t.Fatal("the blocks did not come from the second node")
	}
}
