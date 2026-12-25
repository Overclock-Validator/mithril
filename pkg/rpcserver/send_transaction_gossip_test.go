package rpcserver

import (
	"context"
	"net/netip"
	"testing"

	"github.com/gagliardetto/solana-go"
)

func TestFetchClusterNodesFallsBackToGossipTPUs(t *testing.T) {
	leader := solana.NewWallet().PublicKey()
	addr := netip.MustParseAddrPort("127.0.0.1:24104")
	s := &RpcServer{}
	if _, err := s.fetchClusterNodes(context.Background()); err == nil {
		t.Fatal("no endpoints and no gossip source: want an error")
	}
	s.SetGossipTPUSource(func() map[solana.PublicKey]netip.AddrPort {
		return map[solana.PublicKey]netip.AddrPort{leader: addr, solana.NewWallet().PublicKey(): {}}
	})
	nodes, err := s.fetchClusterNodes(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 || nodes[0].Pubkey != leader || nodes[0].TPUQUIC == nil || *nodes[0].TPUQUIC != addr.String() {
		t.Fatalf("nodes = %+v, want only %s at %s", nodes, leader, addr)
	}
	endpoint, ok := leaderTPUEndpointFromClusterNode(nodes[0])
	if !ok || endpoint.Addr != addr || endpoint.Transport != tpuTransportQUIC {
		t.Fatalf("endpoint = %+v %v", endpoint, ok)
	}
	// Configured cluster endpoints keep precedence over gossip.
	s.clusterRPCEndpoints = []string{"http://127.0.0.1:1"}
	if _, err := s.fetchClusterNodes(context.Background()); err == nil {
		t.Fatal("with a configured endpoint the gossip source must not answer")
	}
}
