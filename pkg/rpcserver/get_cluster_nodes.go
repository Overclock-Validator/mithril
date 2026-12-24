package rpcserver

import (
	"context"
	"fmt"
	"net/netip"

	"github.com/Overclock-Validator/mithril/pkg/gossip"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

type ClusterNode struct {
	Pubkey          solana.PublicKey `json:"pubkey"`
	Gossip          netip.AddrPort   `json:"gossip"`
	TVU             *netip.AddrPort  `json:"tvu"`
	TPU             *netip.AddrPort  `json:"tpu"`
	TPUQuic         *netip.AddrPort  `json:"tpuQuic"`
	TPUForwards     *netip.AddrPort  `json:"tpuForwards"`
	TPUForwardsQuic *netip.AddrPort  `json:"tpuForwardsQuic"`
	TPUVote         *netip.AddrPort  `json:"tpuVote"`
	ServeRepair     *netip.AddrPort  `json:"serveRepair"`
	RPC             *netip.AddrPort  `json:"rpc"`
	Pubsub          *netip.AddrPort  `json:"pubsub"`
	ShredVersion    uint16           `json:"shredVersion"`
	FeatureSet      uint32           `json:"featureSet"`
	Version         string           `json:"version"`
	ClientID        string           `json:"clientId"`
}

// SetClusterContacts binds one gossip session. An old session stopping
// after a reconnect must not detach the new view.
func (s *RpcServer) SetClusterContacts(contacts *gossip.PublicContacts) func() {
	s.clusterContacts.Store(contacts)
	return func() { s.clusterContacts.CompareAndSwap(contacts, nil) }
}

func (s *RpcServer) GetClusterNodes(ctx context.Context, p jsonrpc.RawParams) ([]ClusterNode, error) {
	if err := validateNoParams(ctx, "getClusterNodes", p); err != nil {
		return nil, err
	}
	source := s.clusterContacts.Load()
	if source == nil {
		return nil, &NodeUnhealthyError{}
	}
	if err := acquireQueryResponse(ctx); err != nil {
		return nil, err
	}
	contacts := source.Snapshot()
	nodes := make([]ClusterNode, len(contacts))
	for i := range contacts {
		nodes[i] = clusterNode(&contacts[i])
	}
	if s.clusterContacts.Load() != source {
		return nil, &NodeUnhealthyError{}
	}
	return nodes, nil
}

func clusterNode(c *gossip.PublicContact) ClusterNode {
	socket := func(a *netip.AddrPort) *netip.AddrPort {
		if !a.IsValid() {
			return nil
		}
		return a
	}
	// The high two bits of minor encode the prerelease channel. For a
	// prerelease, the wire patch is the build number and the patch is zero.
	v := c.Version
	var version string
	if channel := v.Minor >> 14; channel != 0 {
		tag := [...]string{"", "rc", "beta", "alpha"}[channel]
		version = fmt.Sprintf("%d.%d.0-%s.%d", v.Major, v.Minor&0x3fff, tag, v.Patch)
	} else {
		version = fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
	}
	return ClusterNode{
		Pubkey: solana.PublicKey(c.Pubkey), Gossip: c.Gossip, TVU: socket(&c.TVU),
		// The v4 RPC schema keeps the retired TPU UDP fields null.
		TPUQuic: socket(&c.TPUQuic), TPUForwardsQuic: socket(&c.TPUForwardsQuic),
		TPUVote: socket(&c.TPUVote), ServeRepair: socket(&c.ServeRepair),
		RPC: socket(&c.RPC), Pubsub: socket(&c.Pubsub),
		ShredVersion: c.ShredVersion, FeatureSet: v.FeatureSet,
		Version: version, ClientID: clusterClientID(v.Client),
	}
}

func clusterClientID(id uint16) string {
	names := [...]string{
		"SolanaLabs", "JitoLabs", "Frankendancer", "Agave", "AgavePaladin", "Firedancer",
		"AgaveBam", "Sig", "Rakurai", "HarmonicFiredancer", "HarmonicAgave",
		"HarmonicFrankendancer", "FireBAM", "Raiku",
		gossip.ClientIDMithril: "Mithril", gossip.ClientIDMithrilHarmonic: "MithrilHarmonic",
	}
	if int(id) < len(names) && names[id] != "" {
		return names[id]
	}
	return fmt.Sprintf("Unknown(%d)", id)
}
