package turbine

import (
	"context"
	"crypto/ed25519"
	"net"
	"net/netip"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/gossip"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestTrustedShredSourcesMatch(t *testing.T) {
	sources := newTrustedShredSources([]netip.AddrPort{
		netip.MustParseAddrPort("10.0.0.5:0"),
		netip.MustParseAddrPort("10.0.0.6:8001"),
	})
	require.True(t, sources.match(&net.UDPAddr{IP: net.IPv4(10, 0, 0, 5), Port: 1234}))
	require.True(t, sources.match(&net.UDPAddr{IP: net.ParseIP("::ffff:10.0.0.5"), Port: 1}), "IPv4-mapped sources match")
	require.True(t, sources.match(&net.UDPAddr{IP: net.IPv4(10, 0, 0, 6), Port: 8001}))
	require.False(t, sources.match(&net.UDPAddr{IP: net.IPv4(10, 0, 0, 6), Port: 8002}))
	require.False(t, sources.match(&net.UDPAddr{IP: net.IPv4(10, 0, 0, 7), Port: 8001}))
	require.False(t, sources.match(nil))
	require.False(t, newTrustedShredSources(nil).match(&net.UDPAddr{IP: net.IPv4(10, 0, 0, 5), Port: 1}))
}

// A validator's forwarded copy of a last-FEC-set shred is signed by that
// validator, not by this node's Turbine parent. From an unknown sender it is
// dropped; from a trusted forwarder it is assembled but not relayed.
func TestReceiverTakesForwardedResignedShredOnlyFromTrustedSource(t *testing.T) {
	leaderPub, leaderKey := testIdentity(t)
	pubA, keyA := testIdentity(t)
	pubB, keyB := testIdentity(t)
	forwarderPub, forwarderKey := testIdentity(t)
	keys := map[solana.PublicKey]ed25519.PrivateKey{pubA: keyA, pubB: keyB}
	peers := &mutableTVUPeers{peers: []gossip.TVUPeer{
		{Pubkey: gossip.Pubkey(pubA), TVUAddr: &net.UDPAddr{IP: net.IPv4(127, 3, 0, 1), Port: 8001}},
		{Pubkey: gossip.Pubkey(pubB), TVUAddr: &net.UDPAddr{IP: net.IPv4(127, 3, 0, 2), Port: 8002}},
		{Pubkey: gossip.Pubkey(forwarderPub), TVUAddr: &net.UDPAddr{IP: net.IPv4(127, 3, 0, 9), Port: 8009}},
	}}
	stakes := map[solana.PublicKey]uint64{leaderPub: 100, pubA: 10, pubB: 20}
	gen := ShredGenerator{Slot: 95, ParentSlot: 94, Version: 44}
	packets, _, _, _, err := gen.MakeShredsFromData(solana.PrivateKey(leaderKey), nil, true, solana.Hash{9}, 0, 0)
	require.NoError(t, err)
	shred, err := ParseShred(packets[0])
	require.NoError(t, err)
	_, _, resigned, ok := merkleVariantInfo(shred.Variant)
	require.True(t, ok)
	require.True(t, resigned, "the test needs a shred that carries a relay signature")

	// Pick a self with a Turbine parent, so the relay signature is checked.
	id := ShredID{Slot: shred.Slot, Index: shred.Index, Type: shred.Type}
	nodes := NewRetransmitClusterNodes(ClusterNodesConfig{Self: pubA, TVUPeers: peers.peers[:2], Stakes: stakes, UseChaCha8: true})
	selfPub := nodes.nodes[nodes.retransmitShuffle(leaderPub, id)[1]].pubkey
	root, err := shred.MerkleRoot()
	require.NoError(t, err)
	offset, err := shred.retransmitterSignatureOffset()
	require.NoError(t, err)
	copy(packets[0][offset:offset+ed25519.SignatureSize], ed25519.Sign(forwarderKey, root[:]))
	forwarder := &net.UDPAddr{IP: net.IPv4(198, 51, 100, 7), Port: 20000}

	newReceiver := func(trusted []netip.AddrPort) (*UDPReceiver, *captureBatchSender) {
		receiver := NewUDPReceiver("127.0.0.1:0")
		receiver.SetShredVersion(44)
		receiver.SetLeaderForSlot(func(uint64) (solana.PublicKey, bool) { return leaderPub, true })
		receiver.SetTrustedShredSources(trusted)
		sender := newCaptureBatchSender()
		retransmitter, err := newRetransmitterWithSenders(RetransmitConfig{
			Identity:   identityHolder(t, keys[selfPub]),
			Peers:      peers,
			Stakes:     func(uint64) map[solana.PublicKey]uint64 { return stakes },
			UseChaCha8: true,
		}, []packetBatchSender{sender})
		require.NoError(t, err)
		receiver.retransmitter = retransmitter
		return receiver, sender
	}
	packet := func() []byte { return append([]byte(nil), packets[0]...) }

	receiver, sender := newReceiver(nil)
	require.True(t, receiver.processPacket(context.Background(), nil, packet(), forwarder, false))
	stats := receiver.Stats()
	require.Equal(t, uint64(1), stats.SignatureErrors, "an unknown sender's re-signed copy is dropped")
	require.Equal(t, uint64(1), stats.Retransmit.InvalidParentSignatures)
	require.Zero(t, stats.TrustedSourceShreds)
	require.Zero(t, stats.TrustedSourceFirst)
	require.Empty(t, sender.packets())

	receiver, sender = newReceiver([]netip.AddrPort{netip.AddrPortFrom(netip.MustParseAddr("198.51.100.7"), 0)})
	require.True(t, receiver.processPacket(context.Background(), nil, packet(), forwarder, false))
	require.True(t, receiver.processPacket(context.Background(), nil, packet(), forwarder, false))
	stats = receiver.Stats()
	require.Zero(t, stats.SignatureErrors)
	require.Zero(t, stats.AssemblyErrors)
	require.Equal(t, uint64(2), stats.TrustedSourceShreds)
	require.Equal(t, uint64(1), stats.TrustedSourceFirst)
	require.Equal(t, uint64(1), stats.TrustedSourceDuplicates)
	require.Zero(t, stats.Retransmit.Submitted, "a forwarded copy is not relayed onward")
	require.Empty(t, sender.packets())

	// A trusted address on the repair socket keeps the repair path's rules.
	require.True(t, receiver.processPacket(context.Background(), nil, packet(), forwarder, true))
	require.Equal(t, uint64(2), receiver.Stats().TrustedSourceShreds)
}
