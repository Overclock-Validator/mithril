package gossip

import (
	"crypto/ed25519"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPublicContactsVerifiedSession(t *testing.T) {
	client, err := NewClient(Config{Entrypoint: "127.0.0.1:8000", ShredVersion: 4321})
	require.NoError(t, err)
	key, signer, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	info, err := NewContactInfo(Pubkey(key), 4321, udp(net.ParseIP("8.8.8.8"), 8000), nil)
	require.NoError(t, err)
	info.Version = Version{Major: 4, Minor: 1, Patch: 2, FeatureSet: 432, Client: 1}
	require.NoError(t, info.SetSocket(socketTagTPUVote, udp(net.ParseIP("2606:4700:4700::1111"), 8001)))
	require.NoError(t, info.SetSocket(socketTagRPC, udp(net.ParseIP("10.0.0.5"), 8899)))
	require.NoError(t, info.SetSocket(socketTagPubSub, udp(net.ParseIP("127.0.0.1"), 8900)))
	v, err := signCrdsContactInfo(info, signer)
	require.NoError(t, err)
	var view PublicContacts
	ingest := func(v CrdsValue) {
		packet, err := encodePushMessage(info.Pubkey, []CrdsValue{v})
		require.NoError(t, err)
		require.NoError(t, client.handlePacket(nil, packet, nil, &view))
		clear(packet)
	}
	bad := v
	bad.Signature[0] ^= 1
	ingest(bad)
	info.ShredVer++
	other, err := signCrdsContactInfo(info, signer)
	require.NoError(t, err)
	ingest(other)
	require.Empty(t, view.Snapshot())

	ingest(v)
	contacts := view.Snapshot()
	require.Len(t, contacts, 1)
	got := contacts[0]
	require.Equal(t, info.Version, got.Version)
	require.Equal(t, info.Pubkey, got.Pubkey)
	require.Equal(t, "8.8.8.8:8000", got.Gossip.String())
	require.Equal(t, "[2606:4700:4700::1111]:8001", got.TPUVote.String())
	require.False(t, got.RPC.IsValid() || got.Pubsub.IsValid())
	contacts[0] = PublicContact{}
	require.Equal(t, got, view.Snapshot()[0])

	info.ShredVer--
	info.Wallclock++
	require.NoError(t, info.SetSocket(socketTagGossip, udp(net.ParseIP("100.64.0.1"), 8000)))
	withdrawn, err := signCrdsContactInfo(info, signer)
	require.NoError(t, err)
	ingest(withdrawn)
	ingest(v)
	require.Empty(t, view.Snapshot())
}

func TestPublicContactsBoundAndExpiry(t *testing.T) {
	now := time.Now()
	var view PublicContacts
	r := contactRecord{Wallclock: uint64(now.UnixMilli()), GossipAddr: contactEndpoint{
		ip: netip.MustParseAddr("1.1.1.1").As16(), port: 8000, ok: true,
	}}
	for i := 0; i <= maxPublicContacts; i++ {
		r.Pubkey = Pubkey{byte(i), byte(i >> 8)}
		view.observe(r, now)
	}
	require.Len(t, view.peers, maxPublicContacts)
	require.NotContains(t, view.peers, r.Pubkey)
	later := now.Add(peerExpirationWindow + time.Second)
	view.observe(r, later)
	require.NotContains(t, view.peers, r.Pubkey)
	r.Wallclock = uint64(later.UnixMilli())
	view.observe(r, later)
	require.Len(t, view.peers, 1)
	require.Contains(t, view.peers, r.Pubkey)
}
