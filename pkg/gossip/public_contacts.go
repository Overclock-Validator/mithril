package gossip

import (
	"maps"
	"net/netip"
	"sync"
	"time"
)

const maxPublicContacts = 8192

// PublicContact contains only public sockets from a single signed announcement.
// No byte slices or addresses reference the receive buffer.
type PublicContact struct {
	Pubkey                                                                   Pubkey
	ShredVersion                                                             uint16
	Version                                                                  Version
	Gossip, TVU, TPUQuic, TPUForwardsQuic, TPUVote, ServeRepair, RPC, Pubsub netip.AddrPort
	outset, wallclock                                                        uint64
}

// PublicContacts is per gossip session and independent of routing peer tables.
type PublicContacts struct {
	mu        sync.Mutex
	peers     map[Pubkey]PublicContact
	nextPrune time.Time
}

func (p *PublicContacts) observe(r contactRecord, now time.Time) {
	cutoff := uint64(now.Add(-peerExpirationWindow).UnixMilli())
	if r.Wallclock <= cutoff || r.Wallclock > uint64(now.Add(time.Minute).UnixMilli()) {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.peers == nil {
		p.peers = make(map[Pubkey]PublicContact)
	}
	if !now.Before(p.nextPrune) {
		maps.DeleteFunc(p.peers, func(_ Pubkey, c PublicContact) bool { return c.wallclock <= cutoff })
		p.nextPrune = now.Add(time.Minute)
	}
	if old, ok := p.peers[r.Pubkey]; ok {
		if r.Outset < old.outset || (r.Outset == old.outset && r.Wallclock <= old.wallclock) {
			return
		}
	} else if len(p.peers) >= maxPublicContacts {
		return
	}

	// Keep the ordering watermark even for a withdrawn or private gossip
	// socket, so replaying an older announcement cannot bring it back.
	c := PublicContact{outset: r.Outset, wallclock: r.Wallclock, Gossip: publicSocket(r.GossipAddr)}
	if c.Gossip.IsValid() {
		c.Pubkey, c.ShredVersion, c.Version = r.Pubkey, r.ShredVer, r.Version
		c.TVU = publicSocket(r.TVUAddr)
		c.TPUQuic = publicSocket(r.Sockets[socketTagTPUQUIC])
		c.TPUForwardsQuic = publicSocket(r.Sockets[socketTagTPUQUICForwards])
		c.TPUVote = publicSocket(r.Sockets[socketTagTPUVote])
		c.ServeRepair = publicSocket(r.ServeRepairAddr)
		c.RPC = publicSocket(r.Sockets[socketTagRPC])
		c.Pubsub = publicSocket(r.Sockets[socketTagPubSub])
	}
	p.peers[r.Pubkey] = c
}

// Snapshot returns a caller-owned copy. Repeated delivery of the same signed
// record never extends its lifetime.
func (p *PublicContacts) Snapshot() []PublicContact {
	p.mu.Lock()
	defer p.mu.Unlock()
	cutoff := uint64(time.Now().Add(-peerExpirationWindow).UnixMilli())
	peers := make([]PublicContact, 0, len(p.peers))
	for _, c := range p.peers {
		if c.Gossip.IsValid() && c.wallclock > cutoff {
			peers = append(peers, c)
		}
	}
	return peers
}

// IsGlobalUnicast also allows private, shared, documentation and special-use networks.
var nonPublicNetworks = [...]netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("3fff::/20"),
}

func publicSocket(e contactEndpoint) netip.AddrPort {
	if !e.ok || e.port <= 0 || e.port > 65535 {
		return netip.AddrPort{}
	}
	ip := netip.AddrFrom16(e.ip).Unmap()
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || (ip.Is6() && e.ip[0]&0xe0 != 0x20) {
		return netip.AddrPort{}
	}
	for _, network := range nonPublicNetworks {
		if network.Contains(ip) {
			return netip.AddrPort{}
		}
	}
	return netip.AddrPortFrom(ip, uint16(e.port))
}
