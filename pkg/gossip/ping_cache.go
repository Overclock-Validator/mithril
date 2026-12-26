package gossip

import (
	"container/list"
	"crypto/ed25519"
	"net/netip"
	"sync"
	"time"
)

const (
	pingCacheVerifiedFor  = 20 * time.Minute
	pingCacheRetryDelay   = 2 * time.Second
	pingCacheChallengeFor = time.Minute
)

type pingCacheKey struct {
	identity Pubkey
	addr     netip.AddrPort
}

type pingCachePeer struct {
	key           pingCacheKey
	hash          Hash
	lastPing      time.Time
	verifiedUntil time.Time
	pending       bool
}

// PingCache remembers which identities answered a ping at which UDP address. A
// signed request does not prove where it was sent from, so a server that sends
// more than it receives must check the source first. It is bounded, dropping the
// least recently used entry, and safe for concurrent use.
type PingCache struct {
	mu       sync.Mutex
	maxPeers int
	peers    map[pingCacheKey]*list.Element
	order    list.List
}

func NewPingCache(maxPeers int) *PingCache {
	return &PingCache{maxPeers: max(maxPeers, 1), peers: make(map[pingCacheKey]*list.Element)}
}

// Check reports whether peer is verified at addr. If it is not, ping is the
// challenge to send, or nil if one was sent moments ago.
func (p *PingCache) Check(peer Pubkey, addr netip.AddrPort, identity ed25519.PrivateKey, now time.Time) (verified bool, ping *Ping, err error) {
	key := pingCacheKey{identity: peer, addr: addr}
	p.mu.Lock()
	defer p.mu.Unlock()
	element := p.peers[key]
	if element != nil {
		p.order.MoveToBack(element)
		known := element.Value.(*pingCachePeer)
		if now.Before(known.verifiedUntil) && !now.Before(known.lastPing) {
			return true, nil, nil
		}
		if !now.Before(known.lastPing) && now.Sub(known.lastPing) < pingCacheRetryDelay {
			return false, nil, nil
		}
	}
	challenge, err := newPing(identity)
	if err != nil {
		return false, nil, err
	}
	if element == nil {
		if len(p.peers) >= p.maxPeers {
			oldest := p.order.Front()
			delete(p.peers, oldest.Value.(*pingCachePeer).key)
			p.order.Remove(oldest)
		}
		element = p.order.PushBack(&pingCachePeer{key: key})
		p.peers[key] = element
	}
	known := element.Value.(*pingCachePeer)
	known.hash, known.lastPing, known.pending = hashPingToken(challenge.Token), now, true
	known.verifiedUntil = time.Time{}
	return false, &challenge, nil
}

// Outstanding reports whether hash answers a ping sent to peer at addr. Use it
// to drop unsolicited pongs before paying for their signature.
func (p *PingCache) Outstanding(peer Pubkey, hash Hash, addr netip.AddrPort, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	element := p.peers[pingCacheKey{identity: peer, addr: addr}]
	return element != nil && element.Value.(*pingCachePeer).awaits(hash, now)
}

func (p *pingCachePeer) awaits(hash Hash, now time.Time) bool {
	return p.pending && p.hash == hash && !now.Before(p.lastPing) && now.Sub(p.lastPing) <= pingCacheChallengeFor
}

// Accept marks peer verified at addr if hash answers its outstanding ping. The
// caller has checked the pong's signature.
func (p *PingCache) Accept(peer Pubkey, hash Hash, addr netip.AddrPort, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	element := p.peers[pingCacheKey{identity: peer, addr: addr}]
	if element == nil {
		return false
	}
	known := element.Value.(*pingCachePeer)
	if !known.awaits(hash, now) {
		return false
	}
	known.pending = false
	known.verifiedUntil = now.Add(pingCacheVerifiedFor)
	p.order.MoveToBack(element)
	return true
}
