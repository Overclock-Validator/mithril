package gossip

import (
	"crypto/ed25519"
	"net/netip"
	"testing"
	"time"
)

func TestPingCacheIdentityAddressExpiryAndBound(t *testing.T) {
	_, server, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0)
	peer, addr := Pubkey{1}, netip.MustParseAddrPort("127.0.0.1:1234")
	cache := NewPingCache(2)
	verified, ping, err := cache.Check(peer, addr, server, now)
	if err != nil || verified || ping == nil || !ping.Verify() {
		t.Fatalf("initial check: %v %v %v", verified, ping, err)
	}
	if verified, retry, err := cache.Check(peer, addr, server, now.Add(time.Millisecond)); err != nil || verified || retry != nil {
		t.Fatal("challenge retries were not throttled")
	}
	hash := hashPingToken(ping.Token)
	if cache.Accept(peer, Hash{9}, addr, now) {
		t.Fatal("wrong challenge accepted")
	}
	if cache.Accept(Pubkey{2}, hash, addr, now) {
		t.Fatal("wrong identity accepted")
	}
	if cache.Accept(peer, hash, netip.MustParseAddrPort("127.0.0.1:1235"), now) {
		t.Fatal("pong from another UDP source accepted")
	}
	if !cache.Outstanding(peer, hash, addr, now) || !cache.Accept(peer, hash, addr, now) {
		t.Fatal("matching pong rejected")
	}
	if cache.Outstanding(peer, hash, addr, now) || cache.Accept(peer, hash, addr, now.Add(time.Second)) {
		t.Fatal("replayed pong renewed authorization")
	}
	if verified, ping, err := cache.Check(peer, addr, server, now.Add(time.Second)); err != nil || !verified || ping != nil {
		t.Fatal("verified peer rejected")
	}
	later := now.Add(pingCacheVerifiedFor)
	verified, ping, err = cache.Check(peer, addr, server, later)
	if err != nil || verified || ping == nil {
		t.Fatal("expired peer was not rechallenged")
	}
	if cache.Accept(peer, hash, addr, later) {
		t.Fatal("old challenge accepted after a new one")
	}
	hash = hashPingToken(ping.Token)
	if cache.Accept(peer, hash, addr, later.Add(pingCacheChallengeFor+time.Nanosecond)) {
		t.Fatal("expired challenge accepted")
	}
	for port := uint16(1235); port < 1245; port++ {
		if _, _, err := cache.Check(peer, netip.AddrPortFrom(addr.Addr(), port), server, now); err != nil {
			t.Fatal(err)
		}
	}
	if len(cache.peers) != 2 || cache.order.Len() != 2 {
		t.Fatal("cache exceeded its bound")
	}
	if cache.Accept(peer, hash, addr, later) {
		t.Fatal("evicted challenge remained authorized")
	}
}
