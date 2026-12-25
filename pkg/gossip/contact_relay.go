package gossip

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"net"
	"sort"
	"sync"
	"time"
)

// Agave accepts pushed values within a 15-second wallclock window.
const contactPushWindow = uint64(15 * time.Second / time.Millisecond)

const crdsMessageHeaderSize = 4 + 32 + 8

type relayContact struct {
	record    contactRecord
	version   contactVersion
	forwarded uint64
}

type contactVersion struct {
	outset    uint64
	wallclock uint64
	hash      [32]byte
}

func (record contactRecord) version() contactVersion {
	h := sha256.New()
	h.Write(record.signature[:])
	h.Write(record.data)
	v := contactVersion{outset: record.Outset, wallclock: record.Wallclock}
	copy(v.hash[:], h.Sum(nil))
	return v
}

func (v contactVersion) newerThan(old contactVersion) bool {
	// ContactInfo orders restarts first, then wallclock, then the hash of
	// the complete signed value, matching Agave's CRDS replacement rule.
	return v.outset > old.outset ||
		(v.outset == old.outset && v.wallclock > old.wallclock) ||
		(v.outset == old.outset && v.wallclock == old.wallclock && bytes.Compare(v.hash[:], old.hash[:]) > 0)
}

// maxContacts bounds the contacts held for other nodes, as Agave bounds the
// identities in its table. A contact is a few hundred bytes.
const maxContacts = 8192

// contactRelay holds the signed contacts of other nodes. Each push tick relays
// one datagram of them to every push peer, in rotation, and pull requests are
// answered from them.
type contactRelay struct {
	mu       sync.Mutex
	limit    int // zero means maxContacts
	contacts map[Pubkey]relayContact
	sequence uint64
}

func recentContact(wallclock, now, maxAge uint64) bool {
	if wallclock > now {
		return wallclock-now < contactPushWindow
	}
	return now-wallclock <= maxAge
}

// accept is called only after signature and shred-version verification.
func (r *contactRelay) accept(record contactRecord, now uint64) bool {
	if !recentContact(record.Wallclock, now, uint64(peerExpirationWindow/time.Millisecond)) {
		return false
	}
	if len(record.data)+len(record.signature)+crdsMessageHeaderSize > packetDataSize {
		return false
	}
	version := record.version()
	r.mu.Lock()
	defer r.mu.Unlock()
	old, exists := r.contacts[record.Pubkey]
	if exists {
		if !version.newerThan(old.version) {
			return false
		}
	} else if len(r.contacts) >= cmp.Or(r.limit, maxContacts) {
		var oldest Pubkey
		oldestWallclock := ^uint64(0)
		for key, contact := range r.contacts {
			if contact.record.Wallclock < oldestWallclock {
				oldest, oldestWallclock = key, contact.record.Wallclock
			}
		}
		delete(r.contacts, oldest)
	}
	if r.contacts == nil {
		r.contacts = make(map[Pubkey]relayContact)
	}
	// The receive loop reuses its datagram buffer on the next packet.
	record.data = bytes.Clone(record.data)
	r.contacts[record.Pubkey] = relayContact{record: record, version: version, forwarded: old.forwarded}
	return true
}

func (r *contactRelay) values(now uint64) []CrdsValue {
	r.mu.Lock()
	defer r.mu.Unlock()
	var keys []Pubkey
	for key, contact := range r.contacts {
		if !recentContact(contact.record.Wallclock, now, uint64(peerExpirationWindow/time.Millisecond)) {
			delete(r.contacts, key)
			continue
		}
		if recentContact(contact.record.Wallclock, now, contactPushWindow) {
			keys = append(keys, key)
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := r.contacts[keys[i]], r.contacts[keys[j]]
		if a.forwarded != b.forwarded {
			return a.forwarded < b.forwarded
		}
		return bytes.Compare(keys[i][:], keys[j][:]) < 0
	})
	var values []CrdsValue
	size := crdsMessageHeaderSize
	for _, key := range keys {
		contact := r.contacts[key]
		record := contact.record
		n := len(record.signature) + len(record.data)
		if size+n > packetDataSize {
			break
		}
		values = append(values, CrdsValue{Signature: record.signature, Data: record.data})
		size += n
		r.sequence++
		contact.forwarded = r.sequence
		r.contacts[key] = contact
	}
	return values
}

// hashes returns the value hash of every contact held.
func (r *contactRelay) hashes() [][32]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][32]byte, 0, len(r.contacts))
	for _, contact := range r.contacts {
		out = append(out, contact.version.hash)
	}
	return out
}

// addrs returns the gossip address of every contact held.
func (r *contactRelay) addrs() []*net.UDPAddr {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*net.UDPAddr, 0, len(r.contacts))
	for _, contact := range r.contacts {
		out = append(out, contact.record.GossipAddr.UDPAddr())
	}
	return out
}

// missing returns up to maxBytes of live contacts that filter's sender lacks,
// in random order, so that repeated pulls from a large table make progress.
func (r *contactRelay) missing(filter *crdsFilter, caller Pubkey, now uint64, maxBytes int) []CrdsValue {
	r.mu.Lock()
	defer r.mu.Unlock()
	var values []CrdsValue
	for key, contact := range r.contacts { // Go randomizes the order
		record := contact.record
		if key == caller || !recentContact(record.Wallclock, now, uint64(peerExpirationWindow/time.Millisecond)) ||
			!filter.missing(&contact.version.hash) {
			continue
		}
		if maxBytes -= len(record.signature) + len(record.data); maxBytes < 0 {
			break
		}
		values = append(values, CrdsValue{Signature: record.signature, Data: record.data})
	}
	return values
}
