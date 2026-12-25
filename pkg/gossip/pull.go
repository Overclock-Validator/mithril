package gossip

import (
	"fmt"
	"math/rand/v2"
	"net"
	"net/netip"
	"time"
)

const (
	// maxPullRequestsPerTick bounds outbound pull requests per tick, so that a
	// large table does not turn into a flood.
	maxPullRequestsPerTick = 8
	// firstPullDelay starts the pull schedule of a fresh node, which then
	// doubles up to the ping interval. The first request to a peer only brings
	// its ping, so waiting a full interval for the second would leave the node
	// alone for that long.
	firstPullDelay = 500 * time.Millisecond
	// maxPullAnswerBytes bounds the answer to one request, and
	// pullAnswerBytesPerSecond all answers together.
	maxPullAnswerBytes       = 32 * packetDataSize
	pullAnswerBytesPerSecond = 1 << 20
	// maxPingedPeers bounds the cache of peers that proved their address.
	maxPingedPeers = 4 * maxContacts
	// pullWallclockWindow is how far a caller's clock may be off, as in Agave.
	pullWallclockWindow = uint64(15 * time.Second / time.Millisecond)
)

// encodePullRequest builds Protocol::PullRequest(filter, our ContactInfo).
func encodePullRequest(value CrdsValue, filter *crdsFilter) ([]byte, error) {
	var e encoder
	e.variant(protocolPullRequest)
	filter.encode(&e)
	value.encode(&e)
	if len(e.bytes()) > packetDataSize {
		return nil, fmt.Errorf("pull request size %d exceeds packet size %d", len(e.bytes()), packetDataSize)
	}
	return e.bytes(), nil
}

// sendPullRequests asks a few random nodes for the contacts this one lacks. A
// node that has not seen us yet answers with a ping first, so the answer comes
// on a later tick.
func (c *Client) sendPullRequests(conn *net.UDPConn) error {
	value, _, err := c.currentContactValue()
	if err != nil {
		return err
	}
	filter := newCrdsFilter(c.relay.hashes())
	packet, err := encodePullRequest(value, &filter)
	if err != nil {
		return err
	}
	targets := make(map[udpAddrKey]*net.UDPAddr)
	for _, addr := range append(c.currentPeers(), c.relay.addrs()...) {
		if key, ok := makeUDPAddrKey(addr); ok {
			targets[key] = addr
		}
	}
	list := make([]*net.UDPAddr, 0, len(targets))
	for _, addr := range targets {
		list = append(list, addr)
	}
	rand.Shuffle(len(list), func(i, j int) { list[i], list[j] = list[j], list[i] })
	for _, addr := range list[:min(len(list), maxPullRequestsPerTick)] {
		if err := sendUDP(conn, packet, addr); err != nil {
			c.txErrors.Add(1)
			continue
		}
		c.recordTx()
	}
	return nil
}

// handlePullRequest sends the caller our contact and the contacts it lacks,
// once the caller has shown that it receives at the address it sent from.
func (c *Client) handlePullRequest(conn *net.UDPConn, request pullRequest, from *net.UDPAddr, shredVersion uint16) error {
	caller := request.caller
	now := time.Now()
	nowMillis := uint64(now.UnixMilli())
	if caller.ShredVer != shredVersion || caller.Pubkey == c.Pubkey() ||
		caller.Wallclock+pullWallclockWindow < nowMillis || caller.Wallclock > nowMillis+pullWallclockWindow {
		return nil
	}
	if !caller.Verify() {
		return nil
	}
	c.handleContactRecord(caller, shredVersion)
	verified, ping, err := c.pinged.Check(caller.Pubkey, canonicalAddrPort(from), c.identity.Current().PrivateKey(), now)
	if err != nil {
		return err
	}
	if !verified {
		if ping == nil {
			return nil
		}
		if err := c.send(conn, encodePingMessage(*ping), from); err != nil {
			return err
		}
		c.txPingMessages.Add(1)
		return nil
	}

	own, kp, err := c.currentContactValue()
	if err != nil {
		return err
	}
	values := append([]CrdsValue{own}, c.relay.missing(&request.filter, caller.Pubkey, nowMillis, c.pullAnswers.allowance(now))...)
	for len(values) > 0 {
		n, size := 0, crdsMessageHeaderSize
		for n < len(values) && size+valueSize(values[n]) <= packetDataSize {
			size += valueSize(values[n])
			n++
		}
		if n == 0 {
			return fmt.Errorf("gossip value of %d bytes does not fit a packet", valueSize(values[0]))
		}
		packet, err := encodePullResponse(Pubkey(kp.PublicKey()), values[:n])
		if err != nil {
			return err
		}
		if err := c.send(conn, packet, from); err != nil {
			return err
		}
		c.txPullResponses.Add(1)
		c.pullAnswers.spend(len(packet))
		values = values[n:]
	}
	return nil
}

func valueSize(value CrdsValue) int { return len(value.Signature) + len(value.Data) }

// canonicalAddrPort gives an IPv4 address one form, whichever socket read it.
func canonicalAddrPort(addr *net.UDPAddr) netip.AddrPort {
	ap := addr.AddrPort()
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
}

// pullBudget limits answers to pullAnswerBytesPerSecond. Only the receive loop
// uses it.
type pullBudget struct {
	tokens int
	last   time.Time
}

func (b *pullBudget) allowance(now time.Time) int {
	if b.last.IsZero() {
		b.tokens = pullAnswerBytesPerSecond
	} else if elapsed := now.Sub(b.last); elapsed > 0 {
		b.tokens = int(min(pullAnswerBytesPerSecond, float64(b.tokens)+elapsed.Seconds()*pullAnswerBytesPerSecond))
	}
	b.last = now
	return min(max(b.tokens, 0), maxPullAnswerBytes)
}

func (b *pullBudget) spend(n int) { b.tokens -= n }
