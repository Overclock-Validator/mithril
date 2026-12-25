package gossip

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"net"
	"testing"
	"time"

	"github.com/gagliardetto/solana-go"
)

// Pins the filter to Agave's bincode layout. A drift is silent: peers drop the
// request.
func TestCrdsFilterWireLayout(t *testing.T) {
	filter := crdsFilter{keys: []uint64{0x1122334455667788}, blocks: []uint64{0b101, 1 << 63}, numBits: 128, mask: 0xabff_ffff_ffff_ffff, maskBits: 8}
	var e encoder
	filter.encode(&e)
	le := binary.LittleEndian
	var want []byte
	want = le.AppendUint64(want, 1)                     // keys len
	want = le.AppendUint64(want, 0x1122334455667788)    // keys[0]
	want = append(want, 1)                              // bits: Some
	want = le.AppendUint64(want, 2)                     // block count
	want = le.AppendUint64(want, 0b101)                 // blocks
	want = le.AppendUint64(want, 1<<63)                 //
	want = le.AppendUint64(want, 128)                   // bit length
	want = le.AppendUint64(want, 3)                     // bits set
	want = le.AppendUint64(want, 0xabff_ffff_ffff_ffff) // mask
	want = le.AppendUint32(want, 8)                     // mask bits
	if string(e.bytes()) != string(want) {
		t.Fatalf("filter bytes\n got %x\nwant %x", e.bytes(), want)
	}
	got, err := decodeCrdsFilter(newDecoder(want))
	if err != nil || fmt.Sprint(got) != fmt.Sprint(filter) {
		t.Fatalf("decoded %+v, %v", got, err)
	}
	for size := range want {
		if _, err := decodeCrdsFilter(newDecoder(want[:size])); err == nil {
			t.Fatalf("accepted %d of %d bytes", size, len(want))
		}
	}
	le.PutUint64(want[41:], 129) // more bits than blocks hold
	if _, err := decodeCrdsFilter(newDecoder(want)); err == nil {
		t.Fatal("accepted a bit length past the blocks")
	}
}

func TestBloomPositionIsFNV1aFromTheKey(t *testing.T) {
	hash := sha256.Sum256([]byte("value"))
	reference := fnv.New64a()
	reference.Write(hash[:])
	filter := crdsFilter{numBits: 1 << 63}
	const offsetBasis = uint64(14695981039346656037)
	if got, want := filter.bloomPosition(&hash, offsetBasis), reference.Sum64()%(1<<63); got != want {
		t.Fatalf("position %d, want %d", got, want)
	}
}

func TestCrdsFilterFindsWhatIsMissing(t *testing.T) {
	hashes := make([][32]byte, 5000)
	for i := range hashes {
		hashes[i] = sha256.Sum256([]byte{byte(i), byte(i >> 8)})
	}
	for _, known := range []int{0, 1, 800, 4000} {
		covered, found := 0, 0
		filter := newCrdsFilter(hashes[:known])
		for i := range hashes {
			missing := filter.missing(&hashes[i])
			if i < known {
				if missing {
					t.Fatalf("%d known: a known value is reported missing", known)
				}
				continue
			}
			if filter.covers(&hashes[i]) {
				covered++
				if missing {
					found++
				}
			}
		}
		if share := float64(covered) * float64(uint(1)<<filter.maskBits) / float64(len(hashes)-known); share < 0.7 || share > 1.3 {
			t.Fatalf("%d known: the filter covers %d of %d with %d mask bits", known, covered, len(hashes)-known, filter.maskBits)
		}
		if float64(found) < 0.8*float64(covered) {
			t.Fatalf("%d known: found %d of %d missing values", known, found, covered)
		}
	}
}

func pullRequestFrom(t *testing.T, info *ContactInfo, key ed25519.PrivateKey) []byte {
	t.Helper()
	value, err := signCrdsContactInfo(info, key)
	if err != nil {
		t.Fatal(err)
	}
	filter := newCrdsFilter(nil)
	packet, err := encodePullRequest(value, &filter)
	if err != nil {
		t.Fatal(err)
	}
	return packet
}

// A pull is answered only after the source address answers a ping, and then
// with the other nodes' contacts as well.
func TestPullIsAnsweredAfterPingCheck(t *testing.T) {
	server, _ := runClusterClient(t, "", 4321)
	want := make(map[Pubkey]bool)
	for i := 0; i < 40; i++ {
		info, key := relayFixture(t)
		server.handleContactRecord(contactRecordFromInfo(t, info, key), 4321)
		want[info.Pubkey] = true
	}
	want[server.Pubkey()] = true

	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	info, key := relayFixture(t)
	addr := server.AdvertisedGossipAddr()
	// answers collects what the server sends back, replying to pings on request.
	answers := func(pong bool, wait time.Duration) map[Pubkey]bool {
		got := make(map[Pubkey]bool)
		_ = conn.SetReadDeadline(time.Now().Add(wait))
		for buf := make([]byte, 2048); len(got) < len(want); {
			n, err := conn.Read(buf)
			if err != nil {
				break
			}
			packet, err := decodePacket(buf[:n])
			if err != nil {
				t.Fatal(err)
			}
			if packet.Kind == packetPing && pong {
				reply, err := newPong(packet.Ping, key)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := conn.WriteToUDP(encodePongMessage(reply), addr); err != nil {
					t.Fatal(err)
				}
				break
			}
			if binary.LittleEndian.Uint32(buf) == protocolPullResponse {
				for _, contact := range packet.Contacts {
					got[contact.Pubkey] = true
				}
			}
		}
		return got
	}
	request := func() {
		info = info.CloneWithWallclock(wallclockMillis())
		if _, err := conn.WriteToUDP(pullRequestFrom(t, info, key), addr); err != nil {
			t.Fatal(err)
		}
	}
	request()
	if got := answers(false, 100*time.Millisecond); len(got) != 0 {
		t.Fatalf("%d contacts sent to an unverified address", len(got))
	}
	time.Sleep(pingCacheRetryDelay) // until the next challenge
	request()
	answers(true, time.Second)
	waitForGossip(t, "the pong", func() bool { return server.Stats().RxPongs == 1 })
	request()
	got := answers(false, time.Second)
	for key := range want {
		if !got[key] {
			t.Fatalf("answer holds %d contacts and lacks %s", len(got), solana.PublicKey(key))
		}
	}
}

// A CRDS packet mixes kinds of values. Contacts behind the others must be read.
func TestContactsBehindOtherValuesAreRead(t *testing.T) {
	body := func(variant uint32, parts ...any) []byte {
		var e encoder
		e.fixed(make([]byte, 64))
		e.variant(variant)
		for _, part := range parts {
			switch v := part.(type) {
			case int: // that many bytes
				e.fixed(make([]byte, v))
			case uint8:
				e.u8(v)
			case uint32:
				e.u32(v)
			case uint64:
				e.u64(v)
			}
		}
		return e.bytes()
	}
	skipped := map[string][]byte{
		"vote": body(1, 1+32, uint8(1), 64, 3, uint8(3), 96, 32,
			uint8(1), 1, uint8(2), 2, uint8(5), 5, 8),
		"lowest slot":     body(2, 1+32+16, uint64(0), uint64(0), 8),
		"epoch slots":     body(5, 1+32, uint64(2), uint32(0), 16, uint64(7), 7, uint32(1), 16, uint8(1), uint64(4), 4, 8, 8),
		"duplicate shred": body(9, 2+32+8+8+4+3, uint64(20), 20),
		"snapshot hashes": body(10, 32+40, uint64(1), 40, 8),
	}
	info, key := relayFixture(t)
	contact, err := signCrdsContactInfo(info, key)
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range skipped {
		var e encoder
		e.variant(protocolPushMessage)
		e.fixed(make([]byte, 32))
		e.u64(2)
		e.fixed(value)
		prefix := len(e.bytes())
		contact.encode(&e)
		packet, err := decodePacket(e.bytes())
		if err != nil || len(packet.Contacts) != 1 || packet.Contacts[0].Pubkey != info.Pubkey {
			t.Fatalf("%s: %d contacts, %v", name, len(packet.Contacts), err)
		}
		for size := prefix - len(value); size < prefix; size++ {
			if packet, _ := decodePacket(e.bytes()[:size]); len(packet.Contacts) != 0 {
				t.Fatalf("%s: found a contact when cut at byte %d", name, size)
			}
		}
	}
}

// The first node of a cluster has no entrypoint. The others join through it,
// learning the shred version from it, and every node finds every other.
func TestClusterFormsAroundFirstNode(t *testing.T) {
	const nodes = 8
	first, stopFirst := runClusterClient(t, "", 4321)
	clients := []*Client{first}
	for len(clients) < nodes {
		client, _ := runClusterClient(t, first.AdvertisedGossipAddr().String(), 0)
		if client.ShredVersion() != 4321 {
			t.Fatalf("joined with shred version %d", client.ShredVersion())
		}
		clients = append(clients, client)
	}
	allKnown := func(clients []*Client) func() bool {
		return func() bool {
			for _, client := range clients {
				for _, other := range clients {
					if client == other {
						continue
					}
					if _, ok := client.LookupTVU(solana.PublicKey(other.Pubkey())); !ok {
						return false
					}
				}
			}
			return true
		}
	}
	waitForGossip(t, "every node to know every other", allKnown(clients))

	// The first node goes away; the rest still introduce a newcomer.
	stopFirst()
	newcomer, _ := runClusterClient(t, clients[1].AdvertisedGossipAddr().String(), 0)
	waitForGossip(t, "a newcomer to be known", allKnown(append(clients[1:], newcomer)))
}

func TestClientWithoutEntrypointNeedsAddressAndVersion(t *testing.T) {
	for _, cfg := range []Config{{}, {AdvertisedIP: "127.0.0.1"}, {ShredVersion: 1}} {
		cfg.TVUAddr = "127.0.0.1:1"
		if _, err := NewClient(cfg); err == nil {
			t.Fatalf("accepted %+v", cfg)
		}
	}
}
