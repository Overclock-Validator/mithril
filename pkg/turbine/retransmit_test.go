package turbine

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/gossip"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

type capturedRetransmit struct {
	packet []byte
	peers  []*net.UDPAddr
}

type captureBatchSender struct {
	mu   sync.Mutex
	sent []capturedRetransmit
	wake chan struct{}
}

type scriptedSendResult struct {
	sent int
	err  error
}

type scriptedBatchSender struct {
	results  []scriptedSendResult
	requests [][]*net.UDPAddr
}

func (s *scriptedBatchSender) Send(_ []byte, peers []*net.UDPAddr) (int, error) {
	s.requests = append(s.requests, append([]*net.UDPAddr(nil), peers...))
	if len(s.results) == 0 {
		return len(peers), nil
	}
	result := s.results[0]
	s.results = s.results[1:]
	return result.sent, result.err
}

func (s *scriptedBatchSender) Close() error { return nil }

func newCaptureBatchSender() *captureBatchSender {
	return &captureBatchSender{wake: make(chan struct{}, 8)}
}

func (s *captureBatchSender) Send(packet []byte, peers []*net.UDPAddr) (int, error) {
	s.mu.Lock()
	s.sent = append(s.sent, capturedRetransmit{
		packet: append([]byte(nil), packet...),
		peers:  append([]*net.UDPAddr(nil), peers...),
	})
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}
	return len(peers), nil
}

func (s *captureBatchSender) Close() error { return nil }

func (s *captureBatchSender) packets() []capturedRetransmit {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]capturedRetransmit(nil), s.sent...)
}

func testIdentity(t *testing.T) (solana.PublicKey, ed25519.PrivateKey) {
	t.Helper()
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	var key solana.PublicKey
	copy(key[:], pub)
	return key, private
}

func TestRetransmitTreeCoversClusterAndParentsAgree(t *testing.T) {
	leader, _ := testIdentity(t)
	const nodeCount = 31
	pubkeys := make([]solana.PublicKey, nodeCount)
	peers := make([]gossip.TVUPeer, nodeCount)
	stakes := map[solana.PublicKey]uint64{leader: 10_000}
	byAddr := make(map[string]solana.PublicKey, nodeCount)
	for i := range nodeCount {
		pubkeys[i], _ = testIdentity(t)
		addr := &net.UDPAddr{IP: net.IPv4(127, 1, byte(i/250), byte(i%250+1)), Port: 8001 + i}
		peers[i] = gossip.TVUPeer{Pubkey: gossip.Pubkey(pubkeys[i]), TVUAddr: addr}
		stakes[pubkeys[i]] = uint64(nodeCount - i)
		byAddr[addr.String()] = pubkeys[i]
	}

	nodes := NewRetransmitClusterNodes(ClusterNodesConfig{
		Self:       pubkeys[0],
		TVUPeers:   peers,
		Stakes:     stakes,
		UseChaCha8: true,
	})
	shred := ShredID{Slot: 812, Index: 17, Type: ShredTypeData}
	shuffle := nodes.retransmitShuffle(leader, shred)
	require.Len(t, shuffle, nodeCount, "slot leader must be excluded from the relay tree")

	parentOf := make(map[solana.PublicKey]solana.PublicKey, nodeCount-1)
	childrenOf := make(map[solana.PublicKey][]solana.PublicKey, nodeCount)
	for _, index := range shuffle {
		self := nodes.nodes[index].pubkey
		nodes.selfPubkey = self
		nodes.selfIndex = index
		parent, ok, err := retransmitParent(nodes, leader, shred, 3)
		require.NoError(t, err)
		if ok {
			parentOf[self] = parent
		}
		_, addrs, err := nodes.RetransmitPeers(leader, shred, 3)
		require.NoError(t, err)
		for _, addr := range addrs {
			child, found := byAddr[addr.String()]
			require.True(t, found)
			childrenOf[self] = append(childrenOf[self], child)
		}
	}

	root := nodes.nodes[shuffle[0]].pubkey
	_, hasRootParent := parentOf[root]
	require.False(t, hasRootParent)
	for _, index := range shuffle[1:] {
		child := nodes.nodes[index].pubkey
		parent, ok := parentOf[child]
		require.True(t, ok, "every non-root node needs one deterministic parent")
		require.Contains(t, childrenOf[parent], child, "parent and child must derive the same tree edge")
	}
}

// retransmitParent derives the upstream node of a staked node independently of
// RetransmitPeers, which only derives downstream nodes.
func retransmitParent(c *ClusterNodes, leader solana.PublicKey, shred ShredID, fanout int) (solana.PublicKey, bool, error) {
	if c == nil || fanout <= 0 {
		return solana.PublicKey{}, false, nil
	}
	if leader == c.selfPubkey {
		return solana.PublicKey{}, false, ErrRetransmitLoopback
	}
	if c.selfIndex < 0 || c.nodes[c.selfIndex].stake == 0 {
		return solana.PublicKey{}, false, nil
	}
	shuffle := c.borrowRetransmitShuffle(leader)
	defer c.releaseRetransmitShuffle(shuffle)
	rng := newTurbineRNG(shred.Seed(leader), c.useChaCha8)
	beforeSelf := make([]int, 0, len(c.nodes)/2)
	for {
		index, ok := shuffle.Next(rng)
		if !ok {
			return solana.PublicKey{}, false, nil
		}
		if c.nodes[index].pubkey == c.selfPubkey {
			break
		}
		beforeSelf = append(beforeSelf, index)
	}
	selfPos := len(beforeSelf)
	if selfPos <= 0 {
		return solana.PublicKey{}, false, nil
	}

	offset := (selfPos - 1) % fanout
	parentPos := (selfPos - 1) / fanout
	if parentPos > 0 {
		parentPos -= (parentPos - 1) % fanout
		parentPos += offset
	}
	if parentPos < 0 || parentPos >= len(beforeSelf) {
		return solana.PublicKey{}, false, nil
	}
	return c.nodes[beforeSelf[parentPos]].pubkey, true, nil
}

func TestRetransmitterClearsHopSignatureAndDeduplicates(t *testing.T) {
	leaderPub, leaderKey := testIdentity(t)
	const identityCount = dataPlaneFanout + 5
	identities := make(map[solana.PublicKey]ed25519.PrivateKey)
	allPeers := make([]gossip.TVUPeer, identityCount)
	stakes := map[solana.PublicKey]uint64{leaderPub: 1_000}
	for i := range allPeers {
		pubkey, private := testIdentity(t)
		identities[pubkey] = private
		allPeers[i] = gossip.TVUPeer{
			Pubkey:  gossip.Pubkey(pubkey),
			TVUAddr: &net.UDPAddr{IP: net.IPv4(127, 2, byte(i/250), byte(i%250+1)), Port: 9000 + i},
		}
		stakes[pubkey] = uint64(identityCount - i)
	}
	gen := ShredGenerator{Slot: 90, ParentSlot: 89, Version: 44, ReferenceTick: 63}
	packets, _, _, _, err := gen.MakeShredsFromData(solana.PrivateKey(leaderKey), []byte("terminal component"), true, solana.Hash{9}, 0, 0)
	require.NoError(t, err)

	// Position 1 of the tree has a parent and, with fanout+5 nodes, a child.
	for _, packetIndex := range []int{0, dataShredsPerFECBlock} {
		base, err := ParseShred(packets[packetIndex])
		require.NoError(t, err)
		id := ShredID{Slot: base.Slot, Index: base.Index, Type: base.Type}
		root, err := base.MerkleRoot()
		require.NoError(t, err)
		offset, err := base.retransmitterSignatureOffset()
		require.NoError(t, err)
		nodes := NewRetransmitClusterNodes(ClusterNodesConfig{
			Self: solana.PublicKey(allPeers[0].Pubkey), TVUPeers: allPeers, Stakes: stakes, UseChaCha8: true,
		})
		shuffle := nodes.retransmitShuffle(leaderPub, id)
		parent, self := nodes.nodes[shuffle[0]].pubkey, nodes.nodes[shuffle[1]].pubkey
		cleared := append([]byte(nil), packets[packetIndex]...)
		clear(cleared[offset : offset+ed25519.SignatureSize])

		for name, signature := range map[string][]byte{
			"empty, as current clients relay it": make([]byte, ed25519.SignatureSize),
			"signed by the parent":               ed25519.Sign(identities[parent], root[:]),
			"signed by another node":             ed25519.Sign(identities[self], root[:]),
		} {
			t.Run(fmt.Sprintf("%s/%s", retransmitTestShredType(base.Type), name), func(t *testing.T) {
				packet := append([]byte(nil), packets[packetIndex]...)
				copy(packet[offset:], signature)
				received := append([]byte(nil), packet...)
				shred, err := ParseShred(packet)
				require.NoError(t, err)
				sender := newCaptureBatchSender()
				retransmitter, err := newRetransmitterWithSenders(RetransmitConfig{
					Identity:   identityHolder(t, identities[self]),
					Peers:      &mutableTVUPeers{peers: allPeers},
					Stakes:     func(uint64) map[solana.PublicKey]uint64 { return stakes },
					UseChaCha8: true,
				}, []packetBatchSender{sender})
				require.NoError(t, err)
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan struct{})
				go func() {
					retransmitter.Run(ctx)
					close(done)
				}()
				t.Cleanup(func() {
					cancel()
					<-done
				})

				require.NoError(t, retransmitter.Submit(packet, shred, leaderPub, false))
				select {
				case <-sender.wake:
				case <-time.After(time.Second):
					t.Fatal("timed out waiting for retransmit")
				}
				sent := sender.packets()
				require.Len(t, sent, 1)
				require.NotEmpty(t, sent[0].peers)
				require.Equal(t, cleared, sent[0].packet, "only the hop signature may change")
				require.Equal(t, received, packet, "the caller's packet must not change")

				// The exact same common header is forwarded once. This mirrors
				// Agave's deduper while still allowing two conflicting shreds per ID.
				require.NoError(t, retransmitter.Submit(packet, shred, leaderPub, false))
				time.Sleep(20 * time.Millisecond)
				require.Len(t, sender.packets(), 1)
				require.Equal(t, uint64(1), retransmitter.Stats().DuplicateShreds)

				require.NoError(t, retransmitter.Submit(packet, shred, leaderPub, true))
				require.Equal(t, uint64(1), retransmitter.Stats().RepairShreds)
			})
		}
	}
}

func retransmitTestShredType(shredType ShredType) string {
	if shredType == ShredTypeCode {
		return "code"
	}
	return "data"
}

// A staked relay must complete a block from broadcast shreds whose hop
// signature is empty. It used to drop the whole last FEC set of such blocks.
func TestStakedReceiverCompletesBlockWithEmptyHopSignatures(t *testing.T) {
	leader := testShredLeader(t)
	leaderPub := leader.PublicKey()
	parentID := solana.Hash{8}
	block := &packetCapture{}
	session := NewBroadcastSession(BroadcastSessionConfig{
		Leader: leader, Slot: 200, ParentSlot: 199, ParentBlockID: parentID,
		ParentChainedMerkleRoot: solana.Hash{9}, Version: 7, Broadcaster: block,
	})
	require.NoError(t, session.BroadcastHeader(parentID))
	require.NoError(t, session.BroadcastEntryBatch([]Entry{{NumHashes: 1, Hash: solana.Hash{2}}}))
	require.NoError(t, session.BroadcastFooter(solana.Hash{3}, 1, nil, nil))
	require.NoError(t, session.BroadcastEndingTickLast(solana.Hash{4}))

	selfPub, selfKey := testIdentity(t)
	otherPub, _ := testIdentity(t)
	peers := &mutableTVUPeers{peers: []gossip.TVUPeer{
		{Pubkey: gossip.Pubkey(selfPub), TVUAddr: &net.UDPAddr{IP: net.IPv4(127, 3, 0, 1), Port: 8001}},
		{Pubkey: gossip.Pubkey(otherPub), TVUAddr: &net.UDPAddr{IP: net.IPv4(127, 3, 0, 2), Port: 8002}},
	}}
	// The other node outweighs this one, so it is this node's parent.
	stakes := map[solana.PublicKey]uint64{leaderPub: 100, selfPub: 1, otherPub: 1 << 40}
	retransmitter, err := newRetransmitterWithSenders(RetransmitConfig{
		Identity:   identityHolder(t, selfKey),
		Peers:      peers,
		Stakes:     func(uint64) map[solana.PublicKey]uint64 { return stakes },
		UseChaCha8: true,
	}, []packetBatchSender{newCaptureBatchSender()})
	require.NoError(t, err)

	receiver := NewUDPReceiver("127.0.0.1:0")
	receiver.SetShredVersion(7)
	receiver.SetLeaderForSlot(func(uint64) (solana.PublicKey, bool) { return leaderPub, true })
	receiver.retransmitter = retransmitter
	resigned := 0
	for _, packet := range block.packets {
		shred, err := ParseShred(packet)
		require.NoError(t, err)
		if _, _, ok, _ := merkleVariantInfo(shred.Variant); ok {
			offset, err := shred.retransmitterSignatureOffset()
			require.NoError(t, err)
			packet = append([]byte(nil), packet...)
			clear(packet[offset : offset+ed25519.SignatureSize])
			resigned++
		}
		require.True(t, receiver.processPacket(context.Background(), nil, packet, nil, false))
	}
	require.Positive(t, resigned)
	require.Equal(t, uint64(0), receiver.Stats().SignatureErrors)
	select {
	case <-receiver.Blocks():
	default:
		t.Fatalf("block did not complete: %+v", receiver.Stats())
	}
}

func TestRetransmitSendRetriesUnsentSuffix(t *testing.T) {
	peers := []*net.UDPAddr{
		{IP: net.IPv4(192, 0, 2, 1), Port: 8001},
		{IP: net.IPv4(192, 0, 2, 2), Port: 8002},
		{IP: net.IPv4(192, 0, 2, 3), Port: 8003},
		{IP: net.IPv4(192, 0, 2, 4), Port: 8004},
	}
	sender := &scriptedBatchSender{results: []scriptedSendResult{
		{sent: 2},
		{sent: 1, err: syscall.ENOBUFS},
		{sent: 1},
	}}
	retransmitter := &Retransmitter{}
	retransmitter.sendToPeers([]byte{1}, peers, sender)

	require.Len(t, sender.requests, 3)
	require.Equal(t, peers, sender.requests[0])
	require.Equal(t, peers[2:], sender.requests[1], "first retry must start at the first unsent destination")
	require.Equal(t, peers[3:], sender.requests[2], "second retry must continue from the remaining suffix")
	stats := retransmitter.Stats()
	require.Equal(t, uint64(4), stats.TargetPackets)
	require.Equal(t, uint64(7), stats.PacketAttempts)
	require.Equal(t, uint64(4), stats.SentPackets)
	require.Equal(t, uint64(0), stats.UnsentPackets)
	require.Equal(t, uint64(2), stats.ShortSendBatches)
	require.Equal(t, uint64(1), stats.SendSyscallErrors)
	require.Equal(t, uint64(2), stats.RetryBatches)
	require.Equal(t, uint64(3), stats.RetryPackets)
	require.Equal(t, uint64(2), stats.RetrySentPackets)
	require.Equal(t, uint64(0), stats.ExhaustedSendBatches)
	require.Equal(t, uint64(1), stats.SendErrors)
	require.Equal(t, uint64(1), stats.SentShreds)
}

func TestRetransmitSendRecordsErrnoAndExhaustion(t *testing.T) {
	peers := []*net.UDPAddr{
		{IP: net.IPv4(192, 0, 2, 10), Port: 8010},
		{IP: net.IPv4(192, 0, 2, 11), Port: 8011},
	}
	sender := &scriptedBatchSender{results: []scriptedSendResult{
		{err: syscall.ENOBUFS},
		{err: syscall.ENOBUFS},
		{err: syscall.ENOBUFS},
	}}
	retransmitter := &Retransmitter{}
	retransmitter.sendToPeers([]byte{1}, peers, sender)

	stats := retransmitter.Stats()
	require.Equal(t, uint64(2), stats.TargetPackets)
	require.Equal(t, uint64(6), stats.PacketAttempts)
	require.Equal(t, uint64(0), stats.SentPackets)
	require.Equal(t, uint64(2), stats.UnsentPackets)
	require.Equal(t, uint64(3), stats.ShortSendBatches)
	require.Equal(t, uint64(3), stats.SendSyscallErrors)
	require.Equal(t, uint64(2), stats.RetryBatches)
	require.Equal(t, uint64(4), stats.RetryPackets)
	require.Equal(t, uint64(1), stats.ExhaustedSendBatches)
	require.Equal(t, uint64(1), stats.SendDiagnosticSamples)
	require.Contains(t, stats.LastSendDiagnostic, "first_unsent="+peers[0].String())
	require.Contains(t, stats.LastSendDiagnostic, "errno=no buffer space available")
}

func TestReceiverRejectsWrongShredVersion(t *testing.T) {
	leaderPub, leaderKey := testIdentity(t)
	gen := ShredGenerator{Slot: 92, ParentSlot: 91, Version: 7}
	packets, _, _, _, err := gen.MakeShredsFromData(solana.PrivateKey(leaderKey), []byte("payload"), false, solana.Hash{3}, 0, 0)
	require.NoError(t, err)
	receiver := NewUDPReceiver("127.0.0.1:0")
	receiver.SetShredVersion(8)
	receiver.SetLeaderForSlot(func(uint64) (solana.PublicKey, bool) { return leaderPub, true })
	require.True(t, receiver.processPacket(context.Background(), nil, packets[0], nil, false))
	require.Equal(t, uint64(1), receiver.Stats().ShredVersionMismatch)
	require.Equal(t, uint64(0), receiver.Stats().DataShreds)
}

func TestReceiverNeverRetransmitsDedicatedRepairSocketPackets(t *testing.T) {
	leaderPub, leaderKey := testIdentity(t)
	gen := ShredGenerator{Slot: 93, ParentSlot: 92, Version: 7}
	packets, _, _, _, err := gen.MakeShredsFromData(solana.PrivateKey(leaderKey), []byte("repair payload"), false, solana.Hash{4}, 0, 0)
	require.NoError(t, err)

	receiver := NewUDPReceiver("127.0.0.1:0")
	receiver.SetShredVersion(7)
	receiver.SetLeaderForSlot(func(uint64) (solana.PublicKey, bool) { return leaderPub, true })
	receiver.retransmitter = &Retransmitter{}
	require.True(t, receiver.processPacket(context.Background(), nil, packets[0],
		&net.UDPAddr{IP: net.IPv4(192, 0, 2, 30), Port: 9008}, true))

	stats := receiver.Stats()
	require.Equal(t, uint64(1), stats.RepairSocketPackets)
	require.Equal(t, uint64(1), stats.RepairSocketUnmatched)
	require.Equal(t, uint64(1), stats.Retransmit.RepairShreds)
	require.Equal(t, uint64(0), stats.Retransmit.Submitted)
	require.Equal(t, uint64(0), stats.Retransmit.QueueDrops)
}

func TestRetransmitterSignatureOffsetForDataAndCodingShreds(t *testing.T) {
	_, leaderKey := testIdentity(t)
	gen := ShredGenerator{Slot: 94, ParentSlot: 93, Version: 44}
	packets, _, _, _, err := gen.MakeShredsFromData(solana.PrivateKey(leaderKey), nil, true, solana.Hash{5}, 0, 0)
	require.NoError(t, err)
	require.Greater(t, len(packets), dataShredsPerFECBlock)

	for _, packetIndex := range []int{0, dataShredsPerFECBlock} {
		packet := packets[packetIndex]
		shred, err := ParseShred(packet)
		require.NoError(t, err)
		offset, err := shred.retransmitterSignatureOffset()
		require.NoError(t, err)
		var want solana.Signature
		for i := range want {
			want[i] = byte(i + packetIndex)
		}
		copy(packet[offset:offset+ed25519.SignatureSize], want[:])
		shred, err = ParseShred(packet)
		require.NoError(t, err)
		got, err := shred.RetransmitterSignature()
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestRetransmitDeduperAllowsTwoConflictingShredsPerID(t *testing.T) {
	var deduper retransmitDeduper
	id := ShredID{Slot: 93, Index: 4, Type: ShredTypeData}
	now := time.Now()
	first := make([]byte, commonShredHeaderSize)
	second := make([]byte, commonShredHeaderSize)
	third := make([]byte, commonShredHeaderSize)
	first[0], second[0], third[0] = 1, 2, 3

	require.True(t, deduper.accept(first, id, now))
	require.False(t, deduper.accept(first, id, now), "exact duplicate must be suppressed")
	require.True(t, deduper.accept(second, id, now), "a second leader-signed variant exposes duplicate blocks cluster-wide")
	require.False(t, deduper.accept(third, id, now), "Agave caps retransmit at two variants per shred ID")
}
