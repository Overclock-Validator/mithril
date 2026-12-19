package turbine

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"net"
	"os"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/gossip"
	repairproto "github.com/Overclock-Validator/mithril/pkg/repair"
	"github.com/gagliardetto/solana-go"
)

type recordingBroadcaster struct{ packets [][]byte }

func (b *recordingBroadcaster) Broadcast(packets [][]byte) error {
	b.packets = append(b.packets, packets...)
	return nil
}

// produceBlock builds a block of several FEC sets through the producer's session.
func produceBlock(t *testing.T, slot, parentSlot uint64, parentID solana.Hash, history *RepairHistory) (solana.Hash, [][]byte) {
	t.Helper()
	out := &recordingBroadcaster{}
	session := NewBroadcastSession(BroadcastSessionConfig{
		Leader: testShredLeader(t), Slot: slot, ParentSlot: parentSlot, ParentBlockID: parentID,
		ParentChainedMerkleRoot: solana.Hash{9}, Version: 7, Broadcaster: out, RepairHistory: history,
	})
	if err := session.BroadcastHeader(parentID); err != nil {
		t.Fatal(err)
	}
	entries := make([]Entry, 3000)
	for i := range entries {
		entries[i] = Entry{NumHashes: 1, Hash: solana.Hash{byte(i), byte(i >> 8), byte(slot)}}
	}
	if err := session.BroadcastEntryBatch(entries); err != nil {
		t.Fatal(err)
	}
	if err := session.BroadcastFooter(solana.Hash{3}, 1, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := session.BroadcastEndingTickLast(solana.Hash{4}); err != nil {
		t.Fatal(err)
	}
	blockID := session.BlockID(parentSlot, parentID)
	session.RecordBlock(blockID, parentSlot, parentID)
	return blockID, out.packets
}

func dataPackets(t *testing.T, packets [][]byte) [][]byte {
	t.Helper()
	var out [][]byte
	for _, packet := range packets {
		if index, ok := spoolDataShredIndex(binary.LittleEndian.Uint64(packet[shredSlotOffset:]), packet); ok {
			if int(index) != len(out) {
				t.Fatalf("data shred %d out of order", index)
			}
			out = append(out, packet)
		}
	}
	return out
}

func openTestHistory(t *testing.T, dir string, maxBytes int64) *RepairHistory {
	t.Helper()
	history, err := OpenRepairHistory(dir, maxBytes)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(history.Close)
	return history
}

func waitFor(t *testing.T, what string, ready func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !ready(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

type repairTester struct {
	t      *testing.T
	server *ServeRepairServer
	conn   *net.UDPConn
	key    ed25519.PrivateKey
	self   gossip.Pubkey // the server
}

func startRepairTester(t *testing.T, spool *ShredSpool, history *RepairHistory) *repairTester {
	t.Helper()
	_, serverKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	_, clientKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	holder := identityHolder(t, serverKey)
	server, err := NewServeRepairServer(ServeRepairConfig{Addr: "127.0.0.1:0", Identity: holder, Store: spool, History: history})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- server.Run(ctx) }()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.Close()
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return &repairTester{t: t, server: server, conn: conn, key: clientKey, self: gossip.Pubkey(holder.PublicKey())}
}

// verify completes the ping check with a request of the given kind.
func (r *repairTester) verify(request []byte, wantPingVariant uint32) {
	r.t.Helper()
	response := sendRepairRequest(r.t, r.conn, r.server.Addr(), request)
	if got := binary.LittleEndian.Uint32(response); got != wantPingVariant {
		r.t.Fatalf("ping variant = %d, want %d", got, wantPingVariant)
	}
	binary.LittleEndian.PutUint32(response, 0)
	ping, ok := repairproto.DecodePing(response)
	if !ok {
		r.t.Fatal("first answer is not a valid ping")
	}
	pong, err := repairproto.BuildPong(r.key, ping)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := r.conn.WriteToUDP(pong, r.server.Addr()); err != nil {
		r.t.Fatal(err)
	}
	waitFor(r.t, "the pong", func() bool { return r.server.Stats().Pongs == 1 })
}

func (r *repairTester) ask(request []byte, err error) []byte {
	r.t.Helper()
	if err != nil {
		r.t.Fatal(err)
	}
	return sendRepairRequest(r.t, r.conn, r.server.Addr(), request)
}

func (r *repairTester) refuses(request []byte, err error) {
	r.t.Helper()
	if err != nil {
		r.t.Fatal(err)
	}
	assertNoRepairResponse(r.t, r.conn, r.server.Addr(), request)
}

// checkProof folds a wire proof the way a requester does.
func checkProof(leaf solana.Hash, index int, proof []byte) solana.Hash {
	node := leaf
	for ; len(proof) > 0; proof = proof[20:] {
		var sibling solana.Hash
		copy(sibling[:], proof[:20])
		if index%2 == 0 {
			node = joinDoubleMerkle(node, sibling)
		} else {
			node = joinDoubleMerkle(sibling, node)
		}
		index /= 2
	}
	return node
}

func TestServeRepairProducedBlock(t *testing.T) {
	spool, err := OpenShredSpool(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	history := openTestHistory(t, t.TempDir(), 1<<30)
	parentID := solana.Hash{42}
	blockID, packets := produceBlock(t, 200, 198, parentID, history)
	data := dataPackets(t, packets)
	if len(data) <= 2*dataShredsPerFECBlock {
		t.Fatalf("block has only %d data shreds", len(data))
	}
	last := uint64(len(data) - 1)
	waitFor(t, "the produced shreds", func() bool {
		_, ok, _ := history.store.GetDataShred(200, last)
		return ok
	})

	r := startRepairTester(t, spool, history)
	parentRequest, err := repairproto.BuildParentAndFECSetCountRequest(r.key, r.self, 200, gossip.Hash(blockID), 77)
	if err != nil {
		t.Fatal(err)
	}
	r.verify(parentRequest, 2) // BlockIdRepairResponse::Ping

	for _, index := range []uint64{0, 33, last} {
		request, err := repairproto.BuildWindowIndexRequest(r.key, r.self, 200, index, 5)
		assertRepairResponse(t, r.ask(request, err), data[index], 5)
	}
	request, err := repairproto.BuildHighestWindowIndexRequest(r.key, r.self, 200, 0, 6)
	assertRepairResponse(t, r.ask(request, err), data[last], 6)
	// Past the end, the last shred still answers: the slot is shorter than asked.
	request, err = repairproto.BuildHighestWindowIndexRequest(r.key, r.self, 200, last+500, 7)
	assertRepairResponse(t, r.ask(request, err), data[last], 7)

	// Parent and FEC set count.
	sets := (len(data) + dataShredsPerFECBlock - 1) / dataShredsPerFECBlock
	answer := r.ask(parentRequest, nil)
	if variant, count := binary.LittleEndian.Uint32(answer), binary.LittleEndian.Uint32(answer[4:]); variant != 0 || int(count) != sets {
		t.Fatalf("parent answer: variant %d, %d sets, want 0 and %d", variant, count, sets)
	}
	if parent := binary.LittleEndian.Uint64(answer[8:]); parent != 198 || !bytes.Equal(answer[16:48], parentID[:]) {
		t.Fatalf("parent answer names slot %d", parent)
	}
	proofLen := int(binary.LittleEndian.Uint64(answer[48:]))
	if len(answer) != 56+proofLen+4 || binary.LittleEndian.Uint32(answer[56+proofLen:]) != 77 {
		t.Fatalf("parent answer length %d with a %d byte proof", len(answer), proofLen)
	}
	if got := checkProof(ParentInfoLeaf(198, parentID, uint32(sets)), sets, answer[56:56+proofLen]); got != blockID {
		t.Fatal("parent proof does not lead to the block ID")
	}

	// Every FEC set root.
	for set := 0; set < sets; set++ {
		shred, err := ParseShred(data[set*dataShredsPerFECBlock])
		if err != nil {
			t.Fatal(err)
		}
		root, err := shred.MerkleRoot()
		if err != nil {
			t.Fatal(err)
		}
		request, err := repairproto.BuildFECSetRootRequest(r.key, r.self, 200, gossip.Hash(blockID), uint32(set*dataShredsPerFECBlock), 8)
		answer := r.ask(request, err)
		if binary.LittleEndian.Uint32(answer) != 1 || !bytes.Equal(answer[4:24], root[:20]) {
			t.Fatalf("FEC set %d: wrong root", set)
		}
		var leaf solana.Hash // only 20 bytes of a leaf enter its parent
		copy(leaf[:], answer[4:24])
		proofLen := int(binary.LittleEndian.Uint64(answer[24:]))
		if len(answer) != 32+proofLen+4 || checkProof(leaf, set, answer[32:32+proofLen]) != blockID {
			t.Fatalf("FEC set %d: proof does not lead to the block ID", set)
		}
	}

	request, err = repairproto.BuildWindowIndexForBlockIDRequest(r.key, r.self, 200, 40, gossip.Hash(blockID), 9)
	assertRepairResponse(t, r.ask(request, err), data[40], 9)

	other := gossip.Hash{1}
	r.refuses(repairproto.BuildWindowIndexForBlockIDRequest(r.key, r.self, 200, 40, other, 9))
	r.refuses(repairproto.BuildParentAndFECSetCountRequest(r.key, r.self, 200, other, 9))
	r.refuses(repairproto.BuildFECSetRootRequest(r.key, r.self, 200, gossip.Hash(blockID), 5, 9))
	r.refuses(repairproto.BuildFECSetRootRequest(r.key, r.self, 200, gossip.Hash(blockID), uint32(sets*dataShredsPerFECBlock), 9))
	r.refuses(repairproto.BuildWindowIndexRequest(r.key, r.self, 200, last+1, 9))
}

// A slot's file can hold shreds of two blocks for the slot. A request naming a
// block ID must not get the other one's.
func TestServeRepairForBlockIDChecksTheShred(t *testing.T) {
	spool, err := OpenShredSpool(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	history := openTestHistory(t, t.TempDir(), 1<<30)
	_, first := produceBlock(t, 200, 199, solana.Hash{1}, nil)
	for _, packet := range dataPackets(t, first) {
		spool.Append(200, packet)
	}
	secondID, _ := produceBlock(t, 200, 198, solana.Hash{2}, history)

	r := startRepairTester(t, spool, history)
	request, err := repairproto.BuildWindowIndexForBlockIDRequest(r.key, r.self, 200, 3, gossip.Hash(secondID), 1)
	if err != nil {
		t.Fatal(err)
	}
	r.verify(request, 0) // answered with a shred, so RepairResponse::Ping
	r.refuses(request, nil)
}

func TestServeRepairOrphanWalksAncestors(t *testing.T) {
	spool, err := OpenShredSpool(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	history := openTestHistory(t, t.TempDir(), 1<<30)
	// 12 chained slots, skipping odd numbers, with the older half in the history.
	want := make(map[uint64][]byte)
	for slot := uint64(100); slot < 124; slot += 2 {
		_, packets := produceBlock(t, slot, slot-2, solana.Hash{byte(slot)}, nil)
		data := dataPackets(t, packets)
		want[slot] = data[len(data)-1]
		for _, packet := range data {
			spool.Append(slot, packet)
		}
	}
	spool.SetRepairHistory(history)
	spool.SetFloor(112)
	if spool.HasSlot(110) || !history.store.HasSlot(110) {
		t.Fatal("slot 110 did not move to the history")
	}

	r := startRepairTester(t, spool, history)
	request, err := repairproto.BuildOrphanRequest(r.key, r.self, 122, 3)
	if err != nil {
		t.Fatal(err)
	}
	r.verify(request, 0)
	response := r.ask(request, nil)
	for i := 0; i < serveRepairMaxOrphanResponses; i++ {
		assertRepairResponse(t, response, want[122-2*uint64(i)], 3)
		if i == serveRepairMaxOrphanResponses-1 {
			break
		}
		buf := make([]byte, packetDataSize)
		n, _, err := r.conn.ReadFromUDP(buf)
		if err != nil {
			t.Fatal(err)
		}
		response = buf[:n]
	}
	_ = r.conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if n, _, err := r.conn.ReadFromUDP(make([]byte, packetDataSize)); err == nil {
		t.Fatalf("a twelfth answer of %d bytes", n)
	}
}

// The first shred appended after a restart must not hide the ones on disk.
func TestSpoolServesShredsFromBeforeRestart(t *testing.T) {
	dir := t.TempDir()
	_, packets := produceBlock(t, 200, 199, solana.Hash{1}, nil)
	data := dataPackets(t, packets)
	spool, err := OpenShredSpool(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	appendShred := func(packet []byte) {
		shred, err := ParseShred(packet)
		if err != nil {
			t.Fatal(err)
		}
		if !spool.AppendShred(shred, packet) {
			t.Fatalf("shred %d not stored", shred.Index)
		}
	}
	for _, packet := range data[:40] {
		appendShred(packet)
	}
	spool.Close()
	if spool, err = OpenShredSpool(dir, 0); err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	for _, packet := range data[40:] {
		appendShred(packet)
	}
	for index := range data {
		got, ok, err := spool.GetDataShred(200, uint64(index))
		if err != nil || !ok || !bytes.Equal(got, data[index]) {
			t.Fatalf("shred %d: ok=%v err=%v", index, ok, err)
		}
	}
}

func TestRepairHistoryPrunesOldestAndSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	history, err := OpenRepairHistory(dir, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	var data [][]byte
	for slot := uint64(10); slot < 20; slot++ {
		_, packets := produceBlock(t, slot, slot-1, solana.Hash{1}, history)
		data = dataPackets(t, packets)
	}
	history.Close() // writes out everything queued
	total := history.store.bytes
	perSlot := total / 10

	history = openTestHistory(t, dir, total-perSlot*5/2)
	for slot := uint64(10); slot < 20; slot++ {
		if kept := history.store.HasSlot(slot); kept != (slot >= 13) {
			t.Fatalf("slot %d kept = %v", slot, kept)
		}
	}
	got, ok, err := history.store.GetDataShred(19, 0)
	if err != nil || !ok || !bytes.Equal(got, data[0]) {
		t.Fatalf("slot 19 after restart: ok=%v err=%v", ok, err)
	}
}

func TestRepairHistoryRetireKeepsTheArchiveCopy(t *testing.T) {
	archive := t.TempDir()
	spool, err := OpenShredSpool(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	history := openTestHistory(t, t.TempDir(), 1<<30)
	if err := spool.SetArchive(archive); err != nil {
		t.Fatal(err)
	}
	spool.SetRepairHistory(history)
	_, packets := produceBlock(t, 50, 49, solana.Hash{1}, nil)
	for _, packet := range packets {
		spool.Append(50, packet)
	}
	spool.SetFloor(51)
	if _, err := os.Stat(archive + "/" + SpoolFileName(50)); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := history.store.GetDataShred(50, 0); !ok || err != nil {
		t.Fatalf("history: ok=%v err=%v", ok, err)
	}
}

// Shreds rebuilt from coding shreds reach the spool through the receiver's
// background writer, and the completed block's ID becomes provable.
func TestReceiverServesRecoveredShredsAndBlockID(t *testing.T) {
	blockID, packets := produceBlock(t, 200, 199, solana.Hash{6}, nil)
	data := dataPackets(t, packets)
	spool, err := OpenShredSpool(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	history := openTestHistory(t, t.TempDir(), 1<<30)
	receiver := NewUDPReceiver("127.0.0.1:0")
	receiver.SetShredSpool(spool)
	receiver.SetLeaderForSlot(func(uint64) (solana.PublicKey, bool) { return testShredLeader(t).PublicKey(), true })
	_, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := receiver.SetServeRepair(ServeRepairConfig{Addr: "127.0.0.1:0", Identity: identityHolder(t, key), History: history}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); receiver.storeRecovered(ctx, receiver.recovered) }()
	defer func() { cancel(); <-done }()

	receiver.assembler.verifyTransactions = nil
	completed := false
	for _, packet := range packets {
		shred, err := ParseShred(packet)
		if err != nil {
			t.Fatal(err)
		}
		if shred.Type == ShredTypeData && shred.Index%4 == 1 {
			continue // lost on the way
		}
		spool.AppendShred(shred, packet)
		blk, err := receiver.assembler.AddShred(shred)
		if err != nil {
			t.Fatal(err)
		}
		completed = completed || blk != nil
	}
	if !completed {
		t.Fatal("the slot did not complete")
	}
	waitFor(t, "the recovered shreds", func() bool {
		for index := range data {
			if _, ok, _ := spool.GetDataShred(200, uint64(index)); !ok {
				return false
			}
		}
		return true
	})
	for index := range data {
		if got, _, _ := spool.GetDataShred(200, uint64(index)); !bytes.Equal(got, data[index]) {
			t.Fatalf("shred %d differs from the one the leader sent", index)
		}
	}
	if history.block(200, blockID) == nil {
		t.Fatal("the completed block is not provable")
	}
}

func TestByteBudget(t *testing.T) {
	now := time.Unix(100, 0)
	budget := byteBudget{perSecond: 1000, tokens: 1000, last: now}
	if !budget.take(900, now) || budget.take(200, now) {
		t.Fatal("budget did not stop at its burst")
	}
	if !budget.take(200, now.Add(100*time.Millisecond)) {
		t.Fatal("budget did not refill")
	}
	if budget.take(1001, now.Add(time.Hour)) {
		t.Fatal("budget saved up more than a second")
	}
}
