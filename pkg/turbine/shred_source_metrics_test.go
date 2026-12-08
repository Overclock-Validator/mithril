package turbine

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

const msNs = int64(time.Millisecond)

var (
	testMeshA = &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: 9001}
	testMeshB = &net.UDPAddr{IP: net.IPv4(192, 0, 2, 2), Port: 9002}
)

func dataShred(slot uint64, fec, index uint32, last bool) *Shred {
	s := &Shred{Type: ShredTypeData, Slot: slot, FECSetIndex: fec, Index: index}
	if last {
		s.Flags = shredFlagLastShredInSlot
	}
	return s
}

func codingShred(slot uint64, fec uint32, pos, numData, numCoding uint16) *Shred {
	return &Shred{Type: ShredTypeCode, Slot: slot, FECSetIndex: fec, Index: fec + uint32(pos), Position: pos, NumDataShreds: numData, NumCodingShreds: numCoding}
}

// One two-data-shred set: Turbine needs its second shred at 180 ms, the mesh
// brings it at 110 ms, so the set and the block complete 70 ms sooner, past
// the 50 ms repair window.
func TestShredSourceSetAndBlockLead(t *testing.T) {
	tr := newShredSourceTracker("")
	tr.observe(codingShred(10, 0, 0, 2, 2), false, nil, 190*msNs)
	tr.observe(dataShred(10, 0, 0, false), false, nil, 100*msNs)
	tr.observe(dataShred(10, 0, 1, true), true, testMeshA, 110*msNs)
	tr.observe(dataShred(10, 0, 1, true), false, nil, 180*msNs)
	tr.observe(dataShred(10, 0, 1, true), true, testMeshA, 115*msNs) // repeat ignored
	tr.flushAll()

	st := tr.snapshot()
	require.Equal(t, uint64(1), st.Slots)
	require.Equal(t, uint64(1), st.Sets)
	require.Equal(t, uint64(1), st.SetsMeshEarlier)
	require.Equal(t, 70*time.Millisecond, st.SetLeadSum)
	require.Equal(t, uint64(1), st.SetsTurbineLate)
	require.Zero(t, st.SetsTurbineIncomplete)
	require.Equal(t, uint64(1), st.Blocks)
	require.Equal(t, uint64(1), st.BlocksMeshEarlier)
	require.Equal(t, 70*time.Millisecond, st.BlockLeadMax)
	require.Equal(t, uint64(1), st.BlocksTurbineLate)
	require.Equal(t, uint64(1), st.MeshShreds)
	require.Equal(t, uint64(1), st.MeshFirst)
	require.Equal(t, uint64(1), st.TurbineLate)
	require.Equal(t, uint64(1), st.MeshFirstLeadHisto[6], "70 ms falls in [50, 100)")
	require.Len(t, st.Links, 1)
	require.Equal(t, netip.MustParseAddrPort("192.0.2.1:9001"), st.Links[0].Addr)
	require.Equal(t, uint64(1), st.Links[0].First)
	require.Equal(t, 70*time.Millisecond, st.Links[0].MeshFirstLeadSum)
}

// A mesh copy that wins a shred race but not the set's k-th arrival saves
// nothing: the set waits on Turbine either way.
func TestShredSourceEarlyShredWithoutSetLead(t *testing.T) {
	tr := newShredSourceTracker("")
	tr.observe(codingShred(10, 0, 0, 2, 2), false, nil, 150*msNs)
	tr.observe(dataShred(10, 0, 0, false), true, testMeshA, 95*msNs)
	tr.observe(dataShred(10, 0, 0, false), false, nil, 100*msNs)
	tr.observe(dataShred(10, 0, 1, true), false, nil, 120*msNs)
	tr.flushAll()

	st := tr.snapshot()
	require.Equal(t, uint64(1), st.MeshFirst)
	require.Equal(t, 5*time.Millisecond, st.MeshFirstLeadSum)
	require.Equal(t, uint64(1), st.MeshFirstLeadHisto[3], "5 ms falls in [5, 10)")
	require.Equal(t, uint64(1), st.Sets)
	require.Zero(t, st.SetsMeshEarlier)
	require.Equal(t, uint64(1), st.Blocks)
	require.Zero(t, st.BlocksMeshEarlier)
}

// Turbine never delivers enough of the second set: without the mesh it would
// have needed repair. Recovery counts coding shreds.
func TestShredSourceTurbineIncomplete(t *testing.T) {
	tr := newShredSourceTracker("")
	// Set 0: data 0,1 from Turbine.
	tr.observe(dataShred(20, 0, 0, false), false, nil, 10*msNs)
	tr.observe(dataShred(20, 0, 1, false), false, nil, 12*msNs)
	tr.observe(codingShred(20, 0, 0, 2, 2), false, nil, 13*msNs)
	// Set 2: Turbine has one coding shred; the mesh brings data 3 (last).
	tr.observe(codingShred(20, 2, 1, 2, 2), false, nil, 30*msNs)
	tr.observe(dataShred(20, 2, 3, true), true, testMeshB, 31*msNs)
	tr.flushAll()

	st := tr.snapshot()
	require.Equal(t, uint64(2), st.Sets)
	require.Equal(t, uint64(1), st.SetsTurbineIncomplete)
	require.Equal(t, uint64(1), st.Blocks)
	require.Equal(t, uint64(1), st.BlocksTurbineIncomplete)
	require.Zero(t, st.BlocksMeshEarlier)
	require.Equal(t, uint64(1), st.TurbineMissing)
	require.Zero(t, st.MeshFirst)
	require.Equal(t, uint64(1), st.Links[0].TurbineMissing)
}

func TestShredSourceUnmeasuredBlocks(t *testing.T) {
	tr := newShredSourceTracker("")
	// No last-in-slot shred.
	tr.observe(codingShred(30, 0, 0, 1, 1), false, nil, msNs)
	tr.observe(dataShred(30, 0, 0, false), false, nil, msNs)
	// Last shred seen, but set 1 has too few shreds from either path.
	tr.observe(codingShred(31, 0, 0, 1, 1), false, nil, msNs)
	tr.observe(dataShred(31, 0, 0, false), false, nil, msNs)
	tr.observe(codingShred(31, 1, 0, 3, 3), false, nil, msNs)
	tr.observe(dataShred(31, 1, 2, true), false, nil, msNs)
	// A gap in set indices.
	tr.observe(codingShred(32, 0, 0, 1, 1), false, nil, msNs)
	tr.observe(codingShred(32, 5, 0, 1, 1), false, nil, msNs)
	tr.observe(dataShred(32, 5, 5, true), false, nil, msNs)
	tr.flushAll()

	st := tr.snapshot()
	require.Equal(t, uint64(3), st.Slots)
	require.Zero(t, st.Blocks)
	require.Equal(t, uint64(3), st.BlocksUnmeasured)
}

// Slots finalize once a slot shredSourceHorizonSlots higher arrives, and later
// copies of a finalized slot are ignored rather than reopening it.
func TestShredSourceHorizonAndWatermark(t *testing.T) {
	tr := newShredSourceTracker("")
	tr.observe(dataShred(100, 0, 0, true), false, nil, msNs)
	tr.observe(dataShred(100+shredSourceHorizonSlots-1, 0, 0, true), false, nil, msNs)
	require.Zero(t, tr.snapshot().Slots)
	tr.observe(dataShred(100+shredSourceHorizonSlots, 0, 0, true), false, nil, msNs)
	require.Equal(t, uint64(1), tr.snapshot().Slots)
	tr.observe(dataShred(100, 0, 0, true), true, testMeshA, 2*msNs)
	tr.mu.Lock()
	_, reopened := tr.slots[100]
	tr.mu.Unlock()
	require.False(t, reopened)
	tr.flushAll()
	require.Equal(t, uint64(3), tr.snapshot().Slots)
	require.Zero(t, tr.snapshot().MeshShreds)
}

func TestShredSourceTraceAndBackgroundFinalize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.jsonl")
	tr := newShredSourceTracker(path)
	ctx, cancel := context.WithCancel(context.Background())
	done := tr.start(ctx)
	tr.observe(codingShred(7, 0, 0, 1, 1), false, nil, 40*msNs)
	tr.observe(dataShred(7, 0, 0, true), true, testMeshA, 10*msNs)
	tr.observe(dataShred(7, 0, 0, true), false, nil, 30*msNs)
	cancel()
	<-done

	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	sc := bufio.NewScanner(f)
	require.True(t, sc.Scan())
	var rec shredSourceSlotRecord
	require.NoError(t, json.Unmarshal(sc.Bytes(), &rec))
	require.False(t, sc.Scan(), "one slot, one line")
	// Times are relative to the first tracked shred (40 ms, the coding shred).
	require.Equal(t, uint64(7), rec.Slot)
	require.True(t, rec.BlockMeasured)
	require.Equal(t, int64(-10_000), rec.BlockTurbineUs)
	require.Equal(t, int64(-30_000), rec.BlockBothUs)
	require.Equal(t, [][4]int64{{0, 1, -10_000, -30_000}}, rec.Sets)
	require.Equal(t, 1, rec.MeshFirst)
	require.Equal(t, int64(20_000), rec.MeshFirstLeadSum)
}

// Through the receiver: Turbine-socket packets from a trusted source count as
// mesh copies, repair-socket packets are not tracked, and an untracked
// receiver costs nothing.
func TestReceiverFeedsShredSourceMetrics(t *testing.T) {
	leaderPub, leaderKey := testIdentity(t)
	gen := ShredGenerator{Slot: 95, ParentSlot: 94, Version: 44}
	packets, _, _, _, err := gen.MakeShredsFromData(solana.PrivateKey(leaderKey), make([]byte, 3000), true, solana.Hash{9}, 0, 0)
	require.NoError(t, err)
	require.Greater(t, len(packets), 2)

	receiver := NewUDPReceiver("127.0.0.1:0")
	receiver.SetShredVersion(44)
	receiver.SetLeaderForSlot(func(uint64) (solana.PublicKey, bool) { return leaderPub, true })
	receiver.SetTrustedShredSources([]netip.AddrPort{netip.MustParseAddrPort("192.0.2.1:0")})
	require.False(t, receiver.Stats().ShredSources.Enabled)
	receiver.sourceMetrics = newShredSourceTracker("")

	turbine := &net.UDPAddr{IP: net.IPv4(203, 0, 113, 5), Port: 8001}
	clone := func(p []byte) []byte { return append([]byte(nil), p...) }
	require.True(t, receiver.processPacketAt(context.Background(), nil, clone(packets[0]), testMeshA, false, 10*msNs))
	for i, p := range packets {
		require.True(t, receiver.processPacketAt(context.Background(), nil, clone(p), turbine, false, (20+int64(i))*msNs))
	}
	require.True(t, receiver.processPacketAt(context.Background(), nil, clone(packets[1]), testMeshA, true, 5*msNs))
	receiver.sourceMetrics.flushAll()

	st := receiver.Stats().ShredSources
	require.True(t, st.Enabled)
	require.Equal(t, uint64(1), st.Slots)
	require.Equal(t, uint64(1), st.MeshShreds, "the repair-socket copy is not a mesh copy")
	require.Equal(t, uint64(1), st.MeshFirst)
	require.Equal(t, 10*time.Millisecond, st.MeshFirstLeadSum)
	require.Equal(t, uint64(1), st.Blocks)
	require.Contains(t, st.String(), "link[192.0.2.1:9001]=shreds:1,first:1")
}

// Per-packet cost on the receive path, at a mainnet-like mix of 32:32 sets,
// half the packets from a mesh link.
func BenchmarkShredSourceObserve(b *testing.B) {
	tr := newShredSourceTracker("")
	shreds := make([]*Shred, 0, 64*40)
	for fec := uint32(0); fec < 40*32; fec += 32 {
		for i := uint32(0); i < 32; i++ {
			shreds = append(shreds, dataShred(0, fec, fec+i, false))
			shreds = append(shreds, codingShred(0, fec, uint16(i), 32, 32))
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		s := shreds[n%len(shreds)]
		slot := uint64(n / len(shreds) / 2)
		s.Slot = slot
		tr.observe(s, n&1 == 1, testMeshA, int64(n))
	}
}

// A last-in-slot shred recovered from coding is never observed; the completed
// block supplies the last index instead, and only while the slot is open.
func TestShredSourceBlockEndFromAssembler(t *testing.T) {
	tr := newShredSourceTracker("")
	// Set 0 of two data shreds: data 0 plus one coding shred reach k, data 1
	// (the last in slot) never arrives.
	tr.observe(dataShred(40, 0, 0, false), false, nil, msNs)
	tr.observe(codingShred(40, 0, 0, 2, 2), false, nil, 3*msNs)
	tr.noteBlockEnd(40, 1)
	// Same layout, but the block end arrives after the slot was finalized.
	tr.observe(dataShred(41, 0, 0, false), false, nil, msNs)
	tr.observe(codingShred(41, 0, 0, 2, 2), false, nil, 3*msNs)
	tr.mu.Lock()
	done := tr.drainLocked(42)
	tr.mu.Unlock()
	for _, s := range done {
		tr.finalizeSlot(s)
	}
	tr.noteBlockEnd(41, 1)
	// A received last-in-slot index is not overwritten.
	tr.observe(dataShred(42, 0, 0, true), false, nil, msNs)
	tr.noteBlockEnd(42, 7)
	tr.mu.Lock()
	last, fromBlock := tr.slots[42].lastIndex, tr.slots[42].lastFromBlock
	tr.mu.Unlock()
	require.Equal(t, int64(0), last)
	require.False(t, fromBlock)
	tr.flushAll()

	st := tr.snapshot()
	require.Equal(t, uint64(1), st.Blocks) // slot 40
	// Slot 41 finalized before its block end; slot 42 never reached k.
	require.Equal(t, uint64(2), st.BlocksUnmeasured)
	var nilTracker *shredSourceTracker
	nilTracker.noteBlockEnd(1, 1)
}

// Repair responses are split by when the feeds alone made their set
// recoverable, and never change the Turbine or union completion times.
func TestShredSourceRepairClassification(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trace.jsonl")
	tr := newShredSourceTracker(path)
	// Set 0 (k=2): the repaired data 1 beats the mesh coding shred by 3 ms.
	tr.observe(dataShred(50, 0, 0, false), false, nil, msNs)
	tr.observeRepair(dataShred(50, 0, 1, false), 2*msNs)
	tr.observe(codingShred(50, 0, 0, 2, 2), true, testMeshA, 5*msNs)
	// Set 2 (k=2): the feeds finished at 2 ms; repair arrives at 4 ms.
	tr.observe(codingShred(50, 2, 0, 2, 2), false, nil, msNs)
	tr.observe(dataShred(50, 2, 2, false), false, nil, 2*msNs)
	tr.observeRepair(dataShred(50, 2, 3, false), 4*msNs)
	// Set 4 (k=2): only one feed shred, so the feeds never finish it.
	tr.observe(codingShred(50, 4, 0, 2, 2), false, nil, msNs)
	tr.observeRepair(dataShred(50, 4, 5, true), 6*msNs)
	// A repair for a slot the feeds never opened is ignored.
	tr.observeRepair(dataShred(51, 0, 0, false), msNs)
	tr.flushAll()
	tr.closeTrace()

	st := tr.snapshot()
	require.Equal(t, uint64(1), st.Slots)
	require.Equal(t, uint64(3), st.RepairShreds)
	require.Equal(t, uint64(1), st.RepairBeforeFeedSet)
	require.Equal(t, 3*time.Millisecond, st.RepairFeedLeadSum)
	require.Equal(t, uint64(1), st.RepairAfterFeedSet)
	require.Equal(t, uint64(1), st.RepairNoFeedSet)
	// The repaired last-in-slot shred gives the block end; set 4 is not
	// recoverable from the feeds, so the block is unmeasured.
	require.Equal(t, uint64(1), st.BlocksUnmeasured)
	require.Contains(t, st.String(), "repair_before_feed_set=1")

	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var rec shredSourceSlotRecord
	require.NoError(t, json.Unmarshal(raw, &rec))
	require.Equal(t, [][4]int64{{0, 2, -1, 4000}, {2, 2, 1000, 1000}, {4, 2, -1, -1}}, rec.Sets)
	require.Equal(t, int64(3000), rec.RepairFeedLead)
	require.Equal(t, int64(5), rec.LastIndex)
}
