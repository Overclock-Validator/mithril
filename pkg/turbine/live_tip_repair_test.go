package turbine

import (
	"fmt"
	"math/rand"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/gossip"
)

func TestAtLiveTip(t *testing.T) {
	for _, tc := range []struct {
		frontier, newest uint64
		want             bool
	}{
		{0, 0, false}, {0, 500, false}, {500, 0, false}, // nothing known yet
		{500, 500, true}, {501, 500, true}, {500, 500 + liveTipMaxLag, true},
		{500, 501 + liveTipMaxLag, false}, {500, 100000, false}, // catch-up
	} {
		if got := atLiveTip(tc.frontier, tc.newest); got != tc.want {
			t.Errorf("atLiveTip(%d, %d) = %t", tc.frontier, tc.newest, got)
		}
	}
}

// Catch-up with few slots incomplete looks like the tip by the number of slots
// to repair; it must keep its own policies and peers.
func TestRepairScanFindsTipByDistance(t *testing.T) {
	a := NewSlotAssembler()
	a.maxObservedSlot = 100000
	a.PrioritizeRepairSlot(501)
	if _, _, live := a.repairRequestsTiered(64, 64, time.Now(), 500); live {
		t.Fatal("one slot to repair far behind the tip is catch-up")
	}
	if _, _, live := a.repairRequestsTiered(64, 64, time.Now(), 99998); !live {
		t.Fatal("replay two slots behind is at the tip")
	}
	if a.repairScans.Load() != 2 || a.repairScanHeld.Load() == 0 || a.repairScanHeldMax.Load() == 0 {
		t.Fatal("scan time not recorded")
	}
	defer func(on bool) { liveTipRepair = on }(liveTipRepair)
	liveTipRepair = false
	if _, _, live := a.repairRequestsTiered(64, 64, time.Now(), 99998); live {
		t.Fatal("switched off")
	}
}

// One FEC set of the newest slot, with a data and a coding shred held.
func fillingSlot(a *SlotAssembler, slot uint64, at time.Time) *fecState {
	fec := &fecState{
		slot: slot, data: map[uint32]*Shred{0: {Slot: slot}}, coding: map[uint16]*Shred{0: {Slot: slot}},
		layout: fecLayout{dataShreds: 32, codingShreds: 32}, haveLayout: true, lastTurbineAt: at,
	}
	a.slots[slot] = &slotState{
		slot: slot, shreds: map[uint32]*Shred{0: {Slot: slot}}, fecSets: map[uint32]*fecState{0: fec},
		firstShredAt: at, haveLast: true, lastIndex: 31,
	}
	a.maxObservedSlot = slot
	a.PrioritizeRepairSlot(slot)
	return fec
}

func TestLiveTipRepairWaitsForSetTurbineIsFilling(t *testing.T) {
	a := NewSlotAssembler()
	now := time.Now()
	fillingSlot(a, 900, now)
	requested := func(at time.Time, frontier uint64) int {
		priority, _, _ := a.repairRequestsTiered(4, 64, at, frontier)
		if len(priority) == 0 {
			return 0
		}
		return len(priority[0].MissingDataShreds)
	}
	if got := requested(now.Add(liveTipFirstFECGrace/2), 899); got != 0 {
		t.Fatalf("requested %d shreds Turbine is delivering", got)
	}
	if got := requested(now.Add(liveTipFirstFECGrace+time.Millisecond), 899); got == 0 {
		t.Fatal("nothing requested after the grace")
	}
	if got := requested(now.Add(liveTipFirstFECGrace/2), 100); got == 0 {
		t.Fatal("catch-up must not wait")
	}
	a.maxObservedSlot = 903 // an older slot at the tip does not wait either
	if got := requested(now.Add(liveTipFirstFECGrace/2), 899); got == 0 {
		t.Fatal("a slot behind the newest must not wait")
	}
}

// A trickle of repair responses must not keep a set waiting.
func TestRepairedShredsDoNotRenewGrace(t *testing.T) {
	shreds := generatedAlpenglowDataShreds(t)
	if len(shreds) < 2 {
		t.Skip("generator gave one shred")
	}
	a := NewSlotAssembler()
	if _, err := a.addShredFrom(shreds[0], false); err != nil {
		t.Fatal(err)
	}
	fec := a.slots[shreds[0].Slot].fecSets[shreds[0].FECSetIndex]
	if fec == nil || fec.lastTurbineAt.IsZero() {
		t.Fatal("Turbine shred not noted")
	}
	before := fec.lastTurbineAt
	time.Sleep(2 * time.Millisecond)
	if _, err := a.addShredFrom(shreds[1], true); err != nil {
		t.Fatal(err)
	}
	if fec := a.slots[shreds[0].Slot]; fec != nil {
		if set := fec.fecSets[shreds[0].FECSetIndex]; set != nil && set.lastTurbineAt != before {
			t.Fatal("a repaired shred renewed the grace")
		}
	}
}

func TestLiveTipPolicies(t *testing.T) {
	if got, want := headPolicy(repairRetryHeadNearMissing), (retryPolicy{repairRetryHeadNear, 1, repairMaxAttemptsHead}); got != want {
		t.Fatalf("catch-up head policy = %+v", got)
	}
	if got, want := bulkPolicy(), (retryPolicy{repairRetryBulk, 1, repairMaxAttemptsBulk}); got != want {
		t.Fatalf("catch-up bulk policy = %+v", got)
	}
	for missing, want := range map[int]retryPolicy{
		repairHeadFanoutMaxMissing:     {liveTipRetryHeadEndgame, 2, repairMaxAttemptsHeadEndgame},
		repairHeadFanoutMaxMissing + 1: {liveTipRetryHeadNear, 1, liveTipMaxAttempts},
		repairRetryHeadNearMissing + 1: {liveTipRetryHeadFar, 1, liveTipMaxAttempts},
	} {
		if got := liveTipHeadPolicy(missing); got != want {
			t.Errorf("liveTipHeadPolicy(%d) = %+v, want %+v", missing, got, want)
		}
	}
}

// The first request of a tier follows the head's policy, the others the rest's:
// in catch-up the head's must not reach the slots behind it.
func TestSendTierPolicyPerRequest(t *testing.T) {
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	peers := make([]gossip.RepairPeer, 4)
	for i := range peers {
		peers[i] = gossip.RepairPeer{Addr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 40000 + i}}
		peers[i].Pubkey[0] = byte(i + 1)
	}
	c := newPacingTestClient(t)
	head := retryPolicy{time.Nanosecond, 1, 2}
	reqs := []SlotRepairRequest{{Slot: 10, MissingDataShreds: []uint32{1}}, {Slot: 11, MissingDataShreds: []uint32{1}}}
	sends := func() (at [2]uint8) {
		c.sendTier(conn, peers, reqs, 100, &head, retryPolicy{time.Hour, 1, 2}, time.Second)
		for i, slot := range []uint64{10, 11} {
			if inf := c.inflight[shredKey{kind: repairRequestWindowIndex, slot: slot, index: 1}]; inf != nil {
				at[i] = inf.concurrent
			}
		}
		return at
	}
	if got := sends(); got != [2]uint8{2, 1} {
		t.Fatalf("attempts = %v, want the head's second only", got)
	}
}

// The scan starts past the shreds held from the start and tracks the highest
// index; both must give what a scan from 0 over the map gives.
func TestRepairScanStartMatchesFullScan(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	for round := range 200 {
		s := newRepairSelectionSlot(7)
		n := 40 + rng.Intn(300)
		for range 12 {
			for range rng.Intn(60) {
				i := uint32(rng.Intn(n))
				if rng.Intn(2) == 0 {
					i = uint32(rng.Intn(len(s.shreds) + 1)) // fill from the start
				}
				s.shreds[i] = &Shred{Slot: 7, Index: i}
			}
			fresh := newRepairSelectionSlot(7)
			for i, sh := range s.shreds {
				fresh.shreds[i] = sh
			}
			got, gotOK := s.repairRequest(64)
			want, wantOK := fresh.repairRequest(64)
			if gotOK != wantOK || !reflect.DeepEqual(got, want) {
				t.Fatalf("round %d: %+v, want %+v", round, got, want)
			}
		}
	}
}

// The scan holds the assembler's lock, which every received shred takes, up to
// 40 times a second at the tip. Today's slot has about 1,000 data shreds.
func BenchmarkRepairScanAtTip(b *testing.B) {
	for _, data := range []int{1000, 20000} {
		b.Run(fmt.Sprintf("data=%d", data), func(b *testing.B) {
			a := NewSlotAssembler()
			now := time.Now()
			for slot := uint64(900); slot < 903; slot++ {
				s := newRepairSelectionSlot(slot)
				for set := 0; set < data/32; set++ {
					first := uint32(set * 32)
					fec := &fecState{slot: slot, fecSetIndex: first, data: map[uint32]*Shred{}, coding: map[uint16]*Shred{0: {}}, layout: fecLayout{dataShreds: 32, codingShreds: 32}, haveLayout: true, lastTurbineAt: now}
					for i := first; i < first+32; i++ {
						if (i*7)%25 != 0 { // 4% missing, spread over the sets
							s.shreds[i] = &Shred{Slot: slot, Index: i}
							fec.data[i] = s.shreds[i]
						}
					}
					s.fecSets[first] = fec
				}
				a.slots[slot] = s
				a.PrioritizeRepairSlot(slot)
			}
			a.maxObservedSlot = 902
			for b.Loop() {
				a.repairRequestsTiered(repairMaxSlotsPerScan, repairMaxMissingPerSlot, now.Add(time.Second), 900)
			}
		})
	}
}
