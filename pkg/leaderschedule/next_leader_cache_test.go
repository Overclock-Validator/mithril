package leaderschedule

import (
	"math"
	"math/rand"
	"sync"
	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func nextLeaderByScan(ls *LeaderSchedule, identity solana.PublicKey, from uint64) (uint64, bool) {
	var best uint64
	found := false
	for slot, leader := range ls.lsMap {
		if leader.nodePubkey == identity && slot >= from && (!found || slot < best) {
			best, found = slot, true
		}
	}
	return best, found
}

func TestNextLeaderCacheMatchesScan(t *testing.T) {
	r := rand.New(rand.NewSource(47))
	ls := &LeaderSchedule{lsMap: make(map[uint64]slotLeader)}
	for i := 0; i < 2000; i++ {
		ls.lsMap[uint64(r.Intn(10000))] = slotLeader{nodePubkey: solana.PublicKey{byte(r.Intn(17))}}
	}
	ls.lsMap[math.MaxUint64] = slotLeader{nodePubkey: solana.PublicKey{3}}
	for i := 0; i < 400; i++ {
		id := solana.PublicKey{byte(r.Intn(20))}
		from := uint64(r.Intn(11000))
		want, ok := nextLeaderByScan(ls, id, from)
		got, found := ls.NextSlotForLeader(id, from)
		require.Equal(t, ok, found)
		require.Equal(t, want, got)
	}
	for _, from := range []uint64{0, math.MaxUint64 - 1, math.MaxUint64, 1, 0} {
		want, ok := nextLeaderByScan(ls, solana.PublicKey{3}, from)
		got, found := ls.NextSlotForLeader(solana.PublicKey{3}, from)
		require.Equal(t, ok, found)
		require.Equal(t, want, got)
	}
}

func TestNextLeaderCacheRetainsAbsentIdentityAndOutOfOrderQueries(t *testing.T) {
	ours, other := solana.PublicKey{1}, solana.PublicKey{2}
	ls := NewLeaderScheduleFromKeyedSlots(map[solana.PublicKey][]uint64{ours: {7, 0, 5}, other: {1}}, 100)
	absent := solana.PublicKey{9}
	_, ok := ls.NextSlotForLeader(absent, 100)
	require.False(t, ok)
	cached := ls.nextLeader.Load()
	require.NotNil(t, cached)
	require.Empty(t, cached.slots)
	for _, from := range []uint64{101, 0, math.MaxUint64, 100} {
		_, ok = ls.NextSlotForLeader(absent, from)
		require.False(t, ok)
		require.Same(t, cached, ls.nextLeader.Load())
	}
	for _, from := range []uint64{108, 105, 100, 107, 0} {
		want, ok := nextLeaderByScan(ls, ours, from)
		got, found := ls.NextSlotForLeader(ours, from)
		require.Equal(t, ok, found)
		require.Equal(t, want, got)
	}
	require.Equal(t, ours, ls.nextLeader.Load().identity)
	var nilSchedule *LeaderSchedule
	_, ok = nilSchedule.NextSlotForLeader(ours, 0)
	require.False(t, ok)
	empty := &LeaderSchedule{}
	_, ok = empty.NextSlotForLeader(ours, 0)
	require.False(t, ok)
}

func TestNextLeaderCacheConcurrentIdentityChanges(t *testing.T) {
	ls := NewLeaderScheduleFromKeyedSlots(map[solana.PublicKey][]uint64{{1}: {0, 2, 4}, {2}: {1, 3, 5}}, 100)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id solana.PublicKey) {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				from := uint64(j % 109)
				want, ok := nextLeaderByScan(ls, id, from)
				got, found := ls.NextSlotForLeader(id, from)
				if got != want || found != ok {
					t.Errorf("identity %v from %d: got %d,%t want %d,%t", id, from, got, found, want, ok)
					return
				}
			}
		}(solana.PublicKey{byte(i%3 + 1)})
	}
	wg.Wait()
}

func BenchmarkNextLeaderTelemetryLookup(b *testing.B) {
	ls := &LeaderSchedule{lsMap: make(map[uint64]slotLeader, 432000)}
	for s := uint64(0); s < 432000; s++ {
		ls.lsMap[s] = slotLeader{nodePubkey: solana.PublicKey{byte(s%200 + 1)}}
	}
	for _, present := range []bool{false, true} {
		id := solana.PublicKey{255}
		label := "absent"
		if present {
			id = solana.PublicKey{1}
			label = "present"
		}
		b.Run(label+"/scan", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				nextLeaderByScan(ls, id, uint64(i%432000))
			}
		})
		b.Run(label+"/cached", func(b *testing.B) {
			ls.NextSlotForLeader(id, 0)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				ls.NextSlotForLeader(id, uint64(i%432000))
			}
		})
	}
}

func TestCachedAssignmentsForLeader(t *testing.T) {
	a, b := solana.PublicKey{1}, solana.PublicKey{2}
	indices := make([]uint64, 40)
	for i := range indices {
		indices[i] = uint64(i)
	}
	ls := NewLeaderScheduleFromKeyedSlots(map[solana.PublicKey][]uint64{a: indices, b: {40}}, 0)
	if _, ok := ls.CachedAssignmentsForLeader(a, 0, 0, 40); ok || ls.nextLeader.Load() != nil {
		t.Fatal("dashboard query warmed a cold identity index")
	}
	ls.NextSlotForLeader(a, 0)
	s, ok := ls.CachedAssignmentsForLeader(a, 10, 16, 30)
	if !ok || s.Total != 21 || s.Remaining != 14 || s.Count != 14 || s.Upcoming[0] != 17 || s.Upcoming[13] != 30 {
		t.Fatalf("partial range summary: %+v known=%v", s, ok)
	}
	s, ok = ls.CachedAssignmentsForLeader(a, 0, 0, 40)
	if !ok || s.Total != 40 || s.Remaining != 39 || s.Count != 16 || s.Upcoming[15] != 16 {
		t.Fatalf("bounded preview: %+v known=%v", s, ok)
	}
	s.Upcoming[0] = 999
	if current, _ := ls.CachedAssignmentsForLeader(a, 0, 0, 40); current.Upcoming[0] != 1 {
		t.Fatal("returned summary aliases the immutable identity index")
	}
	for _, bounds := range [][3]uint64{{1, 0, 2}, {0, 3, 2}} {
		if _, ok := ls.CachedAssignmentsForLeader(a, bounds[0], bounds[1], bounds[2]); ok {
			t.Fatal("invalid range accepted")
		}
	}
	if n := testing.AllocsPerRun(1000, func() { ls.CachedAssignmentsForLeader(a, 0, 0, 40) }); n != 0 {
		t.Fatalf("cached summary allocated: %v", n)
	}
	ls.NextSlotForLeader(b, 0)
	if _, ok := ls.CachedAssignmentsForLeader(a, 0, 0, 40); ok {
		t.Fatal("different cached identity treated as known")
	}
	zero := solana.PublicKey{3}
	ls.NextSlotForLeader(zero, 0)
	if s, ok := ls.CachedAssignmentsForLeader(zero, 0, 0, math.MaxUint64); !ok || s.Total != 0 || s.Remaining != 0 || s.Count != 0 {
		t.Fatal("warmed known-empty identity became unknown")
	}
	last := NewLeaderScheduleFromKeyedSlots(map[solana.PublicKey][]uint64{a: {math.MaxUint64}}, 0)
	last.NextSlotForLeader(a, 0)
	if s, ok := last.CachedAssignmentsForLeader(a, 0, math.MaxUint64-1, math.MaxUint64); !ok || s.Remaining != 1 || s.Upcoming[0] != math.MaxUint64 {
		t.Fatal("last representable assignment lost")
	}
	if s, ok := last.CachedAssignmentsForLeader(a, 0, math.MaxUint64, math.MaxUint64); !ok || s.Remaining != 0 || s.Count != 0 {
		t.Fatal("strict-after boundary wrapped")
	}
	var nilSchedule *LeaderSchedule
	if _, ok := nilSchedule.CachedAssignmentsForLeader(a, 0, 0, 1); ok {
		t.Fatal("nil schedule is known")
	}
	var workers sync.WaitGroup
	for _, key := range []solana.PublicKey{a, b} {
		workers.Go(func() {
			for range 100 {
				ls.NextSlotForLeader(key, 0)
				if s, ok := ls.CachedAssignmentsForLeader(key, 0, 0, 40); ok && (key == a && s.Total != 40 || key == b && s.Total != 1) {
					t.Error("cached summary mixed identity generations")
				}
			}
		})
	}
	workers.Wait()
}
