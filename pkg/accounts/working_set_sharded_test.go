package accounts

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/gagliardetto/solana-go"
)

func makeShardedTestDelta(slot uint64, count int, sharedVoteCount int) []*Account {
	out := make([]*Account, 0, count)
	var buf [16]byte
	for i := range count {
		if i < sharedVoteCount {
			binary.LittleEndian.PutUint64(buf[:8], 0xdeadbeef)
			binary.LittleEndian.PutUint64(buf[8:], uint64(i))
		} else {
			binary.LittleEndian.PutUint64(buf[:8], slot)
			binary.LittleEndian.PutUint64(buf[8:], uint64(i))
		}
		h := sha256.Sum256(buf[:])
		out = append(out, &Account{
			Key:      solana.PublicKey(h),
			Lamports: slot*1000 + uint64(i),
			Data:     make([]byte, 64),
		})
	}
	return out
}

func TestWorkingSetShardedParallelAddPromoteAndEvict(t *testing.T) {
	ws := NewWorkingSet()
	// Add 140 slots (650 shared vote keys + 350 unique tx keys = 1000 keys/slot).
	for s := uint64(1); s <= 140; s++ {
		delta := makeShardedTestDelta(s, 1000, 650)
		// Also include a duplicate key to exercise dedupe.
		delta = append(delta, &Account{
			Key:      delta[0].Key,
			Lamports: delta[0].Lamports + 1,
			Data:     make([]byte, 64),
		})
		prep := PrepareSlotLayer(delta)
		ws.AddPrepared(s, prep)
	}
	if err := ws.CheckInvariants(); err != nil {
		t.Fatalf("after 140 adds: %v", err)
	}

	// Verify PromotionChunk returns exact 128 slots.
	chunk := ws.PromotionChunk(128, 128, false)
	if len(chunk) != 128 {
		t.Fatalf("PromotionChunk len=%d want 128", len(chunk))
	}
	if len(chunk[0].Delta) != 1000 {
		t.Fatalf("chunk[0] len=%d want 1000", len(chunk[0].Delta))
	}

	// Promote 128 slots in parallel.
	ws.PromotePrefix(128)
	if err := ws.CheckInvariants(); err != nil {
		t.Fatalf("after PromotePrefix(128): %v", err)
	}
	if got := ws.HeldSlots(); got != 12 {
		t.Fatalf("HeldSlots=%d want 12", got)
	}

	// Merge into a held slot, then evict suffix and verify invariants.
	ws.Add(135, makeShardedTestDelta(9999, 200, 100))
	if err := ws.CheckInvariants(); err != nil {
		t.Fatalf("after merge into held slot 135: %v", err)
	}
	ws.EvictFrom(133)
	if err := ws.CheckInvariants(); err != nil {
		t.Fatalf("after EvictFrom(133): %v", err)
	}
	if got := ws.HeldSlots(); got != 4 {
		t.Fatalf("HeldSlots after evict=%d want 4", got)
	}
}

func BenchmarkWorkingSetAddPrepared1000(b *testing.B) {
	ws := NewWorkingSet()
	for s := uint64(1); s <= 128; s++ {
		ws.AddPrepared(s, PrepareSlotLayer(makeShardedTestDelta(s, 1000, 650)))
	}
	prep := PrepareSlotLayer(makeShardedTestDelta(500, 1000, 650))
	b.ResetTimer()
	for i := range b.N {
		slot := uint64(129 + i)
		ws.AddPrepared(slot, prep)
		b.StopTimer()
		ws.EvictFrom(slot)
		b.StartTimer()
	}
}

func BenchmarkWorkingSetPromotePrefix128(b *testing.B) {
	preps := make([]*PreparedSlotLayer, 140)
	for s := uint64(1); s <= 140; s++ {
		preps[s-1] = PrepareSlotLayer(makeShardedTestDelta(s, 1000, 650))
	}
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		ws := NewWorkingSet()
		for s := uint64(1); s <= 140; s++ {
			ws.AddPrepared(s, preps[s-1])
		}
		b.StartTimer()
		ws.PromotePrefix(128)
	}
}
