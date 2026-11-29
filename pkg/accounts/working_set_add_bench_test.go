package accounts

import (
	"encoding/binary"
	"testing"
)

// BenchmarkWorkingSetAdd adds one block's writes (1,400 accounts) on top of
// 64 retained slots that share half its keys: with every key once, as replay
// passes them, and with a tenth of them written twice.
func BenchmarkWorkingSetAdd(b *testing.B) {
	b.Run("unique", func(b *testing.B) { benchmarkWorkingSetAdd(b, 0) })
	b.Run("duplicates", func(b *testing.B) { benchmarkWorkingSetAdd(b, 10) })
}

func benchmarkWorkingSetAdd(b *testing.B, repeatEvery uint64) {
	const perSlot, held = 1400, 64
	key := func(n uint64) (k [32]byte) {
		binary.LittleEndian.PutUint64(k[:], n*0x9e3779b97f4a7c15)
		return k
	}
	delta := func(slot uint64) []*Account {
		out := make([]*Account, 0, perSlot+perSlot/10)
		for i := uint64(0); i < perSlot; i++ {
			// Half the keys recur in every slot, half are new.
			n := i
			if i%2 == 1 {
				n = slot*perSlot + i
			}
			out = append(out, &Account{Key: key(n), Lamports: slot, Data: make([]byte, 165)})
		}
		for i := uint64(0); repeatEvery > 0 && i < perSlot/repeatEvery; i++ {
			out = append(out, &Account{Key: key(i * 2), Lamports: slot + 1, Data: make([]byte, 165)})
		}
		return out
	}
	deltas := make([][]*Account, held+1)
	for s := range deltas {
		deltas[s] = delta(uint64(s + 1))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		w := NewWorkingSet()
		for s := 0; s < held; s++ {
			w.Add(uint64(s+1), deltas[s])
		}
		b.StartTimer()
		w.Add(held+1, deltas[held])
	}
}
