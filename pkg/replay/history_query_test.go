package replay

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/stretchr/testify/require"
)

func TestBlockhashQueueAfterAChunk(t *testing.T) {
	hash := func(n int) [32]byte { return [32]byte{byte(n), byte(n >> 8), 1} }
	chunk := &history.ChunkBank{Slot: 1000, EvictedBlockhash: hash(9999)}
	for i := 0; i < recentBlockhashQueueLength; i++ { // newest first: 1000, 999, ...
		chunk.RecentBlockhashes = append(chunk.RecentBlockhashes, history.BlockhashFee{Blockhash: hash(1000 - i), LamportsPerSignature: 5000})
	}

	// No block after the chunk: the chunk's own queue.
	queue, evicted := blockhashQueueAfter(chunk, nil)
	require.Equal(t, chunk.RecentBlockhashes, queue)
	require.Equal(t, hash(9999), evicted)

	// Three folded blocks later (1001, 1003, 1004; 1002 was skipped), newest
	// first: they lead the queue, and the three oldest entries fall out, the
	// newest of those being the evicted one.
	later := []history.SlotBank{
		{Slot: 1004, Blockhash: hash(1004), LamportsPerSignature: 5001},
		{Slot: 1003, Blockhash: hash(1003), LamportsPerSignature: 5000},
		{Slot: 1001, Blockhash: hash(1001), LamportsPerSignature: 5000},
	}
	queue, evicted = blockhashQueueAfter(chunk, later)
	require.Len(t, queue, recentBlockhashQueueLength)
	require.Equal(t, history.BlockhashFee{Blockhash: hash(1004), LamportsPerSignature: 5001}, queue[0])
	require.Equal(t, hash(1001), queue[2].Blockhash)
	require.Equal(t, hash(1000), queue[3].Blockhash)
	require.Equal(t, hash(1000-recentBlockhashQueueLength+4), queue[recentBlockhashQueueLength-1].Blockhash)
	require.Equal(t, hash(1000-recentBlockhashQueueLength+3), evicted)

	// A young chain's queue is not full yet: nothing falls out.
	short := &history.ChunkBank{Slot: 3, RecentBlockhashes: chunk.RecentBlockhashes[:3], EvictedBlockhash: hash(7)}
	queue, evicted = blockhashQueueAfter(short, later[:1])
	require.Len(t, queue, 4)
	require.Equal(t, hash(7), evicted)
}
