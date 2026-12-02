package replay

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// A Turbine source reused after fork recovery keeps the first attempt's sink.
// Certificates offered after that attempt's worker has stopped must still
// reach the engine, and those queued before it stopped must not be lost.
func TestFooterCertQueueOutlivesWorker(t *testing.T) {
	var mu sync.Mutex
	var got []string
	q := newFooterCertQueue(4, func(raw []byte) {
		mu.Lock()
		got = append(got, string(raw))
		mu.Unlock()
	})
	q.offer([]byte("a"), true) // queued before the worker starts
	q.offer([]byte("b"), false)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); q.run(make(chan struct{})) }()
	q.close()
	wg.Wait()
	require.Equal(t, []string{"a", "b"}, got)

	q.offer([]byte("c"), true)  // the stale sink, after the attempt
	q.offer([]byte("d"), false) // a hint is dropped, as on a full queue
	require.Equal(t, []string{"a", "b", "c"}, got)
}

func TestFooterCertQueueFullIngestsOnCaller(t *testing.T) {
	var got []string
	q := newFooterCertQueue(1, func(raw []byte) { got = append(got, string(raw)) })
	q.offer([]byte("a"), true)
	q.offer([]byte("b"), true) // full: no worker yet
	require.Equal(t, []string{"b"}, got)
	q.close()
	q.run(nil)
	require.Equal(t, []string{"b", "a"}, got)
}
