package replay

import (
	"bytes"
	"sync"
)

// footerCertQueue hands footer certificates to one worker that feeds the
// consensus engine. A Turbine source kept across replay attempts keeps the
// sink of the attempt that created it, so the sink can outlive the worker:
// after close it ingests on the caller, and certificates queued before close
// are still ingested by the worker.
type footerCertQueue struct {
	mu     sync.RWMutex
	ch     chan []byte
	closed bool
	ingest func([]byte)
}

func newFooterCertQueue(capacity int, ingest func([]byte)) *footerCertQueue {
	return &footerCertQueue{ch: make(chan []byte, capacity), ingest: ingest}
}

// run is the worker. It returns when the queue is closed and drained, or
// when done closes.
func (q *footerCertQueue) run(done <-chan struct{}) {
	var lastRaw []byte
	for {
		select {
		case <-done:
			return
		case raw, ok := <-q.ch:
			if !ok {
				return
			}
			if bytes.Equal(lastRaw, raw) {
				continue
			}
			lastRaw = raw
			q.ingest(raw)
		}
	}
}

// offer queues a copy of raw. A full queue drops it when sync is false (a
// hint that the engine also receives at replay) and ingests it on the caller
// when sync is true. A closed queue ingests on the caller when sync is true.
func (q *footerCertQueue) offer(raw []byte, sync bool) {
	q.mu.RLock()
	if !q.closed {
		select {
		case q.ch <- bytes.Clone(raw):
			q.mu.RUnlock()
			return
		default:
		}
	}
	q.mu.RUnlock()
	if sync {
		q.ingest(raw)
	}
}

func (q *footerCertQueue) close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.closed {
		q.closed = true
		close(q.ch)
	}
}
