package snapshot

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/cockroachdb/pebble/v2/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/v2/sstable"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/gagliardetto/solana-go"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

var MaxConcurrentFlushers int = DefaultSnapshotMaxConcurrentFlushers

type shardRequest struct {
	k solana.PublicKey
	v accountsdb.AccountIndexEntry
}

// ShardLogger manages multiple sharded log files
type ShardLogger struct {
	shards     []*shard
	filePrefix string
	wg         *sync.WaitGroup
	flushSem   *semaphore.Weighted

	// closed flag to prevent sends after Close is called (defensive)
	closed atomic.Bool
}

// shard represents a single log shard
type shard struct {
	id         int
	writer     *bufio.Writer
	file       *os.File
	fileClosed atomic.Bool
	requests   chan shardRequest
	logSize    int
	writeErr   error
}

func (s *shard) closeFile() error {
	if s.file == nil || s.fileClosed.Swap(true) {
		return nil
	}
	return s.file.Close()
}

// NewShardLogger creates a new ShardLogger with the specified number of
// shards for logging entries. Entries are flushed to shardedSetter
// when log reaches a certain size or on shard closure.
func NewShardLogger(numShards int, filePrefix string) (*ShardLogger, error) {
	if numShards <= 0 {
		numShards = DefaultSnapshotIndexShards
	}
	if numShards > 1000 {
		return nil, fmt.Errorf("shardlogger: numShards=%d exceeds maximum 1000", numShards)
	}
	flushers := snapshotMaxConcurrentFlushers()
	sl := &ShardLogger{
		shards:     make([]*shard, numShards),
		filePrefix: filePrefix,
		wg:         &sync.WaitGroup{},
		flushSem:   semaphore.NewWeighted(int64(flushers)),
	}

	for i := range numShards {
		s, err := newShard(i, filePrefix)
		if err != nil {
			for j := 0; j < i; j++ {
				close(sl.shards[j].requests)
			}
			sl.wg.Wait()
			for j := 0; j < i; j++ {
				_ = sl.shards[j].closeFile()
			}
			return nil, err
		}
		sl.shards[i] = s
		sl.wg.Add(1)
		go s.processRequests(sl.wg)
	}

	return sl, nil
}

// newShard creates a new shard with the given ID.
func newShard(id int, filePrefix string) (*shard, error) {
	filename := filepath.Join(filePrefix, fmt.Sprintf("%03d", id))
	file, err := os.Create(filename)
	if err != nil {
		return nil, fmt.Errorf("shardlogger setup (%s): %w", filename, err)
	}

	s := &shard{
		id:       id,
		writer:   bufio.NewWriterSize(file, 256<<10),
		file:     file,
		requests: make(chan shardRequest, 256),
	}

	return s, nil
}

const vlen = /*Slot*/ 8 + /*FileId*/ 8 + /*Offset*/ 8

// processRequests handles incoming requests for a shard
func (s *shard) processRequests(wg *sync.WaitGroup) {
	defer wg.Done()
	var rec [recordSize]byte
	for req := range s.requests {
		if s.writeErr != nil {
			continue
		}
		copy(rec[:32], req.k[:])
		req.v.Marshal((*[24]byte)(rec[32:recordSize]))
		if _, err := s.writer.Write(rec[:]); err != nil {
			s.writeErr = err
			continue
		}
		s.logSize += recordSize
	}
}

const recordSize = 32 + vlen

// readLog flushes and closes the shard's log, then reads it fully back into a
// pairs slice.
func (s *shard) readLog() ([]shardRequest, error) {
	if s.writeErr != nil {
		_ = s.closeFile()
		return nil, fmt.Errorf("failed writing shard log: %w", s.writeErr)
	}
	if err := s.writer.Flush(); err != nil {
		return nil, fmt.Errorf("failed to flush writer: %w", err)
	}
	filename := s.file.Name()
	if err := s.closeFile(); err != nil {
		return nil, fmt.Errorf("failed to close file: %w", err)
	}

	file, err := os.Open(filename)
	if err != nil {
		return nil, fmt.Errorf("failed to reopen file for reading: %w", err)
	}
	defer file.Close()
	hintSequentialRead(file)
	fileInfo, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", filename, err)
	}
	size := fileInfo.Size()

	if rem := size % recordSize; rem != 0 {
		return nil, fmt.Errorf("filename=%s had (size=%d) %% (recordSize=%d) = %d", filename, size, recordSize, rem)
	}
	pairs := make([]shardRequest, size/recordSize)

	reader := bufio.NewReaderSize(file, 1<<20)
	var buf [recordSize]byte
	for i := range pairs {
		if _, err := io.ReadFull(reader, buf[:]); err != nil {
			return nil, fmt.Errorf("readLog read loop: %w", err)
		}
		pairs[i].k = solana.PublicKey(buf[:32])
		pairs[i].v.Unmarshal((*[24]byte)(buf[32:56]))
	}

	if err := os.Remove(filename); err != nil {
		return nil, fmt.Errorf("removing read log %s: %w", filename, err)
	}
	return pairs, nil
}

// byKeySlotDesc sorts entries by pubkey ascending, then by slot descending so the
// first occurrence of each key is its highest slot (which writeSST keeps). It uses
// sort.Interface (index-based Less) rather than slices.SortFunc so the comparator
// indexes into the slice instead of receiving 56-byte shardRequest values by copy.
type byKeySlotDesc []shardRequest

func (p byKeySlotDesc) Len() int      { return len(p) }
func (p byKeySlotDesc) Swap(i, j int) { p[i], p[j] = p[j], p[i] }
func (p byKeySlotDesc) Less(i, j int) bool {
	ai := binary.BigEndian.Uint64(p[i].k[:8])
	aj := binary.BigEndian.Uint64(p[j].k[:8])
	if ai != aj {
		return ai < aj
	}
	if c := bytes.Compare(p[i].k[8:], p[j].k[8:]); c != 0 {
		return c < 0
	}
	if p[i].v.Slot != p[j].v.Slot {
		return p[i].v.Slot > p[j].v.Slot // bigger slot first
	}
	return p[i].v.FileId > p[j].v.FileId
}

func sortPairs(pairs []shardRequest) {
	sort.Sort(byKeySlotDesc(pairs))
}

// writeSST writes the (already sorted) pairs to the shard's SST file, keeping the
// first entry per key (highest slot) and skipping duplicates.
func (s *shard) writeSST(pairs []shardRequest) error {
	sstFilename := fmt.Sprintf("%s.sst", s.file.Name())
	sstFile, err := vfs.Default.Create(sstFilename, vfs.WriteCategoryUnspecified)
	if err != nil {
		return fmt.Errorf("create %s: %w", sstFilename, err)
	}
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(sstFile), sstable.WriterOptions{})
	var vBytes [vlen]byte
	var lastKey solana.PublicKey
	wrote := false
	for i := range pairs {
		kv := &pairs[i]
		if wrote && kv.k == lastKey {
			continue
		}
		kv.v.Marshal(&vBytes)
		if err := w.Set(kv.k[:], vBytes[:]); err != nil {
			_ = w.Close()
			return fmt.Errorf("writing to SST: %w", err)
		}
		lastKey = kv.k
		wrote = true
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("closing SST %s: %w", sstFilename, err)
	}
	return nil
}

// EnqueueRequest adds a request to the appropriate shard
func (sl *ShardLogger) EnqueueRequest(k solana.PublicKey, v accountsdb.AccountIndexEntry) {
	if sl.closed.Load() {
		mlog.Log.Errorf("unexpectedly still receiving requests after shard logger is closed!")
		return // Already closed
	}
	n := len(sl.shards)
	keyPrefix := binary.BigEndian.Uint64(k[:8])
	var shardIdx int
	if n > 0 && n&(n-1) == 0 {
		shardIdx = int(keyPrefix >> (64 - bits.TrailingZeros(uint(n))))
	} else {
		shardSize := math.MaxUint64 / uint64(n)
		shardIdx = int(keyPrefix / shardSize)
		if shardIdx >= n {
			shardIdx = n - 1
		}
	}
	sl.shards[shardIdx].requests <- shardRequest{k, v}
}

// Close closes all shards and their files
func (sl *ShardLogger) Close(ctx context.Context) error {
	return sl.CloseWithProgress(ctx, nil)
}

// flushJob carries a shard and its read-back log buffer through the flush pipeline.
type flushJob struct {
	s     *shard
	pairs []shardRequest
}

// Abort shuts down all shard worker goroutines and closes open shard files
// without flushing SSTs. Safe and idempotent on error paths or after Close.
func (sl *ShardLogger) Abort() {
	if sl == nil || sl.closed.Swap(true) {
		return
	}
	for _, s := range sl.shards {
		if s != nil && s.requests != nil {
			close(s.requests)
		}
	}
	sl.wg.Wait()
	for _, s := range sl.shards {
		if s != nil {
			_ = s.closeFile()
		}
	}
}

// CloseWithProgress closes all shards with optional progress callback.
// The callback is called after each shard flush completes with (completed, total) counts.
//
// The flush runs as a 3-stage pipeline (read log, sort, write SST).
func (sl *ShardLogger) CloseWithProgress(ctx context.Context, onProgress func(completed, total int)) error {
	// Mark as closed before closing channels to prevent late sends
	if sl.closed.Swap(true) {
		return fmt.Errorf("shardlogger already closed or aborted")
	}
	for _, s := range sl.shards {
		close(s.requests)
	}

	sl.wg.Wait()
	defer func() {
		for _, s := range sl.shards {
			if s != nil {
				_ = s.closeFile()
			}
		}
	}()

	total := len(sl.shards)
	var completed atomic.Int32

	// Channels are sized to hold every shard, so a job never blocks on send and the
	// only thing bounding in-flight memory is the flushSem buffer-slot semaphore.
	sortCh := make(chan flushJob, total)
	writeCh := make(chan flushJob, total)

	g, gctx := errgroup.WithContext(ctx)

	// Read stage: a shard buffer is only allocated once a slot is free.
	shardCh := make(chan *shard, total)
	for _, s := range sl.shards {
		shardCh <- s
	}
	close(shardCh)

	ioWorkers := snapshotMaxConcurrentFlushers()
	var readWg sync.WaitGroup
	for range ioWorkers {
		readWg.Add(1)
		g.Go(func() error {
			defer readWg.Done()
			for s := range shardCh {
				if err := sl.flushSem.Acquire(gctx, 1); err != nil {
					return err
				}
				pairs, err := s.readLog()
				if err != nil {
					sl.flushSem.Release(1)
					return err
				}
				sortCh <- flushJob{s, pairs}
			}
			return nil
		})
	}
	go func() {
		readWg.Wait()
		close(sortCh)
	}()

	// Sort stage: CPU-bound. The number of sort workers is tunable (
	// flush-sort-workers, default NumCPU); the effective concurrency
	// is still bounded by the live-buffer count (flushSem), so to
	// sort more shards at once raise max-concurrent-flushers too.
	var sortWg sync.WaitGroup
	for range snapshotFlushSortWorkers() {
		sortWg.Add(1)
		g.Go(func() error {
			defer sortWg.Done()
			for job := range sortCh {
				sortPairs(job.pairs)
				writeCh <- job
			}
			return nil
		})
	}
	go func() {
		sortWg.Wait()
		close(writeCh)
	}()

	// Write the SST and release the buffer slot.
	for range ioWorkers {
		g.Go(func() error {
			for job := range writeCh {
				err := job.s.writeSST(job.pairs)
				sl.flushSem.Release(1)
				if err != nil {
					return err
				}
				if onProgress != nil {
					onProgress(int(completed.Add(1)), total)
				}
			}
			return nil
		})
	}

	return g.Wait()
}
