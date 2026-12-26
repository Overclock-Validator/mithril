package snapshot

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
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
	check      *accountsCheck // nil if the accounts are not checked

	// closed flag to prevent sends after Close is called (defensive)
	closed atomic.Bool
}

// shard represents a single log shard
type shard struct {
	id       int
	writer   *bufio.Writer
	file     *os.File
	requests chan shardMessage
	logSize  int64
	marked   int64
	err      error // of a control function
}

// shardMessage is an entry to log, or a function to run on the shard's
// goroutine after all entries sent before it.
type shardMessage struct {
	shardRequest
	control func(*shard) error
}

// NewShardLogger creates a new ShardLogger with the specified number of
// shards for logging entries. Entries are flushed to shardedSetter
// when log reaches a certain size or on shard closure.
func NewShardLogger(numShards int, filePrefix string) *ShardLogger {
	if numShards <= 0 {
		numShards = DefaultSnapshotIndexShards
	}
	if numShards > 1000 {
		panic(fmt.Sprintf("numShards=%d > 1000 is too many shards", numShards))
	}
	flushers := snapshotMaxConcurrentFlushers()
	sl := &ShardLogger{
		shards:     make([]*shard, numShards),
		filePrefix: filePrefix,
		wg:         &sync.WaitGroup{},
		flushSem:   semaphore.NewWeighted(int64(flushers)),
	}

	sl.wg.Add(numShards)
	for i := range numShards {
		sl.shards[i] = newShard(i, filePrefix)
		go sl.shards[i].processRequests(sl.wg)
	}

	return sl
}

// newShard creates a new shard with the given ID
func newShard(id int, filePrefix string) *shard {
	filename := filepath.Join(filePrefix, fmt.Sprintf("%03d", id))
	file, err := os.Create(filename)
	if err != nil {
		panic(fmt.Sprintf("shardlogger setup: %v", err))
	}

	s := &shard{
		id:       id,
		writer:   bufio.NewWriter(file),
		file:     file,
		requests: make(chan shardMessage, 100),
	}

	return s
}

const vlen = /*Slot*/ 8 + /*FileId*/ 8 + /*Offset*/ 8

// processRequests handles incoming requests for a shard
func (s *shard) processRequests(wg *sync.WaitGroup) {
	defer wg.Done()
	var kBytes [32]byte
	var vBytes [vlen]byte
	for req := range s.requests {
		if req.control != nil {
			s.err = errors.Join(s.err, req.control(s))
			continue
		}
		kBytes = [32]byte(req.k)
		s.writer.Write(kBytes[:])
		req.v.Marshal(&vBytes)
		s.writer.Write(vBytes[:24])
		s.logSize += recordSize
	}
}

const recordSize = 32 + vlen

// each runs f on every shard's goroutine, after everything enqueued so far.
func (sl *ShardLogger) each(f func(*shard) error) error {
	errs := make(chan error, len(sl.shards))
	for _, s := range sl.shards {
		s.requests <- shardMessage{control: func(s *shard) error { err := f(s); errs <- err; return err }}
	}
	var err error
	for range sl.shards {
		err = errors.Join(err, <-errs)
	}
	return err
}

// mark remembers the entries so far, for rollback. No worker may be running.
func (sl *ShardLogger) mark() error {
	if sl.check != nil {
		sl.check.mark = sl.check.sum
		sl.check.dirs.track()
	}
	return sl.each(func(s *shard) error { s.marked = s.logSize; return s.writer.Flush() })
}

// rollback forgets the entries since mark and deletes their files. No worker
// may be running.
func (sl *ShardLogger) rollback() error {
	err := sl.each(func(s *shard) error {
		if err := s.writer.Flush(); err != nil {
			return err
		}
		if err := s.file.Truncate(s.marked); err != nil {
			return err
		}
		s.logSize = s.marked
		_, err := s.file.Seek(s.marked, io.SeekStart)
		return err
	})
	if sl.check != nil {
		sl.check.sum = sl.check.mark
		err = errors.Join(err, sl.check.dirs.deleteTracked())
	}
	return err
}

// readLog flushes and closes the shard's log, then reads it fully back into a
// pairs slice.
func (s *shard) readLog() ([]shardRequest, error) {
	if s.err != nil {
		return nil, s.err
	}
	if err := s.writer.Flush(); err != nil {
		return nil, fmt.Errorf("failed to flush writer: %w", err)
	}
	filename := s.file.Name()
	if err := s.file.Close(); err != nil {
		return nil, fmt.Errorf("failed to close file: %w", err)
	}

	file, err := os.Open(filename)
	if err != nil {
		return nil, fmt.Errorf("failed to reopen file for reading: %w", err)
	}
	defer file.Close()
	fileInfo, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", filename, err)
	}
	size := fileInfo.Size()

	if rem := size % recordSize; rem != 0 {
		return nil, fmt.Errorf("filename=%s had (size=%d) %% (recordSize=%d) = %d", filename, size, recordSize, rem)
	}
	pairs := make([]shardRequest, size/recordSize)

	reader := bufio.NewReader(file)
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
	if c := bytes.Compare(p[i].k[:], p[j].k[:]); c != 0 {
		return c < 0
	}
	return p[i].v.Slot > p[j].v.Slot // bigger slot first
}

func sortPairs(pairs []shardRequest) {
	sort.Sort(byKeySlotDesc(pairs))
}

// writeSST writes the (already sorted) pairs to the shard's SST file, keeping the
// first entry per key (highest slot) and skipping duplicates. It returns the
// skipped ones, which it moves to the front of pairs.
func (s *shard) writeSST(pairs []shardRequest) (older []shardRequest, err error) {
	sstFilename := fmt.Sprintf("%s.sst", s.file.Name())
	sstFile, err := vfs.Default.Create(sstFilename, vfs.WriteCategoryUnspecified)
	if err != nil {
		return nil, fmt.Errorf("create %s: %w", sstFilename, err)
	}
	defer sstFile.Close()
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(sstFile), sstable.WriterOptions{})
	defer w.Close()
	var vBytes [vlen]byte
	var lastKey solana.PublicKey
	wrote := false
	skipped := 0
	for i := range pairs {
		kv := &pairs[i]
		if wrote && kv.k == lastKey {
			pairs[skipped] = *kv
			skipped++
			continue
		}
		kv.v.Marshal(&vBytes)
		if err := w.Set(kv.k[:], vBytes[:]); err != nil {
			return nil, fmt.Errorf("writing to SST: %w", err)
		}
		lastKey = kv.k
		wrote = true
	}
	return pairs[:skipped], nil
}

// EnqueueRequest adds a request to the appropriate shard
func (sl *ShardLogger) EnqueueRequest(k solana.PublicKey, v accountsdb.AccountIndexEntry) {
	if sl.closed.Load() {
		mlog.Log.Errorf("unexpectedly still receiving requests after shard logger is closed!")
		return // Already closed
	}
	keyPrefix := binary.BigEndian.Uint64(k[:8])
	shardSize := math.MaxUint64 / uint64(len(sl.shards))
	shardIdx := int(keyPrefix / shardSize)
	if shardIdx >= len(sl.shards) {
		shardIdx = len(sl.shards) - 1
	}
	sl.shards[shardIdx].requests <- shardMessage{shardRequest: shardRequest{k, v}}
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

// CloseWithProgress closes all shards with optional progress callback.
// The callback is called after each shard flush completes with (completed, total) counts.
//
// The flush runs as a 3-stage pipeline (read log, sort, write SST).
func (sl *ShardLogger) CloseWithProgress(ctx context.Context, onProgress func(completed, total int)) error {
	// Mark as closed before closing channels to prevent late sends
	sl.closed.Store(true)
	for _, s := range sl.shards {
		close(s.requests)
	}

	sl.wg.Wait()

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
				older, err := job.s.writeSST(job.pairs)
				if err == nil && sl.check != nil {
					err = sl.check.removeOlder(gctx, older)
				}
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
