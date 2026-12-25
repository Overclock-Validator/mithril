package accountsdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"sort"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/cockroachdb/pebble/v2"
	"github.com/gagliardetto/solana-go"
	"golang.org/x/sync/errgroup"
)

const (
	// bulkScanChunkKeys bounds each appendVecReadMu pin window so compaction is
	// never starved during a multi-million-key scan while keeping Pebble iterator
	// and file-open amortization high.
	bulkScanChunkKeys = 65536
	// bulkScanFastReadLen covers the 136-byte appendvec header plus 200 bytes of
	// account data (the standard Solana stake account size) in a single pread.
	bulkScanFastReadLen = hdrLen + 200
	// bulkScanIteratorThreshold switches from Pebble point Gets to sorted
	// snapshot iterators once the chunk is large enough to amortize merging
	// iterator setup across SST blocks.
	bulkScanIteratorThreshold = 512
)

// BulkAccountVisitFn consumes one durable account read during a cache-bypassing
// bulk scan. The data slice is borrowed from a worker scratch buffer and is only
// valid for the duration of the callback; callers that retain bytes must copy.
// Callbacks may run concurrently across workers.
type BulkAccountVisitFn func(pk solana.PublicKey, owner solana.PublicKey, lamports uint64, data []byte, fileID uint64, offset uint64)

// BulkScanStats summarizes one cache-bypassing bulk account scan.
type BulkScanStats struct {
	RequestedKeys int64
	FoundAccounts int64
	MissingKeys   int64
	OwnerFiltered int64
}

// ScanAccountsByPubkeysNoCache reads all requested pubkeys directly from durable
// storage (pendingFold + Pebble index snapshot + appendvec files) WITHOUT reading
// from or inserting into CommonAcctsCache or VoteAcctCache.
//
// Unlike repeated GetAccount calls, this:
//   - Never pollutes or evicts the 768 MiB CommonAcctsCache
//   - Resolves index entries in sorted order with Pebble snapshot iterators
//   - Groups reads by appendvec (Slot, FileId), sorts by Offset, and opens each
//     appendvec file once per chunk
//   - Reads header + 200-byte account data in a single pread into a reusable
//     per-worker scratch buffer (zero heap allocations per account)
//
// If filterOwner is non-nil, accounts whose Owner != *filterOwner or Lamports == 0
// are skipped before reading oversized payloads or invoking visit.
func (db *AccountsDb) ScanAccountsByPubkeysNoCache(
	ctx context.Context,
	pks []solana.PublicKey,
	filterOwner *solana.PublicKey,
	visit BulkAccountVisitFn,
) (BulkScanStats, error) {
	stats := BulkScanStats{RequestedKeys: int64(len(pks))}
	if len(pks) == 0 || db == nil {
		stats.MissingKeys = int64(len(pks))
		return stats, nil
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}

	// Copy and sort pubkeys lexicographically once so Pebble snapshot iterators
	// perform monotonic forward seeks across SST blocks.
	sorted := make([]solana.PublicKey, len(pks))
	copy(sorted, pks)
	sort.Slice(sorted, func(i, j int) bool {
		return bytes.Compare(sorted[i][:], sorted[j][:]) < 0
	})

	var foundCount atomic.Int64
	var missingCount atomic.Int64
	var filteredCount atomic.Int64

	for start := 0; start < len(sorted); start += bulkScanChunkKeys {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		end := min(start+bulkScanChunkKeys, len(sorted))
		chunk := sorted[start:end]

		if err := db.scanBulkChunkNoCache(ctx, chunk, filterOwner, visit, &foundCount, &missingCount, &filteredCount); err != nil {
			stats.FoundAccounts = foundCount.Load()
			stats.MissingKeys = missingCount.Load()
			stats.OwnerFiltered = filteredCount.Load()
			return stats, err
		}
	}

	stats.FoundAccounts = foundCount.Load()
	stats.MissingKeys = missingCount.Load()
	stats.OwnerFiltered = filteredCount.Load()
	return stats, nil
}

type bulkLocatedAccount struct {
	pubkey solana.PublicKey
	entry  AccountIndexEntry
}

func (db *AccountsDb) scanBulkChunkNoCache(
	ctx context.Context,
	sortedChunk []solana.PublicKey,
	filterOwner *solana.PublicKey,
	visit BulkAccountVisitFn,
	foundCount, missingCount, filteredCount *atomic.Int64,
) error {
	db.appendVecReadMu.RLock()
	defer db.appendVecReadMu.RUnlock()

	var pendingHits []*accounts.Account
	var cold []solana.PublicKey
	var indexSnapshot *pebble.Snapshot

	db.readCacheEpochMu.RLock()
	if len(db.pendingFold) > 0 {
		cold = make([]solana.PublicKey, 0, len(sortedChunk))
		for _, pk := range sortedChunk {
			if ver, ok := db.pendingFold[[32]byte(pk)]; ok {
				pendingHits = append(pendingHits, ver.acct)
			} else {
				cold = append(cold, pk)
			}
		}
	} else {
		cold = sortedChunk
	}
	if len(cold) > 0 && db.Index != nil {
		indexSnapshot = db.Index.NewSnapshot()
	}
	db.readCacheEpochMu.RUnlock()

	for _, acct := range pendingHits {
		if acct == nil {
			missingCount.Add(1)
			continue
		}
		if filterOwner != nil && (acct.Lamports == 0 || acct.Owner != *filterOwner) {
			filteredCount.Add(1)
			continue
		}
		foundCount.Add(1)
		visit(acct.Key, acct.Owner, acct.Lamports, acct.Data, 0, 0)
	}

	if len(cold) == 0 {
		return nil
	}
	if indexSnapshot == nil {
		missingCount.Add(int64(len(cold)))
		return nil
	}

	locations, missing, err := resolveBulkSortedLocations(ctx, indexSnapshot, cold)
	closeErr := indexSnapshot.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return fmt.Errorf("close bulk scan index snapshot: %w", closeErr)
	}
	missingCount.Add(missing)
	if len(locations) == 0 {
		return nil
	}

	// Group by appendvec file so each file is opened once and read in ascending
	// offset order.
	groups := make(map[appendVecID][]bulkLocatedAccount)
	for _, loc := range locations {
		id := appendVecID{slot: loc.entry.Slot, fileID: loc.entry.FileId}
		groups[id] = append(groups[id], loc)
	}

	type fileTask struct {
		id   appendVecID
		locs []bulkLocatedAccount
	}
	tasks := make([]fileTask, 0, len(groups))
	for id, locs := range groups {
		sort.Slice(locs, func(i, j int) bool {
			return locs[i].entry.Offset < locs[j].entry.Offset
		})
		// Split huge fold segments so a single large file doesn't become a straggler.
		const maxLocsPerTask = 512
		for s := 0; s < len(locs); s += maxLocsPerTask {
			e := min(s+maxLocsPerTask, len(locs))
			tasks = append(tasks, fileTask{id: id, locs: locs[s:e]})
		}
	}

	workers := min(len(tasks), max(1, runtime.GOMAXPROCS(0)*2))
	var nextTask atomic.Uint64
	g, workerCtx := errgroup.WithContext(ctx)

	for range workers {
		g.Go(func() error {
			scratch := make([]byte, max(bulkScanFastReadLen, 4096))
			for {
				if err := workerCtx.Err(); err != nil {
					return err
				}
				idx := int(nextTask.Add(1) - 1)
				if idx >= len(tasks) {
					return nil
				}
				task := tasks[idx]
				path := db.appendVecPath(task.id.slot, task.id.fileID)
				file, openErr := os.Open(path)
				if openErr != nil {
					return fmt.Errorf("bulk scan open appendvec %s: %w", path, openErr)
				}
				readErr := scanAppendVecTask(workerCtx, file, path, task.locs, filterOwner, &scratch, visit, foundCount, filteredCount)
				closeErr := file.Close()
				if readErr != nil {
					return readErr
				}
				if closeErr != nil {
					return fmt.Errorf("bulk scan close appendvec %s: %w", path, closeErr)
				}
			}
		})
	}
	return g.Wait()
}

func scanAppendVecTask(
	ctx context.Context,
	file *os.File,
	path string,
	locs []bulkLocatedAccount,
	filterOwner *solana.PublicKey,
	scratch *[]byte,
	visit BulkAccountVisitFn,
	foundCount, filteredCount *atomic.Int64,
) error {
	var localFound, localFiltered int64
	defer func() {
		foundCount.Add(localFound)
		filteredCount.Add(localFiltered)
	}()

	buf := *scratch
	for _, loc := range locs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if loc.entry.Offset > math.MaxInt64 {
			return fmt.Errorf("bulk scan account offset %d overflows int64", loc.entry.Offset)
		}
		offset := int64(loc.entry.Offset)
		n, err := file.ReadAt(buf[:bulkScanFastReadLen], offset)
		if err != nil && err != io.EOF {
			return fmt.Errorf("bulk scan read %s@%d: %w", path, loc.entry.Offset, err)
		}
		if n < hdrLen {
			return fmt.Errorf("bulk scan truncated header %s@%d: got %d bytes", path, loc.entry.Offset, n)
		}

		dataLen := binary.LittleEndian.Uint64(buf[dataLenOffset : dataLenOffset+8])
		var pk solana.PublicKey
		copy(pk[:], buf[pubkeyOffset:pubkeyOffset+32])
		if pk != loc.pubkey {
			return fmt.Errorf("bulk scan record at %s@%d holds %s, expected %s (stale index)", path, loc.entry.Offset, pk, loc.pubkey)
		}
		lamports := binary.LittleEndian.Uint64(buf[lamportsOffset : lamportsOffset+8])
		var owner solana.PublicKey
		copy(owner[:], buf[ownerOffset:ownerOffset+32])

		if filterOwner != nil && (lamports == 0 || owner != *filterOwner) {
			localFiltered++
			continue
		}

		var data []byte
		if dataLen == 0 {
			data = nil
		} else if dataLen <= uint64(n-hdrLen) {
			data = buf[hdrLen : hdrLen+int(dataLen)]
		} else {
			needed := uint64(hdrLen) + dataLen
			if needed > math.MaxInt {
				return fmt.Errorf("bulk scan data len %d overflows int at %s@%d", dataLen, path, loc.entry.Offset)
			}
			if uint64(len(buf)) < needed {
				buf = make([]byte, needed)
				*scratch = buf
			}
			m, err := file.ReadAt(buf[hdrLen:needed], offset+hdrLen)
			if err != nil && err != io.EOF {
				return fmt.Errorf("bulk scan read payload %s@%d: %w", path, loc.entry.Offset, err)
			}
			if uint64(m) < dataLen {
				return fmt.Errorf("bulk scan truncated payload %s@%d: got %d of %d bytes", path, loc.entry.Offset, m, dataLen)
			}
			data = buf[hdrLen : hdrLen+int(dataLen)]
		}

		localFound++
		visit(pk, owner, lamports, data, loc.entry.FileId, loc.entry.Offset)
	}
	return nil
}

func resolveBulkSortedLocations(
	ctx context.Context,
	snapshot *pebble.Snapshot,
	sortedKeys []solana.PublicKey,
) ([]bulkLocatedAccount, int64, error) {
	if len(sortedKeys) < bulkScanIteratorThreshold {
		locs := make([]bulkLocatedAccount, 0, len(sortedKeys))
		var missing int64
		for _, pk := range sortedKeys {
			entryBytes, closer, err := snapshot.Get(pk[:])
			if err != nil {
				if errors.Is(err, pebble.ErrNotFound) {
					missing++
					continue
				}
				return nil, 0, fmt.Errorf("bulk scan index get %s: %w", pk, err)
			}
			entry, decodeErr := UnmarshalAcctIdxEntryValue(entryBytes)
			closeErr := closer.Close()
			if decodeErr != nil {
				return nil, 0, fmt.Errorf("bulk scan unmarshal index entry %s: %w", pk, decodeErr)
			}
			if closeErr != nil {
				return nil, 0, fmt.Errorf("bulk scan close index value %s: %w", pk, closeErr)
			}
			locs = append(locs, bulkLocatedAccount{pubkey: pk, entry: entry})
		}
		return locs, missing, nil
	}

	workerCount := min(len(sortedKeys), max(1, min(runtime.GOMAXPROCS(0), 16)))
	workerLocs := make([][]bulkLocatedAccount, workerCount)
	workerMissing := make([]int64, workerCount)
	upperBounds := make([][32]byte, workerCount)

	g, workerCtx := errgroup.WithContext(ctx)
	for worker := range workerCount {
		start := len(sortedKeys) * worker / workerCount
		end := len(sortedKeys) * (worker + 1) / workerCount
		g.Go(func() (retErr error) {
			options := pebble.IterOptions{
				KeyTypes:   pebble.IterKeyTypePointsOnly,
				LowerBound: sortedKeys[start][:],
			}
			if nextPubkey(sortedKeys[end-1], &upperBounds[worker]) {
				options.UpperBound = upperBounds[worker][:]
			}
			iter, err := snapshot.NewIterWithContext(workerCtx, &options)
			if err != nil {
				return fmt.Errorf("bulk scan create index iterator: %w", err)
			}
			defer func() {
				if closeErr := iter.Close(); retErr == nil && closeErr != nil {
					retErr = fmt.Errorf("bulk scan close index iterator: %w", closeErr)
				}
			}()

			localLocs := make([]bulkLocatedAccount, 0, end-start)
			var localMissing int64
			for i := start; i < end; i++ {
				if err := workerCtx.Err(); err != nil {
					return err
				}
				pk := sortedKeys[i]
				if !iter.SeekGE(pk[:]) {
					if err := iter.Error(); err != nil {
						return fmt.Errorf("bulk scan index seek %s: %w", pk, err)
					}
					localMissing++
					continue
				}
				if !bytes.Equal(iter.Key(), pk[:]) {
					localMissing++
					continue
				}
				entryBytes, err := iter.ValueAndErr()
				if err != nil {
					return fmt.Errorf("bulk scan read index value %s: %w", pk, err)
				}
				entry, err := UnmarshalAcctIdxEntryValue(entryBytes)
				if err != nil {
					return fmt.Errorf("bulk scan unmarshal index entry %s: %w", pk, err)
				}
				localLocs = append(localLocs, bulkLocatedAccount{pubkey: pk, entry: entry})
			}
			if err := iter.Error(); err != nil {
				return err
			}
			workerLocs[worker] = localLocs
			workerMissing[worker] = localMissing
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, 0, err
	}

	totalFound := 0
	var totalMissing int64
	for w := range workerCount {
		totalFound += len(workerLocs[w])
		totalMissing += workerMissing[w]
	}
	all := make([]bulkLocatedAccount, 0, totalFound)
	for w := range workerCount {
		all = append(all, workerLocs[w]...)
	}
	return all, totalMissing, nil
}
