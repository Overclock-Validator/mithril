package accountsdb

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

type scannedRecord struct {
	key      solana.PublicKey
	lamports uint64
}

func scanAll(t *testing.T, db *AccountsDb, cfg ScanRecordsConfig, during func()) ([]scannedRecord, ScanStats) {
	t.Helper()
	var mu sync.Mutex
	var once sync.Once
	var got []scannedRecord
	stats, err := db.ScanRecords(context.Background(), cfg, func(pubkey, _ [32]byte, lamports uint64, _ []byte) {
		if during != nil {
			once.Do(during)
		}
		mu.Lock()
		got = append(got, scannedRecord{solana.PublicKey(pubkey), lamports})
		mu.Unlock()
	})
	require.NoError(t, err)
	return got, stats
}

func TestScanRecordsVisitsEveryVersionOfSelectedPrograms(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	commitTestBatch(t, db, 10, foldAcct(1, 100, []byte{1}), foldAcct(2, 200, nil))
	commitTestBatch(t, db, 20, foldAcct(1, 150, []byte{2}))

	got, stats := scanAll(t, db, ScanRecordsConfig{Programs: [][32]byte{{1, 1}}}, nil)
	require.ElementsMatch(t, []scannedRecord{{solana.PublicKey{1}, 100}, {solana.PublicKey{1}, 150}}, got,
		"both versions of the selected program's account, nothing else")
	require.EqualValues(t, 3, stats.Records)

	got, _ = scanAll(t, db, ScanRecordsConfig{}, nil)
	require.Len(t, got, 3)
}

func TestScanRecordsFollowsSparseOffsets(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	owner := [32]byte{7}
	r := commitTestBatch(t, db, 10, foldAcct(1, 1, make([]byte, 4096-hdrLen)), keyedAcct(2, 200, owner))
	commitTestBatch(t, db, 20, foldAcct(1, 2, nil))
	// Model Linux sparse compaction on any filesystem: the first record's
	// page is punched out after the retained offsets have been published.
	m, err := ReadSegmentManifest(segmentManifestPath(db.AcctsDir, 10, r.FileId))
	require.NoError(t, err)
	m.Kind, m.BatchSeq, m.DataCRC = ManifestKindSparse, 0, 0
	m.Records, m.Bankhashes, m.ResumeCtx = m.Records[1:], nil, nil
	require.NoError(t, WriteSegmentManifest(db.AcctsDir, m))
	f, err := os.OpenFile(db.appendVecPath(10, r.FileId), os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.Write(make([]byte, 4096))
	require.NoError(t, f.Close())
	require.NoError(t, err)
	want := []scannedRecord{{solana.PublicKey{2}, 200}}
	got, _ := scanAll(t, db, ScanRecordsConfig{Programs: [][32]byte{sidecarProgram}}, nil)
	require.Equal(t, want, got)
	require.NoError(t, db.EnableKeySidecars(sidecarTestConfig()))
	for range 2 {
		got, _ = scanKeys(t, db, owner)
		require.Equal(t, want, got, "a rebuilt sidecar must not commit a partial scan")
	}
}

func TestScanRecordsRevisitsGrowingCompactionOutput(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	r := commitTestBatch(t, db, 10, foldAcct(1, 100, nil), foldAcct(2, 200, nil))
	path := db.appendVecPath(10, r.FileId)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(path, hdrLen))
	// Even a record-aligned prefix can be an incomplete compaction output.
	var writeErr error
	got, _ := scanAll(t, db, ScanRecordsConfig{Workers: 1}, func() { writeErr = os.WriteFile(path, data, 0o600) })
	require.NoError(t, writeErr)
	require.Contains(t, got, scannedRecord{solana.PublicKey{2}, 200})
}

// Compaction moves live records into a new file named after the source slot
// and deletes the source. A scan that has not read the source yet must find
// the records in the new file.
func TestScanRecordsFollowsFilesCompactionReplaces(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	for i := byte(1); i <= 6; i++ {
		commitTestBatch(t, db, uint64(i)*10, foldAcct(i, uint64(i)*100, nil))
	}
	inv, err := db.scanCompactionInventory()
	require.NoError(t, err)
	moved := 0
	move := func() {
		// Rename every data file to a fresh file ID with the same slot,
		// as compaction's output would be named.
		for _, f := range inv.data {
			from := db.appendVecPath(f.slot, f.fileId)
			to := db.appendVecPath(f.slot, f.fileId+1000)
			if os.Rename(from, to) == nil {
				moved++
			}
		}
	}
	got, stats := scanAll(t, db, ScanRecordsConfig{Workers: 1}, move)
	require.Positive(t, moved)
	seen := map[solana.PublicKey]bool{}
	for _, r := range got {
		seen[r.key] = true
	}
	for i := byte(1); i <= 6; i++ {
		require.True(t, seen[solana.PublicKey{i}], "account %d missed", i)
	}
	require.GreaterOrEqual(t, stats.Passes, 2)
}

func TestScanRecordsWaitsForCompactionBeforeRelisting(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	commitTestBatch(t, db, 10, foldAcct(1, 100, nil))
	locked := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := db.ScanRecords(t.Context(), ScanRecordsConfig{Workers: 1}, func(_, _ [32]byte, _ uint64, _ []byte) {
			// A compaction can start during the data read, but the final
			// inventory must wait for it to finish moving records.
			if db.compactMu.TryLock() {
				locked <- struct{}{}
			}
		})
		done <- err
	}()
	select {
	case <-locked:
	case err := <-done:
		t.Fatalf("compaction could not start during the scan: %v", err)
	}
	select {
	case err := <-done:
		db.compactMu.Unlock()
		t.Fatalf("scan certified the inventory during compaction: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	db.compactMu.Unlock()
	require.NoError(t, <-done)
}

func TestScanRecordsIgnoresNewerFoldSegments(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	commitTestBatch(t, db, 10, foldAcct(1, 100, nil))
	got, _ := scanAll(t, db, ScanRecordsConfig{}, func() {
		// A fold that commits during the scan holds only newer writes.
		commitTestBatch(t, db, 20, foldAcct(2, 200, nil))
	})
	require.Equal(t, []scannedRecord{{solana.PublicKey{1}, 100}}, got)
}

func TestScanRateLargeFile(t *testing.T) {
	limiter := newByteRateLimiter(256 << 20)
	start := time.Now()
	require.NoError(t, limiter.wait(t.Context(), 9<<30))
	require.GreaterOrEqual(t, limiter.next.Sub(start), 36*time.Second)
}

func TestScanRecordsRespectsCancellation(t *testing.T) {
	db, _ := newFoldTestDb(t)
	defer db.CloseDb()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := db.ScanRecords(ctx, ScanRecordsConfig{}, func(_, _ [32]byte, _ uint64, _ []byte) {})
	require.ErrorIs(t, err, context.Canceled)
	commitTestBatch(t, db, 10, foldAcct(1, 100, nil))
	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	_, err = db.ScanRecords(ctx, ScanRecordsConfig{}, func(_, _ [32]byte, _ uint64, _ []byte) { cancel() })
	require.ErrorIs(t, err, context.Canceled)
}
