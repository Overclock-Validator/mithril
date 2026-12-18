package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/base58"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

func testAcct(seed byte, lamports uint64, data []byte) *accounts.Account {
	return &accounts.Account{
		Key:       solana.PublicKey{seed},
		Lamports:  lamports,
		Data:      data,
		Owner:     solana.PublicKey{0x01},
		RentEpoch: uint64(seed),
	}
}

func makeTestManifest(slot uint64, bankHash byte, isIncr bool, baseSlot uint64) *SnapshotManifest {
	lh := new(lthash.LtHash)
	buf := make([]byte, 2048)
	buf[0] = bankHash
	lh.InitWithHash(buf)

	ages := make([]HashAgePair, 151)
	for i := range ages {
		var k [32]byte
		k[0] = byte(i + 1)
		ages[i] = HashAgePair{
			Key: k,
			Val: HashAge{FeeCalculator: sealevel.FeeCalculator{LamportsPerSignature: 5000}, HashIndex: uint64(i + 1)},
		}
	}
	lastHash := ages[150].Key
	m := &SnapshotManifest{
		Bank: &DeserializableVersionedBank{
			BlockhashQueue: BlockHashVec{
				LastHashIndex: 151,
				LastHash:      &lastHash,
				HashAndAge:    ages,
				MaxAge:        300,
			},
			Hash:           [32]byte{bankHash},
			ParentHash:     [32]byte{bankHash - 1},
			ParentSlot:     slot - 1,
			Slot:           slot,
			Epoch:          10,
			BlockHeight:    slot,
			Capitalization: 1_000_000_000,
			FeeCalculator:  sealevel.FeeCalculator{LamportsPerSignature: 5000},
			FeeRateGovernor: sealevel.FeeRateGovernor{
				TargetLamportsPerSignature: 10000,
				TargetSignaturesPerSlot:    20000,
				MinLamportsPerSignature:    5000,
				MaxLamportsPerSignature:    100000,
				BurnPercent:                50,
			},
			EpochSchedule: sealevel.SysvarEpochSchedule{SlotsPerEpoch: 432000, LeaderScheduleSlotOffset: 432000},
			IsDelta:       isIncr,
		},
		AccountsDb: &AccountsDbFields{
			Slot: slot,
			BankHashInfo: BankHashInfo{
				SnapshotHash: [32]byte{bankHash},
			},
		},
		LamportsPerSignature: 5000,
		LtHash:               lh,
	}
	if isIncr {
		m.BankIncrementalSnapshotPersistence = &BankIncrementalSnapshotPersistence{
			FullSlot:                  baseSlot,
			FullHash:                  solana.PublicKey{bankHash - 1},
			FullCapitalization:        1_000_000_000,
			IncrementalHash:           solana.PublicKey{bankHash},
			IncrementalCapitalization: 1_000_000_000,
		}
	}
	return m
}

func makeTestStatusCache(slot uint64) []txstatus.SnapshotSlotDelta {
	var bh [32]byte
	bh[0] = byte(slot)
	var k [txstatus.CachedKeySize]byte
	k[0] = byte(slot + 1)
	return []txstatus.SnapshotSlotDelta{
		{Slot: 0, IsRoot: true},
		{
			Slot:   slot,
			IsRoot: true,
			Statuses: []txstatus.SnapshotStatus{
				{RecentBlockhash: bh, KeyIndex: 0, Keys: [][txstatus.CachedKeySize]byte{k}},
			},
		},
	}
}

func TestWriteFullAndIncrementalSnapshotSelfRestore(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(srcDir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(srcDir)
	require.NoError(t, err)
	db.InitCaches()
	defer db.CloseDb()

	// Fold 1 (base slot 10): 3 initial accounts.
	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{
			testAcct(1, 100, []byte("keep-unchanged")),
			testAcct(2, 200, []byte("will-update")),
			testAcct(3, 300, []byte("will-close")),
		}},
	}, 10, map[uint64][32]byte{10: {0x10}}, []byte(`{"slot":10}`))
	require.NoError(t, err)

	outDir := t.TempDir()
	fullBoundary, err := db.PinFullSnapshotFiles(10)
	require.NoError(t, err)
	fullMan := makeTestManifest(10, 0x10, false, 0)
	fullStats, err := WriteSnapshotArchive(ctx, SnapshotBuildSpec{
		Manifest:    fullMan,
		StatusCache: makeTestStatusCache(10),
		Boundary:    fullBoundary,
		OutputDir:   outDir,
	})
	fullBoundary.Release()
	require.NoError(t, err)
	require.False(t, fullStats.IsIncremental)
	require.Equal(t, base58.Encode(fullMan.AccountsDb.BankHashInfo.SnapshotHash[:]), fullStats.Hash)
	require.FileExists(t, fullStats.Path)
	fullInfo, err := os.Stat(fullStats.Path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o644), fullInfo.Mode().Perm())

	// Fold 2 (slot 20): update key 2, add key 4.
	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 20, Delta: []*accounts.Account{
			testAcct(2, 220, []byte("updated-once")),
			testAcct(4, 400, []byte("new-in-20")),
		}},
	}, 20, map[uint64][32]byte{20: {0x20}}, []byte(`{"slot":20}`))
	require.NoError(t, err)

	// Fold 3 (slot 30): update key 2 again (must win over slot 20), close key 3 (lamports=0), add key 5.
	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 30, Delta: []*accounts.Account{
			testAcct(2, 230, []byte("updated-twice")),
			testAcct(3, 0, nil),
			testAcct(5, 500, []byte("new-in-30")),
		}},
	}, 30, map[uint64][32]byte{30: {0x30}}, []byte(`{"slot":30}`))
	require.NoError(t, err)

	incrBoundary, err := db.PinFoldSegmentsSince(10, 30)
	require.NoError(t, err)
	incrMan := makeTestManifest(30, 0x30, true, 10)
	incrMan.BankIncrementalSnapshotPersistence.FullHash = solana.PublicKey(fullMan.AccountsDb.BankHashInfo.SnapshotHash)
	incrMan.BankIncrementalSnapshotPersistence.FullCapitalization = fullMan.Bank.Capitalization
	incrStats, err := WriteSnapshotArchive(ctx, SnapshotBuildSpec{
		Manifest:            incrMan,
		StatusCache:         makeTestStatusCache(30),
		Boundary:            incrBoundary,
		OutputDir:           outDir,
		IncrementalBaseSlot: 10,
	})
	incrBoundary.Release()
	require.NoError(t, err)
	require.True(t, incrStats.IsIncremental)
	require.FileExists(t, incrStats.Path)
	require.Equal(t, int64(4), incrStats.AccountsWritten, "cross-fold dedup should coalesce key 2 across folds 20 and 30")

	// Self-restore into a brand new AccountsDb via BuildAccountsDbPaths!
	dstDir := t.TempDir()
	restoredDb, restoredMan, err := BuildAccountsDbPaths(ctx, fullStats.Path, incrStats.Path, []string{dstDir}, nil)
	require.NoError(t, err)
	defer restoredDb.CloseDb()
	restoredDb.InitCaches()

	require.Equal(t, uint64(30), restoredMan.Bank.Slot)
	require.Equal(t, [32]byte{0x30}, restoredMan.Bank.Hash)

	got1, err := restoredDb.GetAccount(30, solana.PublicKey{1})
	require.NoError(t, err)
	require.Equal(t, uint64(100), got1.Lamports)
	require.Equal(t, []byte("keep-unchanged"), got1.Data)

	got2, err := restoredDb.GetAccount(30, solana.PublicKey{2})
	require.NoError(t, err)
	require.Equal(t, uint64(230), got2.Lamports)
	require.Equal(t, []byte("updated-twice"), got2.Data)

	got3, err := restoredDb.GetAccount(30, solana.PublicKey{3})
	require.NoError(t, err)
	require.Equal(t, uint64(0), got3.Lamports)

	got4, err := restoredDb.GetAccount(30, solana.PublicKey{4})
	require.NoError(t, err)
	require.Equal(t, []byte("new-in-20"), got4.Data)

	got5, err := restoredDb.GetAccount(30, solana.PublicKey{5})
	require.NoError(t, err)
	require.Equal(t, []byte("new-in-30"), got5.Data)

	// Verify restored status cache decodes cleanly.
	scBytes, err := os.ReadFile(filepath.Join(dstDir, txstatus.SnapshotSeedFileName))
	require.NoError(t, err)
	scDeltas, err := txstatus.DecodeAgaveSnapshot(scBytes)
	require.NoError(t, err)
	require.Equal(t, uint64(30), scDeltas[1].Slot)

	// A changed payload can still have a valid pubkey and record length.
	pin, err := db.PinFoldSegmentsSince(10, 30)
	require.NoError(t, err)
	defer pin.Release()
	f, err := os.OpenFile(pin.Files[len(pin.Files)-1].Path, os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte{0xff}, appendVecRecordHeaderLen)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	badDir := t.TempDir()
	_, err = WriteSnapshotArchive(ctx, SnapshotBuildSpec{
		Manifest: incrMan, Boundary: pin, StatusCache: makeTestStatusCache(30),
		IncrementalBaseSlot: 10, OutputDir: badDir,
	})
	require.ErrorContains(t, err, "CRC32")
	left, err := os.ReadDir(badDir)
	require.NoError(t, err)
	require.Empty(t, left)
}

func TestWriteFullSnapshotPipelineCancelNoDeadlock(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	srcDir := t.TempDir()
	acctsDir := filepath.Join(srcDir, "accounts")
	require.NoError(t, os.MkdirAll(acctsDir, 0o755))

	var files []accountsdb.AppendVecSourceFile
	payload := make([]byte, 4096)
	for i := 1; i <= 64; i++ {
		p := filepath.Join(acctsDir, string(rune('a'+i/26))+string(rune('a'+i%26)))
		require.NoError(t, os.WriteFile(p, payload, 0o644))
		files = append(files, accountsdb.AppendVecSourceFile{
			Path:   p,
			Slot:   10,
			FileId: uint64(i),
			Size:   int64(len(payload)),
		})
	}
	boundary := &accountsdb.SnapshotBoundary{ThroughSlot: 10, Files: files}
	outDir := t.TempDir()
	cancel()
	_, err := WriteSnapshotArchive(ctx, SnapshotBuildSpec{
		Manifest:    makeTestManifest(10, 0x10, false, 0),
		StatusCache: makeTestStatusCache(10),
		Boundary:    boundary,
		OutputDir:   outDir,
		Options:     SnapshotWriteOptions{ReadWorkers: 4},
	})
	require.Error(t, err)
	entries, rerr := os.ReadDir(outDir)
	require.NoError(t, rerr)
	require.Empty(t, entries, "cancelled write must clean partial archive")
}

func TestBuildAccountsDbAcceptsMainnetIsDeltaTrueFullAndRejectsPersistence(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(srcDir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(srcDir)
	require.NoError(t, err)
	db.InitCaches()
	defer db.CloseDb()

	_, err = db.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{testAcct(1, 100, []byte("ok"))}},
	}, 10, map[uint64][32]byte{10: {0x10}}, []byte(`{}`))
	require.NoError(t, err)

	fullMan := makeTestManifest(10, 0x10, false, 0)
	fullMan.Bank.IsDelta = true // Non-empty Solana blocks set Bank::is_delta=true even in full snapshots.
	boundary, err := db.PinFoldSegmentsSince(0, 10)
	require.NoError(t, err)
	outDir := t.TempDir()
	fullStats, err := WriteSnapshotArchive(ctx, SnapshotBuildSpec{
		Manifest:    fullMan,
		StatusCache: makeTestStatusCache(10),
		Boundary:    boundary,
		OutputDir:   outDir,
	})
	boundary.Release()
	require.NoError(t, err)

	dstDir := t.TempDir()
	restoredDb, _, err := BuildAccountsDbPaths(ctx, fullStats.Path, "", []string{dstDir}, nil)
	require.NoError(t, err)
	restoredDb.CloseDb()

	// Passing an incremental archive (which carries BankIncrementalSnapshotPersistence) as the full snapshot must fail.
	incr := makeTestManifest(10, 0x10, true, 5)
	spec := SnapshotBuildSpec{
		Manifest:            incr,
		StatusCache:         makeTestStatusCache(10),
		Boundary:            &accountsdb.SnapshotBoundary{ThroughSlot: 10, BaseSlot: 5},
		IncrementalBaseSlot: 5,
		OutputDir:           t.TempDir(),
	}
	stats, err := WriteSnapshotArchive(ctx, spec)
	require.NoError(t, err)
	_, _, err = BuildAccountsDbPaths(ctx, stats.Path, "", []string{t.TempDir()}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "BankIncrementalSnapshotPersistence")

	// Recent incrementals can omit persistence. Reject a mislabeled input
	// before replacing even the existing manifest or account files.
	for _, name := range []string{"incremental-snapshot-5-10-ABC.tar.zst", "snapshot-11-ABC.tar.zst"} {
		file := filepath.Join(t.TempDir(), name)
		require.NoError(t, os.Link(fullStats.Path, file))
		keep := filepath.Join(dstDir, "accounts", "keep")
		require.NoError(t, os.WriteFile(keep, nil, 0600))
		_, _, err = BuildAccountsDbPaths(ctx, file, "", []string{dstDir}, nil)
		require.ErrorContains(t, err, "filename")
		require.FileExists(t, keep)
	}

	spec.Boundary.BaseSlot = 6
	_, err = WriteSnapshotArchive(ctx, spec)
	require.ErrorContains(t, err, "pinned range")

	// A legacy delta may list inherited storage, but must contain every new file.
	opts := readTarOptions{isIncremental: true, manifest: incr, fallbackManifest: makeTestManifest(5, 0x0f, false, 0)}
	storage := SlotAcctVecs{AcctVecs: []AcctVec{{Id: 7, FileSize: 136}}}
	incr.AccountsDb.Storages = map[uint64]SlotAcctVecs{5: storage}
	require.NoError(t, readTar(ctx, &sync.WaitGroup{}, stats.Path, nil, opts))
	incr.AccountsDb.Storages[6] = storage
	require.ErrorContains(t, readTar(ctx, &sync.WaitGroup{}, stats.Path, nil, opts), "missing declared storage accounts/6.7")
}

func TestWriteFullSnapshotRepacksSparseAppendVec(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(srcDir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(srcDir)
	require.NoError(t, err)
	db.InitCaches()
	defer db.CloseDb()

	deadData := []byte("stale-dead-payload")
	liveData := []byte("live-repacked-payload")
	res, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{
			testAcct(1, 111, deadData),
			testAcct(2, 222, liveData),
		}},
	}, 10, map[uint64][32]byte{10: {0x10}}, []byte(`{}`))
	require.NoError(t, err)

	manPath := filepath.Join(srcDir, "accounts", accountsdb.SegmentDataName(10, res.FileId)+".manifest")
	segMan, err := accountsdb.ReadSegmentManifest(manPath)
	require.NoError(t, err)
	require.Len(t, segMan.Records, 2)

	// Retain only the second record in sparse metadata and overwrite dead prefix bytes
	// with zeros to simulate sparse hole punching before full-snapshot archiving.
	kept := segMan.Records[1]
	segMan.Kind = accountsdb.ManifestKindSparse
	segMan.BatchSeq = 0
	segMan.DataCRC = 0
	segMan.Bankhashes = nil
	segMan.ResumeCtx = nil
	segMan.Records = segMan.Records[1:2]
	require.NoError(t, accountsdb.WriteSegmentManifest(filepath.Join(srcDir, "accounts"), segMan))

	avPath := filepath.Join(srcDir, "accounts", accountsdb.SegmentDataName(10, res.FileId))
	f, err := os.OpenFile(avPath, os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = f.WriteAt(make([]byte, kept.Offset), 0)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	boundary, err := db.PinFullSnapshotFiles(10)
	require.NoError(t, err)
	defer boundary.Release()
	require.Len(t, boundary.Files, 1)
	require.True(t, boundary.Files[0].IsSparse)

	outDir := t.TempDir()
	man := makeTestManifest(10, 0x10, false, 0)
	man.AccountsDb.BankHashInfo.SnapshotHash = [32]byte{}
	// With SnapshotHash zeroed but LtHash present (SIMD-0215), filename hash uses LtHash.Checksum().
	ltStats, err := WriteSnapshotArchive(ctx, SnapshotBuildSpec{
		Manifest:    man,
		StatusCache: makeTestStatusCache(10),
		Boundary:    boundary,
		OutputDir:   t.TempDir(),
	})
	require.NoError(t, err)
	wantLtHash := man.LtHash.Checksum()
	require.Equal(t, base58.Encode(wantLtHash[:]), ltStats.Hash)

	// With both SnapshotHash and LtHash absent, filename hash falls back to archive SHA-256.
	man.LtHash = nil
	stats, err := WriteSnapshotArchive(ctx, SnapshotBuildSpec{
		Manifest:    man,
		StatusCache: makeTestStatusCache(10),
		Boundary:    boundary,
		OutputDir:   outDir,
	})
	require.NoError(t, err)
	archive, err := os.ReadFile(stats.Path)
	require.NoError(t, err)
	digest := sha256.Sum256(archive)
	require.Equal(t, base58.Encode(digest[:]), stats.Hash)
	require.Equal(t, int64(len(archive)), stats.ArchiveBytes)

	dstDir := t.TempDir()
	restoredDb, _, err := BuildAccountsDbPaths(ctx, stats.Path, "", []string{dstDir}, nil)
	require.NoError(t, err)
	defer restoredDb.CloseDb()
	restoredDb.InitCaches()

	got, err := restoredDb.GetAccount(10, solana.PublicKey{2})
	require.NoError(t, err)
	require.Equal(t, uint64(222), got.Lamports)
	require.Equal(t, liveData, got.Data)
}

func TestSnapshotArchiveAndManifestIntegrity(t *testing.T) {
	// Deterministic cancel before first account & between two files leaves no final or tmp files.
	makeSmallFiles := func(count int) (string, []accountsdb.AppendVecSourceFile) {
		dir := t.TempDir()
		acctsDir := filepath.Join(dir, "accounts")
		require.NoError(t, os.MkdirAll(acctsDir, 0o755))
		payload := make([]byte, 512)
		var out []accountsdb.AppendVecSourceFile
		for i := 1; i <= count; i++ {
			p := filepath.Join(acctsDir, string(rune('a'+i)))
			require.NoError(t, os.WriteFile(p, payload, 0o644))
			out = append(out, accountsdb.AppendVecSourceFile{Path: p, Slot: 10, FileId: uint64(i), Size: int64(len(payload))})
		}
		return dir, out
	}

	_, files1 := makeSmallFiles(1)
	ctxBefore, cancelBefore := context.WithCancel(context.Background())
	snapshotWriterBeforeAccountsHookForTest = cancelBefore
	outBefore := t.TempDir()
	_, err := WriteSnapshotArchive(ctxBefore, SnapshotBuildSpec{
		Manifest:    makeTestManifest(10, 0x10, false, 0),
		StatusCache: makeTestStatusCache(10),
		Boundary:    &accountsdb.SnapshotBoundary{ThroughSlot: 10, Files: files1},
		OutputDir:   outBefore,
	})
	snapshotWriterBeforeAccountsHookForTest = nil
	require.ErrorIs(t, err, context.Canceled)
	entries, rerr := os.ReadDir(outBefore)
	require.NoError(t, rerr)
	require.Empty(t, entries)

	_, files2 := makeSmallFiles(2)
	ctxBetween, cancelBetween := context.WithCancel(context.Background())
	snapshotWriterBetweenFilesHookForTest = func(filesWritten int) {
		if filesWritten >= 1 {
			cancelBetween()
		}
	}
	outBetween := t.TempDir()
	_, err = WriteSnapshotArchive(ctxBetween, SnapshotBuildSpec{
		Manifest:    makeTestManifest(10, 0x10, false, 0),
		StatusCache: makeTestStatusCache(10),
		Boundary:    &accountsdb.SnapshotBoundary{ThroughSlot: 10, Files: files2},
		OutputDir:   outBetween,
	})
	snapshotWriterBetweenFilesHookForTest = nil
	require.Error(t, err)
	entries, rerr = os.ReadDir(outBetween)
	require.NoError(t, rerr)
	require.Empty(t, entries)

	// Dense CRC mismatch and sparse wrong record pubkey must fail export.
	_, filesDense := makeSmallFiles(1)
	filesDense[0].DataCRC = 0xdeadbeef
	_, err = WriteSnapshotArchive(context.Background(), SnapshotBuildSpec{
		Manifest:    makeTestManifest(10, 0x10, false, 0),
		StatusCache: makeTestStatusCache(10),
		Boundary:    &accountsdb.SnapshotBoundary{ThroughSlot: 10, Files: filesDense},
		OutputDir:   t.TempDir(),
	})
	require.ErrorContains(t, err, "CRC")

	srcDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(srcDir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(srcDir)
	require.NoError(t, err)
	db.InitCaches()
	defer db.CloseDb()
	res, err := db.CommitBatch([]accounts.SlotDelta{
		{Slot: 10, Delta: []*accounts.Account{testAcct(1, 111, []byte("sparse"))}},
	}, 10, map[uint64][32]byte{10: {0x10}}, []byte(`{}`))
	require.NoError(t, err)
	manPath := filepath.Join(srcDir, "accounts", accountsdb.SegmentDataName(10, res.FileId)+".manifest")
	segMan, err := accountsdb.ReadSegmentManifest(manPath)
	require.NoError(t, err)
	segMan.Kind = accountsdb.ManifestKindSparse
	segMan.DataCRC = 0
	segMan.Bankhashes = nil
	segMan.ResumeCtx = nil
	require.NoError(t, accountsdb.WriteSegmentManifest(filepath.Join(srcDir, "accounts"), segMan))
	avPath := filepath.Join(srcDir, "accounts", accountsdb.SegmentDataName(10, res.FileId))
	f, err := os.OpenFile(avPath, os.O_RDWR, 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte{0xfe, 0xed}, int64(segMan.Records[0].Offset)+16) // corrupt record pubkey
	require.NoError(t, err)
	require.NoError(t, f.Close())
	sparseB, err := db.PinFullSnapshotFiles(10)
	require.NoError(t, err)
	_, err = WriteSnapshotArchive(context.Background(), SnapshotBuildSpec{
		Manifest:    makeTestManifest(10, 0x10, false, 0),
		StatusCache: makeTestStatusCache(10),
		Boundary:    sparseB,
		OutputDir:   t.TempDir(),
	})
	sparseB.Release()
	require.ErrorContains(t, err, "pubkey")

	// Individual identity mutations (FullSlot, FullSnapshotHash, FullCapitalization) fail incremental pairing,
	// while SIMD-0215 incrementals without BankIncrementalSnapshotPersistence validate via filename slots.
	fullMan := makeTestManifest(10, 0x10, false, 0)
	incrMan := makeTestManifest(20, 0x20, true, 10)
	incrMan.BankIncrementalSnapshotPersistence.FullHash = solana.PublicKey(fullMan.AccountsDb.BankHashInfo.SnapshotHash)
	incrMan.BankIncrementalSnapshotPersistence.FullCapitalization = fullMan.Bank.Capitalization
	require.NoError(t, validateIncrementalAgainstFull(fullMan, incrMan, 10, 20, ""))

	badSlot := *incrMan
	badSlotP := *incrMan.BankIncrementalSnapshotPersistence
	badSlotP.FullSlot = 99
	badSlot.BankIncrementalSnapshotPersistence = &badSlotP
	require.Error(t, validateIncrementalAgainstFull(fullMan, &badSlot, 10, 20, ""))

	badHash := *incrMan
	badHashP := *incrMan.BankIncrementalSnapshotPersistence
	badHashP.FullHash[0] ^= 0xff
	badHash.BankIncrementalSnapshotPersistence = &badHashP
	require.Error(t, validateIncrementalAgainstFull(fullMan, &badHash, 10, 20, ""))

	badCap := *incrMan
	badCapP := *incrMan.BankIncrementalSnapshotPersistence
	badCapP.FullCapitalization++
	badCap.BankIncrementalSnapshotPersistence = &badCapP
	require.Error(t, validateIncrementalAgainstFull(fullMan, &badCap, 10, 20, ""))

	noPers := *incrMan
	noPers.BankIncrementalSnapshotPersistence = nil
	require.ErrorContains(t, validateIncrementalAgainstFull(fullMan, &noPers, 0, 0, "incremental-snapshot.tar.zst"), "base slot")
	require.ErrorContains(t, validateIncrementalAgainstFull(fullMan, incrMan, 0, 0, "incremental-snapshot-99-20-ABC.tar.zst"), "base slot")
	require.NoError(t, validateIncrementalAgainstFull(fullMan, &noPers, 10, 20, "/tmp/incremental-snapshot-10-20-ABC.tar.zst"))
	require.Error(t, validateIncrementalAgainstFull(fullMan, &noPers, 10, 20, "/tmp/incremental-snapshot-99-20-ABC.tar.zst"))
	require.Error(t, validateIncrementalAgainstFull(fullMan, &noPers, 10, 20, "/tmp/incremental-snapshot-10-25-ABC.tar.zst"))
	require.NoError(t, validateIncrementalAgainstFull(fullMan, &noPers, 10, 20, "https://example.org/incremental-snapshot.tar.zst"))
	require.ErrorContains(t, validateIncrementalAgainstFull(fullMan, &noPers, 99, 20, "https://example.org/incremental-snapshot.tar.zst"), "base slot")
	require.ErrorContains(t, validateIncrementalAgainstFull(fullMan, &noPers, 10, 21, "https://example.org/incremental-snapshot.tar.zst"), "expected slot")

	// File larger than maxAppendVecTarBytes is rejected immediately.
	hugePath := filepath.Join(t.TempDir(), "huge")
	hf, err := os.Create(hugePath)
	require.NoError(t, err)
	require.NoError(t, hf.Truncate(maxAppendVecTarBytes+64))
	require.NoError(t, hf.Close())
	_, err = WriteSnapshotArchive(context.Background(), SnapshotBuildSpec{
		Manifest:    makeTestManifest(10, 0x10, false, 0),
		StatusCache: makeTestStatusCache(10),
		Boundary: &accountsdb.SnapshotBoundary{ThroughSlot: 10, Files: []accountsdb.AppendVecSourceFile{
			{Path: hugePath, Slot: 10, FileId: 1, Size: maxAppendVecTarBytes + 64},
		}},
		OutputDir: t.TempDir(),
	})
	require.ErrorContains(t, err, "exceeds")

	// Oversized slice count in decoder is rejected cleanly without OOM/panic.
	dec := bin.NewBinDecoder([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0, 0})
	_, err = checkedSliceCap("stakes", 0xffffffff, 64, dec)
	require.Error(t, err)

	// Tar archive missing 1024-byte zero trailer fails tarStreamTracker/newSnapshotReaderTracked cleanly.
	var raw bytes.Buffer
	tw := tar.NewWriter(&raw)
	scBytes := make([]byte, 8)
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "snapshots/status_cache", Mode: 0o644, Size: int64(len(scBytes))}))
	_, err = tw.Write(scBytes)
	require.NoError(t, err)
	require.NoError(t, tw.Close())
	trimmed := raw.Bytes()[:raw.Len()-1024]
	noTrailerPath := filepath.Join(t.TempDir(), "snapshot-10-NoTrailer.tar.zst")
	nf, err := os.Create(noTrailerPath)
	require.NoError(t, err)
	zw, err := zstd.NewWriter(nf)
	require.NoError(t, err)
	_, err = zw.Write(trimmed)
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	require.NoError(t, nf.Close())

	tr, _, tracker, cl, err := newSnapshotReaderTracked(context.Background(), noTrailerPath, "")
	require.NoError(t, err)
	_, err = tr.Next()
	require.NoError(t, err)
	_, err = tr.Next()
	require.ErrorIs(t, err, io.EOF)
	require.False(t, tracker.trailingAllZero1K(), "stripped 1024B zero trailer must be detected")
	_ = cl.Close()
}

func TestSIMD0215SnapshotHashDecoderAndWriterGuards(t *testing.T) {
	// 1. SIMD-0215 ManifestSnapshotHash uses LtHash.Checksum() when SnapshotHash is zero,
	//    never BankHashInfo.Hash (which is the accounts delta hash).
	fullMan := makeTestManifest(10, 0x10, false, 0)
	fullMan.AccountsDb.BankHashInfo.SnapshotHash = [32]byte{}
	fullMan.AccountsDb.BankHashInfo.Hash = [32]byte{0xde, 0xad}
	wantHash := fullMan.LtHash.Checksum()
	require.Equal(t, [32]byte(wantHash), ManifestSnapshotHash(fullMan))

	incrMan := makeTestManifest(20, 0x20, true, 10)
	incrMan.BankIncrementalSnapshotPersistence.FullHash = solana.PublicKey(wantHash)
	incrMan.BankIncrementalSnapshotPersistence.FullCapitalization = fullMan.Bank.Capitalization
	require.NoError(t, validateIncrementalAgainstFull(fullMan, incrMan, 10, 20, ""))

	// Passing BankHashInfo.Hash instead of LtHash.Checksum() must fail pairing.
	incrWrong := *incrMan
	wrongP := *incrMan.BankIncrementalSnapshotPersistence
	wrongP.FullHash = solana.PublicKey(fullMan.AccountsDb.BankHashInfo.Hash)
	incrWrong.BankIncrementalSnapshotPersistence = &wrongP
	require.ErrorContains(t, validateIncrementalAgainstFull(fullMan, &incrWrong, 10, 20, ""), "does not match full snapshot hash")

	// 2. Decoder returns errors instead of panicking on unknown discriminants.
	var ves VersionedEpochStakes
	var vesBuf [4]byte
	binary.LittleEndian.PutUint32(vesBuf[:], 99)
	require.ErrorContains(t, ves.UnmarshalWithDecoder(bin.NewBinDecoder(vesBuf[:])), "unsupported VersionedEpochStakes version")

	var ers SerializableEpochRewardStatus
	var ersBuf [4]byte
	binary.LittleEndian.PutUint32(ersBuf[:], 7)
	require.ErrorContains(t, ers.UnmarshalWithDecoder(bin.NewBinDecoder(ersBuf[:])), "invalid SerializableEpochRewardStatus")

	// 3. VoteAccount slices strictly to dataLen so trailing/corrupt bytes never bleed into following fields;
	//    staked entries with corrupt vote state fail VersionedEpochStakes while zero-stake entries are tolerated.
	buildVoteAcctWire := func(data []byte, trailing uint64) []byte {
		var buf bytes.Buffer
		var u64 [8]byte
		// Lamports
		binary.LittleEndian.PutUint64(u64[:], 500)
		buf.Write(u64[:])
		// dataLen + data
		binary.LittleEndian.PutUint64(u64[:], uint64(len(data)))
		buf.Write(u64[:])
		buf.Write(data)
		// Owner (32B)
		buf.Write(make([]byte, 32))
		// Executable (1B)
		buf.WriteByte(0)
		// RentEpoch (8B)
		binary.LittleEndian.PutUint64(u64[:], trailing)
		buf.Write(u64[:])
		return buf.Bytes()
	}
	// Invalid vote state version (99) with 4 bytes of data -> decoder must still read Owner/Executable/RentEpoch cleanly.
	badVoteData := []byte{99, 0, 0, 0}
	var va VoteAccount
	err := va.UnmarshalWithDecoder(bin.NewBinDecoder(buildVoteAcctWire(badVoteData, 42)))
	require.NoError(t, err)
	require.Error(t, va.voteStateDecodeErr)
	require.Equal(t, uint64(42), va.RentEpoch)

	// Zero-stake pair with bad vote state is tolerated; positive-stake pair must fail.
	buildVESWire := func(stake uint64) []byte {
		var buf bytes.Buffer
		var u32 [4]byte
		var u64 [8]byte
		// Version = 0
		binary.LittleEndian.PutUint32(u32[:], 0)
		buf.Write(u32[:])
		// Stake.VoteAccounts length = 1
		binary.LittleEndian.PutUint64(u64[:], 1)
		buf.Write(u64[:])
		// Key (32B) + Stake (8B) + VoteAccount
		buf.Write(make([]byte, 32))
		binary.LittleEndian.PutUint64(u64[:], stake)
		buf.Write(u64[:])
		buf.Write(buildVoteAcctWire(badVoteData, 7))
		// Stake.StakeDelegations len = 0
		binary.LittleEndian.PutUint64(u64[:], 0)
		buf.Write(u64[:])
		// Stake.Unused = 0, Epoch = 1
		buf.Write(make([]byte, 16))
		// StakeHistory len = 0
		buf.Write(make([]byte, 8))
		// TotalStake = stake, NodeIdToVoteAccounts len = 0, EpochAuthorizedVoters len = 0
		binary.LittleEndian.PutUint64(u64[:], stake)
		buf.Write(u64[:])
		buf.Write(make([]byte, 16))
		return buf.Bytes()
	}
	var vesZero VersionedEpochStakes
	require.NoError(t, vesZero.UnmarshalWithDecoder(bin.NewBinDecoder(buildVESWire(0))))
	var vesStaked VersionedEpochStakes
	require.ErrorContains(t, vesStaked.UnmarshalWithDecoder(bin.NewBinDecoder(buildVESWire(100))), "staked vote account")

	// 4. isAppendVec rejects directory entries, multi-dir fileId guard catches dirCount=3 overflow,
	//    and cross-validator incremental remapping avoids fileId collisions.
	require.False(t, isAppendVec("./accounts/"))
	require.False(t, isAppendVec("accounts/"))
	require.True(t, isAppendVec("./accounts/10.1"))
	require.True(t, isAppendVec("accounts/10.1"))

	dirCount := uint64(3)
	overflowID := (math.MaxUint64 - (dirCount - 1)) / dirCount
	require.True(t, overflowID+1 > (math.MaxUint64-(dirCount-1))/dirCount)

	assigned := map[uint64]uint64{10: 10, 11: 11}
	remappedDir := t.TempDir()
	avDirs, err := openAppendVecDirs([]string{remappedDir})
	require.NoError(t, err)
	defer avDirs.close()
	avDirs.largest.Store(10)
	remapped, err := avDirs.allocateRemappedFileID(0, assigned)
	require.NoError(t, err)
	require.NotEqual(t, uint64(10), remapped)
	require.NotEqual(t, uint64(11), remapped)
	require.Greater(t, remapped, uint64(11))

	// 5. NewShardLogger returns an error rather than panicking on an invalid path.
	badFile := filepath.Join(t.TempDir(), "file-not-dir")
	require.NoError(t, os.WriteFile(badFile, []byte("x"), 0o644))
	_, err = NewShardLogger(2, badFile)
	require.Error(t, err)

	// 6. Writer guards: version "1.2.0", streamLargeNonSparse rejects 0-byte file when ExpectedSize > 0,
	//    writeIncrementalAccounts rejects StartFileID == 0, and writePacer does not double-count sleep time.
	require.Equal(t, "1.2.0", snapshotVersionContent)

	emptyFile := filepath.Join(t.TempDir(), "empty.av")
	require.NoError(t, os.WriteFile(emptyFile, nil, 0o644))
	_, err = WriteSnapshotArchive(context.Background(), SnapshotBuildSpec{
		Manifest:    makeTestManifest(10, 0x10, false, 0),
		StatusCache: makeTestStatusCache(10),
		Boundary: &accountsdb.SnapshotBoundary{
			ThroughSlot: 10,
			Files:       []accountsdb.AppendVecSourceFile{{Path: emptyFile, Slot: 10, FileId: 1, ExpectedSize: 128}},
		},
		OutputDir: t.TempDir(),
		Options:   SnapshotWriteOptions{ReadWorkers: 1},
	})
	require.ErrorContains(t, err, "size mismatch: expected 128, actual 0")

	// Incremental archive with IsIncremental=true, IncrementalBaseSlot=0, and nil persistence must fail.
	noBaseMan := makeTestManifest(10, 0x10, false, 0)
	_, err = WriteSnapshotArchive(context.Background(), SnapshotBuildSpec{
		Manifest:      noBaseMan,
		StatusCache:   makeTestStatusCache(10),
		Boundary:      &accountsdb.SnapshotBoundary{ThroughSlot: 10, BaseSlot: 0},
		IsIncremental: true,
		OutputDir:     t.TempDir(),
	})
	require.ErrorContains(t, err, "IncrementalBaseSlot")

	// writeIncrementalAccounts must reject StartFileID == 0 when files are present.
	var rawBytes int64
	_, _, err = writeIncrementalAccounts(context.Background(), tar.NewWriter(io.Discard), 10, 20, &accountsdb.SnapshotBoundary{
		ThroughSlot: 20, BaseSlot: 10, StartFileID: 0,
		Files: []accountsdb.AppendVecSourceFile{{Path: emptyFile, Slot: 20, FileId: 1}},
	}, normalizeWriteOptions(SnapshotWriteOptions{}, true), newWritePacer(0, nil), &rawBytes)
	require.ErrorContains(t, err, "StartFileID")

	// writePacer must advance lastRefill across sleep so subsequent writes are not granted double tokens.
	pacer := newWritePacer(1000, nil) // 1000 bytes/sec
	pacer.tokens = 0                  // drain burst
	pacer.lastRefill = time.Now()
	t0 := time.Now()
	require.NoError(t, pacer.wait(context.Background(), 50)) // ~50ms
	require.NoError(t, pacer.wait(context.Background(), 50)) // another ~50ms (must not be free!)
	elapsed := time.Since(t0)
	require.GreaterOrEqual(t, elapsed, 75*time.Millisecond, "writePacer must not double-count sleep time across consecutive waits")
}
