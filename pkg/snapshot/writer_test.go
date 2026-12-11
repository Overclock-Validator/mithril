package snapshot

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/gagliardetto/solana-go"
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
	fullStats, err := WriteSnapshotArchive(ctx, SnapshotBuildSpec{
		Manifest:    makeTestManifest(10, 0x10, false, 0),
		StatusCache: makeTestStatusCache(10),
		Boundary:    fullBoundary,
		OutputDir:   outDir,
	})
	fullBoundary.Release()
	require.NoError(t, err)
	require.False(t, fullStats.IsIncremental)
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
	incrStats, err := WriteSnapshotArchive(ctx, SnapshotBuildSpec{
		Manifest:            makeTestManifest(30, 0x30, true, 10),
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
	fullMan.Bank.IsDelta = true // Real Agave non-empty blocks set Bank::is_delta=true even in full snapshots.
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
	badMan := makeTestManifest(10, 0x10, true, 5)
	badStats, err := WriteSnapshotArchive(ctx, SnapshotBuildSpec{
		Manifest:    badMan,
		StatusCache: makeTestStatusCache(10),
		Boundary: &accountsdb.SnapshotBoundary{
			ThroughSlot: 10,
		},
		OutputDir: t.TempDir(),
	})
	require.NoError(t, err)
	_, _, err = BuildAccountsDbPaths(ctx, badStats.Path, "", []string{t.TempDir()}, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "BankIncrementalSnapshotPersistence")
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
	stats, err := WriteSnapshotArchive(ctx, SnapshotBuildSpec{
		Manifest:    makeTestManifest(10, 0x10, false, 0),
		StatusCache: makeTestStatusCache(10),
		Boundary:    boundary,
		OutputDir:   outDir,
	})
	require.NoError(t, err)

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
