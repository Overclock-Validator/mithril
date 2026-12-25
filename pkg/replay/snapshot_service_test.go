package replay

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/snapshot"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/gagliardetto/solana-go"
	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"
	"github.com/zeebo/blake3"
)

func TestSnapshotServiceEndToEndFolds(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(srcDir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(srcDir)
	require.NoError(t, err)
	db.InitCaches()
	defer db.CloseDb()

	seed := NewSnapshotSeedTemplate(nil, nil)
	seed.InitialSlot = 10
	seed.InitialCapitalization = 1000
	outDir := t.TempDir()

	svc := NewSnapshotService(ctx, SnapshotScheduleConfig{
		Enabled:        true,
		OutputDir:      outDir,
		AcctsDb:        db,
		Seed:           seed,
		FullEveryFolds: 1,
		IncrEveryFolds: 2,
		TimingMode:     SnapshotTimingTandem,
		LogErrors:      true,
	})

	lt := new(lthash.LtHash)
	buf := make([]byte, 2048)
	buf[0] = 0x77
	lt.InitWithHash(buf)
	txCache := NewTransactionStatusCache()
	prevStatusSlot := uint64(0)

	revCollector := solana.PublicKey{2}
	zeroComm := uint16(0)

	makeEvt := func(slot uint64, bhByte byte) FoldCommitEvent {
		txc := uint64(100 + slot)
		var bh [32]byte
		bh[0] = bhByte
		var recent []state.BlockhashEntry
		for i := 0; i < 150; i++ {
			var h [32]byte
			h[0] = byte(i + 1)
			recent = append(recent, state.BlockhashEntry{Blockhash: base58.Encode(h[:]), LamportsPerSignature: 5000})
		}
		var evict [32]byte
		evict[0] = 250
		blk := &b.Block{Slot: slot, ParentSlot: prevStatusSlot}
		require.NoError(t, txCache.CommitBlock(blk))
		txCache.Root(slot)
		prevStatusSlot = slot
		snap, err := txCache.CaptureSnapshotThrough(slot)
		require.NoError(t, err)
		return FoldCommitEvent{
			ThroughSlot: slot,
			Context: &state.ResumeContext{
				Slot:                 slot,
				BlockHeight:          slot,
				Epoch:                0,
				Bankhash:             base58.Encode(bh[:]),
				AcctsLtHash:          base64.StdEncoding.EncodeToString(lt.Hash()),
				LamportsPerSignature: 5000,
				PrevLamportsPerSig:   5000,
				NumSignatures:        10,
				RecentBlockhashes:    recent,
				EvictedBlockhash:     base58.Encode(evict[:]),
				Blockhash:            base58.Encode(bh[:]),
				Capitalization:       1000,
				SlotsPerYear:         78_892_314.984,
				TransactionCount:     &txc,
			},
			EpochStakes: []epochstakes.Snapshot{{
				Epoch:      0,
				TotalStake: 100,
				Stakes:     map[solana.PublicKey]uint64{{1}: 100},
				VoteAccounts: map[solana.PublicKey]*epochstakes.VoteAccount{{1}: {
					Lamports:                      10,
					NodePubkey:                    solana.PublicKey{2},
					BlockRevenueCollector:         &revCollector,
					InflationRewardsCommissionBps: &zeroComm,
				}},
			}},
			StatusSnapshot: snap,
		}
	}

	_, err = db.CommitBatch([]accounts.SlotDelta{{
		Slot: 10, Delta: []*accounts.Account{{Key: solana.PublicKey{1}, Lamports: 111, Owner: solana.PublicKey{9}}},
	}}, 10, map[uint64][32]byte{10: {10}}, []byte(`{}`))
	require.NoError(t, err)
	svc.OnFoldCommitted(makeEvt(10, 10))

	// Wait synchronously for fold 1 full before emitting fold 2 incremental based on 10 -> 20
	// by using Drain or short poll; re-test both via a second service call derived from the restored full manifest.
	rep := svc.Drain()
	require.Empty(t, rep.Errors)
	require.Equal(t, 1, rep.FullBuilt)

	fullDstDir := t.TempDir()
	fullDb, fullMan, err := snapshot.BuildAccountsDbPaths(ctx, rep.Archives[0].Path, "", []string{fullDstDir}, nil)
	require.NoError(t, err)
	fullSeedBytes, err := os.ReadFile(filepath.Join(fullDstDir, txstatus.SnapshotSeedFileName))
	require.NoError(t, err)
	fullDeltas, err := txstatus.DecodeAgaveSnapshot(fullSeedBytes)
	require.NoError(t, err)
	_, err = NewTransactionStatusCacheFromAgaveSnapshot(fullDeltas, 10)
	require.NoError(t, err)
	fullDb.CloseDb()

	// Re-open with incr using base slot 10 emitted from full fold #1.
	seed2 := NewSnapshotSeedTemplate(fullMan, nil)
	svc2 := NewSnapshotService(ctx, SnapshotScheduleConfig{
		Enabled:        true,
		OutputDir:      outDir,
		AcctsDb:        db,
		Seed:           seed2,
		IncrEveryFolds: 1,
		TimingMode:     SnapshotTimingStaggered,
	})
	_, err = db.CommitBatch([]accounts.SlotDelta{{
		Slot: 20, Delta: []*accounts.Account{{Key: solana.PublicKey{2}, Lamports: 222, Owner: solana.PublicKey{9}}},
	}}, 20, map[uint64][32]byte{20: {20}}, []byte(`{}`))
	require.NoError(t, err)
	svc2.OnFoldCommitted(makeEvt(20, 20))
	rep2 := svc2.Drain()
	require.Empty(t, rep2.Errors)
	require.Equal(t, 1, rep2.IncrBuilt)

	// Verify built full (slot 10) + built incremental (10 -> 20) restore cleanly via pkg/snapshot
	// and that the restored transaction-status cache accepts the next bank.
	dstDir := t.TempDir()
	restoredDb, man, err := snapshot.BuildAccountsDbPaths(ctx, rep.Archives[0].Path, rep2.Archives[0].Path, []string{dstDir}, nil)
	require.NoError(t, err)
	defer restoredDb.CloseDb()
	restoredDb.InitCaches()
	require.Equal(t, uint64(20), man.Bank.Slot)
	seedBytes, err := os.ReadFile(filepath.Join(dstDir, txstatus.SnapshotSeedFileName))
	require.NoError(t, err)
	deltas, err := txstatus.DecodeAgaveSnapshot(seedBytes)
	require.NoError(t, err)
	restoredTxCache, err := NewTransactionStatusCacheFromAgaveSnapshot(deltas, 20)
	require.NoError(t, err)
	require.NoError(t, validateRestoredTransactionStatusCache(restoredTxCache, 20, solana.Hash{}, false))
	require.NoError(t, restoredTxCache.CommitBlock(&b.Block{Slot: 21, ParentSlot: 20}))
	a1, err := restoredDb.GetAccount(20, solana.PublicKey{1})
	require.NoError(t, err)
	require.Equal(t, uint64(111), a1.Lamports)
	a2, err := restoredDb.GetAccount(20, solana.PublicKey{2})
	require.NoError(t, err)
	require.Equal(t, uint64(222), a2.Lamports)

	// Rebuilding the seed slot must not leave an extra hold after both drains.
	for _, slot := range []uint64{30, 40} {
		_, err = db.CommitBatch([]accounts.SlotDelta{{
			Slot: slot, Delta: []*accounts.Account{{Key: solana.PublicKey{1}, Lamports: slot, Owner: solana.PublicKey{9}}},
		}}, slot, map[uint64][32]byte{slot: {byte(slot)}}, []byte(`{}`))
		require.NoError(t, err)
	}
	stats, err := db.CompactOnce(accountsdb.CompactionConfig{RewindHorizonBatches: 1, MinDeadFraction: 0.1})
	require.NoError(t, err)
	require.Positive(t, stats.FilesDeleted+stats.FilesCompacted)
}

func TestSnapshotServiceSlotIntervalAlignment(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(srcDir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(srcDir)
	require.NoError(t, err)
	db.InitCaches()
	defer db.CloseDb()

	txCache := NewTransactionStatusCache()
	prevStatusSlot := uint64(0)
	seed := NewSnapshotSeedTemplate(nil, nil)
	seed.InitialSlot = 100
	seed.InitialCapitalization = 1000
	outDir := t.TempDir()
	svc := NewSnapshotService(ctx, SnapshotScheduleConfig{
		Enabled:           true,
		OutputDir:         outDir,
		AcctsDb:           db,
		Seed:              seed,
		IncrIntervalSlots: 1000,
		TimingMode:        SnapshotTimingTandem,
	})

	revCollector := solana.PublicKey{2}
	zeroComm := uint16(0)

	emitFold := func(slot uint64) {
		var bh [32]byte
		bh[0] = byte(slot % 251)
		lt := new(lthash.LtHash)
		var ev [32]byte
		ev[0] = 250
		recent := make([]state.BlockhashEntry, 150)
		for i := range recent {
			var h [32]byte
			h[0] = byte(i + 1)
			recent[i] = state.BlockhashEntry{Blockhash: base58.Encode(h[:]), LamportsPerSignature: 5000}
		}
		_, err := db.CommitBatch([]accounts.SlotDelta{{
			Slot: slot, Delta: []*accounts.Account{{Key: solana.PublicKey{byte(slot % 255)}, Lamports: slot, Owner: solana.PublicKey{9}}},
		}}, slot, map[uint64][32]byte{slot: bh}, []byte(`{}`))
		require.NoError(t, err)
		require.NoError(t, txCache.CommitBlock(&b.Block{Slot: slot, ParentSlot: prevStatusSlot}))
		txCache.Root(slot)
		prevStatusSlot = slot
		snap, err := txCache.CaptureSnapshotThrough(slot)
		require.NoError(t, err)
		txc := slot
		svc.OnFoldCommitted(FoldCommitEvent{
			ThroughSlot: slot,
			Context: &state.ResumeContext{
				Slot: slot, BlockHeight: slot, Epoch: 0,
				Bankhash: base58.Encode(bh[:]), AcctsLtHash: base64.StdEncoding.EncodeToString(lt.Hash()),
				LamportsPerSignature: 5000, PrevLamportsPerSig: 5000,
				RecentBlockhashes: recent, EvictedBlockhash: base58.Encode(ev[:]), Blockhash: base58.Encode(bh[:]),
				Capitalization: 1000, SlotsPerYear: 78_892_314.984, TransactionCount: &txc,
			},
			EpochStakes: []epochstakes.Snapshot{{
				Epoch: 0, TotalStake: 100,
				Stakes: map[solana.PublicKey]uint64{{1}: 100},
				VoteAccounts: map[solana.PublicKey]*epochstakes.VoteAccount{{1}: {
					Lamports:                      10,
					NodePubkey:                    solana.PublicKey{2},
					BlockRevenueCollector:         &revCollector,
					InflationRewardsCommissionBps: &zeroComm,
				}},
			}},
			StatusSnapshot: snap,
		})
	}

	// Simulate 8 folds of 125 slots plus an extra FoldMaxBytes early fold at +70 slots.
	for _, s := range []uint64{225, 350, 420, 475, 600, 725, 850, 975, 1100, 1225, 2100} {
		emitFold(s)
		// This tests the cadence, not the policy of skipping an occupied worker.
		if s == 1100 {
			require.Eventually(t, func() bool { return !svc.incrInFlight.Load() }, 5*time.Second, time.Millisecond)
		}
	}
	rep := svc.Drain()
	require.Empty(t, rep.Errors)
	require.Equal(t, 2, rep.IncrBuilt, "must trigger on 1100 (>=100+1000) and 2100 (>=1100+1000) despite extra FoldMaxBytes fold")
	require.Equal(t, uint64(1100), rep.Archives[0].Slot)
	require.Equal(t, uint64(2100), rep.Archives[1].Slot)
}

func TestSnapshotServiceLifecycleAndRewind(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(srcDir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(srcDir)
	require.NoError(t, err)
	db.InitCaches()
	defer db.CloseDb()

	revCollector := solana.PublicKey{2}
	zeroComm := uint16(0)
	txCache := NewTransactionStatusCache()
	prevSlot := uint64(0)
	makeValidEvt := func(slot uint64) FoldCommitEvent {
		var bh [32]byte
		bh[0] = byte(slot)
		lt := new(lthash.LtHash)
		var ev [32]byte
		ev[0] = 250
		recent := make([]state.BlockhashEntry, 150)
		for i := range recent {
			var h [32]byte
			h[0] = byte(i + 1)
			recent[i] = state.BlockhashEntry{Blockhash: base58.Encode(h[:]), LamportsPerSignature: 5000}
		}
		_, cerr := db.CommitBatch([]accounts.SlotDelta{{
			Slot: slot, Delta: []*accounts.Account{{Key: solana.PublicKey{byte(slot)}, Lamports: slot + 1, Owner: solana.PublicKey{9}}},
		}}, slot, map[uint64][32]byte{slot: bh}, []byte(`{}`))
		require.NoError(t, cerr)
		require.NoError(t, txCache.CommitBlock(&b.Block{Slot: slot, ParentSlot: prevSlot}))
		txCache.Root(slot)
		prevSlot = slot
		snap, serr := txCache.CaptureSnapshotThrough(slot)
		require.NoError(t, serr)
		txc := slot
		return FoldCommitEvent{
			ThroughSlot: slot,
			Context: &state.ResumeContext{
				Slot: slot, BlockHeight: slot, Epoch: 0,
				Bankhash: base58.Encode(bh[:]), AcctsLtHash: base64.StdEncoding.EncodeToString(lt.Hash()),
				LamportsPerSignature: 0, PrevLamportsPerSig: 0,
				RecentBlockhashes: recent, EvictedBlockhash: base58.Encode(ev[:]), Blockhash: base58.Encode(bh[:]),
				Capitalization: 1000, SlotsPerYear: 78_892_314.984, TransactionCount: &txc,
			},
			EpochStakes: []epochstakes.Snapshot{{
				Epoch: 0, TotalStake: 100,
				Stakes: map[solana.PublicKey]uint64{{1}: 100},
				VoteAccounts: map[solana.PublicKey]*epochstakes.VoteAccount{{1}: {
					Lamports:                      10,
					NodePubkey:                    solana.PublicKey{2},
					BlockRevenueCollector:         &revCollector,
					InflationRewardsCommissionBps: &zeroComm,
				}},
			}},
			StatusSnapshot: snap,
		}
	}

	// Explicit zero FeeRateGovernor + zero Inflation preserved rather than defaulting to mainnet constants.
	zeroSeed := NewSnapshotSeedTemplate(nil, nil)
	zeroSeed.HasFeeRateGovernor = true
	zeroSeed.FeeRateGovernor = sealevel.FeeRateGovernor{}
	zeroSeed.HasInflation = true
	zeroSeed.Inflation = rewards.Inflation{}
	zeroSeed.InitialCapitalization = 1000

	evt10 := makeValidEvt(10)
	man, err := BuildManifestFromFold(zeroSeed, evt10, false, 0, [32]byte{}, 0)
	require.NoError(t, err)
	require.Equal(t, sealevel.FeeRateGovernor{}, man.Bank.FeeRateGovernor)
	require.Equal(t, rewards.Inflation{}, man.Bank.Inflation)

	// Missing historical vote metadata or empty epoch stakes must fail loudly.
	badEvt := evt10
	badEvt.EpochStakes = []epochstakes.Snapshot{{
		Epoch: 0, TotalStake: 100,
		Stakes:       map[solana.PublicKey]uint64{{1}: 100},
		VoteAccounts: map[solana.PublicKey]*epochstakes.VoteAccount{{1}: {Lamports: 10, NodePubkey: solana.PublicKey{2}}},
	}}
	_, err = BuildManifestFromFold(zeroSeed, badEvt, false, 0, [32]byte{}, 0)
	require.ErrorContains(t, err, "missing")

	emptyEpochEvt := evt10
	emptyEpochEvt.EpochStakes = nil
	_, err = BuildManifestFromFold(zeroSeed, emptyEpochEvt, false, 0, [32]byte{}, 0)
	require.ErrorContains(t, err, "no epoch stakes")

	// A missing status snapshot must not occupy the worker needed by the next fold.
	outDir := t.TempDir()
	svc := NewSnapshotService(ctx, SnapshotScheduleConfig{
		Enabled:             true,
		OutputDir:           outDir,
		AcctsDb:             db,
		Seed:                zeroSeed,
		FullEveryFolds:      1,
		IncrEveryFolds:      1,
		KeepFull:            1,
		MaxIncrBaseAgeSlots: 15,
		TimingMode:          SnapshotTimingUnthrottled,
	})
	svc.OnFoldCommitted(FoldCommitEvent{
		ThroughSlot:    evt10.ThroughSlot,
		Context:        evt10.Context,
		EpochStakes:    evt10.EpochStakes,
		StatusSnapshot: nil,
	})
	evt15 := makeValidEvt(15)
	svc.OnFoldCommitted(evt15)
	rep := svc.Drain()
	require.Len(t, rep.Errors, 1)
	require.Contains(t, rep.Errors[0], "nil transaction status snapshot")
	require.Zero(t, rep.FullBusySkips)
	require.Equal(t, 1, rep.FullBuilt)
	full15Path := rep.Archives[0].Path
	require.FileExists(t, full15Path)

	// Unrelated operator file in outDir must survive KeepFull pruning and rewind cleanup.
	unrelated := filepath.Join(outDir, "operator-keep.tar.zst")
	require.NoError(t, os.WriteFile(unrelated, []byte("keep"), 0o644))

	evt20 := makeValidEvt(20)
	svc2 := NewSnapshotService(ctx, SnapshotScheduleConfig{
		Enabled:             true,
		OutputDir:           outDir,
		AcctsDb:             db,
		Seed:                zeroSeed,
		FullEveryFolds:      1,
		IncrEveryFolds:      1,
		KeepFull:            1,
		MaxIncrBaseAgeSlots: 5,
		TimingMode:          SnapshotTimingUnthrottled,
	})
	svc2.mu.Lock()
	svc2.archives = append(svc2.archives, rep.Archives[0])
	svc2.hasBaseFull = true
	svc2.baseFullSlot = 15
	svc2.mu.Unlock()
	svc2.OnFoldCommitted(evt20)
	rep2 := svc2.Drain()
	require.Empty(t, rep2.Errors)
	require.Equal(t, 1, rep2.FullBuilt)
	require.Len(t, rep2.Archives, 1)
	full20Path := rep2.Archives[0].Path
	require.NoFileExists(t, full15Path, "KeepFull=1 must prune older service-owned full on rotation")
	require.FileExists(t, full20Path)
	require.FileExists(t, unrelated)

	// The incremental worker may finish after a full has retired its base.
	late := &snapshot.SnapshotWriteStats{IsIncremental: true, BaseSlot: 15, Slot: 18}
	svc2.archives = append(svc2.archives, late)
	require.Equal(t, []*snapshot.SnapshotWriteStats{late}, svc2.pruneRetainedArchivesLocked())

	// Rewind below 20 removes service-owned archive at slot 20 but preserves unrelated file.
	svc2.AbortForRewind()
	_, err = db.RewindToBatchBoundaryAndPersist(15, func(accountsdb.RewindResult) error { return nil })
	require.NoError(t, err)
	svc2.RestartAfterRewind(15)
	require.NoFileExists(t, full20Path)
	require.FileExists(t, unrelated)
	_ = svc2.Drain()

	// Failed full build rolls back trigger watermark so next fold retries instead of skipping interval.
	badFile := filepath.Join(t.TempDir(), "not-a-dir")
	require.NoError(t, os.WriteFile(badFile, []byte("x"), 0o644))
	svcRollback := NewSnapshotService(ctx, SnapshotScheduleConfig{
		Enabled:           true,
		OutputDir:         badFile,
		AcctsDb:           db,
		Seed:              zeroSeed,
		FullIntervalSlots: 100,
		TimingMode:        SnapshotTimingUnthrottled,
	})
	var bh110 [32]byte
	bh110[0] = 110
	_, err = db.CommitBatch([]accounts.SlotDelta{{
		Slot: 110, Delta: []*accounts.Account{{Key: solana.PublicKey{110}, Lamports: 111, Owner: solana.PublicKey{9}}},
	}}, 110, map[uint64][32]byte{110: bh110}, []byte(`{}`))
	require.NoError(t, err)
	require.NoError(t, txCache.CommitBlock(&b.Block{Slot: 110, ParentSlot: prevSlot}))
	txCache.Root(110)
	prevSlot = 110
	snap110, err := txCache.CaptureSnapshotThrough(110)
	require.NoError(t, err)
	evt110 := evt10
	evt110.ThroughSlot = 110
	ctx110 := *evt10.Context
	ctx110.Slot = 110
	ctx110.Bankhash = base58.Encode(bh110[:])
	evt110.Context = &ctx110
	evt110.StatusSnapshot = snap110
	svcRollback.OnFoldCommitted(evt110)
	repRollback := svcRollback.Drain()
	require.NotEmpty(t, repRollback.Errors)
	svcRollback.mu.Lock()
	require.Zero(t, svcRollback.lastFullTrigSlot, "failed full build must roll back lastFullTrigSlot for retry")
	svcRollback.mu.Unlock()
}

func TestSnapshotServiceSIMD0215SeedPruneAndRewindCadence(t *testing.T) {
	// 1. NewSnapshotSeedTemplate derives InitialSnapshotHash from LtHash (manifest or state),
	//    never falling back to Bank.Hash / ManifestParentBankhash.
	ltRaw := make([]byte, 2048)
	ltRaw[0] = 0x5a
	lt := new(lthash.LtHash)
	lt.InitWithHash(ltRaw)
	wantLtChecksum := [32]byte(blake3.Sum256(ltRaw))

	man := &snapshot.SnapshotManifest{
		Bank: &snapshot.DeserializableVersionedBank{
			Slot: 500,
			Hash: [32]byte{0xba, 0xdd},
		},
		AccountsDb: &snapshot.AccountsDbFields{
			Slot: 500,
			BankHashInfo: snapshot.BankHashInfo{
				Hash:         [32]byte{0xde, 0xad},
				SnapshotHash: [32]byte{},
			},
		},
		LtHash: lt,
	}
	seedFromMan := NewSnapshotSeedTemplate(man, nil)
	require.Equal(t, wantLtChecksum, seedFromMan.InitialSnapshotHash)
	require.NotEqual(t, man.Bank.Hash, seedFromMan.InitialSnapshotHash)

	st := &state.MithrilState{
		SnapshotSlot:           500,
		ManifestParentBankhash: base58.Encode(man.Bank.Hash[:]),
		ManifestAcctsLtHash:    base64.StdEncoding.EncodeToString(ltRaw),
	}
	seedFromState := NewSnapshotSeedTemplate(nil, st)
	require.Equal(t, wantLtChecksum, seedFromState.InitialSnapshotHash)

	// When both SnapshotHash and LtHash are absent, InitialSnapshotHash stays zero (never Bank.Hash).
	manNoLt := &snapshot.SnapshotManifest{
		Bank: &snapshot.DeserializableVersionedBank{Slot: 500, Hash: [32]byte{0xaa}},
	}
	seedEmpty := NewSnapshotSeedTemplate(manNoLt, nil)
	require.Equal(t, [32]byte{}, seedEmpty.InitialSnapshotHash)

	// 2. Superseded cumulative incrementals are pruned to defaultKeepIncrPerBase (2) while
	//    IncrBuilt reports cumulative total produced.
	ctx := context.Background()
	srcDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(srcDir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(srcDir)
	require.NoError(t, err)
	db.InitCaches()
	defer db.CloseDb()

	txCache := NewTransactionStatusCache()
	prevSlot := uint64(0)
	revCollector := solana.PublicKey{2}
	zeroComm := uint16(0)
	commitAndMakeEvt := func(slot uint64) FoldCommitEvent {
		var bh [32]byte
		bh[0] = byte(slot % 251)
		var ev [32]byte
		ev[0] = 250
		recent := make([]state.BlockhashEntry, 150)
		for i := range recent {
			var h [32]byte
			h[0] = byte(i + 1)
			recent[i] = state.BlockhashEntry{Blockhash: base58.Encode(h[:]), LamportsPerSignature: 5000}
		}
		_, cerr := db.CommitBatch([]accounts.SlotDelta{{
			Slot: slot, Delta: []*accounts.Account{{Key: solana.PublicKey{byte(slot % 251)}, Lamports: slot + 1, Owner: solana.PublicKey{9}}},
		}}, slot, map[uint64][32]byte{slot: bh}, []byte(`{}`))
		require.NoError(t, cerr)
		require.NoError(t, txCache.CommitBlock(&b.Block{Slot: slot, ParentSlot: prevSlot}))
		txCache.Root(slot)
		prevSlot = slot
		snap, serr := txCache.CaptureSnapshotThrough(slot)
		require.NoError(t, serr)
		txc := slot
		return FoldCommitEvent{
			ThroughSlot: slot,
			Context: &state.ResumeContext{
				Slot: slot, BlockHeight: slot, Epoch: 0,
				Bankhash: base58.Encode(bh[:]), AcctsLtHash: base64.StdEncoding.EncodeToString(ltRaw),
				LamportsPerSignature: 5000, PrevLamportsPerSig: 5000,
				RecentBlockhashes: recent, EvictedBlockhash: base58.Encode(ev[:]), Blockhash: base58.Encode(bh[:]),
				Capitalization: 1000, SlotsPerYear: 78_892_314.984, TransactionCount: &txc,
			},
			EpochStakes: []epochstakes.Snapshot{{
				Epoch: 0, TotalStake: 100,
				Stakes: map[solana.PublicKey]uint64{{1}: 100},
				VoteAccounts: map[solana.PublicKey]*epochstakes.VoteAccount{{1}: {
					Lamports: 10, NodePubkey: solana.PublicKey{2},
					BlockRevenueCollector: &revCollector, InflationRewardsCommissionBps: &zeroComm,
				}},
			}},
			StatusSnapshot: snap,
		}
	}

	incrSeed := NewSnapshotSeedTemplate(nil, nil)
	incrSeed.InitialSlot = 10
	incrSeed.InitialCapitalization = 1000
	incrSeed.InitialSnapshotHash = wantLtChecksum
	outDir := t.TempDir()
	svcIncr := NewSnapshotService(ctx, SnapshotScheduleConfig{
		Enabled:        true,
		OutputDir:      outDir,
		AcctsDb:        db,
		Seed:           incrSeed,
		IncrEveryFolds: 1,
		TimingMode:     SnapshotTimingUnthrottled,
	})
	for _, slot := range []uint64{20, 30, 40, 50} {
		svcIncr.OnFoldCommitted(commitAndMakeEvt(slot))
		require.Eventually(t, func() bool { return !svcIncr.incrInFlight.Load() }, 5*time.Second, time.Millisecond)
	}
	repIncr := svcIncr.Drain()
	require.Empty(t, repIncr.Errors)
	require.Equal(t, 4, repIncr.IncrBuilt, "IncrBuilt must reflect cumulative count produced")
	require.Len(t, repIncr.Archives, defaultKeepIncrPerBase, "older cumulative incrementals must be pruned")
	require.Equal(t, uint64(40), repIncr.Archives[0].Slot)
	require.Equal(t, uint64(50), repIncr.Archives[1].Slot)
	entries, err := os.ReadDir(outDir)
	require.NoError(t, err)
	require.Len(t, entries, defaultKeepIncrPerBase)

	// 3. RestartAfterRewind discards rewound baseFullSlot and resets lastFullTrigSlot to surviving
	//    full archive slot (or 0), not newThrough, so full generation does not stall an entire interval.
	fullOutDir := t.TempDir()
	svcFull := NewSnapshotService(ctx, SnapshotScheduleConfig{
		Enabled:           true,
		OutputDir:         fullOutDir,
		AcctsDb:           db,
		Seed:              incrSeed,
		FullIntervalSlots: 100,
		KeepFull:          1,
		TimingMode:        SnapshotTimingUnthrottled,
	})
	svcFull.OnFoldCommitted(commitAndMakeEvt(120))
	require.Eventually(t, func() bool { return !svcFull.fullInFlight.Load() }, 5*time.Second, time.Millisecond)
	svcFull.AbortForRewind()
	_, err = db.RewindToBatchBoundaryAndPersist(50, func(accountsdb.RewindResult) error { return nil })
	require.NoError(t, err)
	svcFull.RestartAfterRewind(50)
	svcFull.mu.Lock()
	require.False(t, svcFull.hasBaseFull)
	require.Zero(t, svcFull.lastFullTrigSlot, "must reset to 0 rather than newThrough=50 when no full archive survives")
	svcFull.mu.Unlock()
	repFull := svcFull.Drain()
	require.Equal(t, 1, repFull.FullBuilt)

	// 4. Expected context cancellation during executeJob still rolls back trigger watermark.
	cancelCtx, cancelFn := context.WithCancel(context.Background())
	svcCancel := NewSnapshotService(cancelCtx, SnapshotScheduleConfig{
		Enabled:           true,
		OutputDir:         t.TempDir(),
		AcctsDb:           db,
		Seed:              incrSeed,
		FullIntervalSlots: 100,
		TimingMode:        SnapshotTimingUnthrottled,
	})
	svcCancel.mu.Lock()
	svcCancel.lastFullTrigSlot = 200
	svcCancel.mu.Unlock()
	cancelFn()
	svcCancel.executeJob(queuedSnapshotJob{
		isIncr:       false,
		event:        FoldCommitEvent{ThroughSlot: 200},
		boundary:     &accountsdb.SnapshotBoundary{ThroughSlot: 200},
		prevTrigSlot: 10,
	})
	svcCancel.mu.Lock()
	require.Equal(t, uint64(10), svcCancel.lastFullTrigSlot, "canceled executeJob must roll back lastFullTrigSlot")
	svcCancel.mu.Unlock()
	_ = svcCancel.Drain()
}
