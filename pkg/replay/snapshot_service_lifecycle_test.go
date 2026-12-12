package replay

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/snapshot"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/gagliardetto/solana-go"
	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"
)

func TestSnapshotServiceDeltaBaseWaitsForFull(t *testing.T) {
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
	revCollector := solana.PublicKey{2}
	zeroComm := uint16(0)
	seed := NewSnapshotSeedTemplate(nil, nil)
	seed.InitialSlot = 100
	seed.InitialCapitalization = 1000
	seed.InitialBaseIsDelta = true
	outDir := t.TempDir()

	svc := NewSnapshotService(ctx, SnapshotScheduleConfig{
		Enabled:           true,
		OutputDir:         outDir,
		AcctsDb:           db,
		Seed:              seed,
		FullIntervalSlots: 200,
		IncrIntervalSlots: 40,
		TimingMode:        SnapshotTimingUnthrottled,
	})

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

	// Fold 150 (>=100+40 incr cadence, <100+200 full cadence) must skip incr because startup base was a delta.
	emitFold(150)
	emitFold(300)
	require.Eventually(t, func() bool {
		svc.mu.Lock()
		base := svc.baseFullSlot
		svc.mu.Unlock()
		return base == 300
	}, 10*time.Second, 20*time.Millisecond, "full snapshot at 300 must establish new base")

	// Fold 350 (>=300+40) must now build an incremental anchored on full slot 300.
	emitFold(350)
	rep := svc.Drain()
	require.Empty(t, rep.Errors)
	require.Equal(t, 1, rep.FullBuilt)
	require.Equal(t, 1, rep.IncrBuilt)
	require.Len(t, rep.Archives, 2)
	require.Equal(t, uint64(300), rep.Archives[0].Slot)
	require.Equal(t, uint64(350), rep.Archives[1].Slot)
	require.Equal(t, uint64(300), rep.Archives[1].BaseSlot)
	require.True(t, strings.Contains(filepath.Base(rep.Archives[1].Path), "incremental-snapshot-300-350-"))

	// Resuming from state without an explicit full manifest must also mark InitialBaseIsDelta=true.
	resumedSeed := NewSnapshotSeedTemplate(nil, &state.MithrilState{SnapshotSlot: 42})
	require.Equal(t, uint64(42), resumedSeed.InitialSlot)
	require.True(t, resumedSeed.InitialBaseIsDelta)
}

func TestSnapshotServiceDeltaBaseIncrOnlySkips(t *testing.T) {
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
	seed.InitialSlot = 100
	seed.InitialCapitalization = 1000
	seed.InitialBaseIsDelta = true

	// Incr-only schedule (no FullEveryFolds/FullIntervalSlots) MUST still suppress incremental
	// export when starting from a delta snapshot so no orphaned chain is emitted.
	svc := NewSnapshotService(ctx, SnapshotScheduleConfig{
		Enabled:        true,
		OutputDir:      t.TempDir(),
		AcctsDb:        db,
		Seed:           seed,
		IncrEveryFolds: 1,
		TimingMode:     SnapshotTimingUnthrottled,
	})
	svc.OnFoldCommitted(FoldCommitEvent{
		ThroughSlot: 120,
		Context:     &state.ResumeContext{Slot: 120},
	})
	rep := svc.Drain()
	require.Empty(t, rep.Errors)
	require.Zero(t, rep.IncrBuilt)
	require.Empty(t, rep.Archives)
}

func TestSnapshotServiceConcurrentOnFoldAndDrain(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(srcDir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(srcDir)
	require.NoError(t, err)
	db.InitCaches()
	defer db.CloseDb()

	svc := NewSnapshotService(ctx, SnapshotScheduleConfig{
		Enabled:           true,
		OutputDir:         t.TempDir(),
		AcctsDb:           db,
		Seed:              NewSnapshotSeedTemplate(nil, nil),
		FullIntervalSlots: 100000,
		IncrIntervalSlots: 100000,
		TimingMode:        SnapshotTimingUnthrottled,
	})

	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				slot := uint64(id*100 + i + 1)
				svc.OnFoldCommitted(FoldCommitEvent{
					ThroughSlot: slot,
					Context:     &state.ResumeContext{Slot: slot},
				})
			}
		}(g)
	}
	drainDone := make(chan SnapshotServiceReport, 1)
	go func() {
		drainDone <- svc.Drain()
	}()
	wg.Wait()
	rep := <-drainDone
	require.Empty(t, rep.Errors)
}

func TestSnapshotServiceResumedAccountsDbAndRewindSafety(t *testing.T) {
	// Manifest says slot 10 (!IsDelta), but MithrilState says AccountsDB folded to LastRootedSlot=500.
	resumed := NewSnapshotSeedTemplate(nil, &state.MithrilState{SnapshotSlot: 10, LastRootedSlot: 500})
	require.Equal(t, uint64(500), resumed.InitialSlot)
	require.True(t, resumed.InitialBaseIsDelta)

	srcDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(srcDir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(srcDir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(srcDir)
	require.NoError(t, err)
	db.InitCaches()
	defer db.CloseDb()

	commitEmpty := func(slot uint64) {
		var bh [32]byte
		bh[0] = byte(slot)
		_, cerr := db.CommitBatch([]accounts.SlotDelta{{
			Slot:  slot,
			Delta: []*accounts.Account{{Key: solana.PublicKey{byte(slot)}, Lamports: slot, Owner: solana.PublicKey{9}}},
		}}, slot, map[uint64][32]byte{slot: bh}, []byte(`{}`))
		require.NoError(t, cerr)
	}
	commitEmpty(10)
	commitEmpty(20)

	// Holding an active full pin on slot 20 must cause rewind below slot 20 to refuse rather than delete pinned segments.
	b, err := db.PinFullSnapshotFiles(20)
	require.NoError(t, err)
	noopPersist := func(accountsdb.RewindResult) error { return nil }
	_, rerr := db.RewindToBatchBoundaryAndPersist(10, noopPersist)
	require.ErrorContains(t, rerr, "pinned")
	b.Release()

	// After AbortForRewind + RestartAfterRewind(10), stale base > 10 resets safely and worker restart works.
	svc := NewSnapshotService(context.Background(), SnapshotScheduleConfig{
		Enabled:           true,
		OutputDir:         t.TempDir(),
		AcctsDb:           db,
		Seed:              NewSnapshotSeedTemplate(nil, nil),
		FullIntervalSlots: 1000,
		IncrIntervalSlots: 100,
		TimingMode:        SnapshotTimingUnthrottled,
	})
	svc.mu.Lock()
	svc.baseFullSlot = 20
	svc.lastFullTrigSlot = 20
	svc.lastIncrTrigSlot = 20
	svc.mu.Unlock()

	svc.AbortForRewind()
	_, rerr = db.RewindToBatchBoundaryAndPersist(10, noopPersist)
	require.NoError(t, rerr)
	svc.RestartAfterRewind(10)
	svc.mu.Lock()
	require.Zero(t, svc.baseFullSlot)
	require.Equal(t, uint64(10), svc.lastFullTrigSlot)
	require.Equal(t, uint64(10), svc.lastIncrTrigSlot)
	svc.mu.Unlock()
	rep := svc.Drain()
	require.Empty(t, rep.Errors)
}

func TestToAgaveSlotDeltasGenesisRoot0(t *testing.T) {
	snap := &transactionStatusSnapshot{
		nodes:               []*transactionStatusNode{{slot: 5}},
		coverageFromGenesis: true,
	}
	deltas := snap.ToAgaveSlotDeltas()
	require.Len(t, deltas, 2)
	require.Equal(t, uint64(0), deltas[0].Slot)
	require.Equal(t, uint64(5), deltas[1].Slot)

	restored, err := NewTransactionStatusCacheFromAgaveSnapshot(deltas, 5)
	require.NoError(t, err)
	require.NotNil(t, restored)
}

func TestNewSnapshotSeedTemplateMainnetIsDeltaAndIncrBoot(t *testing.T) {
	// Mainnet full snapshot with Bank.IsDelta=true and no persistence struct is a valid full base.
	fullMainnet := &snapshot.SnapshotManifest{
		Bank: &snapshot.DeserializableVersionedBank{
			Slot:    472586129,
			IsDelta: true,
		},
	}
	seedFull := NewSnapshotSeedTemplate(fullMainnet, &state.MithrilState{SnapshotSlot: 472586129})
	require.False(t, seedFull.InitialBaseIsDelta)

	// Manifest carrying BankIncrementalSnapshotPersistence indicates a delta base.
	incrMan := &snapshot.SnapshotManifest{
		Bank: &snapshot.DeserializableVersionedBank{Slot: 472665985, IsDelta: true},
		BankIncrementalSnapshotPersistence: &snapshot.BankIncrementalSnapshotPersistence{
			FullSlot: 472586129,
		},
	}
	seedPersisted := NewSnapshotSeedTemplate(incrMan, nil)
	require.True(t, seedPersisted.InitialBaseIsDelta)

	// Booting from full + incremental recorded in MithrilState.IncrSnapshot also marks base as delta.
	seedIncrBoot := NewSnapshotSeedTemplate(fullMainnet, &state.MithrilState{
		SnapshotSlot: 472665985,
		IncrSnapshot: &state.SnapshotInfo{Path: "/tmp/incremental.tar.zst", Slot: 472665985},
	})
	require.True(t, seedIncrBoot.InitialBaseIsDelta)

	// Manifest populated with runtime incremental bootstrap provenance (even with nil persistence)
	// also marks base as delta before state file is written/reloaded.
	runtimeIncrMan := &snapshot.SnapshotManifest{
		Bank:                     &snapshot.DeserializableVersionedBank{Slot: 472665985, IsDelta: true},
		BootstrapFullSlot:        472586129,
		BootstrapIncrementalPath: "/tmp/incremental-472586129-472665985.tar.zst",
	}
	seedRuntime := NewSnapshotSeedTemplate(runtimeIncrMan, nil)
	require.True(t, seedRuntime.InitialBaseIsDelta)
}
