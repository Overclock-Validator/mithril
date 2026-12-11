package replay

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/snapshot"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/gagliardetto/solana-go"
	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"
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
	seed.InitialSlot = 1
	seed.InitialCapitalization = 500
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
				Epoch:        0,
				TotalStake:   100,
				Stakes:       map[solana.PublicKey]uint64{{1}: 100},
				VoteAccounts: map[solana.PublicKey]*epochstakes.VoteAccount{{1}: {Lamports: 10, NodePubkey: solana.PublicKey{2}}},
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
	// by using Drain or short poll; re-test both via a second service call.
	rep := svc.Drain()
	require.Empty(t, rep.Errors)
	require.Equal(t, 1, rep.FullBuilt)

	// Re-open with incr using base slot 10 emitted from full fold #1.
	seed.InitialSlot = 10
	seed.InitialBankhash = [32]byte{10}
	svc2 := NewSnapshotService(ctx, SnapshotScheduleConfig{
		Enabled:        true,
		OutputDir:      outDir,
		AcctsDb:        db,
		Seed:           seed,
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

	// Verify built full (slot 10) + built incremental (10 -> 20) restore cleanly via pkg/snapshot!
	dstDir := t.TempDir()
	restoredDb, man, err := snapshot.BuildAccountsDbPaths(ctx, rep.Archives[0].Path, rep2.Archives[0].Path, []string{dstDir}, nil)
	require.NoError(t, err)
	defer restoredDb.CloseDb()
	restoredDb.InitCaches()
	require.Equal(t, uint64(20), man.Bank.Slot)
	a1, err := restoredDb.GetAccount(20, solana.PublicKey{1})
	require.NoError(t, err)
	require.Equal(t, uint64(111), a1.Lamports)
	a2, err := restoredDb.GetAccount(20, solana.PublicKey{2})
	require.NoError(t, err)
	require.Equal(t, uint64(222), a2.Lamports)
	_ = txstatus.SnapshotSeedFileName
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
				Stakes:       map[solana.PublicKey]uint64{{1}: 100},
				VoteAccounts: map[solana.PublicKey]*epochstakes.VoteAccount{{1}: {Lamports: 10, NodePubkey: solana.PublicKey{2}}},
			}},
			StatusSnapshot: snap,
		})
	}

	// Simulate 8 folds of 125 slots plus an extra FoldMaxBytes early fold at +70 slots.
	for _, s := range []uint64{225, 350, 420, 475, 600, 725, 850, 975, 1100, 1225, 2100} {
		emitFold(s)
	}
	rep := svc.Drain()
	require.Empty(t, rep.Errors)
	require.Equal(t, 2, rep.IncrBuilt, "must trigger on 1100 (>=100+1000) and 2100 (>=1100+1000) despite extra FoldMaxBytes fold")
	require.Equal(t, uint64(1100), rep.Archives[0].Slot)
	require.Equal(t, uint64(2100), rep.Archives[1].Slot)
}
