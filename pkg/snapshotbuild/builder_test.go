package snapshotbuild

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/base58"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/snapshot"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/gagliardetto/solana-go"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

type fakeStatuses struct{ slot uint64 }

func (f fakeStatuses) deltas() []txstatus.SnapshotSlotDelta {
	return []txstatus.SnapshotSlotDelta{{IsRoot: true}, {Slot: f.slot, IsRoot: true}}
}
func (f fakeStatuses) Size() int64 { return txstatus.AgaveSnapshotSize(f.deltas()) }
func (f fakeStatuses) WriteStatusCache(w io.Writer) error {
	return txstatus.WriteAgaveSnapshot(w, f.deltas())
}

func hashOf(slot uint64, tag byte) [32]byte {
	var h [32]byte
	binary.LittleEndian.PutUint64(h[:], slot)
	h[31] = tag
	return h
}

func bankAt(slot uint64) Bank {
	hash := func(slot uint64, tag byte) string { h := hashOf(slot, tag); return base58.Encode(h[:]) }
	count := slot * 3
	ctx := &state.ResumeContext{
		Slot: slot, Bankhash: hash(slot, 1), BlockHeight: slot - 5, AcctsLtHash: base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{byte(slot)}, 2048)),
		LamportsPerSignature: 5000, NumSignatures: 7, Capitalization: slot * 1000, SlotsPerYear: 1e6, TransactionCount: &count,
		SlotHashes: []state.SlotHashEntry{{Slot: slot - 1, Hash: hash(slot-1, 1)}}, EvictedBlockhash: hash(slot-150, 2),
	}
	for i := range uint64(150) {
		ctx.RecentBlockhashes = append(ctx.RecentBlockhashes, state.BlockhashEntry{Blockhash: hash(slot-i, 2), LamportsPerSignature: 5000})
	}
	vote, node, commission := solana.PublicKey{1}, solana.PublicKey{2}, uint16(300)
	return Bank{Context: ctx, Statuses: fakeStatuses{slot}, EpochStakes: []epochstakes.Snapshot{{
		Epoch: 1, TotalStake: 9, Stakes: map[solana.PublicKey]uint64{vote: 9},
		VoteAccounts: map[solana.PublicKey]*epochstakes.VoteAccount{vote: {NodePubkey: node, BlockRevenueCollector: &node, InflationRewardsCommissionBps: &commission}},
	}}}
}

func testChain() Chain {
	return Chain{EpochSchedule: sealevel.SysvarEpochSchedule{SlotsPerEpoch: 512, LeaderScheduleSlotOffset: 512}, FeeRate: sealevel.FeeRateGovernor{TargetLamportsPerSignature: 10000}}
}

func newStore(t *testing.T) (*accountsdb.AccountsDb, string) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
	for _, name := range []string{"largest_file_id", "bootstrap_high_file_id"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), make([]byte, 8), 0o644))
	}
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	return db, dir
}

// chainSim folds random account changes and remembers the state at each fold.
type chainSim struct {
	t      *testing.T
	rng    *rand.Rand
	db     *accountsdb.AccountsDb
	slot   uint64
	latest map[solana.PublicKey]*accounts.Account
	at     map[uint64]map[solana.PublicKey]*accounts.Account
}

func (c *chainSim) fold(changes int) {
	from := c.slot
	c.slot += 8
	var deltas []accounts.SlotDelta
	for slot := from + 1; slot <= c.slot; slot++ {
		var delta []*accounts.Account
		for range changes {
			key := solana.PublicKey{byte(c.rng.Intn(4)), byte(c.rng.Intn(100)), 7}
			a := &accounts.Account{Key: key, Lamports: uint64(c.rng.Intn(5)), Owner: [32]byte{9}, Slot: slot}
			if a.Lamports > 0 { // zero closes the account
				n := c.rng.Intn(300)
				if c.rng.Intn(60) == 0 {
					n = 200_000 + c.rng.Intn(2_000_000)
				}
				a.Data = make([]byte, n)
				c.rng.Read(a.Data)
			}
			delta = append(delta, a)
			c.latest[key] = a
		}
		deltas = append(deltas, accounts.SlotDelta{Slot: slot, Delta: delta})
	}
	_, err := c.db.CommitBatch(deltas, c.slot, map[uint64][32]byte{c.slot: hashOf(c.slot, 1)}, nil)
	require.NoError(c.t, err)
	c.at[c.slot] = maps.Clone(c.latest)
}

func waitIdle(t *testing.T, b *Builder) {
	b.mu.Lock()
	done := b.done
	b.mu.Unlock()
	if done != nil {
		select {
		case <-done:
		case <-time.After(time.Minute):
			t.Fatal("build did not finish")
		}
	}
}

// read checks archives the way a restore reads them: the newest slot wins.
func (c *chainSim) read(dir string, names []string, slot uint64) {
	c.t.Helper()
	type version struct {
		slot, lamports uint64
		data           []byte
	}
	got := map[solana.PublicKey]version{}
	ids := map[uint64]bool{}
	for _, name := range names {
		f, err := os.Open(filepath.Join(dir, name))
		require.NoError(c.t, err)
		dec, err := zstd.NewReader(f)
		require.NoError(c.t, err)
		for tr := tar.NewReader(dec); ; {
			h, err := tr.Next()
			if err == io.EOF {
				break
			}
			require.NoError(c.t, err)
			var fileSlot, id uint64
			if n, _ := fmt.Sscanf(h.Name, "accounts/%d.%d", &fileSlot, &id); n != 2 {
				continue
			}
			require.LessOrEqual(c.t, fileSlot, slot)
			require.False(c.t, ids[id], "file ID %d is used twice", id)
			ids[id] = true
			data, err := io.ReadAll(tr)
			require.NoError(c.t, err)
			keys, entries, _, err := accountsdb.BuildIndexEntriesFromAppendVecs(data, uint64(len(data)), fileSlot, id)
			require.NoError(c.t, err)
			for i, key := range keys {
				if old, ok := got[key]; ok && old.slot > fileSlot {
					continue
				}
				header := data[entries[i].Offset:]
				start := entries[i].Offset + accountsdb.AccountHeaderSize
				got[key] = version{fileSlot, binary.LittleEndian.Uint64(header[48:]), data[start : start+binary.LittleEndian.Uint64(header[8:])]}
			}
		}
		dec.Close()
		f.Close()
	}
	want := c.at[slot]
	require.Len(c.t, got, len(want))
	for key, a := range want {
		require.Equal(c.t, a.Lamports, got[key].lamports)
		require.True(c.t, bytes.Equal(a.Data, got[key].data), "account %s at slot %d", key, slot)
	}
}

// restore builds a new store from archives and checks every account.
func (c *chainSim) restore(dir, fullName, incrementalName string, slot uint64) {
	c.t.Helper()
	if incrementalName != "" {
		incrementalName = filepath.Join(dir, incrementalName)
	}
	db, manifest, err := snapshot.BuildAccountsDbPaths(context.Background(), filepath.Join(dir, fullName), incrementalName, []string{c.t.TempDir()}, nil)
	require.NoError(c.t, err)
	defer db.CloseDb()
	db.InitCaches()
	require.Equal(c.t, slot, manifest.Bank.Slot)
	want := c.at[slot]
	for i := range 4 {
		for j := range 100 {
			key := solana.PublicKey{byte(i), byte(j), 7}
			got, err := db.GetAccount(slot, key)
			if want[key] == nil {
				require.ErrorIs(c.t, err, accountsdb.ErrNoAccount)
				continue
			}
			require.NoError(c.t, err)
			require.Equal(c.t, want[key].Lamports, got.Lamports)
			if got.Lamports == 0 {
				continue // closed: the record is there so that no older version comes back
			}
			require.True(c.t, bytes.Equal(want[key].Data, got.Data))
			require.Equal(c.t, want[key].Owner, got.Owner)
		}
	}

	var st state.MithrilState
	snapshot.PopulateManifestSeed(&st, manifest)
	ctx := bankAt(slot).Context
	require.Equal(c.t, ctx.Bankhash, st.ManifestParentBankhash)
	require.Equal(c.t, ctx.AcctsLtHash, st.ManifestAcctsLtHash)
	require.Equal(c.t, ctx.RecentBlockhashes, st.ManifestRecentBlockhashes)
	require.Equal(c.t, ctx.EvictedBlockhash, st.ManifestEvictedBlockhash)
	require.Equal(c.t, ctx.BlockHeight, st.ManifestBlockHeight)
	require.Equal(c.t, ctx.Capitalization, st.ManifestCapitalization)
	require.Equal(c.t, *ctx.TransactionCount, st.ManifestTransactionCount)
	require.Len(c.t, st.ManifestEpochStakes, 1)
}

// Random folds, closed accounts, compaction, a fork rewind and a restart, with
// every archive restored and compared with the state it should hold.
func TestSnapshotsRestoreTheStateAtTheirSlot(t *testing.T) {
	old := snapshot.SnapshotIndexShards
	t.Cleanup(func() { snapshot.SnapshotIndexShards = old })
	snapshot.SnapshotIndexShards = 4 // each one is a file that a restore syncs
	seeds := []int64{1, 2, 3}
	if testing.Short() {
		seeds = seeds[:1]
	}
	for _, seed := range seeds {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			testRestoreAtSlot(t, seed)
		})
	}
}

func testRestoreAtSlot(t *testing.T, seed int64) {
	db, storeDir := newStore(t)
	c := &chainSim{t: t, rng: rand.New(rand.NewSource(seed)), db: db, slot: 200, latest: map[solana.PublicKey]*accounts.Account{}, at: map[uint64]map[solana.PublicKey]*accounts.Account{}}
	dir := filepath.Join(t.TempDir(), "built")
	cfg := Config{Dir: dir, FullInterval: 160, IncrementalInterval: 24, KeepFull: 3}
	b, err := Open(db, cfg, testChain(), c.slot)
	require.NoError(t, err)

	restored := map[string]bool{}
	checked, restores := 0, 0
	check := func() {
		waitIdle(t, b)
		list, err := List(dir)
		require.NoError(t, err)
		for _, a := range list {
			if restored[a.Name] {
				continue
			}
			restored[a.Name] = true
			checked++
			names := []string{a.Name}
			if a.Incremental() {
				i := slices.IndexFunc(list, func(f Archive) bool { return !f.Incremental() && f.Slot == a.Base })
				names = []string{list[i].Name, a.Name}
			}
			c.read(dir, names, a.Slot)
			if checked%8 == 2 {
				restores++
				c.restore(dir, names[0], strings.Join(names[1:], ""), a.Slot)
			}
		}
	}
	for step := range 60 {
		c.fold(6)
		if bank := bankAt(c.slot); b.Due(bank.Context) {
			b.Start(bank)
			// Files change under a running build unless they are held.
			c.db.CompactOnce(accountsdb.CompactionConfig{RewindHorizonBatches: 3, MinDeadFraction: 0.05})
		}
		if step%2 == 0 {
			_, err := c.db.CompactOnce(accountsdb.CompactionConfig{RewindHorizonBatches: 3, MinDeadFraction: 0.05})
			require.NoError(t, err)
		}
		if step%7 == 6 {
			check()
		}
		switch step {
		case 25, 41: // another fork wins below the last fold
			back := c.slot - 16
			require.NoError(t, b.Rewind(func() (uint64, error) {
				res, err := c.db.RewindToBatchBoundary(back)
				return res.NewThrough, err
			}))
			c.slot, c.latest = back, maps.Clone(c.at[back])
			list, err := List(dir)
			require.NoError(t, err)
			for _, a := range list {
				require.LessOrEqual(t, a.Slot, back)
			}
			for name := range restored {
				if a, _ := ParseName(name); a.Slot > back {
					delete(restored, name) // the same name can come back with other contents
				}
			}
		case 33: // restart
			b.Close()
			c.db.CloseDb()
			c.db, err = accountsdb.OpenDb(storeDir)
			require.NoError(t, err)
			c.db.InitCaches()
			_, err = c.db.RecoverFoldState()
			require.NoError(t, err)
			b, err = Open(c.db, cfg, testChain(), c.slot)
			require.NoError(t, err)
			require.NotNil(t, b.base, "incremental snapshots continue after a restart")
		}
	}
	check()
	list, err := List(dir)
	require.NoError(t, err)
	// The number varies: a snapshot that is due while another one is still being
	// written is made at a later fold.
	require.GreaterOrEqual(t, checked, 10)
	require.GreaterOrEqual(t, restores, 2)
	require.LessOrEqual(t, len(list), 3+4)
	b.Close()
	c.db.CloseDb()
}

func TestWorkWaitsForReplay(t *testing.T) {
	b := &Builder{db: &accountsdb.AccountsDb{}, opened: time.Now()}
	b.SetReplaying(true)
	require.Equal(t, minIdle, b.busy())
	b.SetReplaying(false)
	require.Positive(t, b.busy(), "the gap between two blocks is not idle time")
	time.Sleep(minIdle)
	require.Zero(t, b.busy())

	// Every piece of a large write looks at replay first.
	var looks int
	p := &pacer{ctx: context.Background(), rate: newLimiter(0, 0), busy: func() time.Duration { looks++; return 0 }}
	var out bytes.Buffer
	w := &pacedWriter{w: &out, pacer: p}
	data := make([]byte, 5*pieceBytes/2)
	rand.New(rand.NewSource(1)).Read(data)
	for _, part := range [][]byte{data[:10], data[10:pieceBytes], data[pieceBytes:]} {
		n, err := w.Write(part)
		require.NoError(t, err)
		require.Equal(t, len(part), n)
	}
	require.Equal(t, 3, looks)
	require.True(t, bytes.Equal(data, out.Bytes()))
	require.Zero(t, p.waited)

	// A node that never stops executing still gets there.
	p.busy = func() time.Duration { return minIdle }
	start := time.Now()
	require.NoError(t, p.wait(1))
	require.GreaterOrEqual(t, time.Since(start), maxReplayWait)
	require.GreaterOrEqual(t, p.waited, maxReplayWait)

	// Shutdown does not wait for replay.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p.ctx = ctx
	_, err := w.Write(data)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, p.wait(1), context.Canceled)
}

func TestNothingRunsWhenOff(t *testing.T) {
	var off *Builder
	require.False(t, off.Due(bankAt(500).Context))
	off.SetReplaying(true)
	off.Close()
	called := false
	require.NoError(t, off.Rewind(func() (uint64, error) { called = true; return 0, nil }))
	require.True(t, called)
	require.Zero(t, testing.AllocsPerRun(100, func() { off.Due(nil); off.SetReplaying(false) }))

	require.ErrorContains(t, (&Config{IncrementalInterval: 100}).Validate(), "need full snapshots")
	require.ErrorContains(t, (&Config{FullInterval: 100, IncrementalInterval: 100}).Validate(), "shorter")
	require.NoError(t, (&Config{FullInterval: 100}).Validate())
}

func TestFullOnlyDoesNotHoldFolds(t *testing.T) {
	db, _ := newStore(t)
	defer db.CloseDb()
	c := &chainSim{t: t, rng: rand.New(rand.NewSource(1)), db: db, slot: 200, latest: map[solana.PublicKey]*accounts.Account{}, at: map[uint64]map[solana.PublicKey]*accounts.Account{}}
	b, err := Open(db, Config{Dir: t.TempDir(), FullInterval: 16}, testChain(), 200)
	require.NoError(t, err)
	defer b.Close()
	for range 6 {
		c.fold(3)
		if bank := bankAt(c.slot); b.Due(bank.Context) {
			b.Start(bank)
			waitIdle(t, b)
			_, err := db.SnapshotFolds(c.slot, 1, c.slot)
			require.ErrorContains(t, err, "not held")
		}
	}
	list, err := List(b.Dir())
	require.NoError(t, err)
	require.Len(t, list, 1, "only the newest full snapshot is kept by default")
	require.Equal(t, uint64(240), list[0].Slot)

	young := bankAt(500).Context
	young.EvictedBlockhash = base58.Encode(make([]byte, 32))
	require.False(t, b.Due(young), "restore cannot use a chain shorter than 151 blocks")
}

// A build that cannot finish must leave no file, no hold and no lasting harm.
func TestFailedBuildCleansUp(t *testing.T) {
	db, _ := newStore(t)
	defer db.CloseDb()
	c := &chainSim{t: t, rng: rand.New(rand.NewSource(1)), db: db, slot: 200, latest: map[solana.PublicKey]*accounts.Account{}, at: map[uint64]map[solana.PublicKey]*accounts.Account{}}
	dir := t.TempDir()
	b, err := Open(db, Config{Dir: dir, FullInterval: 16, IncrementalInterval: 8, MinFreeBytes: 1 << 62}, testChain(), 200)
	require.NoError(t, err)
	defer b.Close()
	c.fold(3)
	b.Start(bankAt(c.slot))
	waitIdle(t, b)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
	_, _, err = db.SnapshotFiles(c.slot)
	require.ErrorContains(t, err, "not held")
	require.False(t, b.Due(bankAt(c.slot+8).Context), "there is no full snapshot to build on, and the next one is an interval away")
	b.cfg.MinFreeBytes = 0
	c.fold(3)
	c.fold(3)
	require.True(t, b.Due(bankAt(c.slot).Context))
	b.Start(bankAt(c.slot))
	waitIdle(t, b)
	require.NotNil(t, b.base)
}
