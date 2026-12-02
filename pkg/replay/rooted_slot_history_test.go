package replay

import (
	"encoding/base64"
	"encoding/binary"
	"math"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func rootedHistoryBank(t testing.TB, slot uint64, made ...uint64) (*sealevel.BankSysvars, *state.ResumeContext) {
	t.Helper()
	// Encode the protocol account directly so the observer's offsets and range
	// checks are not merely compared with the same production helper.
	raw := make([]byte, 1+8+rootedHistoryBitmapBytes+16)
	raw[0] = 1
	binary.LittleEndian.PutUint64(raw[1:9], RootedSlotHistoryCapacity/64)
	binary.LittleEndian.PutUint64(raw[len(raw)-16:len(raw)-8], RootedSlotHistoryCapacity)
	binary.LittleEndian.PutUint64(raw[len(raw)-8:], slot+1)
	for _, s := range made {
		raw[9+(s%RootedSlotHistoryCapacity)/8] |= 1 << (s % 8)
	}
	bank, err := sealevel.NewBankSysvars(slot, &accounts.Account{Key: sealevel.SysvarSlotHistoryAddr, Lamports: 1, Data: raw})
	require.NoError(t, err)
	return bank, &state.ResumeContext{Slot: slot, Bankhash: solana.Hash(testHash(1)).String()}
}

func TestRootedSlotHistoryEpochGeometry(t *testing.T) {
	normal := sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32}
	warmup := sealevel.SysvarEpochSchedule{SlotsPerEpoch: 128, Warmup: true, FirstNormalEpoch: 2, FirstNormalSlot: 96}
	for _, tc := range []struct {
		name     string
		slot     uint64
		schedule *sealevel.SysvarEpochSchedule
		want     RootedHistoryEpoch
	}{
		{"missing", 20, nil, RootedHistoryEpoch{}},
		{"first", 32, &normal, RootedHistoryEpoch{true, 1, 32, 32}},
		{"last", 63, &normal, RootedHistoryEpoch{true, 1, 32, 32}},
		{"warmup first", 0, &warmup, RootedHistoryEpoch{true, 0, 0, 32}},
		{"warmup last", 31, &warmup, RootedHistoryEpoch{true, 0, 0, 32}},
		{"warmup next", 32, &warmup, RootedHistoryEpoch{true, 1, 32, 64}},
		{"warmup normal boundary", 96, &warmup, RootedHistoryEpoch{true, 2, 96, 128}},
		{"retained prefix expired", RootedSlotHistoryCapacity + 20, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 2 * RootedSlotHistoryCapacity}, RootedHistoryEpoch{true, 0, 0, 2 * RootedSlotHistoryCapacity}},
		{"zero divisor", 20, &sealevel.SysvarEpochSchedule{}, RootedHistoryEpoch{}},
		{"invalid warmup", 20, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 128, Warmup: true, FirstNormalEpoch: 2}, RootedHistoryEpoch{}},
		{"invalid nonwarmup", 20, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32, FirstNormalEpoch: 1}, RootedHistoryEpoch{}},
		{"overflowing end", math.MaxUint64 - 1, &normal, RootedHistoryEpoch{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bank, ctx := rootedHistoryBank(t, tc.slot, tc.slot)
			if tc.schedule != nil {
				var err error
				bank, err = bank.WithAccounts(&accounts.Account{Key: sealevel.SysvarEpochScheduleAddr, Lamports: 1,
					Data: marshalEpochScheduleForParentLoader(t, *tc.schedule)})
				require.NoError(t, err)
			}
			h := captureRootedSlotHistory(tc.slot, ctx, bank, time.Now())
			require.True(t, h.valid(), "bad epoch geometry must not erase valid slot history")
			require.Equal(t, tc.want, h.Epoch)
		})
	}
}

func TestRootedSlotHistoryProtocolRangeAndWrap(t *testing.T) {
	at := time.Unix(100, 123)
	for _, slot := range []uint64{0, 20, RootedSlotHistoryCapacity - 1, RootedSlotHistoryCapacity,
		RootedSlotHistoryCapacity + 19, 3*RootedSlotHistoryCapacity + 3, math.MaxUint64 - 1} {
		bank, ctx := rootedHistoryBank(t, slot, slot)
		h := captureRootedSlotHistory(slot, ctx, bank, at)
		require.Equal(t, slot, h.BankSlot)
		require.Equal(t, at, h.ObservedAt)
		require.Equal(t, slot+1, h.NextSlot)
		oldest := uint64(0)
		if slot+1 > RootedSlotHistoryCapacity {
			oldest = slot + 1 - RootedSlotHistoryCapacity
		}
		require.Equal(t, oldest, h.OldestSlot)
		for _, s := range []uint64{0, oldest, slot, slot + 1, math.MaxUint64} {
			produced, known := h.Check(s)
			require.Equal(t, s >= oldest && s <= slot, known)
			if known {
				require.Equal(t, s == slot, produced)
			}
		}
		if oldest > 0 {
			_, known := h.Check(oldest - 1)
			require.False(t, known)
		}
		encoded, ok := h.BitmapBase64()
		require.True(t, ok)
		require.Len(t, encoded, base64.StdEncoding.EncodedLen(rootedHistoryBitmapBytes))
		decoded, err := base64.StdEncoding.DecodeString(encoded)
		require.NoError(t, err)
		require.Len(t, decoded, rootedHistoryBitmapBytes)
		decoded[(slot%RootedSlotHistoryCapacity)/8] = 0
		produced, known := h.Check(slot)
		require.True(t, produced && known, "encoded copies must not mutate the source")
	}
	bank, ctx := rootedHistoryBank(t, 20, 0, 2, 20)
	h := captureRootedSlotHistory(20, ctx, bank, at)
	for s := uint64(0); s <= 20; s++ {
		produced, known := h.Check(s)
		require.True(t, known)
		require.Equal(t, s == 0 || s == 2 || s == 20, produced)
	}
	var absent RootedSlotHistory
	_, known := absent.Check(0)
	require.False(t, known)
	_, ok := absent.BitmapBase64()
	require.False(t, ok)
}

func TestRootedSlotHistoryRejectsMissingMalformedAndMismatchedBank(t *testing.T) {
	at := time.Unix(100, 0)
	for _, name := range []string{"missing bank", "missing context", "context slot", "bank slot", "bad hash", "zero hash",
		"zero date", "missing history", "next slot", "bit length", "blocks length", "option", "trailing bytes", "current bit", "slot overflow"} {
		t.Run(name, func(t *testing.T) {
			slot, observed := uint64(20), at
			bank, ctx := rootedHistoryBank(t, slot, slot)
			switch name {
			case "missing bank":
				bank = nil
			case "missing context":
				ctx = nil
			case "context slot":
				ctx.Slot++
			case "bank slot":
				bank, _ = rootedHistoryBank(t, slot+1, slot+1)
			case "bad hash":
				ctx.Bankhash = "bad"
			case "zero hash":
				ctx.Bankhash = (solana.Hash{}).String()
			case "zero date":
				observed = time.Time{}
			case "missing history":
				bank, _ = sealevel.NewBankSysvars(slot)
			case "slot overflow":
				slot = math.MaxUint64
				bank, ctx = rootedHistoryBank(t, slot, slot)
			default:
				raw, ok := bank.RawView(solana.PublicKey(sealevel.SysvarSlotHistoryAddr))
				require.True(t, ok)
				raw = append([]byte(nil), raw...)
				switch name {
				case "next slot":
					binary.LittleEndian.PutUint64(raw[len(raw)-8:], slot)
				case "bit length":
					binary.LittleEndian.PutUint64(raw[len(raw)-16:len(raw)-8], RootedSlotHistoryCapacity-1)
				case "blocks length":
					binary.LittleEndian.PutUint64(raw[1:9], RootedSlotHistoryCapacity/64-1)
					raw = append(raw[:9+(RootedSlotHistoryCapacity/64-1)*8], raw[len(raw)-16:]...)
				case "option":
					raw[0] = 2
				case "trailing bytes":
					raw = append(raw, 0)
				case "current bit":
					raw[9+slot/8] = 0
				}
				var err error
				bank, err = sealevel.NewBankSysvars(slot, &accounts.Account{Key: sealevel.SysvarSlotHistoryAddr, Lamports: 1, Data: raw})
				require.NoError(t, err)
			}
			require.Equal(t, RootedSlotHistory{}, captureRootedSlotHistory(slot, ctx, bank, observed))
		})
	}
}

func TestRootedSlotHistoryOwnsBitmap(t *testing.T) {
	bank, ctx := rootedHistoryBank(t, 20, 0, 2, 20)
	at := time.Unix(100, 0)
	h := captureRootedSlotHistory(20, ctx, bank, at)
	raw, ok := bank.RawView(solana.PublicKey(sealevel.SysvarSlotHistoryAddr))
	require.True(t, ok)
	// Fault injection after capture deliberately violates the borrowed-view
	// contract. The monitoring copy must still own its earlier bytes.
	clear(raw)
	ctx.Bankhash = "changed"
	for _, s := range []uint64{0, 2, 20} {
		produced, known := h.Check(s)
		require.True(t, produced && known)
	}
	other := h
	other.BankSlot++
	other.ObservedAt = at.Add(time.Hour)
	require.Equal(t, uint64(20), h.BankSlot)
	require.Equal(t, at, h.ObservedAt)
	require.Equal(t, solana.Hash(testHash(1)), h.Bankhash)
	require.Zero(t, testing.AllocsPerRun(1000, func() { h.Check(2) }))
}

func rootedHistoryTail(t *testing.T, fc *fakeCommitter, enabled bool, slots ...uint64) *unrootedTail {
	t.Helper()
	tail := asyncTestTail(fc, slots...)
	if enabled {
		tail.rootedHistoryOwner = diagnosticProgress(t).diagnostics.Load()
	}
	for i, slot := range slots {
		made := append([]uint64{0}, slots[:i+1]...)
		bank, ctx := rootedHistoryBank(t, slot, made...)
		ctx.Bankhash = solana.Hash(tail.bankhashes[slot]).String()
		tail.SetContext(slot, ctx, bank)
	}
	return tail
}

func TestRootedSlotHistorySuccessfulFoldPrefix(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail uint64
		want uint64
	}{{"success", 0, 18}, {"partial success", 17, 16}, {"first failure", 15, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			fc := &fakeCommitter{durable: accounts.NewMemAccounts(), failOn: tc.fail}
			tail := rootedHistoryTail(t, fc, true, 15, 16, 17, 18)
			before := time.Now()
			through, ctx, err := tail.flush(18)
			if tc.fail == 0 {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			require.Equal(t, tc.want, through)
			require.Equal(t, tc.want, tail.rootedHistory.BankSlot)
			if through == 0 {
				require.True(t, tail.rootedHistory.ObservedAt.IsZero())
				return
			}
			h := tail.rootedHistory
			require.Equal(t, ctx.Bankhash, h.Bankhash.String())
			require.False(t, h.ObservedAt.Before(before))
			require.False(t, h.ObservedAt.After(time.Now()))
			require.NotContains(t, tail.bankSysvars, through)
			for _, slot := range []uint64{0, 15, through} {
				produced, known := h.Check(slot)
				require.True(t, produced && known, "pre-prune bank history was lost")
			}
		})
	}
}

func TestRootedSlotHistoryWaitsForAsyncApply(t *testing.T) {
	fc := &fakeCommitter{durable: accounts.NewMemAccounts()}
	tail := rootedHistoryTail(t, fc, true, 5, 6, 7)
	job, err := tail.buildFoldJob(7, false)
	require.NoError(t, err)
	require.Equal(t, uint64(6), job.through)
	require.True(t, tail.rootedHistory.ObservedAt.IsZero())
	require.NoError(t, runFoldJob(fc, job))
	require.True(t, tail.rootedHistory.ObservedAt.IsZero(), "worker commit is not loop application")
	ctx := tail.applyFoldJob(job)
	require.Equal(t, uint64(6), tail.rootedHistory.BankSlot)
	require.Equal(t, ctx.Bankhash, tail.rootedHistory.Bankhash.String())
	require.NotContains(t, tail.bankSysvars, uint64(6))
	require.Contains(t, tail.bankSysvars, uint64(7))
	produced, known := tail.rootedHistory.Check(0)
	require.True(t, produced && known)
}

func TestRootedSlotHistoryDisabledAndFailureDoNotChangeFolds(t *testing.T) {
	for _, async := range []bool{false, true} {
		var first []uint64
		for _, enabled := range []bool{false, true} {
			fc := &fakeCommitter{durable: accounts.NewMemAccounts()}
			tail := rootedHistoryTail(t, fc, enabled, 5, 6, 7)
			if async {
				job, err := tail.buildFoldJob(7, false)
				require.NoError(t, err)
				require.NoError(t, runFoldJob(fc, job))
				tail.applyFoldJob(job)
			} else {
				_, _, err := tail.promote(7)
				require.NoError(t, err)
			}
			require.Equal(t, []uint64{5, 6}, fc.committed)
			require.Equal(t, 1, tail.overlay.HeldSlots())
			if !enabled {
				first = append([]uint64(nil), fc.committed...)
				require.True(t, tail.rootedHistory.ObservedAt.IsZero())
				require.Zero(t, testing.AllocsPerRun(1000, func() { tail.observeRootedSlotHistory(6, nil) }))
			} else {
				require.Equal(t, first, fc.committed)
				require.Equal(t, uint64(6), tail.rootedHistory.BankSlot)
			}
		}
	}
	fc := &fakeCommitter{durable: accounts.NewMemAccounts(), failOn: 5}
	tail := rootedHistoryTail(t, fc, true, 5, 6)
	job, err := tail.buildFoldJob(6, false)
	require.NoError(t, err)
	require.Error(t, runFoldJob(fc, job))
	require.True(t, tail.rootedHistory.ObservedAt.IsZero())
	require.Equal(t, 2, tail.overlay.HeldSlots())
	require.Empty(t, fc.committed)
	// A malformed context or missing bank cannot turn monitoring into a fold
	// failure, and must not reuse an earlier observation for the new frontier.
	for _, name := range []string{"missing bank", "context hash", "missing hash"} {
		t.Run(name, func(t *testing.T) {
			fc := &fakeCommitter{durable: accounts.NewMemAccounts()}
			tail := rootedHistoryTail(t, fc, true, 5, 6)
			job, err := tail.buildFoldJob(6, false)
			require.NoError(t, err)
			switch name {
			case "missing bank":
				delete(tail.bankSysvars, 6)
			case "context hash":
				job.ctx.Bankhash = solana.Hash(testHash(99)).String()
			case "missing hash":
				delete(job.bankhashes, 6)
			}
			require.NoError(t, runFoldJob(fc, job))
			require.Same(t, job.ctx, tail.applyFoldJob(job))
			require.Equal(t, []uint64{5, 6}, fc.committed)
			require.True(t, tail.rootedHistory.ObservedAt.IsZero())
		})
	}
}

func TestRootedSlotHistoryDiagnosticPublicationAndReset(t *testing.T) {
	p := diagnosticProgress(t)
	s, _ := p.Snapshot()
	bank, ctx := rootedHistoryBank(t, 20, 0, 2, 20)
	h := captureRootedSlotHistory(20, ctx, bank, s.UpdatedAt.Add(time.Millisecond))
	committed := h.Bankhash
	owner := p.diagnostics.Load()
	observation := rootedSlotHistoryObservation{RootedSlotHistory: h, owner: owner, generation: owner.generation}
	p.recordRootedSlotHistory(20, ctx, committed, observation)
	d, ok := p.ReplayDiagnosticsSnapshot()
	require.True(t, ok)
	require.Empty(t, d.Records, "publication must not require a completed row")
	require.Equal(t, uint64(20), d.RootedHistory.BankSlot)
	require.Equal(t, h.ObservedAt, d.RootedHistory.ObservedAt)
	light, ok := p.RootedHistorySnapshot()
	require.True(t, ok)
	require.Equal(t, d.RunID, light.RunID)
	require.Equal(t, d.Generation, light.Generation)
	require.Equal(t, d.Attempt, light.Attempt)
	require.Equal(t, d.Rewinds, light.Rewinds)
	require.Equal(t, d.StartedAt, light.StartedAt)
	require.Equal(t, d.ResetAt, light.ResetAt)
	require.Equal(t, h, light.History)
	require.Zero(t, testing.AllocsPerRun(100, func() { _, _ = p.RootedHistorySnapshot() }))
	after, _ := p.Snapshot()
	require.Equal(t, s, after, "observation changed replay progress or readiness")
	d.RootedHistory.BankSlot++
	next, _ := p.ReplayDiagnosticsSnapshot()
	require.Equal(t, uint64(20), next.RootedHistory.BankSlot)
	p.rewound()
	_, ok = p.RootedHistorySnapshot()
	require.False(t, ok, "reset must invalidate the lightweight history too")
	d, _ = p.ReplayDiagnosticsSnapshot()
	require.True(t, d.RootedHistory.ObservedAt.IsZero())
	_, oldKnown := next.RootedHistory.Check(0)
	require.True(t, oldKnown, "a detached prior capture was mutated by reset")
	// A wall clock alone cannot identify the attempt: an old capture with a
	// future date still needs to fail its explicit source-generation fence.
	observation.ObservedAt = time.Now().Add(time.Hour)
	p.begin(30, nil)
	p.recordRootedSlotHistory(20, ctx, committed, observation)
	d, _ = p.ReplayDiagnosticsSnapshot()
	require.True(t, d.RootedHistory.ObservedAt.IsZero(), "old attempt capture was reused")

	s, _ = p.Snapshot()
	h = captureRootedSlotHistory(20, ctx, bank, s.UpdatedAt.Add(time.Millisecond))
	observation = rootedSlotHistoryObservation{RootedSlotHistory: h, owner: owner, generation: owner.generation}
	for _, bad := range []solana.Hash{{}, solana.Hash(testHash(99))} {
		p.recordRootedSlotHistory(20, ctx, committed, observation)
		p.recordRootedSlotHistory(20, ctx, bad, observation)
		d, _ = p.ReplayDiagnosticsSnapshot()
		require.True(t, d.RootedHistory.ObservedAt.IsZero(), "mismatched committed hash became a history binding")
	}
	backward := observation
	backward.ObservedAt = s.StartedAt.Add(-time.Second)
	p.recordRootedSlotHistory(20, ctx, committed, backward)
	d, _ = p.ReplayDiagnosticsSnapshot()
	require.Equal(t, backward.ObservedAt, d.RootedHistory.ObservedAt, "a wall-clock correction erased the same-generation bank fact")
	var absent *Progress
	var disabled Progress
	require.Zero(t, testing.AllocsPerRun(1000, func() {
		absent.recordRootedSlotHistory(20, ctx, committed, observation)
		disabled.recordRootedSlotHistory(20, ctx, committed, observation)
	}))
}

func selectedProgress(t *testing.T) *Progress {
	t.Helper()
	p := &Progress{}
	require.NoError(t, p.EnableReplayDiagnostics("selected-test"))
	p.begin(1, nil)
	return p
}

func selectedFacts(t *testing.T, slot uint64, at time.Time) SelectedReplayFacts {
	t.Helper()
	schedule := sealevel.SysvarEpochSchedule{SlotsPerEpoch: 4096}
	facts, ok := selectedReplayFacts(at, &block.Block{Slot: slot, Epoch: slot / 4096,
		Leader: solana.PublicKey{3}, FromLocalProduction: slot%2 == 0}, &schedule, CertificateCarrier{Slot: slot})
	require.True(t, ok)
	return facts
}

func attachSelectedFixture(t *testing.T, p *Progress, r *CertificateOutcomes, at time.Time) map[uint64]block.SelectedEconomics {
	t.Helper()
	p.enableSelectedSlots(r)
	want := make(map[uint64]block.SelectedEconomics)
	for _, pending := range r.pending {
		facts := selectedFacts(t, pending.carrier.Slot, at)
		switch pending.carrier.Slot % 4 {
		case 0:
			facts.Economics = block.SelectedEconomics{FeesKnown: true, NativeCostKnown: true}
		case 2:
			facts.Economics = block.SelectedEconomics{NativeCostKnown: true, NativeCost: block.SelectedNativeCost{BlockCost: 9, BlockCostLimit: 8}}
		case 3:
			facts.Economics = block.SelectedEconomics{FeesKnown: true, Fees: block.SelectedFeeFacts{ExecutionLamports: 10, PriorityLamports: 2, TotalLamports: 12}}
		}
		want[pending.carrier.Slot] = facts.Economics
		require.True(t, r.observeSelectedFacts(pending.carrier, facts))
	}
	return want
}

// These tests exercise real existing settlement/flush owners, not ReplayBlocks.
func TestSelectedSlotsExactFold(t *testing.T) {
	for _, tc := range []struct {
		name      string
		fail      uint64
		committed int
	}{{"success", 0, 4}, {"later_failure", 17, 2}, {"first_failure", 15, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			fc := &fakeCommitter{durable: accounts.NewMemAccounts(), failOn: tc.fail}
			tail := asyncTestTail(fc, 15, 16, 17, 18)
			r, ids := settlementFixture(t, tail, 15, 16, 17, 18)
			p, replayedAt := selectedProgress(t), time.Now()
			wantEconomics := attachSelectedFixture(t, p, r, replayedAt)
			before := captureCertificateFlush(tail)
			through, ctx, err := tail.flush(18)
			if tc.fail == 0 {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			if through > 0 && ctx != nil {
				r.settleFlush(before, tail, ids, through, replayedAt.Add(time.Minute))
				p.publishSelectedSlots(r)
			}
			got, ok := p.SelectedSlotsSnapshot()
			require.Equal(t, tc.committed != 0, ok)
			require.Len(t, got.Records, tc.committed)
			require.Len(t, fc.committed, tc.committed)
			for i, row := range got.Records {
				require.False(t, row.Gap)
				require.Equal(t, fc.committed[i], row.Slot)
				require.Equal(t, ids[row.Slot], row.BlockID)
				require.Equal(t, solana.Hash(testHashBytes(byte(row.Slot))), row.Bankhash)
				require.Equal(t, replayedAt, row.Facts.ReplayResultAt, "fold redated the original clock")
				require.Equal(t, wantEconomics[row.Slot], row.Facts.Economics)
			}
		})
	}
	t.Run("async_only_after_apply", func(t *testing.T) {
		fc := &fakeCommitter{durable: accounts.NewMemAccounts()}
		tail := asyncTestTail(fc, 15, 16, 17)
		r, ids := settlementFixture(t, tail, 15, 16, 17)
		p, at := selectedProgress(t), time.Now()
		wantEconomics := attachSelectedFixture(t, p, r, at)
		job, err := tail.buildFoldJob(17, false)
		require.NoError(t, err)
		require.NotNil(t, job)
		require.NoError(t, runFoldJob(fc, job))
		p.publishSelectedSlots(r)
		_, known := p.SelectedSlotsSnapshot()
		require.False(t, known, "a durable worker write is not an applied fold")
		require.NotNil(t, tail.applyFoldJob(job))
		r.settleFold(job.bankhashes, ids, job.slotCount, at.Add(time.Second))
		p.publishSelectedSlots(r)
		got, known := p.SelectedSlotsSnapshot()
		require.True(t, known)
		require.Len(t, got.Records, job.slotCount)
		for _, row := range got.Records {
			require.False(t, row.Gap)
			require.Equal(t, solana.Hash(job.bankhashes[row.Slot]), row.Bankhash)
			require.Equal(t, wantEconomics[row.Slot], row.Facts.Economics)
		}
	})
}

func TestSelectedSlotsEligibilityAndDisabledParity(t *testing.T) {
	at := time.Now()
	for _, tc := range []struct {
		name   string
		change func(*CertificateCarrier, *SelectedReplayFacts)
		known  bool
	}{
		{"known_zero", func(*CertificateCarrier, *SelectedReplayFacts) {}, true},
		{"saturated", func(c *CertificateCarrier, _ *SelectedReplayFacts) {
			c.Transactions = sealevel.BankTransactionCounts{Total: math.MaxUint64, ComputeUnits: math.MaxUint64, Saturated: true}
		}, true},
		{"zero_date", func(_ *CertificateCarrier, f *SelectedReplayFacts) { f.ReplayResultAt = time.Time{} }, false},
		{"zero_count", func(_ *CertificateCarrier, f *SelectedReplayFacts) { f.SlotCount = 0 }, false},
		{"overflow_range", func(_ *CertificateCarrier, f *SelectedReplayFacts) { f.FirstSlot, f.SlotCount = math.MaxUint64-1, 3 }, false},
		{"counts", func(c *CertificateCarrier, _ *SelectedReplayFacts) { c.Transactions.NonVote = 1 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := selectedProgress(t)
			on, off := NewCertificateOutcomes(solana.PublicKey{}), NewCertificateOutcomes(solana.PublicKey{})
			p.enableSelectedSlots(on)
			c, facts := outcomeCarrier(15, 30, solana.PublicKey{}), selectedFacts(t, 15, at)
			tc.change(&c, &facts)
			require.True(t, on.Observe(c))
			require.True(t, off.Observe(c))
			require.Equal(t, tc.known, on.observeSelectedFacts(c, facts))
			require.False(t, off.observeSelectedFacts(c, facts))
			evidence := []CertificateFoldEvidence{outcomeEvidence(c)}
			on.Settle(evidence, at)
			off.Settle(evidence, at)
			require.Equal(t, off.Snapshot(), on.Snapshot(), "optional facts changed certificate classification")
			p.publishSelectedSlots(on)
			got, ok := p.SelectedSlotsSnapshot()
			require.True(t, ok)
			require.Len(t, got.Records, 1)
			require.Equal(t, !tc.known, got.Records[0].Gap)
			if tc.known {
				require.Equal(t, c.Transactions, got.Records[0].Transactions)
			}
		})
	}
	var absent *Progress
	absent.enableSelectedSlots(nil)
	absent.publishSelectedSlots(nil)
	_, ok := absent.SelectedSlotsSnapshot()
	require.False(t, ok)
	var disabled Progress
	disabled.begin(1, nil)
	r := NewCertificateOutcomes(solana.PublicKey{})
	disabled.enableSelectedSlots(r)
	require.Nil(t, r.selectedOwner)
	require.Zero(t, testing.AllocsPerRun(10, func() { r.observeSelectedFacts(CertificateCarrier{}, SelectedReplayFacts{}) }))
}

func TestSelectedSlotsDuplicateConflictAndMissingEvidence(t *testing.T) {
	p := selectedProgress(t)
	r := NewCertificateOutcomes(solana.PublicKey{})
	p.enableSelectedSlots(r)
	at := time.Now()
	a, b := outcomeCarrier(15, 20, solana.PublicKey{}), outcomeCarrier(16, 21, solana.PublicKey{})
	require.True(t, r.Observe(a))
	require.True(t, r.Observe(b))
	facts := selectedFacts(t, 15, at)
	require.True(t, r.observeSelectedFacts(a, facts))
	require.True(t, r.observeSelectedFacts(a, facts))
	changed := facts
	changed.ReplayResultAt = at.Add(time.Nanosecond)
	require.False(t, r.observeSelectedFacts(a, changed))
	require.False(t, r.observeSelectedFacts(a, facts), "a repeat revived conflicting facts")
	r.Settle([]CertificateFoldEvidence{outcomeEvidence(a), outcomeEvidence(b)}, at.Add(time.Second))
	p.publishSelectedSlots(r)
	got, ok := p.SelectedSlotsSnapshot()
	require.True(t, ok)
	require.Equal(t, uint64(1), got.FactConflicts)
	require.True(t, got.CoverageIncomplete)
	require.True(t, got.Records[0].Gap)
	require.True(t, got.Records[1].Gap, "missing source facts became zero-valued known facts")
	require.Zero(t, r.Snapshot().Gaps, "telemetry conflict became a certificate gap")
	// Missing and then contradictory identity evidence remains an explicit gap.
	bad := outcomeEvidence(b)
	bad.HasBlockID = false
	r.Settle([]CertificateFoldEvidence{bad}, at)
	p.publishSelectedSlots(r)
	again, _ := p.SelectedSlotsSnapshot()
	require.True(t, again.Records[1].Gap)
	require.Zero(t, again.Records[1].Facts)
}

func TestSelectedSlotsSourceGeometryAndCountCompleteness(t *testing.T) {
	at := time.Now()
	schedule := sealevel.SysvarEpochSchedule{SlotsPerEpoch: 128, Warmup: true, FirstNormalEpoch: 2, FirstNormalSlot: 96}
	for _, slot := range []uint64{0, 31, 32, 95, 96, 223, 224} {
		b := &block.Block{Slot: slot, Epoch: schedule.GetEpoch(slot), Transactions: []*solana.Transaction{{}}}
		carrier := CertificateCarrier{Slot: slot, Transactions: sealevel.BankTransactionCounts{Total: 1}}
		facts, ok := selectedReplayFacts(at, b, &schedule, carrier)
		require.True(t, ok)
		require.Equal(t, at, facts.ReplayResultAt)
		require.Equal(t, schedule.SlotsInEpoch(b.Epoch), facts.SlotCount)
		carrier.Transactions = sealevel.BankTransactionCounts{}
		_, ok = selectedReplayFacts(at, b, &schedule, carrier)
		require.False(t, ok, "valid marginal counts were partial for the actual block")
		carrier.Transactions = sealevel.BankTransactionCounts{Saturated: true}
		_, ok = selectedReplayFacts(at, b, &schedule, carrier)
		require.True(t, ok, "saturated partial totals must retain their explicit flag")
		b.Epoch++
		carrier.Transactions = sealevel.BankTransactionCounts{Total: 1}
		_, ok = selectedReplayFacts(at, b, &schedule, carrier)
		require.False(t, ok)
	}
	_, ok := selectedReplayFacts(at, nil, &schedule, CertificateCarrier{})
	require.False(t, ok)
	_, ok = selectedReplayFacts(at, &block.Block{}, nil, CertificateCarrier{})
	require.False(t, ok)
	one := sealevel.SysvarEpochSchedule{SlotsPerEpoch: 1}
	last, ok := selectedReplayFacts(at, &block.Block{Slot: math.MaxUint64, Epoch: math.MaxUint64}, &one, CertificateCarrier{Slot: math.MaxUint64})
	require.True(t, ok)
	require.Equal(t, uint64(math.MaxUint64), last.FirstSlot)
	require.Equal(t, uint64(1), last.SlotCount)
}

func TestSelectedSlotsFoldedRepeatCannotRedate(t *testing.T) {
	p := selectedProgress(t)
	r := NewCertificateOutcomes(solana.PublicKey{})
	p.enableSelectedSlots(r)
	at := time.Now()
	c := outcomeCarrier(15, 20, solana.PublicKey{})
	require.True(t, r.Observe(c))
	require.True(t, r.observeSelectedFacts(c, selectedFacts(t, c.Slot, at)))
	r.Settle([]CertificateFoldEvidence{outcomeEvidence(c)}, at.Add(time.Second))
	p.publishSelectedSlots(r)
	before, ok := p.SelectedSlotsSnapshot()
	require.True(t, ok)
	require.True(t, r.Observe(c), "existing carrier duplicate behavior changed")
	require.False(t, r.observeSelectedFacts(c, selectedFacts(t, c.Slot, at.Add(time.Minute))))
	r.Settle([]CertificateFoldEvidence{outcomeEvidence(c)}, at.Add(2*time.Minute))
	p.publishSelectedSlots(r)
	after, ok := p.SelectedSlotsSnapshot()
	require.True(t, ok)
	require.Equal(t, before.Records, after.Records)
	require.Equal(t, at, after.Records[0].Facts.ReplayResultAt)
}

func TestSelectedSlotsRewindCopiesAndFences(t *testing.T) {
	fc := &fakeCommitter{durable: accounts.NewMemAccounts()}
	tail := asyncTestTail(fc, 15, 16)
	r, ids := settlementFixture(t, tail, 15, 16)
	p, at := selectedProgress(t), time.Now()
	attachSelectedFixture(t, p, r, at)
	a := r.pending[certificateCarrierKey{15, ids[15]}].carrier
	r.Settle([]CertificateFoldEvidence{outcomeEvidence(a)}, at)
	p.publishSelectedSlots(r)
	first, ok := p.SelectedSlotsSnapshot()
	require.True(t, ok)
	first.Records[0].Facts.ExecutionLeader[0]++
	first.Records[0].Facts.Economics.Fees.TotalLamports++
	copy, _ := p.SelectedSlotsSnapshot()
	require.Equal(t, solana.PublicKey{3}, copy.Records[0].Facts.ExecutionLeader)
	require.Equal(t, uint64(12), copy.Records[0].Facts.Economics.Fees.TotalLamports)
	r.RewindFrom(16)
	p.rewound()
	_, ok = p.SelectedSlotsSnapshot()
	require.False(t, ok, "old rewind publication stayed current")
	require.Empty(t, r.pending)
	p.publishSelectedSlots(r)
	current, ok := p.SelectedSlotsSnapshot()
	require.True(t, ok)
	require.Equal(t, uint64(1), current.Rewinds)
	require.Equal(t, copy.Records, current.Records, "speculative rewind removed folded facts")
	require.Greater(t, current.Generation, copy.Generation)
	p.begin(1, nil)
	p.publishSelectedSlots(r)
	_, ok = p.SelectedSlotsSnapshot()
	require.False(t, ok, "retired attempt republished its old owner")
	require.Equal(t, at, copy.Records[0].Facts.ReplayResultAt)
}

func TestSelectedSlotsCapacityDrainBeforeCompleted(t *testing.T) {
	fc := &fakeCommitter{durable: accounts.NewMemAccounts()}
	tail := newUnrootedTail(&fakeDurable{}, fc, 2, 2, "")
	for slot := uint64(1); slot <= 3; slot++ {
		tail.Add(slot, []*accounts.Account{testAccount(byte(slot), slot)}, testHashBytes(byte(slot)))
		tail.SetContext(slot, &state.ResumeContext{Slot: slot})
	}
	r, ids := settlementFixture(t, tail, 1, 2, 3)
	p, at := selectedProgress(t), time.Now()
	attachSelectedFixture(t, p, r, at)
	job, err := tail.buildFoldJob(2, false)
	require.NoError(t, err)
	require.NotNil(t, job)
	promoter := newAsyncPromoter(fc)
	t.Cleanup(promoter.stop)
	require.NoError(t, promoter.enqueue(job))
	stillOver := settleFoldsAtCapacity(tail, promoter, 3, func(res *foldResult) {
		require.NotNil(t, res)
		require.NoError(t, res.err)
		require.NotNil(t, tail.applyFoldJob(res.job))
		r.settleFold(res.job.bankhashes, ids, res.job.slotCount, at.Add(time.Second))
		p.publishSelectedSlots(r)
	}, nil)
	require.False(t, stillOver)
	s, _ := p.Snapshot()
	require.False(t, s.HasCompleted, "fixture must not call the later completion hook")
	selected, ok := p.SelectedSlotsSnapshot()
	require.True(t, ok)
	require.Len(t, selected.Records, 2)
	require.Equal(t, at, selected.Records[0].Facts.ReplayResultAt)
}

func TestSelectedSlotsBoundsAndSizes(t *testing.T) {
	p := selectedProgress(t)
	r := NewCertificateOutcomes(solana.PublicKey{})
	p.enableSelectedSlots(r)
	at := time.Now()
	var evidence []CertificateFoldEvidence
	for slot := uint64(1); slot <= certificatePendingLimit; slot++ {
		c := outcomeCarrier(slot, 30, solana.PublicKey{})
		require.True(t, r.Observe(c))
		facts := selectedFacts(t, slot, at)
		facts.Economics = block.SelectedEconomics{FeesKnown: true, Fees: block.SelectedFeeFacts{ExecutionLamports: slot, TotalLamports: slot}}
		require.True(t, r.observeSelectedFacts(c, facts))
		evidence = append(evidence, outcomeEvidence(c))
	}
	extra := outcomeCarrier(certificatePendingLimit+1, 30, solana.PublicKey{})
	require.False(t, r.Observe(extra))
	require.False(t, r.observeSelectedFacts(extra, selectedFacts(t, extra.Slot, at)))
	r.Settle(evidence, at.Add(time.Second))
	p.publishSelectedSlots(r)
	got, ok := p.SelectedSlotsSnapshot()
	require.True(t, ok)
	require.Equal(t, uint64(certificateWindowLimit), got.WindowEntries)
	require.Equal(t, uint64(certificateWindowLimit-SelectedSlotCapacity), got.OmittedFromWindow)
	require.Len(t, got.Records, SelectedSlotCapacity)
	require.Equal(t, uint64(certificatePendingLimit-SelectedSlotCapacity+1), got.Records[0].Slot)
	require.Equal(t, uint64(certificatePendingLimit), got.Records[SelectedSlotCapacity-1].Slot)
	for _, row := range got.Records {
		require.False(t, row.Gap)
		require.True(t, row.Facts.Economics.FeesKnown)
		require.Equal(t, row.Slot, row.Facts.Economics.Fees.TotalLamports)
	}
	factsBytes, rowBytes, viewBytes := unsafe.Sizeof(SelectedReplayFacts{}), unsafe.Sizeof(SelectedSlotRecord{}), unsafe.Sizeof(SelectedSlotSnapshot{})
	require.LessOrEqual(t, factsBytes, uintptr(160))
	require.LessOrEqual(t, rowBytes, uintptr(384))
	// Conservative representation accounting, not a measured RSS/heap maximum:
	// allow 32 bytes per optional allocation and twice 16 wrapper bytes per
	// retained/pending entry (including map bucket slack), plus view buffers.
	owner := uintptr(certificatePendingLimit+certificateWindowLimit) * (factsBytes + 32 + 32)
	view := uintptr(SelectedSlotCapacity)*rowBytes + viewBytes + 128
	retained, peak := owner+view, owner+3*view
	require.LessOrEqual(t, retained, uintptr(512<<10))
	require.LessOrEqual(t, peak, uintptr(1<<20))
	t.Logf("native facts=%d row=%d snapshot=%d; conservative added retained=%d peak=%d bytes (not RSS)", factsBytes, rowBytes, viewBytes, retained, peak)
	boundary := SelectedReplayFacts{ReplayResultAt: at, Epoch: math.MaxUint64, FirstSlot: math.MaxUint64, SlotCount: 1}
	require.True(t, boundary.valid(math.MaxUint64))
	boundary.SlotCount = 2
	require.False(t, boundary.valid(math.MaxUint64))
}

func TestSelectedSlotsConcurrentDetachedSnapshots(t *testing.T) {
	p := selectedProgress(t)
	r := NewCertificateOutcomes(solana.PublicKey{})
	p.enableSelectedSlots(r)
	stop := make(chan struct{})
	var reader sync.WaitGroup
	reader.Add(1)
	go func() {
		defer reader.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if snapshot, ok := p.SelectedSlotsSnapshot(); ok && len(snapshot.Records) != 0 {
				snapshot.Records[0].Facts.ExecutionLeader[0] = 99
				snapshot.Records[0].Facts.Economics.NativeCost.BlockCost = 99
			}
		}
	}()
	t.Cleanup(func() { close(stop); reader.Wait() })
	at := time.Now()
	for slot := uint64(10); slot < 50; slot++ {
		c := outcomeCarrier(slot, 30, solana.PublicKey{})
		require.True(t, r.Observe(c))
		require.True(t, r.observeSelectedFacts(c, selectedFacts(t, slot, at)))
		r.Settle([]CertificateFoldEvidence{outcomeEvidence(c)}, at)
		p.publishSelectedSlots(r)
	}
	view, ok := p.SelectedSlotsSnapshot()
	require.True(t, ok)
	for _, row := range view.Records {
		require.Equal(t, solana.PublicKey{3}, row.Facts.ExecutionLeader)
		require.Zero(t, row.Facts.Economics.NativeCost)
	}
}

func TestSelectedSlotsEconomicsIndependentKnownness(t *testing.T) {
	for _, tc := range []struct {
		name        string
		local       bool
		input, want block.SelectedEconomics
	}{
		{name: "unknown", local: true},
		{name: "known_zero", local: true, input: block.SelectedEconomics{FeesKnown: true, NativeCostKnown: true},
			want: block.SelectedEconomics{FeesKnown: true, NativeCostKnown: true}},
		{name: "full_width_and_above_limit", local: true,
			input: block.SelectedEconomics{FeesKnown: true, Fees: block.SelectedFeeFacts{ExecutionLamports: math.MaxUint64, TotalLamports: math.MaxUint64},
				NativeCostKnown: true, NativeCost: block.SelectedNativeCost{BlockCost: math.MaxUint64, BlockCostLimit: 1}},
			want: block.SelectedEconomics{FeesKnown: true, Fees: block.SelectedFeeFacts{ExecutionLamports: math.MaxUint64, TotalLamports: math.MaxUint64},
				NativeCostKnown: true, NativeCost: block.SelectedNativeCost{BlockCost: math.MaxUint64, BlockCostLimit: 1}}},
		{name: "invalid_fee_sum_keeps_cost", local: true,
			input: block.SelectedEconomics{FeesKnown: true, Fees: block.SelectedFeeFacts{ExecutionLamports: 1, TotalLamports: 2}, NativeCostKnown: true},
			want:  block.SelectedEconomics{NativeCostKnown: true}},
		{name: "fee_overflow_keeps_cost", local: true,
			input: block.SelectedEconomics{FeesKnown: true, Fees: block.SelectedFeeFacts{ExecutionLamports: math.MaxUint64, PriorityLamports: 1}, NativeCostKnown: true},
			want:  block.SelectedEconomics{NativeCostKnown: true}},
		{name: "unknown_ignores_values", local: true,
			input: block.SelectedEconomics{Fees: block.SelectedFeeFacts{TotalLamports: 99}, NativeCost: block.SelectedNativeCost{BlockCost: 99}}},
		{name: "remote_cost_unknown", input: block.SelectedEconomics{FeesKnown: true, NativeCostKnown: true, NativeCost: block.SelectedNativeCost{BlockCost: 1}},
			want: block.SelectedEconomics{FeesKnown: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, at := selectedProgress(t), time.Now()
			on, off := NewCertificateOutcomes(solana.PublicKey{}), NewCertificateOutcomes(solana.PublicKey{})
			p.enableSelectedSlots(on)
			carrier := outcomeCarrier(16, 30, solana.PublicKey{})
			facts := selectedFacts(t, carrier.Slot, at)
			facts.FromLocalProduction, facts.Economics = tc.local, tc.input
			require.True(t, on.Observe(carrier))
			require.True(t, off.Observe(carrier))
			require.True(t, on.observeSelectedFacts(carrier, facts))
			require.False(t, off.observeSelectedFacts(carrier, facts))
			require.True(t, on.observeSelectedFacts(carrier, facts), "identical invalid values normalize identically")
			facts.Economics.Fees.TotalLamports++
			evidence := []CertificateFoldEvidence{outcomeEvidence(carrier)}
			on.Settle(evidence, at)
			off.Settle(evidence, at)
			require.Equal(t, off.Snapshot(), on.Snapshot(), "economics must not alter certificate equality/classification")
			p.publishSelectedSlots(on)
			view, ok := p.SelectedSlotsSnapshot()
			require.True(t, ok)
			require.Len(t, view.Records, 1)
			require.False(t, view.Records[0].Gap, "unknown economics erased valid replay facts")
			require.Equal(t, tc.want, view.Records[0].Facts.Economics, "facts copy aliases caller state")
		})
	}
}

func TestSelectedSlotsEconomicsBindingAndConflict(t *testing.T) {
	for _, mode := range []string{"matching", "slot", "block_id", "bankhash", "saturated_count", "unsealed", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			b := &block.Block{Slot: 16, FromLocalProduction: true, Transactions: []*solana.Transaction{{}},
				AlpenglowBlockID: [32]byte{3}, HasAlpenglowBlockID: true, ExpectedBankhash: [32]byte{4}, HasExpectedBankhash: true}
			carrier := CertificateCarrier{Slot: 16, BlockID: solana.Hash{3}, Bankhash: solana.Hash{4}, Transactions: sealevel.BankTransactionCounts{Total: 1}}
			if mode != "disabled" {
				b.EnableSelectedLocalEconomics()
				b.RecordSelectedFees(10, 2, 12)
				if mode != "unsealed" {
					require.True(t, b.SealSelectedLocalEconomics(16, b.ExpectedBankhash, 1, block.SelectedNativeCost{BlockCost: 9, BlockCostLimit: 8}))
				}
			}
			switch mode {
			case "slot":
				b.Slot, carrier.Slot = 17, 17
			case "block_id":
				carrier.BlockID = solana.Hash{9}
			case "bankhash":
				carrier.Bankhash = solana.Hash{9}
			case "saturated_count":
				carrier.Transactions = sealevel.BankTransactionCounts{Saturated: true}
			}
			at := time.Now()
			facts, ok := selectedReplayFacts(at, b, &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32}, carrier)
			require.True(t, ok)
			require.Equal(t, at, facts.ReplayResultAt)
			if mode != "matching" {
				require.Zero(t, facts.Economics, "mismatched/absent local binding became known")
				return
			}
			require.Equal(t, block.SelectedEconomics{FeesKnown: true, Fees: block.SelectedFeeFacts{ExecutionLamports: 10, PriorityLamports: 2, TotalLamports: 12},
				NativeCostKnown: true, NativeCost: block.SelectedNativeCost{BlockCost: 9, BlockCostLimit: 8}}, facts.Economics)
			p, owner := selectedProgress(t), NewCertificateOutcomes(solana.PublicKey{})
			p.enableSelectedSlots(owner)
			require.True(t, owner.Observe(carrier))
			require.True(t, owner.observeSelectedFacts(carrier, facts))
			changed := facts
			changed.Economics.NativeCost.BlockCost++
			require.False(t, owner.observeSelectedFacts(carrier, changed), "changed economics silently replaced the original facts")
			require.False(t, owner.observeSelectedFacts(carrier, facts))
			owner.Settle([]CertificateFoldEvidence{outcomeEvidence(carrier)}, at)
			p.publishSelectedSlots(owner)
			view, known := p.SelectedSlotsSnapshot()
			require.True(t, known)
			require.True(t, view.Records[0].Gap)
			require.Equal(t, uint64(1), view.FactConflicts)
			require.Zero(t, owner.Snapshot().Gaps, "economics conflict changed certificate classification")
		})
	}
}
