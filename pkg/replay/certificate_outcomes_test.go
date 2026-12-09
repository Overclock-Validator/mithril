package replay

import (
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func outcomeHash(n byte) (h solana.Hash) { h[0] = n; return }

func outcomeCarrier(slot uint64, id byte, subject solana.PublicKey) CertificateCarrier {
	return CertificateCarrier{Slot: slot, BlockID: outcomeHash(id), Bankhash: outcomeHash(id + 1),
		ParentSlot: slot - 1, ParentBlockID: outcomeHash(id + 2),
		Observation: block.CertificateObservation{VoteAccount: subject,
			Reward: block.CertificateMembership{TargetSlot: slot - 8, TargetEpoch: 4, AdmissionKnown: true, Eligible: true, Present: true, Included: true}}}
}

func outcomeEvidence(c CertificateCarrier) CertificateFoldEvidence {
	return CertificateFoldEvidence{Slot: c.Slot, Bankhash: c.Bankhash, BlockID: c.BlockID, HasBlockID: true}
}

func TestCertificateOutcomesExactFoldAndRewind(t *testing.T) {
	var subject solana.PublicKey
	subject[0] = 1
	r := NewCertificateOutcomes(subject)
	a := outcomeCarrier(10, 1, subject)
	b := outcomeCarrier(11, 2, subject)
	require.True(t, r.Observe(a))
	require.True(t, r.Observe(b))
	at := time.Unix(100, 0)
	r.Settle([]CertificateFoldEvidence{outcomeEvidence(a)}, at)
	s := r.Snapshot()
	require.Equal(t, uint64(1), s.RewardIncluded)
	require.Equal(t, uint64(1), s.Pending)
	require.Equal(t, "selected_and_folded", s.Provenance)
	require.Equal(t, at.UTC(), s.SampledAt)
	r.Settle([]CertificateFoldEvidence{outcomeEvidence(a)}, at)
	require.Equal(t, uint64(1), r.Snapshot().Carriers)
	r.RewindFrom(11)
	replacement := outcomeCarrier(11, 4, subject)
	require.True(t, r.Observe(replacement))
	r.Settle([]CertificateFoldEvidence{outcomeEvidence(replacement)}, at)
	require.Equal(t, uint64(2), r.Snapshot().RewardIncluded)
	bad := outcomeEvidence(replacement)
	bad.BlockID = outcomeHash(9)
	r.Settle([]CertificateFoldEvidence{bad}, at)
	require.True(t, r.Snapshot().CoverageIncomplete)
	require.Equal(t, uint64(1), r.Snapshot().Gaps)
}

func TestCertificateOutcomesMissingConflictAndOverflow(t *testing.T) {
	var subject solana.PublicKey
	subject[0] = 1
	r := NewCertificateOutcomes(subject)
	c := outcomeCarrier(20, 1, subject)
	require.True(t, r.Observe(c))
	changed := c
	changed.Bankhash = outcomeHash(99)
	require.False(t, r.Observe(changed))
	require.False(t, r.Observe(c)) // a later copy cannot erase the conflict
	r.Settle([]CertificateFoldEvidence{outcomeEvidence(c)}, time.Now())
	require.Equal(t, uint64(1), r.Snapshot().Gaps)
	require.Equal(t, uint64(1), r.Snapshot().RewardUnknown)
	for i := uint64(100); i < 100+certificatePendingLimit; i++ {
		require.True(t, r.Observe(outcomeCarrier(i, 1, subject)))
	}
	require.False(t, r.Observe(outcomeCarrier(2000, 1, subject)))
	r.Settle([]CertificateFoldEvidence{outcomeEvidence(outcomeCarrier(2000, 1, subject))}, time.Now())
	require.Equal(t, uint64(2), r.Snapshot().Gaps)
	r.Settle(make([]CertificateFoldEvidence, certificatePendingLimit+1), time.Now())
	require.True(t, r.Snapshot().CoverageIncomplete)
	require.Zero(t, r.Snapshot().Pending)
}

func TestCertificateOutcomesWindowFinalDedupeAndEpoch(t *testing.T) {
	var subject solana.PublicKey
	subject[0] = 1
	r := NewCertificateOutcomes(subject)
	first := outcomeCarrier(20, 1, subject)
	first.Observation.Final = block.CertificateMembership{TargetSlot: 2, TargetEpoch: 3, Present: true, AdmissionKnown: true, Eligible: true, Included: true}
	first.Observation.FinalBlockID = outcomeHash(8)
	first.Observation.FinalFast = true
	second := outcomeCarrier(21, 2, subject)
	second.Observation.Final = first.Observation.Final
	second.Observation.FinalBlockID = first.Observation.FinalBlockID
	second.Observation.FinalFast = false
	require.True(t, r.Observe(first))
	require.True(t, r.Observe(second))
	r.Settle([]CertificateFoldEvidence{outcomeEvidence(second), outcomeEvidence(first)}, time.Now())
	s := r.Snapshot()
	require.Equal(t, uint64(1), s.FinalFast)
	require.Equal(t, uint64(1), s.FastMember)
	require.Equal(t, uint64(1), s.FinalDuplicates)
	require.Equal(t, uint64(1), s.FinalVariants)
	third := outcomeCarrier(22, 3, subject)
	third.Observation.Final = first.Observation.Final
	third.Observation.FinalBlockID = outcomeHash(9)
	require.True(t, r.Observe(third))
	r.Settle([]CertificateFoldEvidence{outcomeEvidence(third)}, time.Now())
	require.Equal(t, uint64(1), r.Snapshot().FinalConflict)
	require.Zero(t, r.Snapshot().FinalFast)
	for i := uint64(23); i < 23+certificateWindowLimit; i++ {
		c := outcomeCarrier(i, 1, subject)
		require.True(t, r.Observe(c))
		r.Settle([]CertificateFoldEvidence{outcomeEvidence(c)}, time.Now())
	}
	last := outcomeCarrier(23+certificateWindowLimit, 1, subject)
	last.Observation.Final = first.Observation.Final
	last.Observation.FinalBlockID = first.Observation.FinalBlockID
	last.Observation.FinalFast = true
	require.True(t, r.Observe(last))
	r.Settle([]CertificateFoldEvidence{outcomeEvidence(last)}, time.Now())
	s = r.Snapshot()
	require.Equal(t, uint64(certificateWindowLimit), s.Carriers)
	require.Equal(t, uint64(1), s.FinalFast)
	require.Zero(t, s.FinalDuplicates)
	require.Zero(t, s.FinalConflict)
}

func TestCertificateOutcomesUnknownAdmissionAndSlowFirst(t *testing.T) {
	var subject solana.PublicKey
	subject[0] = 1
	r := NewCertificateOutcomes(subject)
	a := outcomeCarrier(40, 1, subject)
	a.Observation.Reward.AdmissionKnown = false
	a.Observation.Final = block.CertificateMembership{TargetSlot: 31, TargetEpoch: 6, Present: true, AdmissionKnown: true, Eligible: true}
	a.Observation.FinalBlockID = outcomeHash(8)
	b := outcomeCarrier(41, 2, subject)
	b.Observation.Reward.Present = false
	b.Observation.Reward.Included = false
	b.Observation.Final = a.Observation.Final
	b.Observation.Final.TargetEpoch = 7
	b.Observation.FinalBlockID = a.Observation.FinalBlockID
	b.Observation.FinalFast = true
	c := outcomeCarrier(42, 3, subject)
	c.Observation.Final = a.Observation.Final
	c.Observation.FinalBlockID = a.Observation.FinalBlockID
	c.Observation.FinalFast = true
	require.True(t, r.Observe(a))
	require.True(t, r.Observe(b))
	require.True(t, r.Observe(c))
	r.Settle([]CertificateFoldEvidence{outcomeEvidence(a), outcomeEvidence(b), outcomeEvidence(c)}, time.Now())
	s := r.Snapshot()
	require.Equal(t, uint64(1), s.RewardUnknown)
	require.True(t, s.CoverageIncomplete)
	require.Equal(t, uint64(1), s.RewardExcluded)
	require.Equal(t, uint64(1), s.FinalSlow)
	require.Equal(t, uint64(1), s.FinalFast)
	require.Equal(t, uint64(1), s.FastNonmember)
	require.Equal(t, uint64(1), s.FinalDuplicates)
	require.Equal(t, uint64(1), s.FinalVariants)
}

func TestCertificateOutcomesSameBatchDuplicatesAndMissingSlots(t *testing.T) {
	var subject solana.PublicKey
	subject[0] = 1
	r := NewCertificateOutcomes(subject)
	a, b := outcomeCarrier(100, 1, subject), outcomeCarrier(110, 2, subject)
	require.True(t, r.Observe(a))
	require.True(t, r.Observe(b))
	ea, eb := outcomeEvidence(a), outcomeEvidence(b)
	r.Settle([]CertificateFoldEvidence{eb, ea, ea}, time.Now())
	s := r.Snapshot()
	require.Zero(t, s.Gaps)
	require.Equal(t, uint64(9), s.SlotsWithoutCarrier)
	require.True(t, s.CoverageIncomplete)
	require.Equal(t, uint64(2), s.RewardIncluded)
	conflict := ea
	conflict.Bankhash = outcomeHash(99)
	r.Settle([]CertificateFoldEvidence{ea, conflict}, time.Now())
	require.Equal(t, uint64(1), r.Snapshot().Gaps)
}

func settlementFixture(t *testing.T, tail *unrootedTail, slots ...uint64) (*CertificateOutcomes, map[uint64]solana.Hash) {
	t.Helper()
	var subject solana.PublicKey
	subject[0] = 1
	r := NewCertificateOutcomes(subject)
	ids := make(map[uint64]solana.Hash, len(slots))
	for _, slot := range slots {
		c := outcomeCarrier(slot, byte(slot+20), subject)
		c.Bankhash = solana.Hash(tail.bankhashes[slot])
		require.True(t, r.Observe(c))
		ids[slot] = c.BlockID
	}
	return r, ids
}

func TestCertificateSettlementFlush(t *testing.T) {
	for _, tc := range []struct {
		name               string
		fail               uint64
		committed, pending uint64
	}{
		{"success", 0, 4, 0},
		{"later failure", 17, 2, 2},
		{"first failure", 15, 0, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fc := &fakeCommitter{durable: accounts.NewMemAccounts(), failOn: tc.fail}
			tail := asyncTestTail(fc, 15, 16, 17, 18)
			r, ids := settlementFixture(t, tail, 15, 16, 17, 18)
			before := captureCertificateFlush(tail)
			through, ctx, err := tail.flush(18)
			if tc.fail == 0 {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			if through > 0 && ctx != nil {
				r.settleFlush(before, tail, ids, through, time.Unix(100, 0))
			}
			s := r.Snapshot()
			require.Equal(t, tc.committed, s.RewardIncluded)
			require.Equal(t, tc.committed, s.Carriers)
			require.Equal(t, tc.pending, s.Pending)
			require.Len(t, fc.committed, int(tc.committed))
		})
	}
}

func TestCertificateSettlementAsyncMatchesFlush(t *testing.T) {
	at := time.Unix(100, 0)
	fc := &fakeCommitter{durable: accounts.NewMemAccounts()}
	tail := asyncTestTail(fc, 15, 16, 17)
	r, ids := settlementFixture(t, tail, 15, 16, 17)
	job, err := tail.buildFoldJob(17, false)
	require.NoError(t, err)
	require.NotNil(t, job)
	require.NoError(t, runFoldJob(fc, job))
	require.Zero(t, r.Snapshot().Carriers, "durable write alone is not an applied fold")
	require.NotNil(t, tail.applyFoldJob(job))
	r.settleFold(job.bankhashes, ids, job.slotCount, at)

	syncTail := asyncTestTail(&fakeCommitter{durable: accounts.NewMemAccounts()}, 15, 16, 17)
	syncOutcomes, syncIDs := settlementFixture(t, syncTail, 15, 16, 17)
	before := captureCertificateFlush(syncTail)
	through, ctx, err := syncTail.flush(16)
	require.NoError(t, err)
	require.NotNil(t, ctx)
	syncOutcomes.settleFlush(before, syncTail, syncIDs, through, at)
	require.Equal(t, syncOutcomes.Snapshot(), r.Snapshot())
}

func TestCertificateSettlementMissingEvidenceAndLimit(t *testing.T) {
	at := time.Unix(100, 0)
	t.Run("missing ID is unknown", func(t *testing.T) {
		tail := asyncTestTail(&fakeCommitter{durable: accounts.NewMemAccounts()}, 15, 16)
		r, ids := settlementFixture(t, tail, 15, 16)
		delete(ids, 16)
		before := captureCertificateFlush(tail)
		through, _, err := tail.flush(16)
		require.NoError(t, err)
		r.settleFlush(before, tail, ids, through, at)
		s := r.Snapshot()
		require.Equal(t, uint64(1), s.RewardIncluded)
		require.Equal(t, uint64(1), s.RewardUnknown)
		require.Equal(t, uint64(1), s.Gaps)
	})
	t.Run("balanced missing and extra hashes", func(t *testing.T) {
		tail := asyncTestTail(&fakeCommitter{durable: accounts.NewMemAccounts()}, 15, 16)
		r, ids := settlementFixture(t, tail, 15, 16)
		delete(tail.bankhashes, 15)
		tail.bankhashes[100] = testHash(100)
		before := captureCertificateFlush(tail)
		require.True(t, before.valid)
		through, ctx, err := tail.flush(16)
		require.NoError(t, err)
		require.NotNil(t, ctx)
		r.settleFlush(before, tail, ids, through, at)
		s := r.Snapshot()
		require.True(t, s.CoverageIncomplete)
		require.Equal(t, uint64(1), s.Dropped)
		require.Zero(t, s.Pending)
		require.Zero(t, s.Carriers)
	})
	for _, name := range []string{"missing bankhash", "over limit"} {
		t.Run(name, func(t *testing.T) {
			fc := &fakeCommitter{durable: accounts.NewMemAccounts()}
			var slots []uint64
			n := 2
			if name == "over limit" {
				n = certificatePendingLimit + 1
			}
			for i := 0; i < n; i++ {
				slots = append(slots, uint64(i+10))
			}
			tail := asyncTestTail(fc, slots...)
			r, ids := settlementFixture(t, tail, slots[:2]...)
			if name == "missing bankhash" {
				delete(tail.bankhashes, slots[0])
			}
			before := captureCertificateFlush(tail)
			require.False(t, before.valid)
			through, ctx, err := tail.flush(slots[len(slots)-1])
			require.NoError(t, err)
			require.NotNil(t, ctx)
			r.settleFlush(before, tail, ids, through, at)
			s := r.Snapshot()
			require.True(t, s.CoverageIncomplete)
			require.Equal(t, uint64(1), s.Dropped)
			require.Zero(t, s.Pending)
			require.Zero(t, s.Carriers)
		})
	}
}

func TestCertificateSettlementRewindAndProgressCopy(t *testing.T) {
	tail := asyncTestTail(&fakeCommitter{durable: accounts.NewMemAccounts()}, 15, 16)
	r, ids := settlementFixture(t, tail, 15, 16)
	r.RewindFrom(16)
	tail.unwind(16)
	tail.Add(16, nil, testHashBytes(60))
	ids[16] = outcomeHash(80)
	replacement := outcomeCarrier(16, 80, r.subject)
	replacement.Bankhash = solana.Hash(tail.bankhashes[16])
	require.True(t, r.Observe(replacement))
	r.settleFold(tail.bankhashes, ids, 2, time.Unix(100, 0))
	require.Equal(t, uint64(2), r.Snapshot().RewardIncluded)
	require.Zero(t, r.Snapshot().Gaps)
	var progress Progress
	progress.begin(5, nil)
	progress.certificateOutcomes(r.Snapshot())
	old, ok := progress.Snapshot()
	require.True(t, ok)
	r.loseCoverage(time.Unix(101, 0))
	progress.certificateOutcomes(r.Snapshot())
	require.False(t, old.CertificateOutcomes.CoverageIncomplete)
	progress.begin(5, nil)
	current, ok := progress.Snapshot()
	require.True(t, ok)
	require.Equal(t, CertificateOutcomeSummary{}, current.CertificateOutcomes)
	require.Equal(t, uint64(2), old.CertificateOutcomes.RewardIncluded)
}
