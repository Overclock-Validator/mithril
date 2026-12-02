package dashboard

import (
	"encoding/json"
	"math"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/gagliardetto/solana-go"
)

func TestPublicLeaderOutcomesRejectCountsOutsideWindow(t *testing.T) {
	now := time.Now().UTC()
	s := testSnapshot(now)
	s.Mode = "validator"
	s.IdentityKey = new("test-identity")
	through := uint64(10)
	s.Replay = &Replay{SampledAt: now, StartedAt: now.Add(-time.Minute), DurableSlot: &through,
		LeaderOutcomes: &LeaderOutcomes{SampledAt: now, Provenance: "selected_and_folded", Identity: *s.IdentityKey,
			HasWindow: true, WindowStart: 0, WindowEnd: through, HasCoveredRange: true, CoveredStart: 0, CoveredEnd: through,
			Produced: 3, SelectedForkSkipped: 1, ScheduledUnknown: 2, UnknownScheduleSlots: 1, UnknownAncestrySlots: 2, CoverageIncomplete: true}}
	s.Consensus = &Consensus{SampledAt: now, Voting: &Voting{SampledAt: now, Identity: *s.IdentityKey, VoteAccount: "test-vote"}}
	if p, _ := publicValue(t, &s, "fresh", now); p.Replay.LeaderOutcomes == nil {
		t.Fatal("valid leader outcome omitted")
	}
	s.Replay.LeaderOutcomes.Produced = 20 // Eleven slots cannot contain twenty assignments.
	if p, _ := publicValue(t, &s, "fresh", now); p.Replay.LeaderOutcomes != nil {
		t.Fatal("impossible leader counts were published")
	}
}

func TestLeaderWindowAcceptsProducerResults(t *testing.T) {
	identity, other := solana.PublicKey{1}, solana.PublicKey{2}
	anchor := replay.CertificateFoldEvidence{Slot: 0, BlockID: solana.Hash{1}, Bankhash: solana.Hash{2}, HasBlockID: true}
	child := replay.LeaderOutcomeCarrier{CertificateFoldEvidence: replay.CertificateFoldEvidence{Slot: 20, BlockID: solana.Hash{3}, Bankhash: solana.Hash{4}, HasBlockID: true},
		ParentSlot: 0, ExecutionParentSlot: 0, ParentBlockID: anchor.BlockID, HasParentBlockID: true, ExecutionParentBankhash: anchor.Bankhash}
	lookup := func(slot uint64) (solana.PublicKey, bool) {
		switch slot % 5 {
		case 0:
			return solana.PublicKey{}, false
		case 1, 2:
			return identity, true
		default:
			return other, true
		}
	}
	for _, tc := range []struct {
		through uint64
		rows    []replay.LeaderOutcomeCarrier
		parent  *replay.CertificateFoldEvidence
		lookup  func(uint64) (solana.PublicKey, bool)
	}{
		{0, []replay.LeaderOutcomeCarrier{{CertificateFoldEvidence: anchor}}, nil, lookup},
		{20, []replay.LeaderOutcomeCarrier{child}, &anchor, lookup},
		{20, []replay.LeaderOutcomeCarrier{child}, nil, lookup},
		{511, nil, nil, nil},
		{math.MaxUint64, nil, nil, lookup},
	} {
		s := replay.ComputeLeaderOutcomes(identity, tc.through, tc.rows, tc.parent, tc.lookup)
		v := LeaderOutcomes{HasWindow: s.HasWindow, WindowStart: s.WindowStart, WindowEnd: s.WindowEnd, HasCoveredRange: s.HasCoveredRange,
			CoveredStart: s.CoveredStart, CoveredEnd: s.CoveredEnd, Produced: s.Produced, SelectedForkSkipped: s.SelectedForkSkipped,
			ScheduledUnknown: s.ScheduledUnknown, UnknownScheduleSlots: s.UnknownScheduleSlots, UnknownAncestrySlots: s.UnknownAncestrySlots, CoverageIncomplete: s.CoverageIncomplete}
		if !validLeaderOutcomeWindow(&v, &tc.through) {
			t.Fatalf("producer result rejected at %d: %+v", tc.through, s)
		}
	}
}

func TestLeaderOutcomeWindowValidation(t *testing.T) {
	through := uint64(10)
	valid := LeaderOutcomes{HasWindow: true, WindowEnd: through, HasCoveredRange: true, CoveredEnd: through,
		Produced: 3, SelectedForkSkipped: 1, ScheduledUnknown: 2, UnknownScheduleSlots: 1, UnknownAncestrySlots: 2, CoverageIncomplete: true}
	if !validLeaderOutcomeWindow(&valid, &through) {
		t.Fatal("valid overlapping unknown counts rejected")
	}
	for name, change := range map[string]func(*LeaderOutcomes){
		"reversed window":     func(v *LeaderOutcomes) { v.WindowStart = 11 },
		"future window":       func(v *LeaderOutcomes) { v.WindowEnd = 11 },
		"overflow count":      func(v *LeaderOutcomes) { v.Produced = math.MaxUint64 },
		"unknown schedule":    func(v *LeaderOutcomes) { v.UnknownScheduleSlots = 12 },
		"unknown ancestry":    func(v *LeaderOutcomes) { v.UnknownAncestrySlots = 12 },
		"unknown assignment":  func(v *LeaderOutcomes) { v.ScheduledUnknown = 3 },
		"contradictory cover": func(v *LeaderOutcomes) { v.CoverageIncomplete = false },
		"missing range":       func(v *LeaderOutcomes) { v.HasCoveredRange = false },
		"bad range":           func(v *LeaderOutcomes) { v.CoveredStart = 8; v.CoveredEnd = 7 },
		"narrow range":        func(v *LeaderOutcomes) { v.CoveredStart = 9 },
	} {
		t.Run(name, func(t *testing.T) {
			v := valid
			change(&v)
			if validLeaderOutcomeWindow(&v, &through) {
				t.Fatal("invalid window accepted")
			}
		})
	}
	if validLeaderOutcomeWindow(&valid, nil) {
		t.Fatal("window without durable slot accepted")
	}
	wide := LeaderOutcomes{HasWindow: true, WindowEnd: 512, CoverageIncomplete: true}
	wideDurable := uint64(512)
	if validLeaderOutcomeWindow(&wide, &wideDurable) {
		t.Fatal("window longer than 512 slots accepted")
	}
	unknown := LeaderOutcomes{HasWindow: true, WindowEnd: through, ScheduledUnknown: 11, UnknownAncestrySlots: 11, CoverageIncomplete: true}
	if !validLeaderOutcomeWindow(&unknown, &through) || !validLeaderOutcomeWindow(&LeaderOutcomes{}, nil) {
		t.Fatal("unknown or absent window rejected")
	}
	// Anonymous counts from two earlier isolated-node observations, not live state.
	for _, observed := range []LeaderOutcomes{
		{HasWindow: true, WindowStart: 622, WindowEnd: 1133, HasCoveredRange: true, CoveredStart: 981, CoveredEnd: 1133,
			SelectedForkSkipped: 12, ScheduledUnknown: 28, UnknownScheduleSlots: 146, UnknownAncestrySlots: 359, CoverageIncomplete: true},
		{HasWindow: true, WindowStart: 770, WindowEnd: 1281, HasCoveredRange: true, CoveredStart: 981, CoveredEnd: 1281,
			Produced: 16, SelectedForkSkipped: 12, ScheduledUnknown: 28, UnknownAncestrySlots: 211, CoverageIncomplete: true},
	} {
		if !validLeaderOutcomeWindow(&observed, &observed.WindowEnd) {
			t.Fatalf("real observed window rejected: %+v", observed)
		}
	}
}

func TestPublicLeaderProjection(t *testing.T) {
	now := time.Now().UTC()
	fixture := func() Snapshot {
		s := publicTestSnapshot(now)
		s.Replay.StartedAt = now.Add(-time.Hour)
		s.Replay.LeaderOutcomes = &LeaderOutcomes{SampledAt: now, Provenance: "selected_and_folded", Identity: s.Consensus.Voting.Identity,
			HasWindow: true, WindowStart: 1<<53 + 1 - 511, WindowEnd: 1<<53 + 1,
			UnknownScheduleSlots: 512, UnknownAncestrySlots: 512, CoverageIncomplete: true}
		return s
	}
	s := fixture()
	p, raw := publicValue(t, &s, "fresh", now)
	if p.Replay.LeaderOutcomes == nil || p.Replay.LeaderOutcomes.WindowEnd != 1<<53+1 {
		t.Fatal("leader outcome missing or rounded")
	}
	var wire map[string]any
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	fields := wire["replay"].(map[string]any)["leader_outcomes"].(map[string]any)
	want := []string{"state", "sampled_at", "provenance", "identity", "has_window", "window_start", "window_end", "has_covered_range", "covered_start", "covered_end", "produced", "selected_fork_skipped", "scheduled_unknown", "unknown_schedule_slots", "unknown_ancestry_slots", "coverage_incomplete"}
	got := make([]string, 0, len(fields))
	for k := range fields {
		got = append(got, k)
	}
	sort.Strings(want)
	sort.Strings(got)
	if !reflect.DeepEqual(got, want) || fields["window_end"] != "9007199254740993" {
		t.Fatalf("fields or precision: %v", fields)
	}
	s.Replay.LeaderOutcomes.SampledAt = now.Add(-31 * time.Second)
	p, _ = publicValue(t, &s, "fresh", now)
	if p.Replay.LeaderOutcomes == nil || p.Replay.LeaderOutcomes.State != "stale" {
		t.Fatal("leader freshness")
	}
	s = fixture()
	s.Consensus.Voting.SampledAt = now.Add(-31 * time.Second)
	p, _ = publicValue(t, &s, "fresh", now)
	if p.Replay.LeaderOutcomes == nil || p.Replay.LeaderOutcomes.State != "stale" {
		t.Fatal("voter freshness")
	}
	for _, mutate := range []func(*Snapshot){
		func(s *Snapshot) { s.Replay.LeaderOutcomes.Identity = "old" },
		func(s *Snapshot) { s.Replay.LeaderOutcomes.Provenance = "unknown" },
		func(s *Snapshot) { s.Replay.LeaderOutcomes.SampledAt = time.Time{} },
		func(s *Snapshot) { s.Consensus.Voting = nil },
		func(s *Snapshot) { s.Consensus.Voting.Identity = "old" },
		func(s *Snapshot) { s.Mode = "verifying" },
		func(s *Snapshot) { s.Alpenglow = false },
	} {
		s = fixture()
		mutate(&s)
		p, _ = publicValue(t, &s, "fresh", now)
		if p.Replay.LeaderOutcomes != nil {
			t.Fatal("invalid leader outcome published")
		}
	}
}

func TestLeaderOutcomeSnapshotBudgets(t *testing.T) {
	now := sizingTime(time.Now())
	s := fullTestSnapshot(now)
	b, err := json.Marshal(s)
	if err != nil || len(b) > MaxPrivateSnapshotBytes || s.Replay.LeaderOutcomes.WindowEnd != math.MaxUint64 {
		t.Fatalf("private bytes=%d err=%v", len(b), err)
	}
	s = publicTestSnapshot(now)
	s.Replay.LeaderOutcomes = &LeaderOutcomes{SampledAt: now, Provenance: "selected_and_folded", Identity: s.Consensus.Voting.Identity,
		HasWindow: true, WindowStart: math.MaxUint64 - 511, WindowEnd: math.MaxUint64,
		HasCoveredRange: true, CoveredStart: math.MaxUint64 - 511, CoveredEnd: math.MaxUint64,
		Produced: 256, SelectedForkSkipped: 256}
	s.Replay.CertificateOutcomes = validCertificateOutcomeFixture(now, s.Consensus.Voting.VoteAccount)
	s.Replay.Phase = "running"
	s.Replay.WorkCountersSaturated = false
	var acc Throughput
	var throughput PublicThroughput
	for i := 0; i < throughputSamples; i++ {
		s.SampledAt = now.Add(time.Duration(i) * time.Second)
		s.Replay.SampledAt = s.SampledAt
		s.Replay.ExecutedTransactions = uint64(i) * (math.MaxUint64 / throughputSamples)
		s.Replay.ExecutedComputeUnits = s.Replay.ExecutedTransactions
		throughput = acc.Observe(&s, "fresh", s.SampledAt)
	}
	b, err = encodePublicSnapshot(&s, "fresh", s.SampledAt, &throughput, nil, nil, nil)
	if err != nil || len(b) > MaxSnapshotBytes || len(throughput.History) != throughputSamples-1 {
		t.Fatalf("public bytes=%d err=%v", len(b), err)
	}
	var p PublicSnapshot
	if err := json.Unmarshal(b, &p); err != nil || p.Replay == nil || p.Replay.LeaderOutcomes == nil || p.Replay.CertificateOutcomes == nil {
		t.Fatalf("public outcome groups missing: %v", err)
	}
}
