package dashboard

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"
)

func TestThroughputRejectsReplayBeyondClockTolerance(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s := throughputFixture(now)
	var acc Throughput
	acc.Observe(&s, "fresh", now)
	now = now.Add(time.Second)
	s.SampledAt = now.Add(time.Second)
	s.Replay.SampledAt = now.Add(2 * time.Second)
	s.Replay.ExecutedTransactions++
	if got := acc.Observe(&s, "fresh", now); got.State != "unavailable" || got.Samples != 0 {
		t.Fatalf("future replay observation accepted: %+v", got)
	}
	acc = Throughput{}
	s = throughputFixture(now)
	acc.Observe(&s, "fresh", now)
	now = now.Add(time.Second)
	s.SampledAt = now
	s.Replay.SampledAt = now.Add(time.Second)
	s.Replay.ExecutedTransactions++
	if got := acc.Observe(&s, "fresh", now); got.State != "available" {
		t.Fatalf("observation at tolerance rejected: %+v", got)
	}
}

func TestThroughputBoundedAndDetached(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s := throughputFixture(at)
	var acc Throughput
	var v PublicThroughput
	for i := 0; i < 40; i++ {
		s.SampledAt = at.Add(time.Duration(i) * time.Second)
		s.Replay.SampledAt = s.SampledAt
		s.Replay.ExecutedTransactions = uint64(i)
		v = acc.Observe(&s, "fresh", s.SampledAt)
	}
	if v.Samples != 16 || len(v.History) != 15 || v.DurationSeconds != 15 || *v.Transactions != 15 {
		t.Fatalf("window not bounded: %+v", v)
	}
	v.History[0].Transactions = 999
	*v.Transactions = 999
	*v.WindowStart = time.Time{}
	again := acc.Observe(&s, "fresh", s.SampledAt)
	if again.History[0].Transactions != 1 || *again.Transactions != 15 || again.WindowStart.IsZero() {
		t.Fatalf("view aliases internal state: %+v", again)
	}
}

func throughputFixture(at time.Time) Snapshot {
	s := testSnapshot(at)
	s.Replay = &Replay{Attempt: 1, StartedAt: at.Add(-time.Second), SampledAt: at, Phase: "running"}
	return s
}

func TestThroughputCountsCumulativeWorkAndPreciseDeltas(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s := throughputFixture(at)
	s.Replay.ExecutedTransactions = 1<<53 + 9
	s.Replay.ExecutedComputeUnits = 1<<53 + 100
	var acc Throughput
	first := acc.Observe(&s, "fresh", at)
	if first.State != "unavailable" || first.Samples != 1 || first.TransactionsPerSecond != nil {
		t.Fatalf("baseline: %+v", first)
	}
	// Several completions and a rewind occurred between polls. Only the cumulative
	// successful-work totals, not the last block or rewind count, determine rate.
	s.SampledAt = at.Add(2 * time.Second)
	s.Replay.SampledAt = s.SampledAt
	s.Replay.ExecutedTransactions += 7
	s.Replay.ExecutedComputeUnits += 11
	s.Replay.Rewinds = 1
	s.Replay.Completed = &CompletedBlock{Transactions: 2, ComputeUnits: 3}
	v := acc.Observe(&s, "fresh", s.SampledAt)
	if v.State != "available" || v.Samples != 2 || v.DurationSeconds != 2 || *v.Transactions != 7 || *v.ComputeUnits != 11 || *v.TransactionsPerSecond != 3.5 || *v.ComputeUnitsPerSecond != 5.5 {
		t.Fatalf("wrong cumulative rate: %+v", v)
	}
	if len(v.History) != 1 || v.History[0].Transactions != 7 || !v.WindowStart.Equal(at) || !v.WindowEnd.Equal(s.SampledAt) {
		t.Fatalf("wrong window: %+v", v)
	}
	encoded, err := json.Marshal(v)
	if err != nil || !strings.Contains(string(encoded), `"transactions":"7"`) {
		t.Fatalf("integer was not encoded as a decimal string: %s, %v", encoded, err)
	}
	// A measured skipped-slot interval with unchanged work is a real zero.
	s.SampledAt = s.SampledAt.Add(time.Second)
	s.Replay.SampledAt = s.SampledAt
	s.Replay.SkippedSlots++
	v = acc.Observe(&s, "fresh", s.SampledAt)
	if len(v.History) != 2 || v.History[1].Transactions != 0 || v.History[1].TransactionsPerSecond != 0 {
		t.Fatalf("not a measured zero: %+v", v)
	}
	duplicate := acc.Observe(&s, "fresh", s.SampledAt)
	if duplicate.Samples != v.Samples {
		t.Fatalf("duplicate added sample: %+v", duplicate)
	}
}

func TestPublicThroughputUsesReplayObservationTimes(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s := throughputFixture(at)
	c := newCollector("/unused")
	defer c.client.CloseIdleConnections()
	c.public = true
	read := func() PublicThroughput {
		t.Helper()
		encoded, err := c.encode(&s, "fresh", s.SampledAt)
		if err != nil {
			t.Fatal(err)
		}
		var snapshot PublicSnapshot
		if err := json.Unmarshal(encoded.publicJSON, &snapshot); err != nil || snapshot.Throughput == nil {
			t.Fatalf("public throughput: %v", err)
		}
		return *snapshot.Throughput
	}
	read()
	s.SampledAt = at.Add(time.Second)
	if v := read(); v.State != "unavailable" || v.Samples != 1 {
		t.Fatalf("duplicate source became a public interval: %+v", v)
	}
	s.Replay.SampledAt = at.Add(2 * time.Second)
	s.SampledAt = at.Add(2500 * time.Millisecond)
	s.Replay.ExecutedTransactions = 8
	if v := read(); v.State != "available" || v.DurationSeconds != 2 || *v.TransactionsPerSecond != 4 || !v.WindowEnd.Equal(s.Replay.SampledAt) {
		t.Fatalf("public rate does not use source times: %+v", v)
	}
}

func TestThroughputResetsAndUnavailableCoverage(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, test := range []struct {
		name        string
		change      func(*Snapshot)
		state       string
		wantSamples int
	}{
		{"run", func(s *Snapshot) { s.RunID = "new" }, "fresh", 1},
		{"identity", func(s *Snapshot) { x := "identity"; s.IdentityKey = &x }, "fresh", 1},
		{"genesis", func(s *Snapshot) { x := "genesis"; s.GenesisHash = &x }, "fresh", 1},
		{"attempt", func(s *Snapshot) { s.Replay.Attempt++ }, "fresh", 1},
		{"attempt-start", func(s *Snapshot) { s.Replay.StartedAt = s.Replay.StartedAt.Add(time.Millisecond) }, "fresh", 1},
		{"counter-reset", func(s *Snapshot) { s.Replay.ExecutedTransactions = 0 }, "fresh", 1},
		{"compute-reset", func(s *Snapshot) { s.Replay.ExecutedComputeUnits = 0 }, "fresh", 1},
		{"saturated", func(s *Snapshot) { s.Replay.WorkCountersSaturated = true }, "fresh", 0},
		{"not-running", func(s *Snapshot) { s.Replay.Phase = "stopped" }, "fresh", 0},
		{"missing-replay", func(s *Snapshot) { s.Replay = nil }, "fresh", 0},
		{"stale-source", func(*Snapshot) {}, "stale", 0},
		{"feed-gap", func(s *Snapshot) { s.SampledAt = s.SampledAt.Add(4 * time.Second); s.Replay.SampledAt = s.SampledAt }, "fresh", 1},
		{"activity-gap", func(s *Snapshot) { s.SampledAt = s.SampledAt.Add(4 * time.Second) }, "fresh", 0},
		{"clock-reversal", func(s *Snapshot) {
			s.SampledAt = s.SampledAt.Add(-1500 * time.Millisecond)
			s.Replay.SampledAt = s.SampledAt
		}, "fresh", 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := throughputFixture(at)
			s.Replay.ExecutedTransactions = 10
			s.Replay.ExecutedComputeUnits = 10
			var acc Throughput
			acc.Observe(&s, "fresh", at)
			s.SampledAt = at.Add(time.Second)
			s.Replay.SampledAt = s.SampledAt
			test.change(&s)
			v := acc.Observe(&s, test.state, s.SampledAt)
			if v.State != "unavailable" || v.Samples != test.wantSamples || v.TransactionsPerSecond != nil {
				t.Fatalf("reset: %+v", v)
			}
		})
	}
	s := throughputFixture(at)
	var acc Throughput
	acc.Observe(&s, "fresh", at)
	s.Replay.ExecutedTransactions++
	if v := acc.Observe(&s, "fresh", at); v.Samples != 0 {
		t.Fatalf("changed duplicate accepted: %+v", v)
	}
	s.Replay.ExecutedTransactions = math.MaxUint64
	s.Replay.WorkCountersSaturated = true
	if v := acc.Observe(&s, "fresh", at); v.Samples != 0 {
		t.Fatalf("overflow accepted: %+v", v)
	}
	s = throughputFixture(at)
	acc.Observe(&s, "fresh", at)
	if v := acc.Observe(&s, "fresh", at.Add(4*time.Second)); v.Samples != 0 {
		t.Fatalf("unchanged feed retained coverage past replay gap: %+v", v)
	}
}

func activityFixture(at time.Time) Snapshot {
	s := slotHistoryFixture(at)
	s.Replay.ChainActivity = &ChainActivity{SampledAt: at, Available: true, AnchorSlot: math.MaxUint64 - 10, LastSlot: math.MaxUint64,
		StartTime: 1000, EndTime: 1010, Blocks: 9, Transactions: 20, NonVoteTransactions: 18, FailedTransactions: 3, FailedNonVote: 2, ComputeUnits: 3000}
	return s
}

func TestPublicChainActivityExactCountsAndDistinctTime(t *testing.T) {
	at := time.Now().UTC()
	s := activityFixture(at)
	p, raw := publicValue(t, &s, "fresh", at)
	a := p.Replay.ChainActivity
	if a == nil || a.Interval == nil || a.Provenance != "selected_and_folded" || a.TimeSource != "bank_clock" || a.State != "fresh" {
		t.Fatalf("missing chain interval: %+v", a)
	}
	i := *a.Interval
	if i.LastSlot != math.MaxUint64 || i.Transactions != 20 || i.TransactionsPerSec != 2 || i.NonVotePerSec != 1.8 || i.FailedPerSec != .3 || i.ComputeUnitsPerSec != 300 ||
		!strings.Contains(string(raw), `"last_slot":"18446744073709551615"`) {
		t.Fatalf("count/rate/precision mismatch: %+v", i)
	}
	s.Replay.ChainActivity.Transactions = 99
	if *a.Interval != i {
		t.Fatal("projection aliases producer")
	}
	if got := publicChainActivity(&s, "fresh", at.Add(31*time.Second)); got.State != "stale" {
		t.Fatal("stopped observation remains fresh")
	}
	if got := publicChainActivity(&s, "stale", at); got.State != "stale" {
		t.Fatal("stale source promoted")
	}
	s.Replay.ChainActivity.Available = false
	if got := publicChainActivity(&s, "fresh", at); got == nil || got.Interval != nil {
		t.Fatal("unknown interval became zero activity")
	}
	p, _ = publicValue(t, &s, "unavailable", at)
	if p.Replay != nil {
		t.Fatal("unavailable source retained activity")
	}
}

func TestPublicChainActivityRejectsInvalidIntervals(t *testing.T) {
	at := time.Now().UTC()
	for name, change := range map[string]func(*Snapshot){
		"classic":                func(s *Snapshot) { s.Alpenglow = false },
		"not durable":            func(s *Snapshot) { s.Replay.DurableSlot = nil },
		"future slot":            func(s *Snapshot) { *s.Replay.DurableSlot-- },
		"empty interval":         func(s *Snapshot) { s.Replay.ChainActivity.StartTime = 1010 },
		"negative time":          func(s *Snapshot) { s.Replay.ChainActivity.StartTime = -1 },
		"reversed slots":         func(s *Snapshot) { s.Replay.ChainActivity.LastSlot = 1 },
		"too many blocks":        func(s *Snapshot) { s.Replay.ChainActivity.Blocks = 512 },
		"more blocks than slots": func(s *Snapshot) { s.Replay.ChainActivity.Blocks = 11 },
		"no blocks":              func(s *Snapshot) { s.Replay.ChainActivity.Blocks = 0 },
		"invalid nonvote":        func(s *Snapshot) { s.Replay.ChainActivity.NonVoteTransactions = 21 },
		"invalid failures":       func(s *Snapshot) { s.Replay.ChainActivity.FailedTransactions = 21 },
		"invalid failed nonvote": func(s *Snapshot) { s.Replay.ChainActivity.FailedNonVote = 4 },
		"invalid failed votes":   func(s *Snapshot) { s.Replay.ChainActivity.FailedNonVote = 0 },
		"future sample":          func(s *Snapshot) { s.Replay.ChainActivity.SampledAt = at.Add(2 * time.Second) },
		"old attempt":            func(s *Snapshot) { s.Replay.ChainActivity.SampledAt = s.Replay.StartedAt.Add(-time.Second) },
		"old run":                func(s *Snapshot) { s.StartedAt = at },
	} {
		t.Run(name, func(t *testing.T) {
			s := activityFixture(at)
			change(&s)
			if got := publicChainActivity(&s, "fresh", at); got != nil {
				t.Fatalf("invalid projection: %+v", got)
			}
		})
	}
}

func TestChainActivityCollectorSourceLossAndReplacement(t *testing.T) {
	path, body := fixtureFeed(t)
	c := newCollector(path)
	c.public = true
	defer c.client.CloseIdleConnections()
	at := time.Now().UTC()
	s := activityFixture(at)
	setFixture(t, body, s)
	c.poll(context.Background(), at)
	var first PublicSnapshot
	if err := json.Unmarshal(c.latest.Load().publicJSON, &first); err != nil {
		t.Fatal(err)
	}
	if first.Replay.ChainActivity.Interval.Transactions != 20 {
		t.Fatal("collector lost exact interval")
	}
	body.Store(nil)
	c.poll(context.Background(), at.Add(time.Second))
	var stale PublicSnapshot
	if err := json.Unmarshal(c.latest.Load().publicJSON, &stale); err != nil {
		t.Fatal(err)
	}
	if stale.Replay.ChainActivity.State != "stale" {
		t.Fatal("broken feed kept activity fresh")
	}
	s.RunID = "replacement"
	s.SampledAt = at.Add(time.Millisecond)
	s.Replay.ChainActivity = nil
	setFixture(t, body, s)
	c.poll(context.Background(), at.Add(2*time.Second))
	var next PublicSnapshot
	if err := json.Unmarshal(c.latest.Load().publicJSON, &next); err != nil {
		t.Fatal(err)
	}
	if next.Replay.ChainActivity != nil {
		t.Fatal("old node's interval survived replacement")
	}
}
