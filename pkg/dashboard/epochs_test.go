package dashboard

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"
)

func epochFixture(at time.Time) Snapshot {
	s := publicTestSnapshot(at)
	s.Replay.StartedAt = at.Add(-time.Minute)
	s.StartedAt = s.Replay.StartedAt.Add(-time.Minute)
	durable := uint64(39)
	s.Replay.DurableSlot = &durable
	s.Replay.EpochOutcomes = &EpochOutcomes{SampledAt: at, Identity: *s.IdentityKey, VoteAccount: s.Consensus.Voting.VoteAccount, Through: 39,
		Epochs: []EpochOutcome{
			{Epoch: 1, FirstSlot: 32, LastSlot: 63, Leaders: &EpochLeaderWindow{First: 32, Last: 39, Produced: 8}},
			{Epoch: 0, FirstSlot: 0, LastSlot: 31, Leaders: &EpochLeaderWindow{First: 0, Last: 31, Produced: 30, Skipped: 2, CompleteEpoch: true}, Rewards: &EpochRewardWindow{First: 0, Last: 31, Included: 29, Excluded: 2, Ineligible: 1, CompleteEpoch: true}},
		}}
	return s
}

func TestPublicEpochOutcomesCoverageAndBinding(t *testing.T) {
	at := time.Now().UTC()
	s := epochFixture(at)
	p, _ := publicValue(t, &s, "fresh", at)
	e := p.Replay.EpochOutcomes
	if e == nil || len(e.Epochs) != 2 || !e.Epochs[1].Rewards.CompleteEpoch || e.Epochs[0].Rewards != nil || e.Epochs[0].Leaders.CompleteEpoch {
		t.Fatalf("wrong coverage: %+v", e)
	}
	s.Replay.EpochOutcomes.Epochs[1].Rewards.Included = 0
	if e.Epochs[1].Rewards.Included != 29 {
		t.Fatal("reward projection aliases source")
	}
	s.Replay.EpochOutcomes.Epochs[1].Leaders.Produced = 0
	if e.Epochs[1].Leaders.Produced != 30 {
		t.Fatal("leader projection aliases source")
	}
	s = epochFixture(at)
	p, _ = publicValue(t, &s, "fresh", at.Add(31*time.Second))
	if p.Replay.EpochOutcomes.State != "stale" {
		t.Fatal("old epoch observation is fresh")
	}
	s.Replay.EpochOutcomes.SampledAt = at
	s.Consensus.Voting.SampledAt = at.Add(-time.Minute)
	p, _ = publicValue(t, &s, "fresh", at)
	if p.Replay.EpochOutcomes.State != "stale" {
		t.Fatal("stale voter binding promoted")
	}
}

func TestPublicEpochOutcomesRejectInvalidRangesAndCounts(t *testing.T) {
	at := time.Now().UTC()
	for name, change := range map[string]func(*Snapshot){
		"classic":                           func(s *Snapshot) { s.Alpenglow = false },
		"verifying":                         func(s *Snapshot) { s.Mode = "verifying" },
		"identity":                          func(s *Snapshot) { s.Replay.EpochOutcomes.Identity = "different" },
		"vote":                              func(s *Snapshot) { s.Replay.EpochOutcomes.VoteAccount = "different" },
		"future sample":                     func(s *Snapshot) { s.Replay.EpochOutcomes.SampledAt = at.Add(2 * time.Second) },
		"old attempt":                       func(s *Snapshot) { s.Replay.EpochOutcomes.SampledAt = s.Replay.StartedAt.Add(-time.Second) },
		"old run":                           func(s *Snapshot) { s.StartedAt = at },
		"future fold":                       func(s *Snapshot) { s.Replay.EpochOutcomes.Through = 40 },
		"no durable":                        func(s *Snapshot) { s.Replay.DurableSlot = nil },
		"too many epochs":                   func(s *Snapshot) { e := s.Replay.EpochOutcomes; e.Epochs = append(e.Epochs, e.Epochs[1]) },
		"wrong epoch":                       func(s *Snapshot) { s.Replay.EpochOutcomes.Epochs[1].Epoch = 1 },
		"overlapping epoch":                 func(s *Snapshot) { s.Replay.EpochOutcomes.Epochs[1].LastSlot = 32 },
		"wrong current epoch":               func(s *Snapshot) { s.Replay.EpochOutcomes.Epochs[0].FirstSlot = 40 },
		"leader overcount":                  func(s *Snapshot) { s.Replay.EpochOutcomes.Epochs[0].Leaders.Produced = 9 },
		"leader unknown schedule":           func(s *Snapshot) { s.Replay.EpochOutcomes.Epochs[0].Leaders.UnknownSchedule = 1 },
		"leader unknown ancestry":           func(s *Snapshot) { s.Replay.EpochOutcomes.Epochs[1].Leaders.UnknownAncestry = 1 },
		"partial known and unknown overlap": func(s *Snapshot) { s.Replay.EpochOutcomes.Epochs[0].Leaders.UnknownAncestry = 8 },
		"leader partial complete":           func(s *Snapshot) { s.Replay.EpochOutcomes.Epochs[0].Leaders.CompleteEpoch = true },
		"reward missing count":              func(s *Snapshot) { s.Replay.EpochOutcomes.Epochs[1].Rewards.Included-- },
		"reward overflow":                   func(s *Snapshot) { s.Replay.EpochOutcomes.Epochs[1].Rewards.Included = math.MaxUint64 },
		"reward unknown complete":           func(s *Snapshot) { w := s.Replay.EpochOutcomes.Epochs[1].Rewards; w.Included--; w.Unknown++ },
		"reward reversed":                   func(s *Snapshot) { s.Replay.EpochOutcomes.Epochs[1].Rewards.First = 32 },
		"reward too recent": func(s *Snapshot) {
			s.Replay.EpochOutcomes.Epochs[0].Rewards = &EpochRewardWindow{First: 32, Last: 32, Included: 1}
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := epochFixture(at)
			change(&s)
			p, _ := publicValue(t, &s, "fresh", at)
			if p.Replay.EpochOutcomes != nil {
				t.Fatalf("invalid epoch data published: %+v", p.Replay.EpochOutcomes)
			}
		})
	}
}

func TestEpochCollectorStaleAndReplacement(t *testing.T) {
	path, body := fixtureFeed(t)
	c := newCollector(path)
	c.public = true
	defer c.client.CloseIdleConnections()
	at := time.Now().UTC()
	s := epochFixture(at)
	read := func() PublicSnapshot {
		t.Helper()
		var p PublicSnapshot
		if err := json.Unmarshal(c.latest.Load().publicJSON, &p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	setFixture(t, body, s)
	c.poll(context.Background(), at)
	if read().Replay.EpochOutcomes.Epochs[1].Rewards.Included != 29 {
		t.Fatal("transport changed reward count")
	}
	body.Store(nil)
	c.poll(context.Background(), at.Add(time.Second))
	if read().Replay.EpochOutcomes.State != "stale" {
		t.Fatal("source loss retained fresh epoch")
	}
	s.RunID = "replacement"
	s.SampledAt = at.Add(time.Millisecond)
	s.Replay.EpochOutcomes = nil
	setFixture(t, body, s)
	c.poll(context.Background(), at.Add(2*time.Second))
	if read().Replay.EpochOutcomes != nil {
		t.Fatal("replacement reused prior epoch evidence")
	}
}

func slotHistoryFixture(at time.Time) Snapshot {
	s := testSnapshot(at)
	s.Alpenglow = true
	end := uint64(math.MaxUint64)
	s.Replay = &Replay{StartedAt: at.Add(-time.Minute), SampledAt: at, DurableSlot: &end,
		SlotHistory: &SlotHistory{SampledAt: at, WindowStart: end - 31, WindowEnd: end, Outcomes: "p" + strings.Repeat("s", 30) + "?"}}
	return s
}

func TestPublicSlotHistoryBoundsPrecisionAndAge(t *testing.T) {
	at := time.Now().UTC()
	s := slotHistoryFixture(at)
	p, _ := publicValue(t, &s, "fresh", at)
	h := p.Replay.SlotHistory
	if h == nil || len(h.Slots) != 32 || h.Slots[0].Slot != math.MaxUint64-31 || h.Slots[31].Slot != math.MaxUint64 ||
		h.Slots[0].Outcome != "produced" || h.Slots[1].Outcome != "selected_fork_skipped" || h.Slots[31].Outcome != "unknown" ||
		!h.CoverageIncomplete || h.State != "fresh" || h.Provenance != "selected_and_folded" {
		t.Fatalf("bad bounded slot projection: %+v", h)
	}
	s.Replay.SlotHistory.Outcomes = strings.Repeat("p", 32)
	if h.Slots[31].Outcome != "unknown" {
		t.Fatal("projection aliases source")
	}
	if got := publicSlotHistory(&s, "fresh", at.Add(31*time.Second)); got == nil || got.State != "stale" {
		t.Fatal("stopped producer remained fresh")
	}
	if got := publicSlotHistory(&s, "stale", at); got == nil || got.State != "stale" {
		t.Fatal("stale source remained fresh")
	}
	p, _ = publicValue(t, &s, "unavailable", at)
	if p.Replay != nil {
		t.Fatal("unavailable source retained slot history")
	}
	s.Replay.SlotHistory.WindowStart, s.Replay.SlotHistory.WindowEnd, s.Replay.SlotHistory.Outcomes = 0, 0, "p"
	*s.Replay.DurableSlot = 0
	if got := publicSlotHistory(&s, "fresh", at); got == nil || len(got.Slots) != 1 || got.Slots[0].Slot != 0 {
		t.Fatal("known slot zero was discarded")
	}
}

func TestPublicSlotHistoryRejectsInvalidProducer(t *testing.T) {
	at := time.Now().UTC()
	cases := map[string]func(*Snapshot){
		"classic":       func(s *Snapshot) { s.Alpenglow = false },
		"missing":       func(s *Snapshot) { s.Replay.SlotHistory = nil },
		"not_durable":   func(s *Snapshot) { s.Replay.DurableSlot = nil },
		"future_slot":   func(s *Snapshot) { *s.Replay.DurableSlot-- },
		"reversed":      func(s *Snapshot) { s.Replay.SlotHistory.WindowEnd = 0 },
		"oversized":     func(s *Snapshot) { s.Replay.SlotHistory.WindowStart-- },
		"empty":         func(s *Snapshot) { s.Replay.SlotHistory.Outcomes = "" },
		"invalid_state": func(s *Snapshot) { s.Replay.SlotHistory.Outcomes = strings.Repeat("x", 32) },
		"no_sample":     func(s *Snapshot) { s.Replay.SlotHistory.SampledAt = time.Time{} },
		"future_sample": func(s *Snapshot) { s.Replay.SlotHistory.SampledAt = at.Add(2 * time.Second) },
		"prior_attempt": func(s *Snapshot) { s.Replay.StartedAt = at.Add(time.Second) },
		"prior_run":     func(s *Snapshot) { s.StartedAt = at },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			s := slotHistoryFixture(at)
			mutate(&s)
			if got := publicSlotHistory(&s, "fresh", at); got != nil {
				t.Fatalf("accepted invalid slot history: %+v", got)
			}
		})
	}
}
