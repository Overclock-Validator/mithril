package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func maximumReplayRecentSelected(at time.Time) *ReplayRecentSelected {
	v := &ReplayRecentSelected{Scope: "recent_selected_and_folded", ObservedAt: at.UTC(), WindowEntries: 512,
		SourceRecords: 256, CoverageIncomplete: false, Records: make([]ReplaySelectedRecord, ReplayRecentSelectedCapacity)}
	for i := range v.Records {
		r := maximumReplayLatestSelected(at)
		r.Slot = math.MaxUint64 - uint64(len(v.Records)-1-i)
		v.Records[i] = ReplaySelectedRecord{Slot: r.Slot, Bankhash: r.Bankhash, BlockID: r.BlockID, Gap: r.Gap, Facts: r.Facts}
	}
	return v
}

func TestReplayRecentSelectedWire(t *testing.T) {
	for _, count := range []int{0, 1} {
		c := replayDetailTestCore(count)
		c.LatestSelected = maximumReplayLatestSelected(c.CapturedAt)
		c.RecentSelected = maximumReplayRecentSelected(c.CapturedAt)
		p := replayDetailTestPrepared(t, c)
		m, err := decodeReplayDetailManifest([]byte(p.manifests[0]))
		if err != nil {
			t.Fatal(err)
		}
		rebuilt, err := replayDetailCoreFromRecords(m, c.Records)
		if err != nil || !reflect.DeepEqual(c, rebuilt) {
			t.Fatalf("recent metadata roundtrip: %v", err)
		}
		public, err := prepareReplayDetailPublic(replayDetailCursor{core: rebuilt, generation: p.generation}, c.CapturedAt)
		if err != nil || !strings.Contains(public.manifests[0], `"recent_selected"`) {
			t.Fatalf("public recent projection: %v", err)
		}
		before, _ := ReplayDetailGeneration(c)
		*rebuilt.RecentSelected.Records[0].Bankhash = "changed"
		if *m.RecentSelected.Records[0].Bankhash == "changed" {
			t.Fatal("core aliases decoded manifest")
		}
		c.RecentSelected.Records[0].Facts.Epoch--
		after, _ := ReplayDetailGeneration(c)
		if before == after {
			t.Fatal("older record was omitted from canonical generation")
		}
	}
	legacy := replayDetailTestCore(0)
	p := replayDetailTestPrepared(t, legacy)
	if strings.Contains(p.manifests[0], "recent_selected") {
		t.Fatal("legacy optional omission changed")
	}
	if _, err := decodeReplayDetailManifest([]byte(strings.Replace(p.manifests[0], `"exhausted":false`, `"exhausted":false,"recent_selected":null`, 1))); err == nil {
		t.Fatal("explicit null was accepted as omission")
	}
}

func TestReplayRecentSelectedValidation(t *testing.T) {
	at := replayDetailTestCore(0).CapturedAt
	for name, change := range map[string]func(*ReplayRecentSelected){
		"scope":      func(v *ReplayRecentSelected) { v.Scope = "all_blocks" },
		"date":       func(v *ReplayRecentSelected) { v.ObservedAt = time.Time{} },
		"window":     func(v *ReplayRecentSelected) { v.WindowEntries = 513 },
		"projection": func(v *ReplayRecentSelected) { v.SourceRecords-- },
		"count":      func(v *ReplayRecentSelected) { v.Records = v.Records[:7] },
		"duplicate":  func(v *ReplayRecentSelected) { v.Records[1].Slot = v.Records[0].Slot },
		"reverse":    func(v *ReplayRecentSelected) { v.Records[0], v.Records[1] = v.Records[1], v.Records[0] },
		"gap":        func(v *ReplayRecentSelected) { v.Records[0].Gap = true; v.Records[0].Facts = nil },
		"fees":       func(v *ReplayRecentSelected) { v.Records[0].Facts.Fees.PriorityLamports = math.MaxUint64 },
	} {
		t.Run(name, func(t *testing.T) {
			v := maximumReplayRecentSelected(at)
			change(v)
			if validReplayRecentSelected(v) {
				t.Fatal("accepted invalid recent subset")
			}
		})
	}
	v := maximumReplayRecentSelected(at)
	v.CoverageIncomplete, v.Records[0].Gap, v.Records[0].Facts = true, true, nil
	if !validReplayRecentSelected(v) {
		t.Fatal("explicit retained gap rejected")
	}
	latest := maximumReplayLatestSelected(at)
	if !validReplaySelectedMetadata(latest, v) {
		t.Fatal("matching newest sibling rejected")
	}
	for _, change := range []func(*ReplayRecentSelected){
		func(v *ReplayRecentSelected) { v.ObservedAt = v.ObservedAt.Add(time.Nanosecond) },
		func(v *ReplayRecentSelected) { v.Records[7].Facts.Epoch-- },
		func(v *ReplayRecentSelected) { v.Records[7].Gap = true; v.Records[7].Facts = nil },
	} {
		bad := cloneReplayRecentSelected(v)
		change(bad)
		if validReplaySelectedMetadata(latest, bad) {
			t.Fatal("contradictory newest sibling accepted")
		}
	}
	copy := cloneReplayRecentSelected(v)
	*copy.Records[1].Bankhash = "changed"
	copy.Records[1].Facts.LocalCost.BlockCost = 0
	if !validReplayRecentSelected(v) {
		t.Fatal("cloned recent records alias the source")
	}
	empty := &ReplayRecentSelected{Scope: "recent_selected_and_folded", ObservedAt: at, Records: []ReplaySelectedRecord{}}
	if !validReplayRecentSelected(empty) {
		t.Fatal("known empty source rejected")
	}
	if validReplaySelectedMetadata(latest, empty) || validReplaySelectedMetadata(nil, v) || !validReplaySelectedMetadata(nil, empty) {
		t.Fatal("latest/recent presence contradicts source-window knownness")
	}
}

func maximumReplayLatestSelected(at time.Time) *ReplayLatestSelected {
	hash := "JEKNVnkbo3jma5nREBBJCDoXFVeKkD56V3xKrvRmWxFG"
	return &ReplayLatestSelected{Scope: "latest_selected_and_folded", ObservedAt: at.UTC(), Slot: math.MaxUint64,
		Bankhash: &hash, BlockID: &hash, Facts: &ReplaySelectedFacts{ReplayResultAt: at.UTC(), Epoch: math.MaxUint64,
			ExecutionLeader: &hash, FromLocalProduction: true, Transactions: ReplaySelectedCounts{
				Total: math.MaxUint64, NonVote: math.MaxUint64, Failed: math.MaxUint64, NonVoteFailed: math.MaxUint64, Saturated: true},
			Fees:      &ReplaySelectedFees{ExecutionLamports: 10000000000000000000, PriorityLamports: math.MaxUint64 - 10000000000000000000, TotalLamports: math.MaxUint64},
			LocalCost: &ReplaySelectedCost{BlockCost: math.MaxUint64, BlockCostLimit: math.MaxUint64}}}
}

func TestReplayLatestSelectedWireAndLegacy(t *testing.T) {
	for _, count := range []int{0, 1} {
		core := replayDetailTestCore(count)
		legacy := replayDetailTestPrepared(t, core)
		if bytes.Contains([]byte(legacy.manifests[0]), []byte("latest_selected")) {
			t.Fatal("legacy omission was lost")
		}
		core.LatestSelected = maximumReplayLatestSelected(core.CapturedAt)
		// Historical wall dates are not used to manufacture duration ordering.
		core.LatestSelected.ObservedAt = core.CapturedAt.Add(-time.Second)
		p := replayDetailTestPrepared(t, core)
		if p.generation == legacy.generation {
			t.Fatal("selected facts were excluded from generation")
		}
		m, err := decodeReplayDetailManifest([]byte(p.manifests[0]))
		if err != nil {
			t.Fatal(err)
		}
		restored, err := replayDetailCoreFromRecords(m, core.Records)
		if err != nil || !reflect.DeepEqual(restored.LatestSelected, core.LatestSelected) {
			t.Fatal("selected metadata did not round trip", err)
		}
		public, err := prepareReplayDetailPublic(replayDetailCursor{core: restored, generation: p.generation}, core.CapturedAt)
		if err != nil {
			t.Fatal(err)
		}
		var dto PublicReplayDetailManifest
		if json.Unmarshal([]byte(public.manifests[0]), &dto) != nil || !reflect.DeepEqual(dto.LatestSelected, restored.LatestSelected) {
			t.Fatal("public manifest lost selected metadata")
		}
		*core.LatestSelected.Bankhash = "changed"
		core.LatestSelected.Facts.Transactions.Total = 0
		core.LatestSelected.Facts.Fees.TotalLamports = 0
		core.LatestSelected.Facts.LocalCost.BlockCost = 0
		if !validReplayLatestSelected(restored.LatestSelected) {
			t.Fatal("restored metadata aliases its source")
		}
		m.LatestSelected.Slot--
		if _, err := replayDetailCoreFromRecords(m, core.Records); err == nil {
			t.Fatal("tampered selected metadata retained its digest")
		}
		bad := strings.Replace(string(legacy.manifests[0]), `"exhausted":false`, `"exhausted":false,"latest_selected":null`, 1)
		if _, err := decodeReplayDetailManifest([]byte(bad)); err == nil {
			t.Fatal("explicit null replaced canonical optional omission")
		}
	}
}

func TestReplayLatestSelectedKnownness(t *testing.T) {
	at := replayDetailTestCore(0).CapturedAt
	for name, change := range map[string]func(*ReplayLatestSelected){
		"scope":          func(s *ReplayLatestSelected) { s.Scope = "finalized" },
		"date":           func(s *ReplayLatestSelected) { s.ObservedAt = time.Time{} },
		"bank missing":   func(s *ReplayLatestSelected) { s.Bankhash = nil },
		"block missing":  func(s *ReplayLatestSelected) { s.BlockID = nil },
		"zero hash":      func(s *ReplayLatestSelected) { v := strings.Repeat("1", 32); s.Bankhash = &v },
		"zero leader":    func(s *ReplayLatestSelected) { v := strings.Repeat("1", 32); s.Facts.ExecutionLeader = &v },
		"facts missing":  func(s *ReplayLatestSelected) { s.Facts = nil },
		"gap with facts": func(s *ReplayLatestSelected) { s.Gap = true },
		"counts":         func(s *ReplayLatestSelected) { s.Facts.Transactions.Total = 0 },
		"fee overflow":   func(s *ReplayLatestSelected) { s.Facts.Fees.PriorityLamports = math.MaxUint64 },
		"fee sum":        func(s *ReplayLatestSelected) { s.Facts.Fees.TotalLamports = 0 },
		"remote cost":    func(s *ReplayLatestSelected) { s.Facts.FromLocalProduction = false },
	} {
		t.Run(name, func(t *testing.T) {
			s := maximumReplayLatestSelected(at)
			change(s)
			if validReplayLatestSelected(s) {
				t.Fatal("invalid facts were admitted")
			}
		})
	}
	s := maximumReplayLatestSelected(at)
	s.Facts.ExecutionLeader = nil
	s.Facts.Fees = &ReplaySelectedFees{}
	zero := uint64(0)
	s.Facts.Fees.BurnedLamports = &zero
	s.Facts.LocalCost = &ReplaySelectedCost{BlockCost: 2, BlockCostLimit: 1}
	if !validReplayLatestSelected(s) {
		t.Fatal("unknown leader, known-zero fees or over-limit native cost erased known facts")
	}
	*cloneReplayLatestSelected(s).Facts.Fees.BurnedLamports = 1
	if *s.Facts.Fees.BurnedLamports != 0 {
		t.Fatal("fee burn aliases cloned state")
	}
	bad := uint64(1)
	s.Facts.Fees.BurnedLamports = &bad
	if validReplayLatestSelected(s) {
		t.Fatal("burn exceeds charged fees")
	}
	s.Gap, s.Facts, s.Bankhash, s.BlockID = true, nil, nil, nil
	if !validReplayLatestSelected(s) {
		t.Fatal("gap fabricated a mandatory identifier")
	}
}

func TestReplayLatestSelectedReaderAdvanceAndOwnership(t *testing.T) {
	now := time.Now()
	core := replayDetailReaderWindow(0, 0, now)
	core.LatestSelected = maximumReplayLatestSelected(core.CapturedAt)
	core.LatestSelected.Slot = 41
	core.LatestSelected.Gap, core.LatestSelected.Facts = true, nil
	gate := replayDetailTestGate(core, now)
	r := replayDetailReaderFixture(t, core, now, "/unused")
	install := func(c ReplayDetailCore) *replayDetailCandidate {
		t.Helper()
		generation, err := ReplayDetailGeneration(c)
		if err != nil {
			t.Fatal(err)
		}
		candidate, reason := r.prepare(c, generation, gate, now, now.Add(30*time.Second), now)
		if reason != "" || r.commit(candidate, now) != "" {
			t.Fatal("reader refused selected metadata", reason)
		}
		return candidate
	}
	first := install(core)
	core.LatestSelected = maximumReplayLatestSelected(core.CapturedAt)
	core.LatestSelected.Slot = 42
	core.CapturedAt = core.CapturedAt.Add(time.Millisecond)
	second := install(core)
	if r.cursor.core.LatestSelected.Slot != core.LatestSelected.Slot || r.cursor.core.LatestSelected.Gap ||
		!first.cursor.core.LatestSelected.Gap {
		t.Fatal("latest observation was frozen or source mutation escaped")
	}
	second.cursor.core.LatestSelected.Gap = true
	if r.cursor.core.LatestSelected.Gap {
		t.Fatal("committed cursor aliases candidate")
	}
	core.LatestSelected = nil // Legacy/replaced producer may omit it again.
	core.CapturedAt = core.CapturedAt.Add(time.Millisecond)
	install(core)
	if r.cursor.core.LatestSelected != nil {
		t.Fatal("old selected metadata survived omission")
	}
}

func TestReplayLatestSelectedFeedPublic(t *testing.T) {
	core := replayDetailLiveCore(0)
	core.LatestSelected = maximumReplayLatestSelected(core.CapturedAt)
	core.RecentSelected = maximumReplayRecentSelected(core.CapturedAt)
	core.LatestSelected.Facts.Fees.BurnedLamports = new(uint64(math.MaxUint64))
	for i := range core.RecentSelected.Records {
		core.RecentSelected.Records[i].Facts.Fees.BurnedLamports = new(uint64(math.MaxUint64))
	}
	path := socketPath(t)
	feed, err := ListenFeedWithReplayDetails(context.Background(), path, "", func() Snapshot {
		return replayDetailLiveStatus(core)
	}, func(at time.Time) (ReplayDetailCore, error) {
		copy := core
		copy.CapturedAt = at.UTC()
		return copy, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(feed.Close)
	address, cancel, done := replayDetailPublicServer(t, path, PublicOptions{Resources: true, ReplayDetails: true})
	t.Cleanup(func() { replayDetailStopPublic(t, cancel, done) })
	deadline := time.Now().Add(3 * time.Second)
	for {
		status, body, header := replayDetailPublicRequest(t, address, "/api/v1/details/replay", "stats.example", "")
		if status == 200 {
			var m PublicReplayDetailManifest
			if json.Unmarshal(body, &m) != nil || m.Count != 0 || m.PageCount != 0 ||
				!reflect.DeepEqual(m.LatestSelected, core.LatestSelected) || !reflect.DeepEqual(m.RecentSelected, core.RecentSelected) ||
				header.Get(replayDetailRemainingHeader) == "" {
				t.Fatal("actual Feed/reader lost metadata or its original lease")
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("selected transport unavailable: %d %s", status, body)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestReplayDetailReaderRetriesFirstCapture(t *testing.T) {
	core := replayDetailLiveCore(0)
	core.LatestSelected = maximumReplayLatestSelected(core.CapturedAt)
	entered, release := make(chan struct{}, 1), make(chan struct{})
	path := socketPath(t)
	feed, err := ListenFeedWithReplayDetails(context.Background(), path, "", func() Snapshot {
		return replayDetailLiveStatus(core)
	}, func(at time.Time) (ReplayDetailCore, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		copy := core
		copy.CapturedAt = at.UTC()
		return copy, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(feed.Close)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("initial replay capture did not start")
	}
	address, cancel, done := replayDetailPublicServer(t, path, PublicOptions{Resources: true, ReplayDetails: true})
	t.Cleanup(func() { replayDetailStopPublic(t, cancel, done) })
	deadline := time.Now().Add(3 * time.Second)
	for {
		status, body, _ := replayDetailPublicRequest(t, address, "/api/v1/details/replay", "stats.example", "")
		if status == 503 && strings.Contains(string(body), `"reason":"source_unavailable"`) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("reader did not observe the pending capture: %d %s", status, body)
		}
		time.Sleep(100 * time.Millisecond)
	}
	close(release)
	deadline = time.Now().Add(3 * time.Second)
	for {
		status, body, _ := replayDetailPublicRequest(t, address, "/api/v1/details/replay", "stats.example", "")
		if status == 200 {
			var manifest PublicReplayDetailManifest
			if json.Unmarshal(body, &manifest) != nil || !reflect.DeepEqual(manifest.LatestSelected, core.LatestSelected) {
				t.Fatal("retried capture lost selected metadata")
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("reader did not retry the first capture promptly: %d %s", status, body)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func maximumReplayNearReception(at time.Time) *ReplayNearReception {
	at = sizingTime(at)
	return &ReplayNearReception{Scope: "first_completed_replay_near_recent_input", Slot: math.MaxUint64, Epoch: math.MaxUint64,
		Bankhash: "JEKNVnkbo3jma5nREBBJCDoXFVeKkD56V3xKrvRmWxFG", CompletedAt: at, ObservedAt: at,
		SourceStartedAt: at, ReceiverStartedAt: at, ReceiverSession: math.MaxUint64, ReceptionSlot: math.MaxUint64,
		ReceptionSampledAt: at, ReceptionObservedAt: at, RetainedSlots: 64}
}

func TestReplayNearReceptionReaderFirstEventIsImmutable(t *testing.T) {
	for _, failedCollection := range []bool{false, true} {
		for _, omit := range []bool{false, true} {
			t.Run(fmt.Sprintf("failure-%v/omission-%v", failedCollection, omit), func(t *testing.T) {
				now := time.Now()
				core := replayDetailReaderWindow(1, 1, now)
				core.NearReception = maximumReplayNearReception(core.CapturedAt)
				r := replayDetailReaderFixture(t, core, now, "/unused")
				replayDetailReaderAccept(t, r, core, now, 30*time.Second)
				if failedCollection {
					r.collect(context.Background())
					if r.failure == nil {
						t.Fatal("failed-collection control did not fail")
					}
				}
				next := core
				next.CapturedAt = now.Add(time.Second).UTC()
				next.NearReception = cloneReplayNearReception(core.NearReception)
				if omit {
					next.NearReception = nil
				} else {
					next.NearReception.ObservedAt = next.NearReception.ObservedAt.Add(time.Nanosecond)
				}
				at := now.Add(time.Second)
				gate := replayDetailTestGate(next, at)
				r.gate.Store(&gate)
				generation, err := ReplayDetailGeneration(next)
				if err != nil {
					t.Fatal(err)
				}
				candidate, reason := r.prepare(next, generation, gate, at, at.Add(30*time.Second), at)
				if reason == "" && candidate != nil && r.commit(candidate, at) == "" {
					t.Fatal("reader installed a rehashed replacement or deletion of its first historical event")
				}
				if reason != "source_invalid" || candidate != nil {
					t.Fatalf("invalid event replacement: reason=%q candidate=%v", reason, candidate != nil)
				}
			})
		}
	}
	now := time.Now()
	core := replayDetailReaderWindow(1, 1, now)
	r := replayDetailReaderFixture(t, core, now, "/unused")
	replayDetailReaderAccept(t, r, core, now, 30*time.Second)
	core.CapturedAt = now.Add(time.Second).UTC()
	core.NearReception = maximumReplayNearReception(core.CapturedAt)
	replayDetailReaderAccept(t, r, core, now.Add(time.Second), 30*time.Second)
	core.Binding.SourceGeneration++
	core.CapturedAt = now.Add(2 * time.Second).UTC()
	core.NearReception.ObservedAt = core.CapturedAt
	replayDetailReaderAccept(t, r, core, now.Add(2*time.Second), 30*time.Second)
	if !r.cursor.core.NearReception.ObservedAt.Equal(core.CapturedAt) {
		t.Fatal("new binding could not establish its own first event")
	}
}

func TestReplayNearReceptionWireDigestAndOwnership(t *testing.T) {
	c := replayDetailTestCore(1)
	c.NearReception = maximumReplayNearReception(c.CapturedAt)
	// Wall dates may regress; native monotonic eligibility is not reconstructed.
	c.NearReception.ObservedAt = c.CapturedAt.Add(-time.Hour)
	p := replayDetailTestPrepared(t, c)
	m, err := decodeReplayDetailManifest([]byte(p.manifests[0]))
	if err != nil {
		t.Fatal(err)
	}
	page, err := decodeReplayDetailPage([]byte(p.pages[0]), m, 0)
	if err != nil {
		t.Fatal(err)
	}
	rebuilt, err := replayDetailCoreFromRecords(m, page.Records)
	if err != nil || !reflect.DeepEqual(rebuilt, c) {
		t.Fatalf("historical event roundtrip: %v", err)
	}
	m.NearReception.ReceiverSession = 0
	if rebuilt.NearReception.ReceiverSession == 0 {
		t.Fatal("reconstructed event aliases its manifest")
	}
	for _, change := range []func(*ReplayNearReception){
		func(o *ReplayNearReception) { o.Scope = "caught_up" },
		func(o *ReplayNearReception) { o.ReceiverSession = 0 },
		func(o *ReplayNearReception) { o.RetainedSlots = 0 },
		func(o *ReplayNearReception) { o.RetainedSlots = 65 },
		func(o *ReplayNearReception) { o.Bankhash = "11111111111111111111111111111111" },
		func(o *ReplayNearReception) { o.CompletedAt = time.Time{} },
		func(o *ReplayNearReception) { o.ReceptionSlot -= 5 },
	} {
		bad := cloneReplayNearReception(c.NearReception)
		change(bad)
		if validReplayNearReception(bad) {
			t.Fatal("invalid historical event accepted")
		}
	}
	child, err := json.Marshal(c.NearReception)
	if err != nil {
		t.Fatal(err)
	}
	for _, replacement := range []string{"null", "{}", strings.Replace(string(child), `"retained_slots":64`, `"retained_slots":64,"retained_slots":64`, 1)} {
		body := strings.Replace(p.manifests[0], string(child), replacement, 1)
		if body == p.manifests[0] {
			t.Fatal("negative control did not change the real manifest")
		}
		if _, err := decodeReplayDetailManifest([]byte(body)); err == nil {
			t.Fatal("noncanonical historical event accepted")
		}
	}
	m, err = decodeReplayDetailManifest([]byte(p.manifests[0]))
	if err != nil {
		t.Fatal(err)
	}
	m.NearReception = nil
	if _, err := replayDetailCoreFromRecords(m, page.Records); err == nil {
		t.Fatal("event omission bypassed generation digest")
	}
	now := time.Now()
	r := replayDetailReaderFixture(t, c, now, "/unused")
	accepted := replayDetailReaderAccept(t, r, c, now, 30*time.Second)
	c.NearReception.ReceiverSession = 0
	accepted.cursor.core.NearReception.ReceiverSession = 0
	if r.cursor.core.NearReception.ReceiverSession != math.MaxUint64 {
		t.Fatal("source or candidate event aliases installed reader state")
	}
	empty := replayDetailTestCore(0)
	empty.NearReception = maximumReplayNearReception(empty.CapturedAt)
	if ValidateReplayDetailCore(empty) == nil {
		t.Fatal("a completed-row milestone was accepted without any completed row")
	}
}
