package node

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/dashboard"
	"github.com/Overclock-Validator/mithril/pkg/metrics"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

var replayDetailAt = time.Date(2026, 10, 31, 12, 0, 0, 999999999, time.UTC)

func replayDetailSource(t *testing.T, count int) replay.ReplayDiagnosticSnapshot {
	t.Helper()
	s := replay.ReplayDiagnosticSnapshot{RunID: "source-test", Generation: 7, Attempt: 4, Rewinds: 2, StartedAt: replayDetailAt, ResetAt: replayDetailAt, UpdatedAt: replayDetailAt, Records: make([]replay.ReplayDiagnostic, count)}
	next := uint64(100)
	var fill func(reflect.Value)
	fill = func(v reflect.Value) {
		switch v.Type() {
		case reflect.TypeFor[time.Time]():
			v.Set(reflect.ValueOf(replayDetailAt))
			return
		case reflect.TypeFor[solana.Hash]():
			v.Set(reflect.ValueOf(solana.Hash{1, 2, 3}))
			return
		case reflect.TypeFor[replay.ReplayDiagnosticScope]():
			v.SetUint(uint64(replay.ReplayDiagnosticRowScope))
			return
		case reflect.TypeFor[replay.ReplayDiagnosticDiscardReason]():
			v.SetUint(uint64(replay.ReplayDiscardGenerationGone))
			return
		}
		switch v.Kind() {
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				fill(v.Field(i))
			}
		case reflect.Array:
			for i := 0; i < v.Len(); i++ {
				fill(v.Index(i))
			}
		case reflect.Uint64:
			v.SetUint(next)
			next++
		case reflect.Bool:
			v.SetBool(true)
		default:
			t.Fatalf("unreviewed source type %s", v.Type())
		}
	}
	for i := range s.Records {
		fill(reflect.ValueOf(&s.Records[i]).Elem())
		s.Records[i].Sequence = uint64(i + 1)
		s.Records[i].CompletedIndex = uint64(10 + i*2)
		s.Records[i].Attempt, s.Records[i].Rewinds = s.Attempt, s.Rewinds
	}
	if count > 0 {
		s.FirstSequence, s.LastSequence = 1, uint64(count)
	}
	return s
}

func replayDetailSnake(s string) string {
	var b strings.Builder
	chars := []rune(s)
	for i, r := range chars {
		if unicode.IsUpper(r) && i > 0 && (unicode.IsLower(chars[i-1]) || unicode.IsDigit(chars[i-1]) || i+1 < len(chars) && unicode.IsLower(chars[i+1])) {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToLower(r))
	}
	return b.String()
}

// Reflection is deliberately test-only: every source member must appear in the
// explicit DTO with the same value, so additions cannot silently disappear.
func replayDetailExpected(t *testing.T, v reflect.Value) any {
	t.Helper()
	switch v.Type() {
	case reflect.TypeFor[time.Time]():
		return v.Interface().(time.Time).UTC().Format(time.RFC3339Nano)
	case reflect.TypeFor[solana.Hash]():
		return v.Interface().(solana.Hash).String()
	case reflect.TypeFor[replay.ReplayDiagnosticScope]():
		return v.Interface().(replay.ReplayDiagnosticScope).String()
	case reflect.TypeFor[replay.ReplayDiagnosticDiscardReason]():
		return v.Interface().(replay.ReplayDiagnosticDiscardReason).String()
	}
	switch v.Kind() {
	case reflect.Struct:
		m := map[string]any{}
		for i := 0; i < v.NumField(); i++ {
			m[replayDetailSnake(v.Type().Field(i).Name)] = replayDetailExpected(t, v.Field(i))
		}
		return m
	case reflect.Array:
		if v.Type() != reflect.TypeFor[[replay.ReplayDiagnosticStageCount]metrics.Timing]() {
			t.Fatal("unreviewed source array")
		}
		m := map[string]any{}
		for i := 0; i < v.Len(); i++ {
			m[replay.ReplayDiagnosticStage(i).String()] = replayDetailExpected(t, v.Index(i))
		}
		return m
	case reflect.Uint64:
		return strconv.FormatUint(v.Uint(), 10)
	case reflect.Bool:
		return v.Bool()
	default:
		t.Fatalf("unreviewed source value %s", v.Type())
		return nil
	}
}

func TestReplayDetailMappingDetached(t *testing.T) {
	s := replayDetailSource(t, 1)
	genesis := (solana.Hash{9}).String()
	c, err := replayDetailCore(s, replayDetailAt, replayDetailAt, &genesis)
	if err != nil {
		t.Fatal(err)
	}
	before, err := dashboard.ReplayDetailGeneration(c)
	if err != nil {
		t.Fatal(err)
	}
	originalGenesis := genesis
	s.Records[0].Timings.SlotReplay.Count++
	s.Records[0].AccountLoader.RequestedKeys++
	s.Records[0].Stages[0].SumNanoseconds++
	genesis = (solana.Hash{10}).String()
	after, err := dashboard.ReplayDetailGeneration(c)
	if err != nil || before != after || *c.Binding.GenesisHash != originalGenesis {
		t.Fatal("source mutations changed detached output")
	}
	sourceCount := s.Records[0].AccountLoader.RequestedKeys
	c.Records[0].AccountLoader.RequestedKeys++
	if s.Records[0].AccountLoader.RequestedKeys != sourceCount {
		t.Fatal("output mutation changed source")
	}
}

func TestLatestSelectedMeasurement(t *testing.T) {
	diagnostics := replayDetailSource(t, 0)
	s := replay.SelectedSlotSnapshot{RunID: diagnostics.RunID, Generation: diagnostics.Generation,
		Attempt: diagnostics.Attempt, Rewinds: diagnostics.Rewinds, StartedAt: diagnostics.StartedAt,
		ResetAt: diagnostics.ResetAt, UpdatedAt: replayDetailAt,
		Records: []replay.SelectedSlotRecord{{Gap: false, CertificateFoldEvidence: replay.CertificateFoldEvidence{
			Slot: 40, Bankhash: solana.Hash{1}, BlockID: solana.Hash{2}, HasBlockID: true},
			Facts:        replay.SelectedReplayFacts{ReplayResultAt: replayDetailAt.Add(time.Second), Epoch: 3},
			Transactions: sealevel.BankTransactionCounts{Total: 9, NonVote: 8, Failed: 2, NonVoteFailed: 1, ComputeUnits: 1234, Saturated: true}},
			{CertificateFoldEvidence: replay.CertificateFoldEvidence{Slot: 41}, Gap: true}}}
	value := latestSelectedMeasurement(s, diagnostics)
	if value == nil || value.Slot != 41 || !value.Gap || value.Facts != nil || value.Bankhash != nil || value.BlockID != nil {
		t.Fatal("newest gap was replaced by older facts or zero identifiers")
	}
	s.Records = s.Records[:1]
	value = latestSelectedMeasurement(s, diagnostics)
	if value == nil || value.Gap || value.Bankhash == nil || value.BlockID == nil || value.Facts == nil ||
		value.Facts.ExecutionLeader != nil || value.Facts.Transactions.Total != 9 || !value.Facts.Transactions.Saturated ||
		value.Facts.Transactions.ComputeUnits == nil || *value.Facts.Transactions.ComputeUnits != 1234 ||
		!value.ObservedAt.Equal(s.UpdatedAt) || !value.Facts.ReplayResultAt.Equal(s.Records[0].Facts.ReplayResultAt) {
		t.Fatal("known facts, independent dates or unknown leader were changed")
	}
	s.Records[0].Transactions.ComputeUnits = 0
	if *value.Facts.Transactions.ComputeUnits != 1234 || *latestSelectedMeasurement(s, diagnostics).Facts.Transactions.ComputeUnits != 0 {
		t.Fatal("compute units lost zero or alias the source")
	}
	s.Records[0].Facts.ExecutionLeader = solana.PublicKey{3}
	if value.Facts.ExecutionLeader != nil || latestSelectedMeasurement(s, diagnostics).Facts.ExecutionLeader == nil {
		t.Fatal("leader knownness or detached ownership was lost")
	}
	r := &s.Records[0]
	r.Facts.Economics = block.SelectedEconomics{FeesKnown: true, NativeCostKnown: true}
	r.Facts.Economics.FeeBurnKnown = true
	value = latestSelectedMeasurement(s, diagnostics)
	if value.Facts.Fees == nil || value.Facts.Fees.TotalLamports != 0 || value.Facts.Fees.BurnedLamports == nil || *value.Facts.Fees.BurnedLamports != 0 || value.Facts.LocalCost != nil {
		t.Fatal("known-zero fees or unavailable remote cost was lost")
	}
	r.Facts.Economics.FeeBurnLamports = 1
	if latestSelectedMeasurement(s, diagnostics).Facts.Fees.BurnedLamports != nil || *value.Facts.Fees.BurnedLamports != 0 {
		t.Fatal("invalid burn was displayed or detached value changed")
	}
	r.Facts.FromLocalProduction = true
	value = latestSelectedMeasurement(s, diagnostics)
	if value.Facts.LocalCost == nil || value.Facts.LocalCost.BlockCost != 0 {
		t.Fatal("known-zero local cost was lost")
	}
	r.Facts.Economics.Fees = block.SelectedFeeFacts{ExecutionLamports: math.MaxUint64, PriorityLamports: 1}
	r.Facts.Economics.NativeCost.BlockCost = 7
	if value.Facts.LocalCost.BlockCost != 0 || value.Facts.Fees.TotalLamports != 0 {
		t.Fatal("economic scalars alias their source")
	}
	value = latestSelectedMeasurement(s, diagnostics)
	if value.Facts.Fees != nil || value.Facts.LocalCost == nil || value.Facts.LocalCost.BlockCost != 7 {
		t.Fatal("invalid fees erased independent native cost or became zero")
	}
	for name, mutate := range map[string]func(*replay.SelectedSlotSnapshot){
		"run":        func(s *replay.SelectedSlotSnapshot) { s.RunID += "x" },
		"generation": func(s *replay.SelectedSlotSnapshot) { s.Generation++ },
		"attempt":    func(s *replay.SelectedSlotSnapshot) { s.Attempt++ },
		"rewind":     func(s *replay.SelectedSlotSnapshot) { s.Rewinds++ },
		"start":      func(s *replay.SelectedSlotSnapshot) { s.StartedAt = s.StartedAt.Add(time.Nanosecond) },
		"reset":      func(s *replay.SelectedSlotSnapshot) { s.ResetAt = s.ResetAt.Add(time.Nanosecond) },
		"empty":      func(s *replay.SelectedSlotSnapshot) { s.Records = nil },
		"oversize": func(s *replay.SelectedSlotSnapshot) {
			s.Records = make([]replay.SelectedSlotRecord, replay.SelectedSlotCapacity+1)
		},
	} {
		t.Run(name, func(t *testing.T) {
			changed := s
			mutate(&changed)
			if latestSelectedMeasurement(changed, diagnostics) != nil {
				t.Fatal("source binding or bound was ignored")
			}
		})
	}
}

func TestRecentSelectedMeasurement(t *testing.T) {
	d := replayDetailSource(t, 0)
	s := replay.SelectedSlotSnapshot{RunID: d.RunID, Generation: d.Generation, Attempt: d.Attempt, Rewinds: d.Rewinds,
		StartedAt: d.StartedAt, ResetAt: d.ResetAt, UpdatedAt: replayDetailAt,
		WindowEntries: 10, Records: make([]replay.SelectedSlotRecord, 10)}
	for i := range s.Records {
		s.Records[i] = replay.SelectedSlotRecord{CertificateFoldEvidence: replay.CertificateFoldEvidence{Slot: uint64(40 + i),
			Bankhash: solana.Hash{1}, BlockID: solana.Hash{2}, HasBlockID: true},
			Facts: replay.SelectedReplayFacts{ReplayResultAt: replayDetailAt.Add(-time.Duration(i) * time.Nanosecond), Epoch: 3,
				FromLocalProduction: true, Economics: block.SelectedEconomics{FeesKnown: true, NativeCostKnown: true}},
			Transactions: sealevel.BankTransactionCounts{Total: 1, NonVote: 1}}
	}
	s.Records[5].Gap, s.CoverageIncomplete = true, true
	v := recentSelectedMeasurement(s, d)
	if v == nil || len(v.Records) != 8 || v.Records[0].Slot != 42 || v.Records[7].Slot != 49 ||
		v.SourceRecords != 10 || v.WindowEntries != 10 || !v.CoverageIncomplete || !v.ObservedAt.Equal(s.UpdatedAt) {
		t.Fatal("recent subset, original window date or honest coverage lost")
	}
	if !v.Records[3].Gap || v.Records[3].Facts != nil {
		t.Fatal("gap was lost")
	}
	for _, mutate := range []func(*replay.SelectedSlotSnapshot){
		func(s *replay.SelectedSlotSnapshot) { s.RunID += "changed" },
		func(s *replay.SelectedSlotSnapshot) { s.Generation++ },
		func(s *replay.SelectedSlotSnapshot) { s.Attempt++ },
		func(s *replay.SelectedSlotSnapshot) { s.Rewinds++ },
		func(s *replay.SelectedSlotSnapshot) { s.ResetAt = s.ResetAt.Add(time.Second) },
		func(s *replay.SelectedSlotSnapshot) { s.StartedAt = s.StartedAt.Add(time.Second) },
		func(s *replay.SelectedSlotSnapshot) { s.WindowEntries++ },
		func(s *replay.SelectedSlotSnapshot) { s.OmittedFromWindow++ },
	} {
		bad := s
		mutate(&bad)
		if recentSelectedMeasurement(bad, d) != nil {
			t.Fatal("stale source/attempt/rewind or inconsistent coverage accepted")
		}
	}
}

func TestSelectedWindowMeasurement(t *testing.T) {
	d := replayDetailSource(t, 0)
	genesis := solana.Hash{9}.String()
	binding := dashboard.ReplayDetailBinding{RunID: d.RunID, NodeStartedAt: replayDetailAt,
		GenesisHash: &genesis, SourceGeneration: d.Generation, Attempt: d.Attempt, Rewinds: d.Rewinds,
		AttemptStartedAt: d.StartedAt, ResetAt: d.ResetAt}
	s := replay.SelectedSlotSnapshot{RunID: d.RunID, Generation: d.Generation, Attempt: d.Attempt, Rewinds: d.Rewinds,
		StartedAt: d.StartedAt, ResetAt: d.ResetAt, UpdatedAt: replayDetailAt,
		WindowEntries: 512, OmittedFromWindow: 256, Records: make([]replay.SelectedSlotRecord, 256)}
	for i := range s.Records {
		s.Records[i] = replay.SelectedSlotRecord{CertificateFoldEvidence: replay.CertificateFoldEvidence{Slot: uint64(i + 1),
			Bankhash: solana.Hash{1}, BlockID: solana.Hash{2}, HasBlockID: true},
			Facts:        replay.SelectedReplayFacts{ReplayResultAt: replayDetailAt, Epoch: 3},
			Transactions: sealevel.BankTransactionCounts{Total: 1, ComputeUnits: uint64(i)}}
	}
	s.Records[50].Gap = true
	w := selectedWindowMeasurement(s, d, binding, replayDetailAt)
	if w == nil || len(w.Records) != 256 || w.Records[0].Slot != 1 || w.Records[255].Slot != 256 ||
		w.WindowEntries != 512 || !w.CoverageIncomplete || !w.Records[50].Gap || w.Records[50].Facts != nil ||
		w.Records[255].Facts.Transactions.ComputeUnits == nil || *w.Records[255].Facts.Transactions.ComputeUnits != 255 {
		t.Fatal("selected window lost rows, exact values or gap coverage")
	}
	s.Records[255].Transactions.ComputeUnits = 0
	genesis = solana.Hash{7}.String()
	if *w.Records[255].Facts.Transactions.ComputeUnits != 255 || *w.Binding.GenesisHash == genesis {
		t.Fatal("selected window aliases its source")
	}
	for _, mutate := range []func(*replay.SelectedSlotSnapshot){
		func(s *replay.SelectedSlotSnapshot) { s.Rewinds++ },
		func(s *replay.SelectedSlotSnapshot) { s.WindowEntries-- },
		func(s *replay.SelectedSlotSnapshot) { s.OmittedFromWindow-- },
	} {
		changed := s
		mutate(&changed)
		if selectedWindowMeasurement(changed, d, binding, replayDetailAt) != nil {
			t.Fatal("changed source context or coverage accepted")
		}
	}
}

func TestDashboardReplayDetailsOptIn(t *testing.T) {
	if validateDashboardReplayDetails(false, "") != nil || validateDashboardReplayDetails(true, "/private/node.sock") != nil {
		t.Fatal("valid replay-detail configuration rejected")
	}
	for _, socket := range []string{"", " \t\n"} {
		if validateDashboardReplayDetails(true, socket) == nil {
			t.Fatal("replay details accepted without a dashboard socket")
		}
	}
	flag := Run.Flags().Lookup("dashboard-replay-details")
	if flag == nil || flag.DefValue != "false" {
		t.Fatal("replay-detail flag is not default off")
	}
	fast := Run.Flags().Lookup("dashboard-fast-executed")
	if fast == nil || fast.DefValue != "false" {
		t.Fatal("fast-executed flag is not default off")
	}
}

func TestDashboardReplayDetailsEnableBeforeReplay(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		t.Run(map[bool]string{false: "disabled", true: "enabled"}[enabled], func(t *testing.T) {
			dir, err := os.MkdirTemp("/tmp", "dashboard-replay-owner-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.RemoveAll(dir); err != nil {
					t.Error(err)
				}
			})
			d := startNodeDashboard(context.Background(), time.Now().UTC(), filepath.Join(dir, "node.sock"), "", "owner-run", "isolated", "verifying", false, false, enabled, false, false, false, false, false, false, false)
			if d == nil {
				t.Fatal("private dashboard feed did not start")
			}
			t.Cleanup(d.close)
			if _, ok := d.progress.ReplayDiagnosticsSnapshot(); ok {
				t.Fatal("unstarted replay became a known-empty diagnostic history")
			}
			if _, err := d.sampleReplayDetail(time.Now()); err == nil || err.Error() != "waiting_source" {
				t.Fatal("unstarted replay did not remain waiting")
			}
			if _, err := d.sampleSelectedWindow(time.Now()); err == nil || err.Error() != "waiting_source" {
				t.Fatal("unstarted selected window did not remain waiting")
			}
			if _, err := d.sampleRootedHistory(time.Now()); err == nil || err.Error() != "waiting_source" {
				t.Fatal("unstarted rooted history did not remain waiting")
			}
			// A second enable distinguishes the startup option from a source
			// that merely has not produced its first attempt yet.
			err = d.progress.EnableReplayDiagnostics("owner-run")
			if enabled && err == nil || !enabled && err != nil {
				t.Fatal("startup did not preserve the replay-detail option")
			}
		})
	}
	var absent *nodeDashboard
	if _, err := absent.sampleRootedHistory(time.Now()); err == nil || err.Error() != "source_unavailable" {
		t.Fatal("absent rooted history did not remain unavailable")
	}
	if _, err := absent.sampleReplayDetail(time.Now()); err == nil || err.Error() != "source_unavailable" {
		t.Fatal("absent dashboard did not remain unavailable")
	}
	if _, err := absent.sampleSelectedWindow(time.Now()); err == nil || err.Error() != "source_unavailable" {
		t.Fatal("absent selected window did not remain unavailable")
	}
}

func TestReplayDetailProgressFence(t *testing.T) {
	source := replayDetailSource(t, 1)
	before := replay.ProgressSnapshot{Attempt: source.Attempt, Rewinds: source.Rewinds, StartedAt: source.StartedAt}
	after := before
	after.ExecutedBlocks, after.UpdatedAt = 100, before.StartedAt.Add(time.Second)
	if !replayDetailProgressStable(before, after, source) {
		t.Fatal("ordinary execution progress invalidated the retained source context")
	}
	for _, change := range []func(*replay.ProgressSnapshot, *replay.ProgressSnapshot, *replay.ReplayDiagnosticSnapshot){
		func(b, a *replay.ProgressSnapshot, s *replay.ReplayDiagnosticSnapshot) { a.Attempt++ },
		func(b, a *replay.ProgressSnapshot, s *replay.ReplayDiagnosticSnapshot) { a.Rewinds++ },
		func(b, a *replay.ProgressSnapshot, s *replay.ReplayDiagnosticSnapshot) {
			a.StartedAt = a.StartedAt.Add(time.Nanosecond)
		},
		func(b, a *replay.ProgressSnapshot, s *replay.ReplayDiagnosticSnapshot) { s.Attempt++ },
		func(b, a *replay.ProgressSnapshot, s *replay.ReplayDiagnosticSnapshot) { s.Rewinds++ },
		func(b, a *replay.ProgressSnapshot, s *replay.ReplayDiagnosticSnapshot) {
			s.StartedAt = s.StartedAt.Add(time.Nanosecond)
		},
		func(b, a *replay.ProgressSnapshot, s *replay.ReplayDiagnosticSnapshot) { s.Generation = 0 },
		func(b, a *replay.ProgressSnapshot, s *replay.ReplayDiagnosticSnapshot) { s.Attempt = 0 },
	} {
		b, a, s := before, after, source
		change(&b, &a, &s)
		if replayDetailProgressStable(b, a, s) {
			t.Fatal("crossing or invalid source context accepted")
		}
	}
	a, b := "first", "second"
	if !sameReplayDetailGenesis(nil, nil) || !sameReplayDetailGenesis(&a, &a) || sameReplayDetailGenesis(nil, &a) || sameReplayDetailGenesis(&a, nil) || sameReplayDetailGenesis(&a, &b) {
		t.Fatal("genesis context comparison changed")
	}
}

func TestActivityHistoryMeasurement(t *testing.T) {
	binding := dashboard.ReplayDetailBinding{RunID: "test", Attempt: 3, Rewinds: 2}
	rows := []replay.ChainActivitySummary{{Available: true, AnchorSlot: 20, LastSlot: 30, StartTime: 100, EndTime: 110,
		Blocks: 8, Transactions: sealevel.BankTransactionCounts{Total: 20, NonVote: 12, Failed: 4, NonVoteFailed: 3}}}
	h, err := activityHistoryMeasurement(rows, binding, replayDetailAt, replayDetailAt)
	if err != nil || len(h.Rows) != 1 || h.Binding != binding || h.Rows[0].Transactions != 20 ||
		h.Rows[0].NonVote != 12 || h.Rows[0].Failed != 4 || h.Rows[0].FailedNonVote != 3 || h.Rows[0].Blocks != 8 {
		t.Fatalf("activity history mapping: %+v, %v", h, err)
	}
	rows[0].Transactions.Total = 0
	if h.Rows[0].Transactions != 20 {
		t.Fatal("history aliases replay data")
	}
	if _, err := activityHistoryMeasurement(nil, binding, replayDetailAt, replayDetailAt); err == nil {
		t.Fatal("missing activity returned a zero-valued observation")
	}
}
