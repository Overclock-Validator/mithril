package progress

import (
	"errors"
	"io"
	"math"
	"reflect"
	"sync"
	"testing"
	"time"
)

func observedProgress(t *testing.T) (*DualProgress, <-chan DualProgressObservation) {
	t.Helper()
	d := NewDualProgress()
	d.output = io.Discard
	events := make(chan DualProgressObservation, 32)
	if !d.SetObserver(func(o DualProgressObservation) {
		// This would deadlock if the callback were under the display mutex.
		d.IsInterrupted()
		events <- o
	}) {
		t.Fatal("observer rejected before Start")
	}
	return d, events
}

func progressEvent(t *testing.T, events <-chan DualProgressObservation) DualProgressObservation {
	t.Helper()
	select {
	case o := <-events:
		return o
	case <-time.After(2 * time.Second):
		t.Fatal("missing progress observation")
		return DualProgressObservation{}
	}
}

func TestDualProgressObservationLifecycle(t *testing.T) {
	for _, interrupted := range []bool{false, true} {
		t.Run(map[bool]string{false: "complete", true: "interrupted"}[interrupted], func(t *testing.T) {
			d, events := observedProgress(t)
			d.SetDownloadTotal(10)
			d.Download.Add(12)
			d.Extract.Add(25)
			before := time.Now()
			d.Start()
			initial := progressEvent(t, events)
			if initial.State != "active" || initial.StartedAt.Before(before) || initial.CapturedAt != initial.StartedAt ||
				initial.CompressedInputBytes != 12 || initial.AccountPayloadBytes != 25 ||
				!initial.CompressedTotalKnown || initial.CompressedReportedTotal != 10 {
				t.Fatalf("initial observation: %+v", initial)
			}
			if d.SetObserver(nil) {
				t.Fatal("observer changed after Start")
			}
			if interrupted {
				d.Interrupt()
			} else {
				d.Stop()
			}
			terminal := progressEvent(t, events)
			want := "full_archive_complete"
			if interrupted {
				want = "full_archive_interrupted"
			}
			if terminal.State != want || terminal.StartedAt != initial.StartedAt || terminal.CapturedAt.Before(initial.CapturedAt) ||
				terminal.CompressedInputBytes != 12 || terminal.AccountPayloadBytes != 25 {
				t.Fatalf("terminal observation: %+v", terminal)
			}
			d.Stop()
			select {
			case extra := <-events:
				t.Fatalf("observation after terminal: %+v", extra)
			default:
			}
		})
	}
}

func TestDualProgressUnknownTotalStillObserved(t *testing.T) {
	d, events := observedProgress(t)
	d.Start()
	t.Cleanup(d.Stop)
	initial := progressEvent(t, events)
	var writers sync.WaitGroup
	writers.Add(2)
	go func() {
		defer writers.Done()
		for range 1000 {
			d.Download.Add(1)
		}
	}()
	go func() {
		defer writers.Done()
		for range 1000 {
			d.Extract.Add(2)
		}
	}()
	writers.Wait()
	periodic := progressEvent(t, events)
	if initial.CompressedTotalKnown || periodic.CompressedTotalKnown || periodic.State != "active" ||
		periodic.StartedAt != initial.StartedAt || !periodic.CapturedAt.After(initial.CapturedAt) ||
		periodic.CompressedInputBytes != 1000 || periodic.AccountPayloadBytes != 2000 {
		t.Fatalf("unknown-total periodic observation: %+v", periodic)
	}
	d.Stop()
	terminal := progressEvent(t, events)
	if terminal.State != "full_archive_complete" || terminal.CompressedInputBytes < periodic.CompressedInputBytes ||
		terminal.AccountPayloadBytes < periodic.AccountPayloadBytes {
		t.Fatalf("terminal counters: %+v", terminal)
	}
}

func TestDualProgressObservationRawBounds(t *testing.T) {
	d := NewDualProgress()
	d.startedAt = time.Now()
	for _, total := range []int64{math.MinInt64, -1, 0, 1, math.MaxInt64} {
		d.Download.SetTotal(total)
		d.Download.current.Store(math.MaxInt64)
		d.Extract.current.Store(math.MaxInt64)
		o, ok := d.observationLocked("active", time.Now())
		if !ok || o.CompressedInputBytes != math.MaxInt64 || o.AccountPayloadBytes != math.MaxInt64 ||
			o.CompressedTotalKnown != (total > 0) || (total > 0 && o.CompressedReportedTotal != uint64(total)) ||
			(total <= 0 && o.CompressedReportedTotal != 0) {
			t.Fatalf("total %d: %+v, valid %v", total, o, ok)
		}
	}
	for _, counters := range [][2]int64{{-1, 0}, {0, -1}, {math.MinInt64, math.MinInt64}} {
		d.Download.current.Store(counters[0])
		d.Extract.current.Store(counters[1])
		if o, ok := d.observationLocked("active", time.Now()); ok || o != (DualProgressObservation{}) {
			t.Fatalf("accepted negative counters %v: %+v", counters, o)
		}
	}
}

type blockedProgressOutput struct {
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (w *blockedProgressOutput) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.entered) })
	<-w.release
	return len(p), nil
}

func TestDualProgressFirstTerminalPreservedWhileOutputBlocked(t *testing.T) {
	d, events := observedProgress(t)
	w := &blockedProgressOutput{entered: make(chan struct{}), release: make(chan struct{})}
	d.output = w
	started, stopped, interrupted := make(chan struct{}), make(chan struct{}), make(chan struct{})
	joins := []<-chan struct{}{started}
	var release sync.Once
	t.Cleanup(func() {
		release.Do(func() { close(w.release) })
		for _, done := range joins {
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Error("progress lifecycle did not join after releasing output")
			}
		}
	})
	go func() { d.Start(); close(started) }()
	initial := progressEvent(t, events)
	select {
	case <-w.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not enter output")
	}
	d.Download.Add(20)
	d.Extract.Add(30)
	joins = append(joins, stopped)
	go func() { d.Stop(); close(stopped) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		d.mu.Lock()
		done := d.done
		d.mu.Unlock()
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Stop did not freeze terminal observation")
		}
		time.Sleep(time.Millisecond)
	}
	d.Download.Add(7)
	d.Extract.Add(9)
	joins = append(joins, interrupted)
	go func() { d.Interrupt(); close(interrupted) }()
	// A late Interrupt cannot rewrite the first terminal result or its counters.
	deadline = time.Now().Add(2 * time.Second)
	for !d.IsInterrupted() {
		if time.Now().After(deadline) {
			t.Fatal("late Interrupt did not run")
		}
		time.Sleep(time.Millisecond)
	}
	releasedAt := time.Now()
	release.Do(func() { close(w.release) })
	terminal := progressEvent(t, events)
	if terminal.State != "full_archive_complete" || terminal.StartedAt != initial.StartedAt ||
		terminal.CapturedAt.After(releasedAt) || terminal.CompressedInputBytes != 20 || terminal.AccountPayloadBytes != 30 {
		t.Fatalf("first terminal observation changed: %+v", terminal)
	}
	<-stopped
	select {
	case extra := <-events:
		t.Fatalf("observation after terminal: %+v", extra)
	default:
	}
}

func TestDualProgressNilObserver(t *testing.T) {
	d := NewDualProgress()
	d.output = io.Discard
	d.Start()
	d.Stop()
	if !d.startedAt.IsZero() || d.terminal != nil {
		t.Fatal("disabled observer captured a timestamp or terminal value")
	}
	if got := testing.AllocsPerRun(100, func() { d.publishObservation() }); got != 0 {
		t.Fatalf("disabled observation allocated %v times", got)
	}
}

func TestDualProgressBlockedObserverJoinsAfterRelease(t *testing.T) {
	d := NewDualProgress()
	d.output = io.Discard
	entered, release := make(chan struct{}), make(chan struct{})
	started, stopped := make(chan struct{}), make(chan struct{})
	events := make(chan DualProgressObservation, 4)
	var unblock sync.Once
	joins := []<-chan struct{}{started}
	t.Cleanup(func() {
		unblock.Do(func() { close(release) })
		for _, done := range joins {
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Error("progress lifecycle did not join after releasing observer")
			}
		}
	})
	if !d.SetObserver(func(o DualProgressObservation) {
		if o.State == "active" {
			close(entered)
			<-release
		}
		events <- o
	}) {
		t.Fatal("observer rejected before Start")
	}
	go func() { d.Start(); close(started) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("initial observer did not run")
	}
	joins = append(joins, stopped)
	go func() { d.Stop(); close(stopped) }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		d.mu.Lock()
		done := d.done
		d.mu.Unlock()
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("blocked observer held display mutex")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-stopped:
		t.Fatal("Stop returned before its owner could exit")
	default:
	}
	unblock.Do(func() { close(release) })
	if initial, terminal := progressEvent(t, events), progressEvent(t, events); initial.State != "active" ||
		terminal.State != "full_archive_complete" || terminal.CapturedAt.Before(initial.CapturedAt) {
		t.Fatalf("callback ordering: initial %+v, terminal %+v", initial, terminal)
	}
}

func TestIncrementalProgressUsesFreshJoinedOwners(t *testing.T) {
	var absent *DualProgress
	if absent.NewIncrementalProgress(1, "local") != nil || NewDualProgress().NewIncrementalProgress(1, "local") != nil {
		t.Fatal("default path created an incremental owner")
	}
	full, fullEvents := observedProgress(t)
	var slots []uint64
	var kinds []string
	var events []<-chan DualProgressObservation
	if !full.SetIncrementalProgress(func(slot uint64, kind string) *DualProgress {
		full.IsInterrupted() // Constructors must run outside the parent mutex.
		d, output := observedProgress(t)
		d.output = io.Discard
		slots, kinds, events = append(slots, slot), append(kinds, kind), append(events, output)
		return d
	}) {
		t.Fatal("constructor rejected before Start")
	}
	if full.NewIncrementalProgress(1, "local") != nil {
		t.Fatal("incremental owner created before full completion")
	}
	full.Start()
	progressEvent(t, fullEvents)
	if full.SetIncrementalProgress(nil) || full.NewIncrementalProgress(1, "local") != nil {
		t.Fatal("active full owner reconfigured or overlapped")
	}
	full.Stop()
	if got := progressEvent(t, fullEvents); got.State != "full_archive_complete" {
		t.Fatal("full-archive terminal changed")
	}
	if full.NewIncrementalProgress(1, "https://private.invalid/path") != nil {
		t.Fatal("constructor accepted a raw source instead of a classification")
	}
	first := full.NewIncrementalProgress(20, "remote")
	if first == nil || first == full {
		t.Fatal("incremental owner reused terminal full state")
	}
	first.Start()
	if got := progressEvent(t, events[0]); got.State != "active" || got.CompressedInputBytes != 0 {
		t.Fatal("incremental counters did not start fresh")
	}
	first.Download.Add(8)
	first.Interrupt()
	if got := progressEvent(t, events[0]); got.State != "incremental_archive_interrupted" || got.CompressedInputBytes != 8 {
		t.Fatal("incremental failure was labelled full or complete")
	}
	second := full.NewIncrementalProgress(21, "local")
	if second == nil || second == first || len(slots) != 2 || slots[0] != 20 || slots[1] != 21 || kinds[0] != "remote" || kinds[1] != "local" {
		t.Fatal("retry did not create a separately bound owner")
	}
	second.Start()
	if got := progressEvent(t, events[1]); got.State != "active" || got.CompressedInputBytes != 0 {
		t.Fatal("retry inherited failed-attempt bytes")
	}
	second.Stop()
	if got := progressEvent(t, events[1]); got.State != "incremental_archive_complete" {
		t.Fatal("incremental terminal classification changed")
	}
}

func TestIndexingProgressObservationOrderingAndResult(t *testing.T) {
	p := NewIndexingProgress("shards")
	p.output = io.Discard
	var observations []IndexingProgressObservation
	if !p.SetObserver(func(o IndexingProgressObservation) { observations = append(observations, o) }) {
		t.Fatal("unstarted owner refused an observer")
	}
	p.RecordResult(nil)
	p.RecordSSTIngestReturn()
	p.Start(4)
	p.RecordSSTIngestReturn()
	if p.SetObserver(nil) || len(observations) != 1 || observations[0].State != "active" || observations[0].Completed != 0 || observations[0].Total != 4 {
		t.Fatal("initial observation or startup-only contract changed")
	}
	p.Update(3, 4)
	p.Update(1, 4)
	p.Update(3, 4)
	if len(observations) != 2 || observations[1].Completed != 3 {
		t.Fatal("reordered or duplicate callbacks regressed or redated progress")
	}
	p.Update(2, 5)
	p.RecordResult(errors.New("fixture failure"))
	terminal := observations[len(observations)-1]
	if terminal.State != "error" || terminal.Completed != 3 || terminal.Total != 4 || terminal.StartedAt != observations[0].StartedAt {
		t.Fatal("actual error result lost pinned total or observed high-water")
	}
	p.RecordResult(nil)
	p.Update(4, 4)
	p.Start(10)
	if len(observations) != 3 || !reflect.DeepEqual(observations[2], terminal) {
		t.Fatal("terminal observation was replaced or redated")
	}
	p.RecordSSTIngestReturn()
	ingested := observations[len(observations)-1]
	if len(observations) != 4 || ingested.SSTIngestReturnedAt.IsZero() || ingested.SSTIngestReturnedAt.Before(terminal.CapturedAt) ||
		ingested.CapturedAt != terminal.CapturedAt || ingested.State != "error" || ingested.Completed != terminal.Completed || ingested.Total != terminal.Total {
		t.Fatal("later ingestion return changed the original flush error/result clock")
	}
	p.RecordSSTIngestReturn()
	if len(observations) != 4 {
		t.Fatal("duplicate ingestion return redated a historical event")
	}
	for _, counts := range [][2]int{{-1, 4}, {5, 4}, {0, 0}, {0, 1001}} {
		p := NewIndexingProgress("shards")
		p.started = true
		p.observer = func(IndexingProgressObservation) { t.Fatal("invalid source counts were observed") }
		if callback, _ := p.observationLocked(counts[0], counts[1], "active"); callback != nil {
			t.Fatal("out-of-contract shard counts accepted")
		}
	}
}

func TestIndexingProgressReturnedDoesNotInventCompletedCount(t *testing.T) {
	p := NewIndexingProgress("shards")
	p.output = io.Discard
	var last IndexingProgressObservation
	p.SetObserver(func(o IndexingProgressObservation) { last = o })
	p.Start(4)
	p.Update(2, 4)
	p.RecordResult(nil)
	if last.State != "returned" || last.Completed != 2 || last.Total != 4 {
		t.Fatal("nil return fabricated missing shard callbacks")
	}
	ordinary := NewIndexingProgress("ordinary")
	ordinary.output = io.Discard
	ordinary.Start(1)
	ordinary.Update(1, 1)
	ordinary.RecordResult(nil)
	ordinary.RecordSSTIngestReturn()
	if ordinary.observation != nil {
		t.Fatal("ordinary terminal display enabled observation")
	}
}

func TestIndexingProgressFreshConstructorAfterArchive(t *testing.T) {
	var absent *DualProgress
	if absent.NewIndexingProgress() == nil {
		t.Fatal("nil archive lost the ordinary display")
	}
	d := NewDualProgress()
	d.output = io.Discard
	created := 0
	d.SetIndexingProgress(func() *IndexingProgress { created++; return NewIndexingProgress("shards") })
	_ = d.NewIndexingProgress()
	if created != 0 {
		t.Fatal("unstarted archive attached an indexing owner")
	}
	d.Start()
	if d.SetIndexingProgress(nil) {
		t.Fatal("started root changed its constructor")
	}
	d.Stop()
	first, second := d.NewIndexingProgress(), d.NewIndexingProgress()
	if first == nil || second == nil || first == second || created != 2 {
		t.Fatal("successful joined archive did not construct fresh stage owners")
	}
	first.output = io.Discard
	first.Start(1)
	d.mu.Lock()
	d.indexingProgress = func() *IndexingProgress { return first }
	d.mu.Unlock()
	if d.NewIndexingProgress() == first {
		t.Fatal("constructor reused an already-started stage owner")
	}
	failed := NewDualProgress()
	failed.output = io.Discard
	failed.SetIndexingProgress(func() *IndexingProgress { t.Fatal("interrupted root attached an owner"); return nil })
	failed.Start()
	failed.Interrupt()
	_ = failed.NewIndexingProgress()
}
