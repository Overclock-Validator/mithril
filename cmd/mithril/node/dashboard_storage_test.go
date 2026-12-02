package node

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/dashboard"
)

func dashboardStorageDB(t *testing.T) (*accountsdb.AccountsDb, func()) {
	t.Helper()
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "accounts"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o600); err != nil {
		t.Fatal(err)
	}
	db, err := accountsdb.OpenDb(dir)
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	close := func() {
		if !closed {
			db.CloseDb()
			closed = true
		}
	}
	t.Cleanup(close)
	return db, close
}

func storageNodeFixture() *nodeDashboard {
	genesis := "JEKNVnkbo3jma5nREBBJCDoXFVeKkD56V3xKrvRmWxFG"
	return &nodeDashboard{storageDetails: true, state: dashboard.Snapshot{RunID: "storage-node-run", StartedAt: time.Now().Add(-time.Hour).UTC(), GenesisHash: &genesis, Mode: "verifying"}}
}

func TestStorageDetailNodeOwnershipAndAllRoles(t *testing.T) {
	if validateDashboardStorageDetails(false, "") != nil || validateDashboardStorageDetails(true, "/private/node.sock") != nil {
		t.Fatal("valid option refused")
	}
	for _, socket := range []string{"", " \t"} {
		if validateDashboardStorageDetails(true, socket) == nil {
			t.Fatal("missing socket accepted")
		}
	}
	db, closeDB := dashboardStorageDB(t)
	d := storageNodeFixture()
	if !d.attachStorageOwner(db) || !d.attachStorageOwner(db) {
		t.Fatal("same owner attachment not idempotent")
	}
	for _, mode := range []string{"verifying", "validator"} {
		d.state.Mode, d.state.RPCConfigured = mode, true
		capture, err := d.sampleStorageDetail(time.Now().Add(-time.Hour))
		if err != nil || capture.Detail.Index.State != "idle" || capture.Detail.BankHash.State != "idle" || capture.Detail.Binding.DBGeneration != 1 ||
			capture.Detail.CapturedAt.Before(time.Now().Add(-time.Second)) || capture.FreshUntil.Sub(capture.Detail.CapturedAt) > dashboard.StorageDetailFreshFor {
			t.Fatalf("real DB copy: %+v, %v", capture, err)
		}
	}
	oldGenesis := *d.state.GenesisHash
	wrong := "11111111111111111111111111111111"
	d.state.GenesisHash = &wrong
	if _, err := d.sampleStorageDetail(time.Now()); err == nil || err.Error() != "binding_changed" {
		t.Fatal("changed chain accepted")
	}
	d.state.GenesisHash = &oldGenesis
	if _, err := d.sampleStorageDetail(time.Now()); err != nil {
		t.Fatal("transient binding loss destroyed original owner")
	}
	closeDB()
	if _, err := d.sampleStorageDetail(time.Now()); err == nil || err.Error() != "source_unavailable" {
		t.Fatal("closed owner published idle")
	}
	other, _ := dashboardStorageDB(t)
	if d.attachStorageOwner(other) || d.attachStorageOwner(db) {
		t.Fatal("unexpected replacement revived old generation")
	}
	if _, err := d.sampleStorageDetail(time.Now()); err == nil {
		t.Fatal("retired node monitor published")
	}
	newRun := storageNodeFixture()
	if !newRun.attachStorageOwner(other) {
		t.Fatal("independent run could not attach a valid DB")
	}
	newRun.stopStorageOwner()
	if _, err := newRun.sampleStorageDetail(time.Now()); err == nil {
		t.Fatal("stopping monitor published")
	}
	if _, ok := other.StorageObservation(); !ok {
		t.Fatal("stopping dashboard changed the database")
	}
}

func TestStorageDetailNearExpiryOptionalIODoesNotWithdrawCore(t *testing.T) {
	db, _ := dashboardStorageDB(t)
	d := storageNodeFixture()
	if !d.attachStorageOwner(db) {
		t.Fatal("could not attach storage owner")
	}
	d.io = &dashboardIOMonitor{}
	at := time.Now()
	observation := dashboard.StorageIODetail{Scope: "linux_process_and_mounted_block_layer",
		StartedAt: at.Add(-time.Second).UTC(), CapturedAt: at.UTC()}
	optional := &dashboardIOObservation{value: observation, freshUntil: at.Add(time.Second)}
	d.io.latest.Store(optional)
	capture, err := d.sampleStorageDetail(at)
	if err != nil || capture.Detail.Index.State != "idle" || capture.Detail.IO != nil ||
		capture.FreshUntil.Before(at.Add(dashboard.StorageDetailFreshFor)) {
		t.Fatalf("near-expiry I/O constrained core storage: %+v, %v", capture, err)
	}
	optional = &dashboardIOObservation{value: observation, freshUntil: at.Add(20 * time.Second)}
	d.io.latest.Store(optional)
	capture, err = d.sampleStorageDetail(at)
	if err != nil || capture.Detail.IO == nil || !capture.FreshUntil.Equal(optional.freshUntil) {
		t.Fatalf("eligible I/O did not preserve original deadline: %+v, %v", capture, err)
	}
}

func TestStorageDetailOptionalLeaseBoundary(t *testing.T) {
	at := time.Now()
	coreDeadline := at.Add(dashboard.StorageDetailFreshFor)
	capture := dashboard.StorageDetailCapture{FreshUntil: coreDeadline}
	minimumDeadline := at.Add(dashboard.SampleInterval + dashboard.StorageDetailPollInterval + 2*time.Second)
	if admitStorageOptional(&capture, at, minimumDeadline.Add(-time.Nanosecond)) || !capture.FreshUntil.Equal(coreDeadline) {
		t.Fatal("insufficient optional lease constrained core storage")
	}
	if !admitStorageOptional(&capture, at, minimumDeadline) || !capture.FreshUntil.Equal(minimumDeadline) {
		t.Fatal("sufficient optional lease did not preserve its original deadline")
	}
}

func TestStorageDetailNodeUnknownAndDisabled(t *testing.T) {
	var absent *nodeDashboard
	if !absent.attachStorageOwner(nil) {
		t.Fatal("disabled owner attach failed")
	}
	if _, err := absent.sampleStorageDetail(time.Now()); err == nil {
		t.Fatal("absent dashboard fabricated data")
	}
	d := storageNodeFixture()
	if d.attachStorageOwner(nil) || d.attachStorageOwner(&accountsdb.AccountsDb{}) {
		t.Fatal("unopened owner accepted")
	}
	if _, err := d.sampleStorageDetail(time.Now()); err == nil || err.Error() != "waiting_source" {
		t.Fatal("unopened owner not unknown")
	}
	d.storageDetails = false
	if !d.attachStorageOwner(nil) {
		t.Fatal("disabled option touched owner")
	}
	if _, err := d.sampleStorageDetail(time.Now()); err == nil || err.Error() != "source_unavailable" {
		t.Fatal("disabled data exposed")
	}
}

func TestStorageDetailMeasurementPreservesDatesAndUnits(t *testing.T) {
	at := time.Now()
	b := dashboard.StorageDetailBinding{RunID: "storage-map", NodeStartedAt: at.Add(-time.Hour).UTC(), GenesisHash: strings.Repeat("a", 32), DBGeneration: 1, DBOpenedAt: at.Add(-time.Minute).UTC()}
	start, end := at.Add(-2*time.Hour), at.Add(-3*time.Hour)
	o := accountsdb.StorageObservation{OpenedAt: b.DBOpenedAt, Index: accountsdb.WriteStallObservation{HasEvent: true, InitialReason: "memtable", BeganAt: start, EndedAt: end, Duration: time.Millisecond, DurationKnown: true},
		BankHash: accountsdb.WriteStallObservation{HasEvent: true, Active: true, InitialReason: "l0", BeganAt: start}}
	completed := at.Add(time.Millisecond)
	capture, err := storageDetailMeasurement(b, o, at, completed)
	if err != nil || !capture.FreshUntil.Equal(at.Add(dashboard.StorageDetailFreshFor)) || !capture.Detail.CapturedAt.Equal(completed) ||
		capture.Detail.Index.State != "ended" || *capture.Detail.Index.DurationNanoseconds != 1000000 || *capture.Detail.Index.StartedAt != start.UTC() || *capture.Detail.Index.EndedAt != end.UTC() ||
		capture.Detail.BankHash.State != "active" || capture.Detail.BankHash.EndedAt != nil || capture.Detail.BankHash.DurationNanoseconds != nil {
		t.Fatalf("mapped values: %+v, %v", capture, err)
	}
	o.Index.InitialReason = "changed"
	o.Index.BeganAt = at
	if capture.Detail.Index.InitialReason != "memtable" || !capture.Detail.Index.StartedAt.Equal(start) {
		t.Fatal("caller mutated published values")
	}
	o.Index = accountsdb.WriteStallObservation{}
	for _, interval := range []struct{ start, end time.Time }{{time.Time{}, at}, {at, at.Add(-time.Nanosecond)}, {at, at.Add(time.Second + time.Nanosecond)}} {
		if _, err := storageDetailMeasurement(b, o, interval.start, interval.end); err == nil {
			t.Fatal("bad acquisition interval accepted")
		}
	}
	o.OpenedAt = at
	if _, err := storageDetailMeasurement(b, o, at, completed); err == nil || err.Error() != "binding_changed" {
		t.Fatal("another DB open accepted")
	}
}

func TestStorageStoreMeasurementRejectsContradictions(t *testing.T) {
	at := time.Now()
	for _, o := range []accountsdb.WriteStallObservation{
		{Active: true}, {InitialReason: "l0"}, {HasEvent: true, Active: true, InitialReason: "raw text", BeganAt: at},
		{HasEvent: true, Active: true, InitialReason: "l0", BeganAt: at, DurationKnown: true},
		{HasEvent: true, Active: true, InitialReason: "l0", BeganAt: at, EndedAt: at},
		{HasEvent: true, InitialReason: "l0", BeganAt: at},
		{HasEvent: true, InitialReason: "l0", BeganAt: at, EndedAt: at, Duration: time.Nanosecond},
		{HasEvent: true, InitialReason: "l0", BeganAt: at, EndedAt: at, Duration: -time.Nanosecond, DurationKnown: true},
	} {
		if _, err := storageStoreMeasurement(o); err == nil {
			t.Fatalf("contradictory source accepted: %+v", o)
		}
	}
	for _, known := range []bool{false, true} {
		o := accountsdb.WriteStallObservation{HasEvent: true, InitialReason: "other", BeganAt: at, EndedAt: at, DurationKnown: known}
		v, err := storageStoreMeasurement(o)
		if err != nil || (v.DurationNanoseconds != nil) != known || v.DurationNanoseconds != nil && *v.DurationNanoseconds != 0 {
			t.Fatal("unknown and known-zero duration merged")
		}
	}
}

func TestPhysicalCensusExplicitOptIn(t *testing.T) {
	t.Setenv("MITHRIL_DASHBOARD_PHYSICAL_CENSUS", "")
	if physicalCensusEnabled() {
		t.Fatal("default enabled physical census")
	}
	t.Setenv("MITHRIL_DASHBOARD_PHYSICAL_CENSUS", "true")
	if physicalCensusEnabled() {
		t.Fatal("unexpected value enabled physical census")
	}
	t.Setenv("MITHRIL_DASHBOARD_PHYSICAL_CENSUS", "1")
	if !physicalCensusEnabled() {
		t.Fatal("explicit opt-in ignored")
	}
}

func TestStorageInventoryBindsReturnedCycleToDatabase(t *testing.T) {
	db, _ := dashboardStorageDB(t)
	d := storageNodeFixture()
	if !d.attachStorageOwner(db) {
		t.Fatal("owner attachment failed")
	}
	m := d.configureCompaction(true)
	opened := d.storage.binding.DBOpenedAt
	at := time.Now().Add(-time.Second)
	c := compactionObservation{SessionStartedAt: at, StartedAt: at.Add(time.Millisecond), CompletedAt: at.Add(3 * time.Millisecond),
		Failed: true, Stats: accountsdb.CompactStats{Inventory: accountsdb.CompactionInventoryObservation{
			Known: true, DBOpenedAt: opened, ObservedAt: at.Add(2 * time.Millisecond),
			DataFiles: 1, ManifestNames: 2, LogicalBytes: 3, AllocatedBytes: 4096, AllocatedBytesKnown: true},
			Liveness: accountsdb.CompactionLivenessObservation{Known: true, ScannedCandidates: 1, CompleteCandidates: 1,
				RewriteCandidates: 1, SourceBytes: 3, ExaminedBytes: 3, LiveBytes: 1, DeadBytes: 2}}}
	m.state.Store(&compactionState{latest: &c})
	capture, err := d.sampleStorageDetail(time.Now())
	if err != nil || capture.Detail.Inventory == nil || capture.Detail.Liveness == nil || !capture.Detail.Inventory.CycleFailed || !capture.Detail.Liveness.CycleFailed ||
		capture.Detail.Inventory.LogicalBytes != 3 || capture.Detail.Inventory.ObservedAt != c.Stats.Inventory.ObservedAt.UTC() {
		t.Fatalf("returned cycle not copied: %+v, %v", capture.Detail.Inventory, err)
	}
	capture.Detail.Inventory.LogicalBytes = 99
	*capture.Detail.Inventory.AllocatedBytes = 99
	if c.Stats.Inventory.LogicalBytes != 3 || c.Stats.Inventory.AllocatedBytes != 4096 {
		t.Fatal("public copy aliases source")
	}
	for _, mutate := range []func(*compactionObservation){
		func(v *compactionObservation) { v.Stats.Inventory.Known = false },
		func(v *compactionObservation) { v.Stats.Inventory.DBOpenedAt = opened.Add(time.Second) },
		func(v *compactionObservation) { v.Stats.Inventory.ObservedAt = time.Time{} },
		func(v *compactionObservation) { v.Stats.Inventory.ObservedAt = v.CompletedAt.Add(time.Nanosecond) },
		func(v *compactionObservation) { v.StartedAt = v.SessionStartedAt.Add(-time.Nanosecond) },
		func(v *compactionObservation) { v.CompletedAt = v.StartedAt.Add(-time.Nanosecond) },
		func(v *compactionObservation) { v.Stats.Inventory.DataFiles = 0 },
		func(v *compactionObservation) { v.Stats.Inventory.AllocatedBytesKnown = false },
	} {
		bad := c
		mutate(&bad)
		m.state.Store(&compactionState{latest: &bad})
		capture, err := d.sampleStorageDetail(time.Now())
		if err != nil || capture.Detail.Inventory != nil || capture.Detail.Liveness != nil {
			t.Fatal("invalid inventory replaced valid base storage observation")
		}
	}
	bad := c
	bad.Stats.Liveness.LiveBytes = 99
	m.state.Store(&compactionState{latest: &bad})
	capture, err = d.sampleStorageDetail(time.Now())
	if err != nil || capture.Detail.Inventory == nil || capture.Detail.Liveness != nil {
		t.Fatal("invalid liveness suppressed the valid inventory or remained available")
	}
	c.Stats.Inventory.AllocatedBytesKnown, c.Stats.Inventory.AllocatedBytes = false, 0
	m.state.Store(&compactionState{latest: &c})
	capture, err = d.sampleStorageDetail(time.Now())
	if err != nil || capture.Detail.Inventory == nil || capture.Detail.Inventory.AllocatedBytes != nil {
		t.Fatal("unknown allocation erased other inventory fields or became zero")
	}
	d.configureCompaction(false)
	capture, err = d.sampleStorageDetail(time.Now())
	if err != nil || capture.Detail.Inventory != nil {
		t.Fatal("disabled compactor fabricated inventory")
	}
}

func TestStorageAccountOperationsWindowAndConcurrentCaptures(t *testing.T) {
	at := time.Now()
	m := &storageDashboardMonitor{binding: dashboard.StorageDetailBinding{DBOpenedAt: at.Add(-time.Hour).UTC()}}
	o := &accountsdb.AccountOperationsObservation{StartedAt: at.Add(-time.Minute), RequestedKeys: 10, CommittedRecords: 3}
	if m.accountOperationsWindow(o, at, at) != nil {
		t.Fatal("one endpoint made a rate")
	}
	o.RequestedKeys, o.CommittedRecords = 20, 5
	w := m.accountOperationsWindow(o, at.Add(time.Second), at.Add(time.Second))
	if w == nil || w.DurationNanoseconds != uint64(time.Second) || w.RequestedKeys != 10 || w.CommittedRecords != 2 {
		t.Fatalf("wrong delta %+v", w)
	}
	if m.accountOperationsWindow(nil, at.Add(2*time.Second), at.Add(2*time.Second)) != nil {
		t.Fatal("missing source made a rate")
	}
	o.RequestedKeys = 19
	if m.accountOperationsWindow(o, at.Add(3*time.Second), at.Add(3*time.Second)) != nil || !m.operationsRetired {
		t.Fatal("regression after a nil gap was not retired")
	}
	o.RequestedKeys = 100
	if m.accountOperationsWindow(o, at.Add(4*time.Second), at.Add(4*time.Second)) != nil {
		t.Fatal("retired source revived")
	}
	m = &storageDashboardMonitor{binding: m.binding}
	o.RequestedKeys = 10
	m.accountOperationsWindow(o, at, at)
	o.RequestedKeys = 20
	if m.accountOperationsWindow(o, at.Add(31*time.Second), at.Add(31*time.Second)) != nil {
		t.Fatal("gap made an oversized rate window")
	}
	o.RequestedKeys = 21
	if w := m.accountOperationsWindow(o, at.Add(32*time.Second), at.Add(32*time.Second)); w == nil || w.RequestedKeys != 1 {
		t.Fatal("fresh post-gap window unavailable")
	}
	if m.accountOperationsWindow(o, at.UTC(), at.UTC()) != nil {
		t.Fatal("wall-only clocks admitted")
	}
	// Exercise actual sampleStorageDetail concurrently. Sampling and baseline
	// update must be under the same owner mutex, not only publication.
	db, _ := dashboardStorageDB(t)
	d := storageNodeFixture()
	if !d.attachStorageOwner(db) {
		t.Fatal("runtime owner did not attach")
	}
	var wg sync.WaitGroup
	failures := make(chan error, 32)
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := d.sampleStorageDetail(time.Now())
			if err != nil {
				failures <- err
			}
		}()
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	d.mu.Lock()
	retired := d.storage.operationsRetired
	d.mu.Unlock()
	if retired {
		t.Fatal("concurrent ordered captures falsely retired counters")
	}
	d.stopStorageOwner()
	if _, err := d.sampleStorageDetail(time.Now()); err == nil {
		t.Fatal("stopped owner emitted activity")
	}
}
