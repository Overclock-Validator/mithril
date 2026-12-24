package bankview

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/gagliardetto/solana-go"
)

// testAccounts layers a real WorkingSet over an in-memory durable map with a
// controllable publication epoch.
type testAccounts struct {
	ws      *accounts.WorkingSet
	durable map[solana.PublicKey]*accounts.Account
	epoch   atomic.Uint64
	through atomic.Uint64
	// onDurable runs inside each durable read, to inject concurrent changes.
	onDurable func()
}

func newTestAccounts() *testAccounts {
	return &testAccounts{ws: accounts.NewWorkingSet(), durable: map[solana.PublicKey]*accounts.Account{}}
}

func (t *testAccounts) Generation() uint64 { return t.ws.Generation() }
func (t *testAccounts) LookupAt(pk [32]byte, maxSlot uint64) (*accounts.Account, bool) {
	return t.ws.LookupAt(pk, maxSlot)
}
func (t *testAccounts) ReadPublication() (uint64, uint64, bool) {
	return t.epoch.Load(), t.through.Load(), true
}
func (t *testAccounts) GetDurable(pk solana.PublicKey) (*accounts.Account, error) {
	if t.onDurable != nil {
		t.onDurable()
	}
	return t.durable[pk], nil
}
func (t *testAccounts) GetDurableBatch(_ context.Context, pks []solana.PublicKey, _ uint64) ([]*accounts.Account, error) {
	out := make([]*accounts.Account, len(pks))
	for i, pk := range pks {
		a, _ := t.GetDurable(pk)
		out[i] = a
	}
	return out, nil
}

func key(b byte) solana.PublicKey {
	var pk solana.PublicKey
	pk[0] = b
	return pk
}

func acct(pk solana.PublicKey, lamports uint64) *accounts.Account {
	return &accounts.Account{Key: pk, Lamports: lamports}
}

func view(slot uint64) *View {
	return &View{Slot: slot, BlockHeight: slot, BlockID: solana.Hash{byte(slot)}, HasBlockID: true}
}

func readLamports(t *testing.T, p *Publisher, level Level, pk solana.PublicKey) (uint64, uint64) {
	t.Helper()
	var lamports, slot uint64
	err := p.Do(context.Background(), level, 0, func(r *Read) error {
		a, err := r.Account(pk)
		if err != nil {
			return err
		}
		lamports, slot = 0, r.View.Slot
		if a != nil {
			lamports = a.Lamports
		}
		return nil
	})
	if err != nil {
		t.Fatalf("read %v: %v", level, err)
	}
	return lamports, slot
}

func TestParseCommitment(t *testing.T) {
	cases := map[string]Level{"": Finalized, "finalized": Finalized, "confirmed": Finalized, "notarized": Notarized, "processed": Processed, "durable": Durable}
	for in, want := range cases {
		got, err := ParseCommitment(in)
		if err != nil || got != want {
			t.Fatalf("ParseCommitment(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := ParseCommitment("bogus"); err == nil {
		t.Fatal("expected an error for an unknown commitment")
	}
}

func TestNotReadyBeforePublication(t *testing.T) {
	var p Publisher
	if err := p.Do(context.Background(), Processed, 0, func(*Read) error { return nil }); !errors.Is(err, ErrNotReady) {
		t.Fatalf("got %v, want ErrNotReady", err)
	}
	p.Reset(newTestAccounts())
	if err := p.Do(context.Background(), Finalized, 0, func(*Read) error { return nil }); !errors.Is(err, ErrNotReady) {
		t.Fatalf("got %v, want ErrNotReady", err)
	}
}

func TestReadsAreBoundedByViewSlot(t *testing.T) {
	ta := newTestAccounts()
	pk := key(1)
	ta.durable[pk] = acct(pk, 5)
	var p Publisher
	p.Reset(ta)

	ta.ws.Add(10, []*accounts.Account{acct(pk, 10)})
	p.PublishProcessed(view(10))
	p.MarkFinalized(10)
	ta.ws.Add(11, []*accounts.Account{acct(pk, 11)})
	// Slot 11 is replayed but its view is not published yet: processed
	// readers must still see slot 10.
	if got, slot := readLamports(t, &p, Processed, pk); got != 10 || slot != 10 {
		t.Fatalf("processed read = %d at slot %d, want 10 at 10", got, slot)
	}
	p.PublishProcessed(view(11))
	if got, _ := readLamports(t, &p, Processed, pk); got != 11 {
		t.Fatalf("processed read = %d, want 11", got)
	}
	if got, slot := readLamports(t, &p, Finalized, pk); got != 10 || slot != 10 {
		t.Fatalf("finalized read = %d at slot %d, want 10 at 10", got, slot)
	}
}

func TestDeletedAccountReadsAsMissing(t *testing.T) {
	ta := newTestAccounts()
	pk := key(2)
	ta.durable[pk] = acct(pk, 7)
	var p Publisher
	p.Reset(ta)
	ta.ws.Add(5, []*accounts.Account{acct(pk, 0)})
	p.PublishProcessed(view(5))
	err := p.Do(context.Background(), Processed, 0, func(r *Read) error {
		a, err := r.Account(pk)
		if err != nil {
			return err
		}
		if a != nil {
			t.Fatalf("deleted account read as %+v", a)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestForkSwitchDuringReadRetries(t *testing.T) {
	ta := newTestAccounts()
	pk := key(3)
	var p Publisher
	p.Reset(ta)
	ta.ws.Add(20, []*accounts.Account{acct(pk, 20)})
	p.PublishProcessed(view(20))
	ta.ws.Add(21, []*accounts.Account{acct(pk, 21)})
	p.PublishProcessed(view(21))

	attempts := 0
	var got uint64
	err := p.Do(context.Background(), Processed, 0, func(r *Read) error {
		attempts++
		a, _ := r.Account(pk)
		got = a.Lamports
		if attempts == 1 {
			// A fork switch evicts slot 21 after the read; replay then
			// republishes the surviving parent.
			ta.ws.EvictFrom(21)
			p.Abandon(21)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 2 || got != 20 {
		t.Fatalf("attempts=%d lamports=%d, want a retry that reads slot 20's value", attempts, got)
	}
}

func TestStaleGenerationIsNotServed(t *testing.T) {
	ta := newTestAccounts()
	var p Publisher
	p.Reset(ta)
	ta.ws.Add(30, []*accounts.Account{acct(key(4), 1)})
	p.PublishProcessed(view(30))
	ta.ws.Add(31, []*accounts.Account{acct(key(4), 2)})
	p.PublishProcessed(view(31))
	// Evicted, but replay has not called Abandon yet: the published views
	// belong to the old generation and must not be served.
	ta.ws.EvictFrom(31)
	err := p.Do(context.Background(), Processed, 0, func(*Read) error { return nil })
	if !errors.Is(err, ErrInconsistent) {
		t.Fatalf("got %v, want ErrInconsistent", err)
	}
	p.Abandon(31)
	if got, slot := readLamports(t, &p, Processed, key(4)); got != 1 || slot != 30 {
		t.Fatalf("read %d at %d after Abandon, want 1 at 30", got, slot)
	}
}

func TestFoldDuringReadRetries(t *testing.T) {
	ta := newTestAccounts()
	pk := key(5)
	ta.durable[pk] = acct(pk, 1)
	var p Publisher
	p.Reset(ta)
	p.PublishProcessed(view(40))
	p.MarkFinalized(40)
	attempts := 0
	ta.onDurable = func() {
		attempts++
		if attempts == 1 {
			ta.epoch.Add(1) // a fold publishes while the first read is in flight
		}
	}
	if got, _ := readLamports(t, &p, Finalized, pk); got != 1 || attempts != 2 {
		t.Fatalf("lamports=%d attempts=%d, want 1 after one retry", got, attempts)
	}
}

func TestFoldPastViewBlocksOnlyThatView(t *testing.T) {
	ta := newTestAccounts()
	var p Publisher
	p.Reset(ta)
	p.PublishProcessed(view(50))
	p.MarkFinalized(50)
	p.PublishProcessed(view(53)) // slots 51 and 52 skipped
	// A fold through skipped slot 52 holds nothing newer than slot 50.
	ta.through.Store(52)
	if _, slot := readLamports(t, &p, Finalized, key(6)); slot != 50 {
		t.Fatalf("finalized slot %d, want 50", slot)
	}
	// A fold through 53 holds slot 53's writes: the slot-50 view is stale.
	ta.through.Store(53)
	if err := p.Do(context.Background(), Finalized, 0, func(*Read) error { return nil }); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("got %v, want ErrInconsistent for a view behind the fold", err)
	}
	if _, slot := readLamports(t, &p, Processed, key(6)); slot != 53 {
		t.Fatalf("processed slot %d, want 53", slot)
	}
}

func TestNotarizedFallsBackToFinalized(t *testing.T) {
	ta := newTestAccounts()
	var p Publisher
	p.Reset(ta)
	p.PublishProcessed(view(60))
	p.MarkFinalized(60)
	p.PublishProcessed(view(61))
	v, served, err := p.Current(Notarized)
	if err != nil || v.Slot != 60 || served != Finalized {
		t.Fatalf("Current(Notarized) = %v %v %v, want slot 60 served as finalized", v, served, err)
	}
	p.MarkNotarized(61, solana.Hash{9}) // wrong block ID: ignored
	if v, _, _ := p.Current(Notarized); v.Slot != 60 {
		t.Fatalf("a mismatched block ID moved notarized to %d", v.Slot)
	}
	p.MarkNotarized(61, solana.Hash{61})
	v, served, _ = p.Current(Notarized)
	if v.Slot != 61 || served != Notarized {
		t.Fatalf("Current(Notarized) = %d %v, want 61 notarized", v.Slot, served)
	}
}

func TestAbandonClearsNotarizedOnDroppedFork(t *testing.T) {
	ta := newTestAccounts()
	var p Publisher
	p.Reset(ta)
	ta.ws.Add(70, nil)
	p.PublishProcessed(view(70))
	p.MarkFinalized(70)
	ta.ws.Add(71, []*accounts.Account{acct(key(7), 1)})
	p.PublishProcessed(view(71))
	p.MarkNotarized(71, solana.Hash{71})
	ta.ws.EvictFrom(71)
	p.Abandon(71)
	if v, _, _ := p.Current(Notarized); v.Slot != 70 {
		t.Fatalf("notarized slot %d after abandoning 71, want 70", v.Slot)
	}
	if v, _, _ := p.Current(Processed); v.Slot != 70 {
		t.Fatalf("processed slot %d after abandoning 71, want 70", v.Slot)
	}
}

func TestLogWindowRewind(t *testing.T) {
	p := Publisher{Logs: new(LogWindow)}
	p.Reset(newTestAccounts())
	var banks [64]*View
	for i := range banks {
		v := view(uint64(i + 1))
		p.Logs.Attach(v, nil, 1)
		p.PublishProcessed(v)
		banks[i] = v
	}
	p.Abandon(32)
	p.Logs.Attach(view(32), nil, 1)
	if _, ok := banks[0].TransactionLogs(); !ok || p.Logs.bytes != 32 {
		t.Fatal("discarded banks displaced live logs")
	}
	if _, ok := banks[31].TransactionLogs(); ok {
		t.Fatal("logs from the discarded branch remained visible")
	}
	p.Logs.Attach(view(33), nil, 128<<20)
	if _, ok := banks[0].TransactionLogs(); ok {
		t.Fatal("byte limit did not evict the older bank")
	}
}

func TestMinContextSlot(t *testing.T) {
	var p Publisher
	p.Reset(newTestAccounts())
	p.PublishProcessed(view(80))
	err := p.Do(context.Background(), Processed, 81, func(*Read) error { return nil })
	var mcs *MinContextSlotError
	if !errors.As(err, &mcs) || mcs.ContextSlot != 80 {
		t.Fatalf("got %v, want MinContextSlotError at 80", err)
	}
}

func TestBatchReadMixesLayers(t *testing.T) {
	ta := newTestAccounts()
	a, b, c := key(10), key(11), key(12)
	ta.durable[a] = acct(a, 1)
	ta.durable[b] = acct(b, 2)
	var p Publisher
	p.Reset(ta)
	ta.ws.Add(90, []*accounts.Account{acct(b, 20)})
	p.PublishProcessed(view(90))
	err := p.Do(context.Background(), Processed, 0, func(r *Read) error {
		out, err := r.Accounts(context.Background(), []solana.PublicKey{a, b, c})
		if err != nil {
			return err
		}
		if out[0].Lamports != 1 || out[1].Lamports != 20 || out[2] != nil {
			t.Fatalf("batch = %v %v %v", out[0], out[1], out[2])
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestSlotStatuses(t *testing.T) {
	var p Publisher
	p.Reset(newTestAccounts())
	if _, _, _, err := p.SlotStatuses([]uint64{1}); !errors.Is(err, ErrNotReady) {
		t.Fatalf("got %v, want ErrNotReady", err)
	}
	p.PublishProcessed(view(100))
	p.MarkFinalized(100)
	p.PublishProcessed(view(102)) // 101 skipped on this chain
	p.PublishProcessed(view(103))

	processed, certified, got, err := p.SlotStatuses([]uint64{100, 101, 102, 103, 104, 50})
	if err != nil {
		t.Fatal(err)
	}
	if processed != 103 || certified {
		t.Fatalf("processed=%d certified=%v, want 103 without a certificate source", processed, certified)
	}
	want := []string{"finalized", "skipped", "processed", "processed", "unknown", "finalized"}
	for i, st := range got {
		if st.Status != want[i] {
			t.Fatalf("slot %d status %q, want %q", st.Slot, st.Status, want[i])
		}
	}
	if !got[5].FromHistory || got[0].FromHistory {
		t.Fatalf("only slot 50 predates the retained views: %+v", got)
	}

	p.MarkNotarized(103, solana.Hash{103})
	_, certified, got, _ = p.SlotStatuses([]uint64{102, 103})
	if !certified || got[0].Status != "notarized" || got[1].Status != "notarized" || !got[1].HasBlockID {
		t.Fatalf("after notarization: certified=%v statuses=%+v", certified, got)
	}
}

func TestAccountsAtEarlierSlot(t *testing.T) {
	ta := newTestAccounts()
	a, b := key(20), key(21)
	ta.durable[a] = acct(a, 1)
	ta.through.Store(80)
	var p Publisher
	p.Reset(ta)
	ta.ws.Add(85, []*accounts.Account{acct(a, 2)})
	ta.ws.Add(90, []*accounts.Account{acct(a, 3), acct(b, 9)})
	p.PublishProcessed(view(90))
	err := p.Do(context.Background(), Processed, 0, func(r *Read) error {
		if r.DurableSlot() != 80 {
			t.Fatalf("durable slot %d", r.DurableSlot())
		}
		for _, tc := range []struct {
			slot uint64
			a, b uint64
		}{{80, 1, 0}, {84, 1, 0}, {85, 2, 0}, {89, 2, 0}, {90, 3, 9}} {
			out, err := r.AccountsAtSlot(context.Background(), []solana.PublicKey{a, b}, tc.slot, NoDataLimit)
			if err != nil {
				return err
			}
			var gb uint64
			if out[1] != nil {
				gb = out[1].Lamports
			}
			if out[0].Lamports != tc.a || gb != tc.b {
				t.Fatalf("slot %d: a=%d b=%d", tc.slot, out[0].Lamports, gb)
			}
		}
		if _, err := r.AccountsAtSlot(context.Background(), []solana.PublicKey{a}, 91, NoDataLimit); err == nil {
			t.Fatal("read after the view's slot")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestFoldBoundClampedAfterRecentTrimAndAbandon(t *testing.T) {
	ta := newTestAccounts()
	pk := key(31)
	ta.durable[pk] = acct(pk, 950)
	ta.through.Store(950)
	var p Publisher
	p.Reset(ta)

	// Publish and mark durable at 950, then publish more than maxRecentViews
	// blocks so 950..1404 are trimmed out of p.recent.
	p.PublishProcessed(view(950))
	p.MarkDurable(950)
	for slot := uint64(951); slot <= 950+maxRecentViews+50; slot++ {
		p.PublishProcessed(view(slot))
	}

	// Durable watermark advances to 999 while views[Durable] is still 950 and
	// 951..999 were trimmed from p.recent: foldBound must reject torn reads.
	ta.durable[pk] = acct(pk, 999)
	ta.through.Store(999)
	if err := p.Do(context.Background(), Durable, 0, func(r *Read) error {
		t.Fatalf("served torn durable read: view slot %d with durable through %d", r.View.Slot, r.DurableSlot())
		return nil
	}); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("got %v, want ErrInconsistent", err)
	}

	// MarkDurable(999) when 999 is below p.recent[0] must clear stale Durable
	// view 950 rather than leaving Current(Durable) pinned at 950.
	p.MarkDurable(999)
	if _, _, err := p.Current(Durable); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Current(Durable) after stale MarkDurable = %v, want ErrNotReady", err)
	}

	// Also verify empty p.recent after Abandon clamps foldBound to v.Slot.
	ta.through.Store(100)
	p.Reset(ta)
	p.PublishProcessed(view(100))
	p.MarkDurable(100)
	for slot := uint64(101); slot <= 100+maxRecentViews+10; slot++ {
		p.PublishProcessed(view(slot))
	}
	p.Abandon(101)
	ta.through.Store(105)
	if err := p.Do(context.Background(), Durable, 0, func(r *Read) error {
		t.Fatalf("served torn durable read after Abandon: view slot %d with durable %d", r.View.Slot, r.DurableSlot())
		return nil
	}); !errors.Is(err, ErrInconsistent) {
		t.Fatalf("got %v, want ErrInconsistent after Abandon", err)
	}
}

func TestPublishFallbackPreservesReplayAccountsAndMarkDurableClearsNilDurable(t *testing.T) {
	replayAccts := newTestAccounts()
	fbAccts := newTestAccounts()
	pk := key(41)
	replayAccts.ws.Add(20, []*accounts.Account{acct(pk, 777)})
	fbAccts.durable[pk] = acct(pk, 111)

	var p Publisher
	p.Reset(replayAccts)
	// Fallback before first PublishProcessed, then withdraw, then fallback again.
	p.PublishFallback(fbAccts, view(10), nil)
	p.PublishFallback(nil, nil, nil)
	p.PublishFallback(fbAccts, view(10), nil)

	// First PublishProcessed must restore replayAccts and reset p.recent cleanly.
	p.PublishProcessed(view(20))
	if p.Accounts() != replayAccts {
		t.Fatalf("Accounts() did not restore replayAccounts after pre-replay fallback")
	}
	if got, slot := readLamports(t, &p, Processed, pk); got != 777 || slot != 20 {
		t.Fatalf("processed read = %d at %d, want 777 at 20", got, slot)
	}

	// Abandoning all retained views must NOT allow PublishFallback to hijack replayAccts.
	p.Abandon(20)
	p.PublishFallback(fbAccts, view(10), view(30))
	if p.Accounts() != replayAccts {
		t.Fatalf("PublishFallback overwrote replayAccounts after Abandon")
	}
	p.PublishProcessed(view(21))
	if p.Accounts() != replayAccts {
		t.Fatalf("Accounts() lost after post-Abandon PublishProcessed")
	}

	// MarkDurable with cur.views[Durable]==nil and Finalized trimmed out of p.recent
	// must clear stale Finalized/Notarized views below durable slot.
	replayAccts.through.Store(0)
	p.Reset(replayAccts)
	p.PublishProcessed(view(100))
	p.MarkFinalized(100)
	for slot := uint64(101); slot <= 100+maxRecentViews+10; slot++ {
		p.PublishProcessed(view(slot))
	}
	replayAccts.through.Store(104)
	p.MarkDurable(104)
	if _, _, err := p.Current(Finalized); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Current(Finalized) after MarkDurable(104) = %v, want ErrNotReady", err)
	}
	if _, _, err := p.Current(Notarized); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Current(Notarized) after MarkDurable(104) = %v, want ErrNotReady", err)
	}
}
