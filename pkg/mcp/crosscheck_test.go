package mcp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestValidateCommitment(t *testing.T) {
	for _, ok := range []string{"processed", "confirmed", "finalized"} {
		if validateCommitment(ok) != nil {
			t.Errorf("%q should be valid", ok)
		}
	}
	for _, bad := range []string{"bogus", "", "Confirmed"} {
		if validateCommitment(bad) == nil {
			t.Errorf("%q should be invalid", bad)
		}
	}
}

func TestGetReferenceEpochInfoRetriesBoundedRead(t *testing.T) {
	var calls atomic.Uint32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			http.Error(w, "try again", http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"result": map[string]any{
				"absoluteSlot": uint64(123),
				"blockHeight":  uint64(100),
				"epoch":        uint64(2),
			},
		})
	}))
	defer server.Close()

	client, err := newMithrilRPCClient(server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	info, err := getReferenceEpochInfo(t.Context(), client, "confirmed", 3, 0)
	if err != nil {
		t.Fatal(err)
	}
	if info.AbsoluteSlot != 123 || calls.Load() != 2 {
		t.Fatalf("reference result = %+v after %d calls", info, calls.Load())
	}
}

func TestGetReferenceEpochInfoDoesNotRetryPermanentFailure(t *testing.T) {
	var calls atomic.Uint32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		http.Error(w, "bad request", http.StatusBadRequest)
	}))
	defer server.Close()

	client, err := newMithrilRPCClient(server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := getReferenceEpochInfo(t.Context(), client, "confirmed", 3, 0); err == nil {
		t.Fatal("permanent reference failure succeeded")
	}
	if calls.Load() != 1 {
		t.Fatalf("permanent failure made %d calls, want 1", calls.Load())
	}
}

func TestGetReferenceEpochInfoStopsWhenContextEnds(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "try again", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	client, err := newMithrilRPCClient(server.URL, "")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	started := time.Now()
	if _, err := getReferenceEpochInfo(ctx, client, "confirmed", 3, time.Hour); err == nil {
		t.Fatal("canceled reference read succeeded")
	}
	if time.Since(started) > time.Second {
		t.Fatal("canceled reference read did not stop promptly")
	}
}

func TestSlotsBehindCheckSamplesMithrilAfterReferenceRetry(t *testing.T) {
	var referenceCalls atomic.Uint32
	reference := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if referenceCalls.Add(1) == 1 {
			http.Error(w, "try again", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"absoluteSlot":200,"blockHeight":180,"epoch":2}}`))
	}))
	defer reference.Close()

	mithril := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		slot := uint64(100)
		if referenceCalls.Load() >= 2 {
			slot = 200
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"result": map[string]any{
				"absoluteSlot":     slot,
				"blockHeight":      uint64(180),
				"epoch":            uint64(2),
				"slotIndex":        uint64(10),
				"slotsInEpoch":     uint64(100),
				"transactionCount": uint64(1),
			},
		})
	}))
	defer mithril.Close()

	got, err := slotsBehindCheck(t.Context(), Config{RPCURL: mithril.URL}, reference.URL, "confirmed")
	if err != nil {
		t.Fatal(err)
	}
	if got.MithrilSlot != 200 || got.ReferenceSlot != 200 || got.Status != "not_comparable" {
		t.Fatalf("expected independent, current slot observations: %+v", got)
	}
}
