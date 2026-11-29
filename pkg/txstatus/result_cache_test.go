package txstatus

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"github.com/gagliardetto/solana-go"

	"testing"
)

func resultTestID(slot uint64, fork byte) ResultBankID {
	id := ResultBankID{Slot: slot}
	binary.LittleEndian.PutUint64(id.Blockhash[:], slot)
	id.Blockhash[31] = fork + 1
	return id
}

func resultTestSignature(value uint64) solana.Signature {
	var signature solana.Signature
	binary.LittleEndian.PutUint64(signature[:], value)
	signature[63] = 1
	return signature
}

func resultTestCache(t *testing.T) *ResultCache {
	t.Helper()
	c, err := NewResultCache(resultTestID(0, 0))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func resultTestPublish(t *testing.T, c *ResultCache, id ResultBankID, results ...SignatureResult) {
	t.Helper()
	if err := c.Publish(ResultBank{ID: id, Parent: c.tip(), Results: results, Complete: true}); err != nil {
		t.Fatal(err)
	}
}

func TestResultCacheHistoryViewOwnsKnownOutcomesAcrossGap(t *testing.T) {
	c := resultTestCache(t)
	signature, missing := resultTestSignature(1), resultTestSignature(2)
	errorJSON := json.RawMessage(`{"InstructionError":[1,{"Custom":1}]}`)
	resultTestPublish(t, c, resultTestID(1, 0), SignatureResult{Signature: signature, Error: errorJSON})
	if err := c.Publish(ResultBank{ID: resultTestID(2, 0), Parent: c.tip()}); !errors.Is(err, ErrResultUnavailable) {
		t.Fatal(err)
	}
	query := []solana.Signature{signature, missing, signature}
	strict, err := c.Lookup(query)
	if !errors.Is(err, ErrResultUnavailable) || strict.Results != nil {
		t.Fatal("strict lookup exposed an uncertain partial batch", strict, err)
	}
	view, uncertain, err := c.LookupForHistory(query)
	if err != nil || !uncertain || len(view.Results) != 3 || !view.Results[0].Found ||
		view.Results[1].Found || !view.Results[2].Found || !bytes.Equal(view.Results[0].Error, errorJSON) {
		t.Fatal("history lookup lost known outcomes or uncertainty", view, uncertain, err)
	}
	view.Results[0].Error[0] = '!'
	if !bytes.Equal(view.Results[2].Error, errorJSON) {
		t.Fatal("duplicate output positions share mutable error bytes")
	}
	known, uncertain, err := c.LookupForHistory([]solana.Signature{signature})
	if err != nil || uncertain || !bytes.Equal(known.Results[0].Error, errorJSON) {
		t.Fatal("caller mutation changed retained outcome", known, uncertain, err)
	}
	if empty, uncertain, err := c.LookupForHistory(nil); err != nil || uncertain || empty.Results == nil {
		t.Fatal("empty history query became uncertain", empty, uncertain, err)
	}
	if view, uncertain, err := c.LookupForHistory(make([]solana.Signature, 257)); !errors.Is(err, ErrResultInput) || uncertain || view.Results != nil {
		t.Fatal("oversized history query bypassed input limit", view, uncertain, err)
	}
	for _, lineage := range []bool{false, true} {
		t.Run(map[bool]string{false: "invalidated", true: "bad-lineage"}[lineage], func(t *testing.T) {
			cache := resultTestCache(t)
			if lineage {
				if err := cache.Publish(ResultBank{ID: resultTestID(2, 0), Parent: resultTestID(1, 0)}); !errors.Is(err, ErrResultLineage) {
					t.Fatal(err)
				}
			} else {
				cache.Invalidate()
			}
			if view, uncertain, err := cache.LookupForHistory(query); !errors.Is(err, ErrResultUnavailable) || uncertain || view.Results != nil {
				t.Fatal("history view bypassed cache invalidation", view, uncertain, err)
			}
		})
	}
}

func TestResultCacheUnwindAndAuthoritativeReset(t *testing.T) {
	c := resultTestCache(t)
	a, b, orphan := resultTestID(10, 0), resultTestID(20, 0), resultTestSignature(2)
	resultTestPublish(t, c, a)
	if err := c.Root(a); err != nil {
		t.Fatal(err)
	}
	resultTestPublish(t, c, b, SignatureResult{Signature: orphan})
	if err := c.Publish(ResultBank{ID: resultTestID(30, 0), Parent: b}); !errors.Is(err, ErrResultUnavailable) {
		t.Fatal(err)
	}
	for _, invalid := range []ResultBankID{resultTestID(0, 0), resultTestID(20, 1), resultTestID(15, 0)} {
		before, retainedCount := c.generation, c.count
		if err := c.Unwind(invalid); !errors.Is(err, ErrResultLineage) {
			t.Fatal("unwind accepted a nonselected or rooted parent", invalid, err)
		}
		if _, err := c.Lookup([]solana.Signature{orphan}); !errors.Is(err, ErrResultUnavailable) || c.generation == before || c.count != retainedCount {
			t.Fatal("invalid unwind left positive views available or changed retained nodes")
		}
		if err := c.Reset(a); err != nil {
			t.Fatal(err)
		}
		resultTestPublish(t, c, b, SignatureResult{Signature: orphan})
		if err := c.Publish(ResultBank{ID: resultTestID(30, 0), Parent: b}); !errors.Is(err, ErrResultUnavailable) {
			t.Fatal(err)
		}
	}
	if err := c.Unwind(a); err != nil || c.count != 0 || c.rooted != 0 {
		t.Fatal("suffix outcomes and gap were not removed together", err)
	}
	view, err := c.Lookup([]solana.Signature{orphan})
	if err != nil || view.Results[0].Found {
		t.Fatal("orphan result or gap remained visible", view, err)
	}
	resultTestPublish(t, c, resultTestID(20, 1), SignatureResult{Signature: orphan})
	if err := c.Reset(resultTestID(5, 2)); err != nil {
		t.Fatal(err)
	}
	view, err = c.Lookup([]solana.Signature{orphan})
	if err != nil || view.Results[0].Found || view.Tip != resultTestID(5, 2) || view.Root != view.Tip || c.charged != resultScaffold {
		t.Fatal("authoritative rewind did not produce a clean pinned baseline")
	}
}

func TestResultCacheLimitsPreserveKnownBanks(t *testing.T) {
	c := resultTestCache(t)
	c.limit = resultScaffold + resultEntryBytes
	sig := resultTestSignature(1)
	resultTestPublish(t, c, resultTestID(1, 0), SignatureResult{Signature: sig})
	if err := c.Publish(ResultBank{ID: resultTestID(2, 0), Parent: c.tip(), Complete: true,
		Results: []SignatureResult{{Signature: resultTestSignature(2)}}}); !errors.Is(err, ErrResultUnavailable) {
		t.Fatal("byte limit not enforced", err)
	}
	if c.count != 2 || c.banks[1].complete || c.banks[1].signatures != nil || c.charged != c.limit {
		t.Fatal("byte refusal lost its fixed-scaffold marker or exceeded accounting")
	}
	if _, err := c.Lookup([]solana.Signature{sig}); err != nil {
		t.Fatal("byte refusal discarded a valid earlier bank", err)
	}
	resultTestPublish(t, c, resultTestID(3, 0))
	if _, err := c.Lookup([]solana.Signature{resultTestSignature(2)}); !errors.Is(err, ErrResultUnavailable) {
		t.Fatal("byte-refused result became a clean miss")
	}
	oversize := make([]SignatureResult, resultBankEntries+1)
	if allocations := testing.AllocsPerRun(10, func() { _, _ = resultCharge(oversize) }); allocations != 0 {
		t.Fatal("oversized-count preflight allocated", allocations)
	}
	for _, input := range [][]SignatureResult{oversize, {{Error: make([]byte, resultErrorBytes+1)}}} {
		if _, err := resultCharge(input); !errors.Is(err, ErrResultUnavailable) {
			t.Fatal("count/error envelope limit not enforced", err)
		}
	}
	for _, raw := range []string{"null", "true", "42", "[]", "{}", `""`, "bad"} {
		if _, err := resultCharge([]SignatureResult{{Error: json.RawMessage(raw)}}); !errors.Is(err, ErrResultInput) {
			t.Fatal("invalid execution-error envelope accepted", raw, err)
		}
	}
	if _, err := c.Lookup(make([]solana.Signature, 257)); !errors.Is(err, ErrResultInput) {
		t.Fatal("oversized query accepted")
	}
}
