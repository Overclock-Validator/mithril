package turbine

import (
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/block"

	"github.com/gagliardetto/solana-go"
)

// StreamAccountRefs and StreamLookup are immutable decoded references shared
// with completed blocks. See block.AccountPrefetchRefs for ownership rules.
type StreamAccountRefs = block.AccountPrefetchRefs
type StreamLookup = block.AccountPrefetchLookup

var streamRefsHook atomic.Pointer[func(slot uint64, refs *StreamAccountRefs)]

// SetStreamRefsHook installs fn to receive every decoded transaction batch's
// account references, for any slot, on the decode worker just before the batch
// is published (nil removes it), so a consumer has seen every batch of a block
// before the block can be emitted. fn must not block. While no hook is set,
// batches are not summarized.
func SetStreamRefsHook(fn func(slot uint64, refs *StreamAccountRefs)) {
	if fn == nil {
		streamRefsHook.Store(nil)
		return
	}
	streamRefsHook.Store(&fn)
}

// SummarizeAccountRefs copies the account references of txs (see
// StreamAccountRefs). Callers must own txs while it runs.
func SummarizeAccountRefs(txs []*solana.Transaction) *StreamAccountRefs {
	n := 0
	for _, tx := range txs {
		if tx != nil {
			n += len(tx.Message.AccountKeys)
		}
	}
	refs := &StreamAccountRefs{Keys: make([]solana.PublicKey, 0, n)}
	for _, tx := range txs {
		if tx == nil {
			continue
		}
		keys := tx.Message.AccountKeys
		refs.Keys = append(refs.Keys, keys...)
		for _, ix := range tx.Message.Instructions {
			if int(ix.ProgramIDIndex) < len(keys) {
				refs.Programs = append(refs.Programs, keys[ix.ProgramIDIndex])
			}
		}
		if tx.Message.GetVersion() != solana.MessageVersionV0 {
			continue
		}
		for i := range tx.Message.AddressTableLookups {
			lookup := &tx.Message.AddressTableLookups[i]
			indexes := make([]uint8, 0, len(lookup.WritableIndexes)+len(lookup.ReadonlyIndexes))
			indexes = append(indexes, lookup.WritableIndexes...)
			indexes = append(indexes, lookup.ReadonlyIndexes...)
			refs.Lookups = append(refs.Lookups, StreamLookup{Table: len(refs.Tables), Indexes: indexes})
			refs.Tables = append(refs.Tables, lookup.AccountKey)
		}
	}
	return refs
}

// mergeStreamAccountRefs combines already-summarized prefetched batches into a
// single block-level StreamAccountRefs without re-walking transactions or
// re-allocating per-lookup index slices. Returns (nil, false) if any retained
// batch with transactions lacks a precomputed summary. A batch decoded at
// completion instead of by the prefetch pool has no transaction view, so the
// summaries must also account for all of the block's transactions.
func mergeStreamAccountRefs(batches []*prefetchedShredBatch, transactions int) (*StreamAccountRefs, bool) {
	if len(batches) == 0 {
		return nil, false
	}
	var keysN, progsN, tablesN, lookupsN int
	var single *StreamAccountRefs
	nonEmpty := 0
	for _, batch := range batches {
		if batch == nil || batch.marker || len(batch.transactions) == 0 {
			continue
		}
		if batch.refs == nil || !batch.refsDelivered {
			return nil, false
		}
		nonEmpty++
		transactions -= len(batch.transactions)
		single = batch.refs
		keysN += len(batch.refs.Keys)
		progsN += len(batch.refs.Programs)
		tablesN += len(batch.refs.Tables)
		lookupsN += len(batch.refs.Lookups)
	}
	if nonEmpty == 0 || transactions != 0 {
		return nil, false
	}
	if nonEmpty == 1 {
		return single, true
	}
	out := &StreamAccountRefs{
		Keys:     make([]solana.PublicKey, 0, keysN),
		Programs: make([]solana.PublicKey, 0, progsN),
		Tables:   make([]solana.PublicKey, 0, tablesN),
		Lookups:  make([]StreamLookup, 0, lookupsN),
	}
	for _, batch := range batches {
		if batch == nil || batch.marker || batch.refs == nil {
			continue
		}
		r := batch.refs
		tableOffset := len(out.Tables)
		out.Keys = append(out.Keys, r.Keys...)
		out.Programs = append(out.Programs, r.Programs...)
		out.Tables = append(out.Tables, r.Tables...)
		for _, l := range r.Lookups {
			out.Lookups = append(out.Lookups, StreamLookup{
				Table:   l.Table + tableOffset,
				Indexes: l.Indexes,
			})
		}
	}
	return out, true
}
