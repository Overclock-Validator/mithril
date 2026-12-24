package replay

import (
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/gagliardetto/solana-go"
)

// Replay hints kept with account history.
//
// Hints live in memory for the last replayHintSlots slots. A node that
// records account history also writes each fold's hints beside the fold's
// history chunk (a sidecar of kind "hints"), so a query for an older block
// can still run only its cone. The sidecar is removed with its chunk.
//
// One sidecar holds the encoded hints (replay_hints_encoding.go) of the
// fold's blocks:
//
//	magic "MHFH", version (1 byte), block count (uvarint)
//	per block: slot (uvarint), length (uvarint), the block's encoded hints
//
// Stored hints are trusted no further than fresh ones: they are bound to the
// block hash, every use is checked, and a mismatch falls back to a replay
// without them.

const (
	replayHintsSidecarKind    = "hints"
	replayHintsSidecarMagic   = "MHFH"
	replayHintsSidecarVersion = 1
	// storedHintChunks bounds the decoded sidecars kept in memory.
	storedHintChunks = 4
)

var errReplayHintsSidecar = errors.New("replay hints: malformed sidecar")

// encodeLater encodes a sealed block's hints off the replay goroutine, so
// the fold that covers the block can store them.
func (recorded *recordedHints) encodeLater(block *b.Block) {
	go func() {
		if encoded, err := encodeReplayHints(block, recorded.build()); err == nil {
			recorded.encoded.Store(&encoded)
		}
	}()
}

// attachReplayHints adds the hints of the fold's blocks to its history bank
// data. Blocks without stored hints, or whose hints are for another block at
// the slot, are left out.
func attachReplayHints(bank *history.BankData) {
	if bank == nil || !replayHintsEnabled {
		return
	}
	var body []byte
	blocks := 0
	for _, slot := range bank.Slots {
		recorded := replayHints.get(slot.Slot)
		if recorded == nil || recorded.blockhash != slot.Blockhash {
			continue
		}
		encoded := recorded.encoded.Load()
		if encoded == nil {
			continue
		}
		body = binary.AppendUvarint(body, slot.Slot)
		body = binary.AppendUvarint(body, uint64(len(*encoded)))
		body = append(body, *encoded...)
		blocks++
	}
	if blocks == 0 {
		return
	}
	out := make([]byte, 0, len(replayHintsSidecarMagic)+1+binary.MaxVarintLen64+len(body))
	out = append(out, replayHintsSidecarMagic...)
	out = append(out, replayHintsSidecarVersion)
	out = binary.AppendUvarint(out, uint64(blocks))
	out = append(out, body...)
	if bank.Sidecars == nil {
		bank.Sidecars = make(map[string][]byte, 1)
	}
	bank.Sidecars[replayHintsSidecarKind] = out
}

// decodeReplayHintsSidecar splits a sidecar into each block's encoded hints.
func decodeReplayHintsSidecar(data []byte) (map[uint64][]byte, error) {
	header := len(replayHintsSidecarMagic) + 1
	if len(data) < header || string(data[:len(replayHintsSidecarMagic)]) != replayHintsSidecarMagic || data[len(replayHintsSidecarMagic)] != replayHintsSidecarVersion {
		return nil, errReplayHintsSidecar
	}
	rest := data[header:]
	count, n := binary.Uvarint(rest)
	if n <= 0 || count > uint64(len(rest)) {
		return nil, errReplayHintsSidecar
	}
	rest = rest[n:]
	blocks := make(map[uint64][]byte, count)
	for i := uint64(0); i < count; i++ {
		slot, n := binary.Uvarint(rest)
		if n <= 0 {
			return nil, errReplayHintsSidecar
		}
		rest = rest[n:]
		length, n := binary.Uvarint(rest)
		if n <= 0 || length > uint64(len(rest)-n) {
			return nil, errReplayHintsSidecar
		}
		rest = rest[n:]
		blocks[slot] = rest[:length]
		rest = rest[length:]
	}
	if len(rest) != 0 {
		return nil, errReplayHintsSidecar
	}
	return blocks, nil
}

// storedReplayHints reads hints back from account history.
type storedReplayHints struct {
	store atomic.Pointer[history.Store]

	mu         sync.Mutex
	generation uint64
	chunks     []storedHintChunk // most recently used last
}

type storedHintChunk struct {
	from, to uint64
	blocks   map[uint64][]byte
}

var storedHints storedReplayHints

// UseStoredReplayHints lets private replays read hints that account history
// holds for blocks older than the hints kept in memory. nil turns it off.
func UseStoredReplayHints(store *history.Store) {
	storedHints.mu.Lock()
	storedHints.store.Store(store)
	storedHints.generation = store.Generation()
	storedHints.chunks = nil
	storedHints.mu.Unlock()
}

// encodedFor returns the stored encoded hints of the block at slot, or nil.
func (stored *storedReplayHints) encodedFor(slot uint64) []byte {
	store := stored.store.Load()
	if store == nil {
		return nil
	}
	gen := store.Generation()
	stored.mu.Lock()
	if stored.store.Load() != store {
		stored.mu.Unlock()
		return nil
	}
	if gen < stored.generation {
		stored.mu.Unlock()
		return nil
	}
	if gen > stored.generation {
		stored.chunks = nil
		stored.generation = gen
	}
	for i, chunk := range stored.chunks {
		if slot >= chunk.from && slot <= chunk.to {
			stored.chunks = append(append(stored.chunks[:i:i], stored.chunks[i+1:]...), chunk)
			stored.mu.Unlock()
			return chunk.blocks[slot]
		}
	}
	stored.mu.Unlock()
	data, from, to, err := store.SidecarAt(slot, replayHintsSidecarKind)
	if err != nil {
		return nil
	}
	blocks, err := decodeReplayHintsSidecar(data)
	if err != nil {
		return nil
	}
	stored.mu.Lock()
	if stored.store.Load() != store || store.Generation() != gen || gen < stored.generation {
		stored.mu.Unlock()
		return nil
	}
	if gen > stored.generation {
		stored.chunks = nil
		stored.generation = gen
	}
	replaced := false
	for i, chunk := range stored.chunks {
		if chunk.from == from && chunk.to == to {
			stored.chunks = append(append(stored.chunks[:i:i], stored.chunks[i+1:]...), storedHintChunk{from: from, to: to, blocks: blocks})
			replaced = true
			break
		}
	}
	if !replaced {
		stored.chunks = append(stored.chunks, storedHintChunk{from: from, to: to, blocks: blocks})
		if len(stored.chunks) > storedHintChunks {
			stored.chunks = stored.chunks[1:]
		}
	}
	stored.mu.Unlock()
	return blocks[slot]
}

// hintsFromStore returns the block's hints from account history, or nil.
//
// Stored hints name accounts by position in each transaction's resolved keys.
// A block fresh from its shreds has its address lookups unresolved, so the
// hints come back pending and are completed by resolvePendingHints once the
// replay has resolved them. Each call returns its own value: a replay
// completes it in place.
func hintsFromStore(block *b.Block) *blockHints {
	encoded := storedHints.encodedFor(block.Slot)
	if encoded == nil {
		return nil
	}
	blockhash, records, err := DecodeReplayHints(encoded)
	if err != nil || blockhash != block.Blockhash || blockhash == ([32]byte{}) || len(records) != len(block.Transactions) {
		return nil
	}
	hints := &blockHints{blockhash: blockhash, bySig: make(map[solana.Signature]txHint, len(records)), pending: records}
	if !plannerBlockHasAddressTableLookups(block) {
		hints.complete(block)
	}
	return hints
}

// complete fills in hints read from the store, now that the block's
// transactions carry their resolved account keys. If the records do not fit
// the block, the hints stay empty and the block replays as declared.
func (hints *blockHints) complete(block *b.Block) {
	records := hints.pending
	hints.pending = nil
	if records == nil {
		return
	}
	filled, err := hintsFromRecords(block, hints.blockhash, records)
	if err != nil {
		return
	}
	for signature, hint := range filled.bySig {
		hints.bySig[signature] = hint
	}
}

// resolvePendingHints completes a private replay's stored hints. It must run
// after the block's address lookups are resolved and before anything plans or
// executes its transactions.
func resolvePendingHints(block *b.Block) {
	if use := blockHintUse(block); use != nil && use.hints != nil && use.hints.pending != nil {
		use.hints.complete(block)
	}
}
