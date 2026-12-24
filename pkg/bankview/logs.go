package bankview

import (
	"encoding/json"
	"sync/atomic"

	"github.com/gagliardetto/solana-go"
)

// TransactionLog belongs to one executed transaction, with lookup keys resolved.
type TransactionLog struct {
	Signature solana.Signature
	Err       json.RawMessage
	Keys      []solana.PublicKey
	Messages  []string
	IsVote    bool
}

type logBank struct {
	rows        atomic.Pointer[[]TransactionLog]
	slot, bytes uint64
}

// LogWindow has one writer (replay). Views keep only an evictable handle,
// so retaining a view for an account query does not pin a bank's logs.
type LogWindow struct {
	recent []*logBank
	bytes  uint64
}

func (w *LogWindow) evict() {
	old := w.recent[0]
	old.rows.Store(nil)
	w.bytes -= old.bytes
	w.recent[0] = nil
	w.recent = w.recent[1:]
}

func (w *LogWindow) abandon(from uint64) {
	for i := len(w.recent) - 1; i >= 0 && w.recent[i].slot >= from; i-- {
		w.recent[i].rows.Store(nil)
		w.bytes -= w.recent[i].bytes
		w.recent[i] = nil
		w.recent = w.recent[:i]
	}
}

// Attach transfers ownership of the immutable rows before publishing v.
func (w *LogWindow) Attach(v *View, rows []TransactionLog, charge uint64) {
	const maxBytes = 128 << 20
	if charge > maxBytes {
		return
	}
	for len(w.recent) >= 64 || w.bytes > maxBytes-charge {
		w.evict()
	}
	b := &logBank{slot: v.Slot, bytes: charge}
	b.rows.Store(&rows)
	v.logs = b
	w.recent = append(w.recent, b)
	w.bytes += charge
}

// TransactionLogs distinguishes a complete empty bank from a coverage gap.
func (v *View) TransactionLogs() ([]TransactionLog, bool) {
	if v.logs != nil {
		if rows := v.logs.rows.Load(); rows != nil {
			return *rows, true
		}
	}
	return nil, false
}
