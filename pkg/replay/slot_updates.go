package replay

import (
	"errors"
	"time"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/blockstream"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

// SlotUpdate contains only the scalars observed at a lifecycle boundary.
// Never retain a bank, transaction or shred in a subscriber queue.
type SlotUpdate struct {
	Type      string                `json:"type"`
	Slot      uint64                `json:"slot"`
	Timestamp int64                 `json:"timestamp"`
	Parent    *uint64               `json:"parent,omitempty"`
	Stats     *SlotTransactionStats `json:"stats,omitempty"`
	Err       string                `json:"err,omitempty"`
}

type SlotTransactionStats struct {
	NumTransactionEntries     uint64 `json:"numTransactionEntries"`
	NumSuccessfulTransactions uint64 `json:"numSuccessfulTransactions"`
	NumFailedTransactions     uint64 `json:"numFailedTransactions"`
	MaxTransactionsPerEntry   uint64 `json:"maxTransactionsPerEntry"`
}

// SetSlotUpdateSink installs a concurrent, nonblocking observer or detaches it
// when the last subscriber leaves.
func (s *TransactionResultSession) SetSlotUpdateSink(fn func(SlotUpdate)) {
	if fn == nil {
		s.slotSink.Store(nil)
		return
	}
	s.slotSink.Store(&fn)
}

// SetReceiptSink observes verified native blocks before replay. The callback
// must not block reception or retain the borrowed transactions.
func (s *TransactionResultSession) SetReceiptSink(fn func(uint64, []*solana.Transaction)) {
	if fn == nil {
		s.receiptSink.Store(nil)
		return
	}
	s.receiptSink.Store(&fn)
}

func (s *TransactionResultSession) observeTurbine(opts *blockstream.BlockSourceOpts) {
	previous := opts.AlpenglowFirstShredSink
	opts.AlpenglowFirstShredSink = func(slot uint64) {
		if previous != nil {
			previous(slot)
		}
		if sink := s.slotSink.Load(); sink != nil {
			(*sink)(SlotUpdate{Type: "firstShredReceived", Slot: slot, Timestamp: time.Now().UnixMilli()})
		}
	}
	opts.TurbineCompletedSink = func(slot uint64, nanos int64) {
		if sink := s.slotSink.Load(); sink != nil && nanos > 0 {
			(*sink)(SlotUpdate{Type: "completed", Slot: slot, Timestamp: time.Unix(0, nanos).UnixMilli()})
		}
	}
	opts.TurbineReceiptSink = func(block *b.Block) {
		if sink := s.receiptSink.Load(); sink != nil && !block.PrivateReplay && block.TransactionSignaturesVerified() {
			(*sink)(block.Slot, block.Transactions)
		}
	}
}

// Announce a speculative open only after the stream is committed to the block.
// A discarded prefix may be executed again by the whole-block path.
func (c *blockResultCapture) openBank(block *b.Block, ctx *sealevel.SlotCtx, checkFooter bool, opened time.Time) error {
	var sink *func(SlotUpdate)
	if c != nil && c.session != nil && !block.PrivateReplay {
		sink = c.session.slotSink.Load()
		if sink != nil {
			if opened.IsZero() {
				opened = time.Now()
			}
			parent := block.ParentSlot
			(*sink)(SlotUpdate{Type: "createdBank", Slot: block.Slot, Parent: &parent, Timestamp: opened.UnixMilli()})
		}
	}
	if !checkFooter {
		return nil
	}
	err := validateAlpenglowFooterNanosecondClock(ctx, block)
	if sink != nil && errors.Is(err, errFooterClockBounds) {
		(*sink)(SlotUpdate{Type: "dead", Slot: block.Slot, Timestamp: time.Now().UnixMilli(), Err: errFooterClockBounds.Error()})
	}
	return err
}

func (c *blockResultCapture) slotStats(block *b.Block) *SlotTransactionStats {
	if len(block.Entries) == 0 {
		return nil
	}
	var stats SlotTransactionStats
	var next uint64
	for _, entry := range block.Entries {
		if entry == nil {
			return nil
		}
		if len(entry.Indices) == 0 {
			continue
		}
		stats.NumTransactionEntries++
		stats.MaxTransactionsPerEntry = max(stats.MaxTransactionsPerEntry, uint64(len(entry.Indices)))
		for _, index := range entry.Indices {
			if index != next || index >= uint64(len(c.bank.Results)) {
				return nil
			}
			if len(c.bank.Results[index].Error) != 0 {
				stats.NumFailedTransactions++
			}
			next++
		}
	}
	if next != uint64(len(c.bank.Results)) {
		return nil
	}
	stats.NumSuccessfulTransactions = next - stats.NumFailedTransactions
	return &stats
}
