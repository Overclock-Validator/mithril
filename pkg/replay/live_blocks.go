package replay

import (
	"context"
	"sync"
	"weak"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/gagliardetto/solana-go/rpc"
)

// The history writer converts one block at a time. Keep a bounded tail of
// those immutable receipts and their logs, not the bank or execution state.
type liveBlocks struct {
	mu     sync.Mutex
	recent []*liveBlock
	bytes  uint64
}

type liveBlock struct {
	view  weak.Pointer[bankview.View]
	slot  uint64
	ready chan struct{}
	block BlockReplay
	bytes uint64
}

// EnableBlockSubscriptions is called before replay. Its reader requires the
// exact published view; the caller must also check finality before sending.
func (w *TransactionHistorySession) EnableBlockSubscriptions() func(context.Context, *bankview.View) *BlockReplay {
	if w == nil || w.watch != nil {
		return nil
	}
	w.live = new(liveBlocks)
	return w.live.read
}

func (l *liveBlocks) read(ctx context.Context, view *bankview.View) *BlockReplay {
	if view == nil {
		return nil
	}
	key := weak.Make(view)
	l.mu.Lock()
	for _, live := range l.recent {
		if live.view == key {
			l.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-live.ready:
				if live.block.Executed {
					return &live.block
				}
			}
			return nil
		}
	}
	l.mu.Unlock()
	return nil
}

func (l *liveBlocks) prepare(c *blockMetadataCapture, block *b.Block, slotCtx *sealevel.SlotCtx, v *bankview.View) {
	if c == nil || c.Err != nil || c.Record == nil || c.Record.Watched || block == nil || slotCtx == nil ||
		c.Record.Slot != v.Slot || c.Record.Blockhash != v.Blockhash || c.Record.Bankhash != v.Bankhash ||
		c.Record.ParentSlot != v.ParentSlot || len(c.Record.Transactions) != len(block.Transactions) ||
		len(block.Rewards) > metadataBlockLimit/128 {
		return
	}
	live := &liveBlock{view: weak.Make(v), slot: v.Slot, ready: make(chan struct{}), block: BlockReplay{
		Slot: v.Slot, ParentSlot: v.ParentSlot, BlockHeight: v.BlockHeight, Blockhash: v.Blockhash,
		PreviousBlockhash: block.LastBlockhash, Rewards: make([]rpc.BlockReward, len(block.Rewards)),
		NumRewardPartitions: block.RewardPartitions(),
	}}
	for i, reward := range block.Rewards {
		if len(reward.RewardType) > 16 {
			return
		}
		reward.Commission = cloneUint8Ptr(reward.Commission)
		live.block.Rewards[i] = reward
	}
	if acct, err := slotCtx.GetAccountShared(sealevel.SysvarClockAddr); err == nil {
		live.block.BlockTime = clockTimeAt(acct, v.Slot)
	}
	c.live = live
	l.mu.Lock()
	// Replay joins the previous conversion before beginning a new one.
	// A replacement after a rewind can skip slots on the abandoned fork.
	for i := len(l.recent) - 1; i >= 0 && l.recent[i].slot > v.ParentSlot; i-- {
		l.bytes -= l.recent[i].bytes
		l.recent[i] = nil
		l.recent = l.recent[:i]
	}
	l.recent = append(l.recent, live)
	l.mu.Unlock()
}

// Charge the actual buffers rather than the capture's transient working
// memory. The single pending conversion is already bounded by history.
func (l *liveBlocks) complete(live *liveBlock, records []transactionhistory.Record, record *blockMetadata) {
	n := uint64(len(records))*192 + uint64(len(live.block.Rewards))*128
	logs := make([][]string, len(records))
	for i, tx := range records {
		logs[i] = record.Transactions[i].LogMessages
		n += uint64(cap(tx.Transaction) + cap(tx.Metadata) + cap(logs[i])*16)
		for _, line := range logs[i] {
			n += uint64(len(line))
		}
	}
	if records != nil && n <= metadataBlockLimit {
		live.block.Records, live.block.Logs, live.block.Executed = records, logs, true
	} else {
		live.block = BlockReplay{}
		n = 0
	}
	l.mu.Lock()
	live.bytes = n
	l.bytes += n
	for len(l.recent) > 64 || l.bytes > metadataBlockLimit {
		l.bytes -= l.recent[0].bytes
		l.recent[0] = nil
		l.recent = l.recent[1:]
	}
	l.mu.Unlock()
	close(live.ready)
}
