package replay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

// A block's writes: what every transaction of a folded block left in each
// account it changed, kept so that the state at any position in the block
// is a lookup and nothing has to run (block_prefix.go).
//
// The block is replayed once, whole, on the bank rebuilt from account
// history, and checked as any whole-block query is: every account the run
// wrote against the state recorded for the slot, and every transaction
// against its recorded outcome. The accounts each transaction changed are
// copied as it leaves them. An account's state at a position is then its
// last copy from an earlier transaction, or the parent's when there is none.
//
// The copies are the cost, so an account that changes a little at a time is
// kept as differences between its versions. One block's copies are bounded
// (a prefixBlockShare of the total) and so is the total (PrefixLogMB), least
// recently used first out. A block over its bound is not kept, and
// simulations inside it run their cone every time.

const (
	defaultPrefixLogMB = 256
	// prefixBlockShare is the most one block may take of the total.
	prefixBlockShare = 4
	// prefixAccountOverhead is charged for each copy beside its data.
	prefixAccountOverhead = 160
	// prefixQueue bounds the blocks waiting to be replayed in the background.
	prefixQueue = 8
	// prefixBuildTimeout bounds one background replay, its wait for an
	// execution turn included.
	prefixBuildTimeout = 30 * time.Second
)

// errBlockWritesTooLarge means the block's transactions changed more account
// data than is kept for one block.
var errBlockWritesTooLarge = errors.New("the block's writes exceed the memory kept for one block")

// accountAfter is an account as a transaction left it: acct is nil when the
// account does not exist then.
type accountAfter struct {
	key  solana.PublicKey
	acct *accounts.Account
}

// writeCapture copies the writable accounts of each transaction of one block
// run, up to limit bytes. Workers call take for their own transactions.
type writeCapture struct {
	limit uint64
	used  atomic.Uint64
	over  atomic.Bool
}

// take returns the accounts tx changed, as they stand in slotCtx right
// after it ran. Which ones it changed is what its commit saw: for a success
// the fee payer and the writable accounts it touched, for a failure the fee
// payer and a nonce account it advanced. When that cannot be told (nothing
// executed, or a nonce account that cannot be named) every account the
// transaction declared writable is taken. Once the block is over its limit
// nothing more is copied and the capture is void.
func (w *writeCapture) take(slotCtx *sealevel.SlotCtx, tx *solana.Transaction, output *LoadAndExecuteTransactionOutput) []accountAfter {
	if w.over.Load() {
		return nil
	}
	var out []accountAfter
	add := func(key solana.PublicKey) bool {
		acct, err := slotCtx.GetAccountShared(key)
		if err != nil || acct == nil || acct.Lamports == 0 {
			out = append(out, accountAfter{key: key})
			return true
		}
		if w.used.Add(uint64(len(acct.Data))+prefixAccountOverhead) > w.limit {
			w.over.Store(true)
			return false
		}
		owned := acct.Clone()
		owned.Key = key
		out = append(out, accountAfter{key: key, acct: owned})
		return true
	}
	keys := tx.Message.AccountKeys
	if len(keys) == 0 {
		return nil
	}
	failed := output != nil && output.ProcessingResult.TransactionError != nil
	switch {
	case output != nil && !failed && output.ExecCtx != nil && output.ExecCtx.TransactionContext != nil:
		if !add(keys[0]) {
			return nil
		}
		complete := true
		touchedWritable(output.ExecCtx, func(key solana.PublicKey) bool {
			complete = add(key)
			return complete
		})
		if !complete {
			return nil
		}
		return out
	case failed:
		if nonce, isNonce, resolved := advancedNonce(tx); resolved {
			if !add(keys[0]) || (isNonce && !add(nonce)) {
				return nil
			}
			return out
		}
	}
	for _, access := range plannerAccountsFromMessage(&tx.Message).writable() {
		if !add(access.publicKey) {
			return nil
		}
	}
	return out
}

// writeAt is one account version: what the transaction at index left. A
// large account that many transactions each change a little would be kept
// whole many times over, so a version may be kept as a difference instead:
// delta is then set, acct holds everything but the data, and patches turn
// the previous version's data into this one's. Every prefixFullEvery-th
// version of an account is whole, which bounds what a read has to apply.
type writeAt struct {
	index   int
	acct    *accounts.Account
	delta   bool
	patches []dataPatch
}

// dataPatch replaces the bytes at off.
type dataPatch struct {
	off   uint32
	bytes []byte
}

const (
	// prefixFullEvery is the longest run of versions kept as differences.
	prefixFullEvery = 16
	// prefixDeltaMin is the smallest data worth keeping as a difference.
	prefixDeltaMin = 512
	// prefixPatchOverhead is charged for each patch beside its bytes, and
	// prefixPatchGap is the most equal bytes two patches are merged across.
	prefixPatchOverhead = 32
	prefixPatchGap      = 16
)

// diffData returns the patches that turn prev into cur, which must be the
// same length, and what they cost to keep.
func diffData(prev, cur []byte) (patches []dataPatch, cost uint64) {
	const block = 64
	for start := 0; start < len(cur); {
		end := min(start+block, len(cur))
		if bytes.Equal(prev[start:end], cur[start:end]) {
			start = end
			continue
		}
		// The first differing byte from start, then the run it begins: up
		// to the last differing byte not followed by another within the gap.
		for prev[start] == cur[start] {
			start++
		}
		last := start
		for i := start + 1; i < len(cur) && i-last <= prefixPatchGap; i++ {
			if prev[i] != cur[i] {
				last = i
			}
		}
		patches = append(patches, dataPatch{off: uint32(start), bytes: bytes.Clone(cur[start : last+1])})
		cost += prefixPatchOverhead + uint64(last+1-start)
		start = last + 1
	}
	return patches, cost
}

// blockWrites is one block's writes, by account, in transaction order.
type blockWrites struct {
	slot, parent uint64
	blockhash    [32]byte
	transactions int
	byKey        map[solana.PublicKey][]writeAt
	bytes        uint64
	versions     int
	deltas       int
	built        time.Duration
}

// indexWrites builds a block's writes from what each of its transactions
// left, in block order. A copy equal to the account's previous one in the
// block is dropped: the transaction left the account as it found it.
func indexWrites(slot, parent uint64, blockhash [32]byte, perTransaction [][]accountAfter) *blockWrites {
	w := &blockWrites{slot: slot, parent: parent, blockhash: blockhash, transactions: len(perTransaction), byKey: make(map[solana.PublicKey][]writeAt)}
	// The previous whole copy of each account, and how many differences
	// have been kept since its last whole version.
	type last struct {
		acct *accounts.Account
		run  int
		seen bool
	}
	previous := make(map[solana.PublicKey]*last)
	for index, left := range perTransaction {
		for _, after := range left {
			prev := previous[after.key]
			if prev == nil {
				prev = &last{}
				previous[after.key] = prev
			}
			if prev.seen && sameAccountState(prev.acct, after.acct) && sameAccountRest(prev.acct, after.acct) {
				continue
			}
			version := writeAt{index: index, acct: after.acct}
			cost := uint64(prefixAccountOverhead)
			if after.acct != nil {
				cost += uint64(len(after.acct.Data))
			}
			if prev.seen && prev.acct != nil && after.acct != nil && prev.run < prefixFullEvery-1 &&
				len(after.acct.Data) >= prefixDeltaMin && len(after.acct.Data) == len(prev.acct.Data) {
				if patches, patchCost := diffData(prev.acct.Data, after.acct.Data); patchCost < uint64(len(after.acct.Data))/2 {
					meta := *after.acct
					meta.Data = nil
					version = writeAt{index: index, acct: &meta, delta: true, patches: patches}
					cost = prefixAccountOverhead + patchCost
				}
			}
			if version.delta {
				prev.run++
				w.deltas++
			} else {
				prev.run = 0
			}
			prev.acct, prev.seen = after.acct, true
			w.byKey[after.key] = append(w.byKey[after.key], version)
			w.versions++
			w.bytes += cost
		}
	}
	return w
}

// sameAccountRest compares what sameAccountState leaves out.
func sameAccountRest(a, b *accounts.Account) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.RentEpoch == b.RentEpoch && bytes.Equal(a.Key[:], b.Key[:])
}

// at returns key as it stands after the block's first position
// transactions. written is false when none of them changed it: the account
// is then as the parent left it. A nil account with written set does not
// exist at the position. The account must not be changed: one kept whole is
// shared with every other caller.
func (w *blockWrites) at(position int, key solana.PublicKey) (acct *accounts.Account, written bool) {
	versions := w.byKey[key]
	// The first version from a transaction at or after position.
	n := sort.Search(len(versions), func(i int) bool { return versions[i].index >= position })
	if n == 0 {
		return nil, false
	}
	version := versions[n-1]
	if !version.delta {
		return version.acct, true
	}
	// Kept as a difference: the nearest whole version before it, with the
	// differences since applied in order.
	whole := n - 2
	for versions[whole].delta {
		whole--
	}
	data := bytes.Clone(versions[whole].acct.Data)
	for i := whole + 1; i < n; i++ {
		for _, patch := range versions[i].patches {
			copy(data[patch.off:], patch.bytes)
		}
	}
	out := *version.acct
	out.Data = data
	return &out, true
}

// prefixLogs is the querier's kept blocks, least recently used first out.
type prefixLogs struct {
	mu    sync.Mutex
	logs  map[uint64]*blockWrites
	order []uint64 // least recently used first
	bytes uint64
	// One builder drains wanted. It owns the work across requests, but
	// must stop before the node closes the account store.
	wanted  []wantedWrites
	done    chan struct{}
	cancel  context.CancelFunc
	stopped bool
	// refused remembers blocks that could not be kept (too large, or not
	// replayable), so they are not replayed again for nothing.
	refused map[uint64]bool
}

// wantedWrites is a block to replay in the background. around also asks for
// the block before it and the block after it, and is set only for a block a
// caller asked about: the neighbours do not ask for theirs in turn.
type wantedWrites struct {
	slot   uint64
	around bool
}

func (q *CheckpointQuerier) prefixLogBytes() uint64 {
	switch {
	case q.PrefixLogMB < 0:
		return 0
	case q.PrefixLogMB == 0:
		return defaultPrefixLogMB << 20
	}
	return uint64(q.PrefixLogMB) << 20
}

// keptWrites returns the kept writes of the folded block at slot, if they
// are still the writes of the block history holds there.
func (q *CheckpointQuerier) keptWrites(slot uint64) *blockWrites {
	logs := &q.prefixLogs
	logs.mu.Lock()
	w := logs.logs[slot]
	if w != nil {
		for i, s := range logs.order {
			if s == slot {
				logs.order = append(append(logs.order[:i:i], logs.order[i+1:]...), slot)
				break
			}
		}
	}
	logs.mu.Unlock()
	if w == nil {
		return nil
	}
	store := q.DB.History()
	if store == nil {
		return nil
	}
	if bank, err := store.BankAt(slot); err != nil || bank.Blockhash != w.blockhash {
		logs.drop(slot)
		return nil
	}
	return w
}

func (logs *prefixLogs) drop(slot uint64) {
	logs.mu.Lock()
	defer logs.mu.Unlock()
	logs.dropLocked(slot)
}

func (logs *prefixLogs) dropLocked(slot uint64) {
	w := logs.logs[slot]
	if w == nil {
		return
	}
	delete(logs.logs, slot)
	logs.bytes -= w.bytes
	for i, s := range logs.order {
		if s == slot {
			logs.order = append(logs.order[:i:i], logs.order[i+1:]...)
			break
		}
	}
}

// keep adds a block's writes, dropping the least recently used blocks until
// the total fits limit.
func (logs *prefixLogs) keep(w *blockWrites, limit uint64) {
	logs.mu.Lock()
	defer logs.mu.Unlock()
	logs.dropLocked(w.slot)
	if w.bytes > limit {
		return
	}
	for logs.bytes+w.bytes > limit && len(logs.order) > 0 {
		logs.dropLocked(logs.order[0])
	}
	if logs.logs == nil {
		logs.logs = make(map[uint64]*blockWrites)
	}
	logs.logs[w.slot] = w
	logs.order = append(logs.order, w.slot)
	logs.bytes += w.bytes
}

// wantWrites asks for the writes of the folded block at slot to be built in
// the background, and with around those of the blocks next to it, since a
// question about one block is often followed by one about its neighbours.
// The blocks are replayed one at a time, each on an execution turn of its
// own, so the work is bounded as any query's is. It never waits: a block
// already kept, waiting or refused is left alone, and so is one that finds
// the queue full.
func (q *CheckpointQuerier) wantWrites(slot uint64, around bool) {
	if q.prefixLogBytes() == 0 {
		return
	}
	logs := &q.prefixLogs
	logs.mu.Lock()
	defer logs.mu.Unlock()
	if logs.stopped || logs.logs[slot] != nil || logs.refused[slot] || len(logs.wanted) >= prefixQueue {
		return
	}
	for _, waiting := range logs.wanted {
		if waiting.slot == slot {
			return
		}
	}
	logs.wanted = append(logs.wanted, wantedWrites{slot: slot, around: around && !q.NoPrefixNeighbors})
	if logs.done != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	logs.cancel = cancel
	logs.done = make(chan struct{})
	go q.buildWantedWrites(ctx)
}

// StopPrefixBuilder permanently stops background replays. The returned
// channel closes when the builder exits, or is nil if none is running.
func (q *CheckpointQuerier) StopPrefixBuilder() <-chan struct{} {
	logs := &q.prefixLogs
	logs.mu.Lock()
	defer logs.mu.Unlock()
	logs.stopped = true
	logs.wanted = nil
	if logs.cancel != nil {
		logs.cancel()
	}
	return logs.done
}

// buildWantedWrites works through the waiting blocks and ends when none are
// left.
func (q *CheckpointQuerier) buildWantedWrites(builder context.Context) {
	logs := &q.prefixLogs
	for {
		logs.mu.Lock()
		if len(logs.wanted) == 0 {
			logs.cancel()
			logs.cancel = nil
			close(logs.done)
			logs.done = nil
			logs.mu.Unlock()
			return
		}
		wanted := logs.wanted[0]
		logs.wanted = logs.wanted[1:]
		kept := logs.logs[wanted.slot] != nil
		logs.mu.Unlock()
		if kept {
			continue
		}
		ctx, cancel := context.WithTimeout(builder, prefixBuildTimeout)
		w, err := q.buildWritesGuarded(ctx, wanted.slot)
		cancel()
		if builder.Err() != nil {
			continue
		}
		if err != nil {
			logs.mu.Lock()
			if logs.refused == nil || len(logs.refused) >= 4096 {
				logs.refused = make(map[uint64]bool)
			}
			logs.refused[wanted.slot] = true
			logs.mu.Unlock()
			continue
		}
		logs.keep(w, q.prefixLogBytes())
		if wanted.around {
			q.wantWrites(w.parent, false)
			if next, ok := q.blockAfter(wanted.slot); ok {
				q.wantWrites(next, false)
			}
		}
	}
}

// blockAfter returns the slot of the folded block whose parent is slot.
func (q *CheckpointQuerier) blockAfter(slot uint64) (uint64, bool) {
	store := q.DB.History()
	if store == nil {
		return 0, false
	}
	for s := slot + 1; s <= slot+nextBlockScan; s++ {
		child, err := store.BankAt(s)
		if err != nil {
			continue
		}
		return s, child.Parent == slot
	}
	return 0, false
}

// buildWritesGuarded is buildWrites for the background builder: that work
// is an optimisation nobody is waiting for, so a fault in it refuses the
// block and never takes the node down.
func (q *CheckpointQuerier) buildWritesGuarded(ctx context.Context, slot uint64) (w *blockWrites, err error) {
	defer func() {
		if fault := recover(); fault != nil {
			w, err = nil, fmt.Errorf("replaying slot %d for its writes: %v", slot, fault)
		}
	}()
	return q.buildWrites(ctx, slot)
}

// buildWrites replays the folded block at slot whole, on an execution turn,
// and returns what each of its transactions wrote.
func (q *CheckpointQuerier) buildWrites(ctx context.Context, slot uint64) (*blockWrites, error) {
	start := time.Now()
	if err := q.takeTurn(ctx); err != nil {
		return nil, err
	}
	defer q.endTurn()
	// Another caller may have replayed it while this one waited its turn.
	if w := q.keptWrites(slot); w != nil {
		return w, nil
	}
	if store := q.DB.History(); store != nil && storedHints.store.Load() != store {
		UseStoredReplayHints(store)
	}
	from, err := q.startFromHistory(ctx, slot, q.blockWorkers())
	if err != nil {
		if errors.Is(err, errHistoryCannotAnswer) {
			if exists := q.folded(slot); exists != nil {
				return nil, exists
			}
			return nil, fmt.Errorf("%w: slot %d: %v", ErrSlotNotCheckpointed, slot, err)
		}
		return nil, err
	}
	writes := &writeCapture{limit: q.prefixLogBytes() / prefixBlockShare}
	capture := &blockMetadataCapture{writes: writes}
	if _, err := q.blockFromStartInto(ctx, from, slot, start, capture); err != nil {
		return nil, err
	}
	if writes.over.Load() {
		return nil, fmt.Errorf("%w (slot %d)", errBlockWritesTooLarge, slot)
	}
	perTransaction := make([][]accountAfter, len(capture.Record.Transactions))
	for i, tx := range capture.Record.Transactions {
		perTransaction[i] = tx.writes
	}
	w := indexWrites(slot, from.parent.Slot, from.block.Blockhash, perTransaction)
	w.built = time.Since(start)
	return w, nil
}
