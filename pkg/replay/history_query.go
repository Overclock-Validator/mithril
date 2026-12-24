package replay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

// A transaction query answered from account history: no fold is replayed.
//
// The bank the target's block ran on is rebuilt from history's per-slot bank
// records, the accounts its cone reads come from history as of the block
// before, and only the cone executes (cone_replay.go). The accounts the
// target wrote are then compared with history as of the block itself.
//
// History holds a slot once its fold has been recorded, so this path serves
// folded slots that are still inside the history window and whose stored
// hints the node still has. Anything else, and any disagreement, is left to
// the replay from a fold boundary.

// recentBlockhashQueueLength is the length of the recent blockhash queue; the
// entry pushed out of it is kept as the evicted blockhash.
const recentBlockhashQueueLength = 150

// errHistoryCannotAnswer means account history cannot serve this query; the
// caller replays from a fold boundary instead.
var errHistoryCannotAnswer = errors.New("account history cannot answer this query")

// historyAccounts reads accounts as of the end of a folded slot.
//
// An account history records no change for after the slot is read from the
// durable store, through a view pinned at a fold boundary D. With
// slot <= D <= T, where T is the last slot history had recorded when it was
// asked, the account is the same at the slot, at D and at T. The view is
// opened before history is read, so T >= D whatever folds meanwhile.
type historyAccounts struct {
	store       *history.Store
	view        *accountsdb.CheckpointView
	db          *accountsdb.AccountsDb
	gen         uint64
	rewindEpoch uint64
}

func (h *historyAccounts) stale() bool {
	if h.store != nil && h.store.Generation() != h.gen {
		return true
	}
	if h.db != nil && h.db.RewindEpoch() != h.rewindEpoch {
		return true
	}
	return false
}

func (h *historyAccounts) at(ctx context.Context, slot uint64, keys []solana.PublicKey) ([]*accounts.Account, error) {
	if h.stale() {
		return nil, fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer)
	}
	durable := h.view.ThroughSlot()
	if slot > durable {
		return nil, fmt.Errorf("%w: slot %d is past the durable store at %d", errHistoryCannotAnswer, slot, durable)
	}
	keys32 := make([][32]byte, len(keys))
	for i, key := range keys {
		keys32[i] = [32]byte(key)
	}
	versions, errs, through := h.store.AccountsAt(keys32, slot)
	if through < durable {
		return nil, fmt.Errorf("%w: history reaches slot %d, behind the durable store at %d", errHistoryCannotAnswer, through, durable)
	}
	out := make([]*accounts.Account, len(keys))
	var unchanged []solana.PublicKey
	var positions []int
	for i, err := range errs {
		switch {
		case err == nil:
			if v := versions[i]; v != nil && !v.Absent && v.Lamports != 0 {
				out[i] = &accounts.Account{Key: keys[i], Lamports: v.Lamports, Owner: v.Owner, Executable: v.Executable, RentEpoch: v.RentEpoch, Data: v.Data}
			}
		case errors.Is(err, history.ErrUnchanged):
			unchanged = append(unchanged, keys[i])
			positions = append(positions, i)
		case errors.Is(err, history.ErrBeforeHistory), errors.Is(err, history.ErrAfterHistory):
			return nil, fmt.Errorf("%w: slot %d: %v", errHistoryCannotAnswer, slot, err)
		default:
			return nil, err
		}
	}
	if len(unchanged) > 0 {
		loaded, _, err := h.view.LoadAccounts(ctx, unchanged)
		if err != nil {
			if errors.Is(err, accountsdb.ErrCheckpointExpired) || h.stale() {
				return nil, fmt.Errorf("%w: history view expired or rewound", errHistoryCannotAnswer)
			}
			return nil, err
		}
		for n, i := range positions {
			if acct := loaded[n]; acct != nil && acct.Lamports != 0 {
				out[i] = acct
			}
		}
	}
	if h.stale() {
		return nil, fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer)
	}
	return out, nil
}

var zeroHistoryLtHash [2048]byte

// historyBlockhashQueue rebuilds the recent blockhash queue and latest evicted
// blockhash as of parent directly in binary form (no base58 round-trip).
func historyBlockhashQueue(h *historyAccounts, parent history.SlotBank) ([]history.BlockhashFee, [32]byte, error) {
	if h.stale() {
		return nil, [32]byte{}, fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer)
	}
	chunk, err := h.store.ChunkBankAtOrBefore(parent.Slot)
	if err != nil {
		return nil, [32]byte{}, fmt.Errorf("%w: no chunk bank record at or before slot %d: %v", errHistoryCannotAnswer, parent.Slot, err)
	}
	var later []history.SlotBank
	for at := parent; at.Slot > chunk.Slot; {
		later = append(later, at)
		if at.Parent == 0 || at.Parent >= at.Slot {
			return nil, [32]byte{}, fmt.Errorf("%w: bank record of slot %d names no parent", errHistoryCannotAnswer, at.Slot)
		}
		if at.Parent <= chunk.Slot && at.Parent != chunk.Slot {
			return nil, [32]byte{}, fmt.Errorf("%w: bank records skip the chunk boundary %d", errHistoryCannotAnswer, chunk.Slot)
		}
		// Every step back must reach the block right before: a record
		// whose parent is further back would leave blockhashes out of the
		// queue.
		before, err := h.store.BankAt(at.Parent)
		if err != nil {
			return nil, [32]byte{}, fmt.Errorf("%w: bank record before slot %d: %v", errHistoryCannotAnswer, at.Slot, err)
		}
		if err := followsByHeight(before, at); err != nil {
			return nil, [32]byte{}, err
		}
		if at.Parent == chunk.Slot {
			break
		}
		at = before
	}
	if h.stale() {
		return nil, [32]byte{}, fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer)
	}
	queue, evicted := blockhashQueueAfter(chunk, later)
	if len(queue) == 0 {
		return nil, [32]byte{}, fmt.Errorf("%w: no recent blockhashes at slot %d", errHistoryCannotAnswer, parent.Slot)
	}
	return queue, evicted, nil
}

// epochFeaturesAt returns the decoded feature gate state and settled feature
// accounts as of epoch, read and unmarshaled once per epoch and then shared.
func (q *CheckpointQuerier) epochFeaturesAt(ctx context.Context, source *historyAccounts, slot, epoch uint64) (*cachedEpochFeatures, error) {
	q.featuresMu.Lock()
	defer q.featuresMu.Unlock()
	if source.stale() {
		return nil, fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer)
	}
	if q.featureKeys == nil {
		for _, gate := range features.AllFeatureGates {
			q.featureKeys = append(q.featureKeys, gate.Address)
		}
		q.epochFeatures = make(map[uint64]*cachedEpochFeatures)
		q.featureHistoryStore = source.store
		q.featureHistoryGen = source.gen
		q.featureRewindEpoch = source.rewindEpoch
	} else if source.store != q.featureHistoryStore {
		clear(q.epochFeatures)
		q.featureHistoryStore = source.store
		q.featureHistoryGen = source.gen
		q.featureRewindEpoch = source.rewindEpoch
	} else if source.gen < q.featureHistoryGen || source.rewindEpoch < q.featureRewindEpoch {
		return nil, fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer)
	} else if source.gen > q.featureHistoryGen || source.rewindEpoch > q.featureRewindEpoch {
		clear(q.epochFeatures)
		q.featureHistoryGen = source.gen
		q.featureRewindEpoch = source.rewindEpoch
	}
	if cached, ok := q.epochFeatures[epoch]; ok {
		return cached, nil
	}
	loaded, err := source.at(ctx, slot, q.featureKeys)
	if err != nil {
		return nil, err
	}
	cf, err := settledFeatures(features.AllFeatureGates, loaded)
	if err != nil {
		return nil, err
	}
	if source.stale() {
		return nil, fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer)
	}
	if len(q.epochFeatures) >= 4 {
		clear(q.epochFeatures)
	}
	q.epochFeatures[epoch] = cf
	return cf, nil
}

// settledFeatures picks, from the feature gate accounts read for an epoch,
// the activated ones: their gates with activation slots, and the accounts
// themselves to preload. The accounts are read once per epoch, at whichever
// slot was asked first. That is right for building the bank, since a feature
// activates only at an epoch boundary, and as account state it is right for
// the activated ones, which no longer change. A gate that is absent or
// pending can be created or funded in the middle of the epoch, so it is not
// preloaded: a transaction that touches one reads it as of its own slot.
func settledFeatures(gates []features.FeatureGate, loaded []*accounts.Account) (*cachedEpochFeatures, error) {
	cf := &cachedEpochFeatures{}
	for i, gate := range gates {
		acct := loaded[i]
		if acct == nil || acct.Lamports == 0 || acct.Owner != addresses.FeatureAddr {
			continue
		}
		var feature features.FeatureAcct
		if err := feature.UnmarshalWithDecoder(bin.NewBinDecoder(acct.Data)); err != nil {
			return nil, fmt.Errorf("decode rooted feature %s: %w", gate.Name, err)
		}
		if feature.ActivatedAt != nil {
			cf.activated = append(cf.activated, activatedFeatureGate{gate: gate, activatedAt: *feature.ActivatedAt})
			cf.settledKeys = append(cf.settledKeys, gate.Address)
			cf.settledAccts = append(cf.settledAccts, acct)
		}
	}
	return cf, nil
}

// epochStakesSnapshot is rpcExecutionStakes for banks rebuilt from history,
// keeping the decoded stakes of the last few generations: decoding them is
// about a millisecond, and every query of an epoch uses the same ones. The
// serialized stakes are selected as rpcExecutionStakes selects them on every
// call, and a kept decode is used only while those bytes are the same, so a
// node that replaces its stakes (an epoch boundary, a snapshot's manifest
// stakes retiring) is followed at once. The stakes returned are shared and
// must not be changed.
func (q *CheckpointQuerier) epochStakesSnapshot(s *state.MithrilState, slot, epoch, snapshotEpoch uint64) (epochstakes.Snapshot, error) {
	key, data, err := rpcExecutionStakeBytes(s, nil, slot, epoch, snapshotEpoch)
	if err != nil {
		return epochstakes.Snapshot{}, err
	}
	q.stakesMu.Lock()
	kept, ok := q.epochStakes[key]
	q.stakesMu.Unlock()
	if ok && bytes.Equal(kept.raw, data) {
		return kept.snap, nil
	}
	view, err := decodeRPCExecutionStakes(key, data)
	if err != nil {
		return epochstakes.Snapshot{}, err
	}
	q.stakesMu.Lock()
	if q.epochStakes == nil || len(q.epochStakes) >= 4 {
		q.epochStakes = make(map[uint64]cachedEpochStakes)
	}
	q.epochStakes[key] = cachedEpochStakes{raw: append([]byte(nil), data...), snap: view}
	q.stakesMu.Unlock()
	return view, nil
}

// blockhashQueueAfter extends the recent blockhash queue of a chunk's last
// block by the folded blocks after it (newest first, as the queue is), and
// returns it with the blockhash last pushed out of it.
func blockhashQueueAfter(chunk *history.ChunkBank, later []history.SlotBank) ([]history.BlockhashFee, [32]byte) {
	queue := make([]history.BlockhashFee, 0, len(later)+len(chunk.RecentBlockhashes))
	for _, block := range later {
		queue = append(queue, history.BlockhashFee{Blockhash: block.Blockhash, LamportsPerSignature: block.LamportsPerSignature})
	}
	queue = append(queue, chunk.RecentBlockhashes...)
	evicted := chunk.EvictedBlockhash
	if len(queue) > recentBlockhashQueueLength {
		evicted = queue[recentBlockhashQueueLength].Blockhash
		queue = queue[:recentBlockhashQueueLength]
	}
	return queue, evicted
}

// historySource opens account history together with the durable store, for
// reading accounts as of slot or an earlier folded slot.
func (q *CheckpointQuerier) historySource(slot uint64) (*historyAccounts, error) {
	store := q.DB.History()
	if store == nil {
		return nil, fmt.Errorf("%w: account history is off", errHistoryCannotAnswer)
	}
	// The durable store first, then history: see historyAccounts.
	rewindEpoch := q.DB.RewindEpoch()
	gen := store.Generation()
	view, err := q.newestView()
	if err != nil {
		if errors.Is(err, accountsdb.ErrCheckpointExpired) || q.DB.RewindEpoch() != rewindEpoch || store.Generation() != gen {
			return nil, fmt.Errorf("%w: history view expired or rewound", errHistoryCannotAnswer)
		}
		return nil, err
	}
	if view == nil || view.ThroughSlot() < slot {
		return nil, fmt.Errorf("%w: slot %d is not folded yet", errHistoryCannotAnswer, slot)
	}
	if q.DB.RewindEpoch() != rewindEpoch || store.Generation() != gen {
		return nil, fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer)
	}
	return &historyAccounts{store: store, view: view, db: q.DB, gen: gen, rewindEpoch: rewindEpoch}, nil
}

// newestView returns a view of the durable store at its newest fold boundary,
// nil when nothing is folded. Opening one reads the boundary's manifest and
// takes two index snapshots, and every query answered from account history
// needs one, so the view is kept and shared: thousands of cheap queries a
// second, each opening its own, took time from the node's replay. A view is
// safe to share and follows later folds by itself; it is opened again once
// the store's committed state has changed (a fold, a rewind, a recovery) or
// it is no longer at the fold watermark, which is what makes the newest
// folded slots readable. Callers that arrive together open it once.
func (q *CheckpointQuerier) newestView() (*accountsdb.CheckpointView, error) {
	q.newestMu.Lock()
	defer q.newestMu.Unlock()
	version, stable := q.DB.CommittedAccountVersion()
	if q.newest != nil && q.newest.ThroughSlot() == q.DB.DurableThrough() {
		// While a change is being written the version is one past the state
		// the view was opened on, and the watermark has not moved yet: the
		// view is still the newest boundary's.
		if (stable && version == q.newestVersion) || (!stable && version == q.newestVersion+1) {
			return q.newest, nil
		}
	}
	boundaries, err := q.DB.CheckpointBoundaries()
	if err != nil || len(boundaries) == 0 {
		return nil, err
	}
	view, err := q.DB.OpenCheckpointView(boundaries[len(boundaries)-1])
	if err != nil {
		return nil, err
	}
	// Kept only if the state did not change while it was opened; otherwise
	// the next query opens its own.
	if after, still := q.DB.CommittedAccountVersion(); stable && still && after == version {
		q.newest, q.newestVersion = view, version
	}
	return view, nil
}

// bankFromHistory rebuilds the bank the folded block of record at left: a
// replay standing on it, reading accounts as of that slot.
func (q *CheckpointQuerier) bankFromHistory(ctx context.Context, source *historyAccounts, at history.SlotBank, schedule *sealevel.SysvarEpochSchedule, workers int, parts *HistorySetup, mark *time.Time) (*CheckpointReplay, error) {
	lap := func(into *time.Duration, since *time.Time) {
		now := time.Now()
		*into = now.Sub(*since)
		*since = now
	}
	tail := &checkpointTail{overlay: accounts.NewWorkingSet(), preloaded: map[solana.PublicKey]*accounts.Account{},
		load: func(ctx context.Context, keys []solana.PublicKey) ([]*accounts.Account, error) {
			return accountsAtInParts(ctx, source, at.Slot, keys, workers)
		}}
	var bankKeys []solana.PublicKey
	if err := sealevel.RangeBankSysvarAddresses(func(key solana.PublicKey) error { bankKeys = append(bankKeys, key); return nil }); err != nil {
		return nil, err
	}
	bankAccounts, err := source.at(ctx, at.Slot, bankKeys)
	if err != nil {
		return nil, err
	}
	tail.preload(bankKeys, bankAccounts)
	lap(&parts.BankAccounts, mark)

	var clockAccount, slotHashesAccount *accounts.Account
	for i, key := range bankKeys {
		switch key {
		case sealevel.SysvarClockAddr:
			clockAccount = bankAccounts[i]
		case sealevel.SysvarSlotHashesAddr:
			slotHashesAccount = bankAccounts[i]
		}
	}
	if clockAccount == nil || slotHashesAccount == nil {
		return nil, fmt.Errorf("%w: clock or slot hashes sysvar absent at slot %d", errHistoryCannotAnswer, at.Slot)
	}
	queue, evicted, err := historyBlockhashQueue(source, at)
	if err != nil {
		return nil, err
	}
	fees := reconstructFeeRateGovernor(q.Persisted)
	if fees == nil || (at.Slot > 0 && at.BlockHeight == 0) {
		return nil, fmt.Errorf("%w: bank at slot %d: rooted execution blockhash or fee metadata is unavailable", errHistoryCannotAnswer, at.Slot)
	}
	fees.LamportsPerSignature = at.LamportsPerSignature
	fees.PrevLamportsPerSignature = at.PrevLamportsPerSignature
	if at.Blockhash == ([32]byte{}) || queue[0].Blockhash != at.Blockhash {
		return nil, fmt.Errorf("%w: bank at slot %d: recent blockhash queue does not match blockhash", errHistoryCannotAnswer, at.Slot)
	}
	if queue[0].LamportsPerSignature != fees.LamportsPerSignature {
		return nil, fmt.Errorf("%w: bank at slot %d: blockhash fee does not match governor", errHistoryCannotAnswer, at.Slot)
	}
	recent := make(sealevel.SysvarRecentBlockhashes, len(queue))
	for i, entry := range queue {
		recent[i] = sealevel.RecentBlockHashesEntry{
			Blockhash:     entry.Blockhash,
			FeeCalculator: sealevel.FeeCalculator{LamportsPerSignature: entry.LamportsPerSignature},
		}
	}
	lap(&parts.Queue, mark)

	epoch := schedule.GetEpoch(at.Slot)
	ef, err := q.epochFeaturesAt(ctx, source, at.Slot, epoch)
	if err != nil {
		return nil, err
	}
	tail.preload(ef.settledKeys, ef.settledAccts)
	lap(&parts.Features, mark)

	owned := make([]*accounts.Account, 0, len(bankAccounts))
	for i, acct := range bankAccounts {
		if acct == nil || acct.Lamports == 0 {
			continue
		}
		cloned := acct.Clone()
		cloned.Key = bankKeys[i]
		if [32]byte(bankKeys[i]) == sealevel.SysvarRecentBlockHashesAddr {
			cloned.Data = recent.MustMarshal()
		}
		owned = append(owned, cloned)
	}
	sysvars, err := sealevel.NewBankSysvarsOwned(at.Slot, owned...)
	if err != nil {
		return nil, fmt.Errorf("%w: bank at slot %d: %v", errHistoryCannotAnswer, at.Slot, err)
	}
	if err := sysvars.ValidateForExecution(); err != nil {
		return nil, fmt.Errorf("%w: bank at slot %d: %v", errHistoryCannotAnswer, at.Slot, err)
	}
	clock, _ := sysvars.Clock()
	if schedule.SlotsPerEpoch == 0 || clock.Slot != at.Slot || clock.Epoch != epoch {
		return nil, fmt.Errorf("%w: bank at slot %d: clock or epoch does not match slot", errHistoryCannotAnswer, at.Slot)
	}

	f := features.NewFeaturesDefault()
	for _, g := range ef.activated {
		if g.activatedAt <= at.Slot {
			f.EnableFeature(g.gate, g.activatedAt)
		}
	}
	applyAlpenglowRuntimeFeatureOverrides(f, at.Slot)

	stakes, err := q.epochStakesSnapshot(q.Persisted, at.Slot, epoch, schedule.GetEpoch(q.Persisted.ManifestParentSlot))
	if err != nil {
		return nil, fmt.Errorf("%w: bank at slot %d: %v", errHistoryCannotAnswer, at.Slot, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	bank := &ChainTipSnapshot{
		Slot:                   at.Slot,
		Bankhash:               solana.Hash(at.Bankhash),
		LastBlockhash:          solana.Hash(at.Blockhash),
		BlockHeight:            at.BlockHeight,
		LatestEvictedBlockhash: evicted,
		Features:               f,
		PrevFeeGovernor:        fees,
		BankSysvars:            sysvars,
		EpochStakes:            stakes.Stakes,
		TotalEpochStake:        stakes.TotalStake,
	}
	replay := newReplayOnBank(q.DB, tail, schedule, workers, bank, epoch, at.NumSignatures)
	if source.stale() {
		return nil, fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer)
	}
	return replay, nil
}

// newReplayOnBank is a private replay standing on bank, a completed bank
// whose block processed numSignatures signatures, reading accounts through
// tail. It keeps no running account hash, so the bank hash a block computes
// on it is not the block's.
func newReplayOnBank(db *accountsdb.AccountsDb, tail *checkpointTail, schedule *sealevel.SysvarEpochSchedule, workers int, bank *ChainTipSnapshot, epoch, numSignatures uint64) *CheckpointReplay {
	ltHash := &lthash.LtHash{}
	ltHash.InitWithHash(zeroHistoryLtHash[:])
	parent := &sealevel.SlotCtx{
		Slot:                   bank.Slot,
		Epoch:                  epoch,
		FinalBankhash:          bank.Bankhash[:],
		AcctsLtHash:            ltHash,
		VoteTimestamps:         make(map[solana.PublicKey]sealevel.BlockTimestamp),
		VoteAccts:              bank.EpochStakes,
		TotalEpochStake:        bank.TotalEpochStake,
		LatestEvictedBlockhash: bank.LatestEvictedBlockhash,
		FeeRateGovernor:        bank.PrevFeeGovernor,
		NumSignatures:          numSignatures,
		Blockhash:              bank.LastBlockhash,
		Features:               bank.Features,
	}
	return &CheckpointReplay{
		db: db, tail: tail, epochSchedule: schedule, workers: max(1, workers),
		statuses: NewTransactionStatusCache(), hashes: &persistedTracker{},
		bank: bank, parent: parent, parentSysvars: bank.BankSysvars, blockHeight: bank.BlockHeight, epoch: epoch,
	}
}

// slotAccounts reads accounts as of a slot: nil for an account that did not
// exist or held no lamports then. Account history is one, the node's
// unfolded tail another (tail_query.go).
type slotAccounts interface {
	at(ctx context.Context, slot uint64, keys []solana.PublicKey) ([]*accounts.Account, error)
}

// historyStart is a replay standing on the bank of a folded block's parent,
// rebuilt from account history, with the block itself decoded.
type historyStart struct {
	replay         *CheckpointReplay
	block          *b.Block
	source         slotAccounts
	parent, target history.SlotBank
	parts          HistorySetup
}

// startFromHistory rebuilds the bank the folded block at slot ran on, or
// returns errHistoryCannotAnswer (wrapped) when account history cannot.
func (q *CheckpointQuerier) startFromHistory(ctx context.Context, slot uint64, workers int) (*historyStart, error) {
	start := time.Now()
	var parts HistorySetup
	lap := func(into *time.Duration, since *time.Time) {
		now := time.Now()
		*into = now.Sub(*since)
		*since = now
	}
	mark := start
	source, err := q.historySource(slot)
	if err != nil {
		return nil, err
	}
	store := source.store
	lap(&parts.View, &mark)

	target, err := store.BankAt(slot)
	if errors.Is(err, history.ErrNoBank) {
		return nil, fmt.Errorf("%w: no bank record for slot %d", errHistoryCannotAnswer, slot)
	}
	if errors.Is(err, history.ErrViewChanged) || source.stale() {
		return nil, fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer)
	}
	if err != nil {
		return nil, err
	}
	if target.Parent == 0 || target.Parent >= slot {
		return nil, fmt.Errorf("%w: bank record of slot %d names no parent", errHistoryCannotAnswer, slot)
	}
	parent, err := store.BankAt(target.Parent)
	if err != nil {
		return nil, fmt.Errorf("%w: bank record of slot %d: %v", errHistoryCannotAnswer, target.Parent, err)
	}
	if err := followsByHeight(parent, target); err != nil {
		return nil, err
	}

	lap(&parts.Records, &mark)
	packets, err := ReadSpooledSlot(slot, q.ShredDir, q.BlockDir, q.ArchiveDir)
	if err != nil {
		return nil, fmt.Errorf("read spooled slot %d: %w", slot, err)
	}
	block, err := turbine.BlockFromSpooledPackets(slot, packets)
	if err != nil {
		return nil, fmt.Errorf("decode spooled slot %d: %w", slot, err)
	}
	lap(&parts.Block, &mark)
	// History records only the folded block of a slot: never run another one
	// on its bank.
	if block.Blockhash != target.Blockhash {
		return nil, fmt.Errorf("%w: the spooled block at slot %d is not the folded one", errHistoryCannotAnswer, slot)
	}

	schedule, ok := bankEpochScheduleFromState(q.Persisted)
	if !ok {
		return nil, fmt.Errorf("%w: no epoch schedule", errHistoryCannotAnswer)
	}
	if schedule.GetEpoch(parent.Slot) != schedule.GetEpoch(slot) {
		return nil, ErrCheckpointReplayCrossesEpoch
	}
	replay, err := q.bankFromHistory(ctx, source, parent, schedule, workers, &parts, &mark)
	if err != nil {
		return nil, err
	}

	lap(&parts.Bank, &mark)
	return &historyStart{replay: replay, block: block, source: source, parent: parent, target: target, parts: parts}, nil
}

// attemptHistory answers from account history, or returns
// errHistoryCannotAnswer (wrapped) when the replay from a fold boundary has
// to answer instead.
func (q *CheckpointQuerier) attemptHistory(ctx context.Context, slot uint64, signature solana.Signature) (*TransactionReplay, error) {
	start := time.Now()
	from, err := q.startFromHistory(ctx, slot, q.Workers)
	if err != nil {
		return nil, err
	}
	return q.coneFromHistory(ctx, from, slot, signature, start, nil)
}

// coneFromHistory runs one transaction's cone on a bank rebuilt from account
// history and checks it. inspect, when given, sees the bank as the target left
// it, after the check has passed.
func (q *CheckpointQuerier) coneFromHistory(ctx context.Context, from *historyStart, slot uint64, signature solana.Signature, start time.Time, inspect func(*sealevel.SlotCtx, *b.Block, *blockCone, *TransactionReplay)) (*TransactionReplay, error) {
	replay, block, source, parent, parts := from.replay, from.block, from.source, from.parent, from.parts
	result := &TransactionReplay{Slot: slot, Signature: signature, Boundary: parent.Slot, BlocksReplayed: 1, FromHistory: true, HistorySetup: parts}
	result.Setup = time.Since(start)
	replayStart := time.Now()
	cone := &blockCone{target: signature}
	capture := &blockMetadataCapture{watch: watchSignature(signature)}
	slotCtx, err := replay.partial(block, capture, cone)
	if err != nil {
		if errors.Is(err, errNoCone) {
			if cone.index < 0 && hintsFor(block) != nil {
				return nil, ErrTransactionNotInBlock
			}
			return nil, fmt.Errorf("%w: %w: no stored hints for the block or the transaction at slot %d", errHistoryCannotAnswer, errNoHints, slot)
		}
		return nil, err
	}
	result.HistoryExecute = time.Since(replayStart)
	result.ConeLoad, result.ConeLoop = cone.loadTime, cone.loopTime
	result.ConeLookups, result.ConeBatch, result.ConeAccounts = cone.lookupTime, cone.batchTime, cone.batchAccounts
	// What the target wrote, against history as of its own block.
	after, err := source.at(ctx, slot, cone.final)
	if err != nil {
		return nil, err
	}
	recorded := make(map[solana.PublicKey]*accounts.Account, len(after))
	for i, key := range cone.final {
		recorded[key] = after[i]
	}
	if err := cone.check(slotCtx, block, func(key solana.PublicKey) (*accounts.Account, bool) {
		acct, known := recorded[key]
		return acct, known
	}); err != nil {
		return nil, fmt.Errorf("%w (block leader %s, target is transaction %d of %d)", err, block.Leader, cone.index, len(block.Transactions))
	}
	if err := result.take(capture); err != nil {
		return nil, err
	}
	// The block's time is in the Clock the whole block left. A cone run
	// stops before the block's end, where its clock still holds the parent's
	// time under this slot's number, so the recorded clock is read instead.
	if clock, err := source.at(ctx, slot, []solana.PublicKey{sealevel.SysvarClockAddr}); err != nil {
		return nil, err
	} else if result.BlockTime = clockTimeAt(clock[0], slot); result.BlockTime == nil {
		result.stamp(slotCtx)
	}
	result.Replay = time.Since(replayStart)
	result.UsedHints, result.FromCone = true, true
	result.Index, result.IndexKnown = cone.index, true
	result.BlockTransactions, result.ConeExecuted, result.ConeSkipped = len(block.Transactions), cone.executed, cone.skipped
	result.ConeUnchecked, result.ConeUncheckedDiffer = cone.unchecked, cone.uncheckedDiffer
	if inspect != nil {
		inspect(slotCtx, block, cone, result)
	}
	return result, nil
}
