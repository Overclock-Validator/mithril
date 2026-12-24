package replay

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

// HistoryBank is the bank as a folded block left it, rebuilt from account
// history: its execution parameters and every account as of that slot. A
// transaction simulated on it runs as it would have directly after that
// block. Nothing it does reaches the node's own state.
type HistoryBank struct {
	// Bank holds the sysvars, features, fees, blockhash queue and epoch
	// stakes of the slot.
	Bank *ChainTipSnapshot
	// Next is the same bank as a transaction of the following block sees it:
	// that block's slot and slot hashes, with this slot's timestamps,
	// accounts and blockhash queue. A transaction that lands after slot N
	// runs in a later block, so this is the bank that reproduces what it
	// would have done; Bank keeps slot N's own clock. NextRecorded is set
	// when the following block was found in history, and unset when the slot
	// was advanced by one. Nil when it could not be built.
	Next         *ChainTipSnapshot
	NextRecorded bool
	// Setup is the time rebuilding it took.
	Setup time.Duration
	// Read returns accounts as of the bank's slot: nil for an account that
	// did not exist or held no lamports then. The accounts are shared and
	// must not be changed.
	Read func(ctx context.Context, keys []solana.PublicKey) ([]*accounts.Account, error)
}

// Slot is the folded slot the bank stands after.
func (b *HistoryBank) Slot() uint64 { return b.Bank.Slot }

// GetAccountWithDataLimit reads one account as of the bank's slot, owned by
// the caller. It has the store's meaning: ErrNoAccount for an absent account,
// ErrAccountDataLimit for one whose data is larger than maxDataBytes.
func (b *HistoryBank) GetAccountWithDataLimit(_ uint64, key solana.PublicKey, maxDataBytes uint64) (*accounts.Account, error) {
	found, err := b.Read(context.Background(), []solana.PublicKey{key})
	if err != nil {
		return nil, err
	}
	if found[0] == nil {
		return nil, accountsdb.ErrNoAccount
	}
	if uint64(len(found[0].Data)) > maxDataBytes {
		return nil, fmt.Errorf("%w: %d bytes exceeds %d", accountsdb.ErrAccountDataLimit, len(found[0].Data), maxDataBytes)
	}
	out := found[0].Clone()
	out.Key = key
	return out, nil
}

// BankAt rebuilds the bank after the folded block at slot from account
// history. It returns ErrNoBlockAtSlot for a folded slot without a block and
// ErrSlotNotCheckpointed for a slot not folded yet or outside the history
// kept.
func (q *CheckpointQuerier) BankAt(ctx context.Context, slot uint64) (*HistoryBank, error) {
	if err := q.readyAt(ctx, slot); err != nil {
		return nil, err
	}
	start := time.Now()
	source, err := q.historySource(slot)
	if err != nil {
		return nil, historyBankError(err, slot)
	}
	at, err := source.store.BankAt(slot)
	if err != nil {
		if errors.Is(err, history.ErrViewChanged) || source.stale() {
			return nil, historyBankError(fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer), slot)
		}
		if errors.Is(err, history.ErrNoBank) {
			if exists := q.folded(slot); exists != nil {
				return nil, exists
			}
		}
		return nil, historyBankError(err, slot)
	}
	schedule, ok := bankEpochScheduleFromState(q.Persisted)
	if !ok {
		return nil, errors.New("no epoch schedule")
	}
	var parts HistorySetup
	mark := time.Now()
	replay, err := q.bankFromHistory(ctx, source, at, schedule, 1, &parts, &mark)
	if err != nil {
		return nil, historyBankError(err, slot)
	}
	read := func(ctx context.Context, keys []solana.PublicKey) ([]*accounts.Account, error) {
		accts, err := source.at(ctx, slot, keys)
		if err != nil {
			return nil, historyBankError(err, slot)
		}
		return accts, nil
	}
	bank := &HistoryBank{Bank: replay.bank, Read: read}
	bank.Next, bank.NextRecorded = nextBlockBank(ctx, source, at, replay.bank, schedule)
	if source.stale() {
		return nil, historyBankError(fmt.Errorf("%w: history invalidated by rewind", errHistoryCannotAnswer), slot)
	}
	bank.Setup = time.Since(start)
	return bank, nil
}

// nextBlockScan bounds the search for the block after a slot.
const nextBlockScan = 64

// nextBlockClock is the Clock a transaction of the block at childSlot sees,
// given its parent's. A bank starts with its own slot and its parent's
// timestamps: the block's own time comes from its footer and is written
// after its transactions have run (updateClockSysvarForMode). childSlot must
// be in the parent's epoch.
func nextBlockClock(parent sealevel.SysvarClock, childSlot uint64, schedule *sealevel.SysvarEpochSchedule) sealevel.SysvarClock {
	parent.Slot = childSlot
	parent.LeaderScheduleEpoch = schedule.LeaderScheduleEpoch(childSlot)
	return parent
}

// nextBlockBank returns bank as a transaction of the block after it sees it:
// that block's slot with this bank's timestamps (see nextBlockClock), and
// that block's slot hashes, read from history when the block is folded. The
// second result says whether the following block was found. It returns nil
// across an epoch boundary, where more than the clock changes.
func nextBlockBank(ctx context.Context, source *historyAccounts, at history.SlotBank, bank *ChainTipSnapshot, schedule *sealevel.SysvarEpochSchedule) (*ChainTipSnapshot, bool) {
	if bank == nil || bank.BankSysvars == nil || schedule == nil {
		return nil, false
	}
	childSlot, recorded := at.Slot+1, false
	var updates []*accounts.Account
	for s := at.Slot + 1; s <= at.Slot+nextBlockScan; s++ {
		if source.stale() {
			return nil, false
		}
		child, err := source.store.BankAt(s)
		if err != nil {
			continue
		}
		if child.Parent != at.Slot {
			break
		}
		// Slot hashes are written when a bank starts, so the following
		// block's are what its transactions saw.
		found, err := source.at(ctx, s, []solana.PublicKey{sealevel.SysvarSlotHashesAddr})
		if source.stale() {
			return nil, false
		}
		if err == nil && found[0] != nil {
			owned := found[0].Clone()
			owned.Key = sealevel.SysvarSlotHashesAddr
			updates = append(updates, owned)
			childSlot, recorded = s, true
		}
		break
	}
	if source.stale() {
		return nil, false
	}
	next := NextBlockBank(bank, childSlot, schedule, updates...)
	return next, next != nil && recorded
}

// NextBlockBank returns bank as a transaction of the block at childSlot sees
// it: that slot with bank's timestamps (see nextBlockClock), and updates,
// that block's slot hashes when known, in place of bank's. It returns nil
// at an epoch boundary or a staking reward partition: neither can be
// reconstructed by advancing sysvars alone.
func NextBlockBank(bank *ChainTipSnapshot, childSlot uint64, schedule *sealevel.SysvarEpochSchedule, updates ...*accounts.Account) *ChainTipSnapshot {
	if bank == nil || bank.BankSysvars == nil || schedule == nil || childSlot <= bank.Slot {
		return nil
	}
	if schedule.GetEpoch(childSlot) != schedule.GetEpoch(bank.Slot) || rewardPartitionDue(bank.BankSysvars, bank.BlockHeight+1) {
		return nil
	}
	clock, ok := bank.BankSysvars.Clock()
	clockAccount, have := bank.BankSysvars.CloneAccount(sealevel.SysvarClockAddr)
	if !ok || !have {
		return nil
	}
	clock = nextBlockClock(clock, childSlot, schedule)
	clockAccount.Data = clock.MustMarshal()
	sysvars, err := bank.BankSysvars.DeriveOwned(childSlot, append(append([]*accounts.Account(nil), updates...), clockAccount)...)
	if err != nil {
		return nil
	}
	if clock, ok := sysvars.Clock(); !ok || clock.Slot != childSlot {
		return nil
	}
	next := *bank
	next.Slot, next.BankSysvars = childSlot, sysvars
	return &next
}

// historyBankError names a slot history cannot serve as not available.
func historyBankError(err error, slot uint64) error {
	if errors.Is(err, errHistoryCannotAnswer) || errors.Is(err, history.ErrNoBank) || errors.Is(err, history.ErrBeforeHistory) || errors.Is(err, history.ErrAfterHistory) || errors.Is(err, history.ErrViewChanged) || errors.Is(err, accountsdb.ErrCheckpointExpired) {
		return fmt.Errorf("%w: slot %d: %v", ErrSlotNotCheckpointed, slot, err)
	}
	return err
}
