package replay

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/state"
	"github.com/gagliardetto/solana-go"
)

// Delegated stake totals: what they are and how they stay exact.
//
// At startup, the vote and stake caches take, per vote account, the stake
// delegated to it and (implicitly) whether anything delegates to it at all.
// Mainline computes that by scanning: for every key in the stake pubkey index
// (built at snapshot processing, extended by folded slots, never shrunk), read
// the stored record and, if it is a funded stake-owned account whose data
// decodes as a Stake-state delegation, add it to its vote account
// (scanDelegatedStake; scannedDelegation is the per-account rule). A closed
// or reassigned record still in the index does not count; a zero-stake
// delegation does.
//
// The tracker reproduces that result at every fold boundary without scanning.
// For each replayed slot and each account the slot modified:
//
//	change = [key in index after the slot]  * delegation(new record)
//	       - [key in index before the slot] * delegation(old record)
//
// The new record is the account as the slot writes it, which is exactly what
// the fold stores. The old record is the account's parent image (the stored
// record whenever it has lamports; a zero-lamport parent may be the batch
// loader's placeholder, so it is re-read through the unrooted tail). Index
// membership is the index loaded at startup plus the keys each slot enqueues
// (the only way keys are added). Summed over a fold's slots these changes
// turn the scan result at the previous boundary into the scan result at this
// one, so each fold's resume context carries exactly what a scan of that
// boundary would compute.
//
// "A scan of that boundary" assumes the index holds exactly the tracked
// members. The index file is appended before the fold that makes its slots
// durable and is never cut back, so after a crash between the two, or a
// durable rewind, it can hold keys the saved totals never counted (a scan
// then reads them). Each context therefore also records a digest of the key
// set its totals cover, and startup trusts saved totals only when the index
// it loads has that digest; otherwise it scans.

// voteDelegation is a vote account's delegated stake and the number of index
// accounts delegating it. The count keeps a vote account whose delegations
// sum to zero stake, as the scan does.
type voteDelegation struct {
	stake, accounts uint64
}

type voteDelegationChange struct {
	stake, accounts int64
}

// stakeIndexDigest identifies a set of stake index keys regardless of order
// or duplicates in the file: the key count and the lane-wise sum of each key's
// SHA-256.
type stakeIndexDigest struct {
	keys uint64
	sum  [4]uint64
}

func (d *stakeIndexDigest) add(key solana.PublicKey) {
	h := sha256.Sum256(key[:])
	d.keys++
	for i := range d.sum {
		d.sum[i] += binary.LittleEndian.Uint64(h[8*i:])
	}
}

func (d stakeIndexDigest) hex() string {
	var raw [32]byte
	for i, v := range d.sum {
		binary.LittleEndian.PutUint64(raw[8*i:], v)
	}
	return hex.EncodeToString(raw[:])
}

// digestStakeIndex digests the deduplicated entries LoadStakePubkeyIndex
// returns.
func digestStakeIndex(entries []accountsdb.StakeIndexEntry) stakeIndexDigest {
	var d stakeIndexDigest
	for _, entry := range entries {
		d.add(entry.Pubkey)
	}
	return d
}

// stakeIndexMembers is the stake pubkey index's key set: the keys loaded at
// startup (sorted) plus keys added by replayed slots. digest covers the
// startup keys and those added by committed slots; uncommitted holds the
// keys each later slot added first.
type stakeIndexMembers struct {
	base        []solana.PublicKey
	prefix      []uint32                    // 65537-entry 16-bit prefix range index into base
	bloom       []uint64                    // power-of-two bitset for fast negative membership reject
	bloomMask   uint32                      // len(bloom)*64 - 1
	added       map[solana.PublicKey]uint64 // key -> first slot that enqueued it
	digest      stakeIndexDigest
	uncommitted map[uint64][]solana.PublicKey
}

func newStakeIndexMembers(entries []accountsdb.StakeIndexEntry) *stakeIndexMembers {
	base := make([]solana.PublicKey, len(entries))
	for i, entry := range entries {
		base[i] = entry.Pubkey
	}
	sort.Slice(base, func(i, j int) bool { return bytes.Compare(base[i][:], base[j][:]) < 0 })
	// Build a 16-bit prefix index (256 KiB, L2-resident) so exact base lookups
	// binary-search ~50 keys instead of the entire 3.5M-key (~112 MiB) slice.
	prefix := make([]uint32, 65537)
	for _, k := range base {
		p := uint32(k[0])<<8 | uint32(k[1])
		prefix[p+1]++
	}
	for p := 1; p < len(prefix); p++ {
		prefix[p] += prefix[p-1]
	}
	// Power-of-two Bloom filter (up to 4 MiB / 33.5M bits) using the pubkey's
	// already-uniform random Ed25519 bytes: rejects ~98% of non-stake accounts
	// in ~5 ns without touching base or ParentAccts.
	bits := uint32(1 << 14)
	for int(bits) < len(base)*10 && bits < (1<<25) {
		bits <<= 1
	}
	m := &stakeIndexMembers{
		base:      base,
		prefix:    prefix,
		bloom:     make([]uint64, bits>>6),
		bloomMask: bits - 1,
		added:     make(map[solana.PublicKey]uint64),
		digest:    digestStakeIndex(entries),
	}
	for _, k := range base {
		m.bloomSet(k)
	}
	return m
}

func (m *stakeIndexMembers) bloomSet(key solana.PublicKey) {
	if len(m.bloom) == 0 {
		return
	}
	mask := m.bloomMask
	h1 := binary.LittleEndian.Uint32(key[0:4]) & mask
	h2 := binary.LittleEndian.Uint32(key[4:8]) & mask
	h3 := binary.LittleEndian.Uint32(key[8:12]) & mask
	m.bloom[h1>>6] |= 1 << (h1 & 63)
	m.bloom[h2>>6] |= 1 << (h2 & 63)
	m.bloom[h3>>6] |= 1 << (h3 & 63)
}

func (m *stakeIndexMembers) mayContain(key solana.PublicKey) bool {
	if len(m.bloom) == 0 {
		return true
	}
	mask := m.bloomMask
	h1 := binary.LittleEndian.Uint32(key[0:4]) & mask
	if (m.bloom[h1>>6] & (1 << (h1 & 63))) == 0 {
		return false
	}
	h2 := binary.LittleEndian.Uint32(key[4:8]) & mask
	if (m.bloom[h2>>6] & (1 << (h2 & 63))) == 0 {
		return false
	}
	h3 := binary.LittleEndian.Uint32(key[8:12]) & mask
	return (m.bloom[h3>>6] & (1 << (h3 & 63))) != 0
}

func (m *stakeIndexMembers) contains(key solana.PublicKey) bool {
	if len(m.added) > 0 {
		if _, ok := m.added[key]; ok {
			return true
		}
	}
	if len(m.base) == 0 {
		return false
	}
	lo, hi := 0, len(m.base)
	if len(m.prefix) == 65537 {
		p := uint32(key[0])<<8 | uint32(key[1])
		lo = int(m.prefix[p])
		hi = int(m.prefix[p+1])
		if lo >= hi {
			return false
		}
	}
	sub := m.base[lo:hi]
	i := sort.Search(len(sub), func(i int) bool { return bytes.Compare(sub[i][:], key[:]) >= 0 })
	return i < len(sub) && sub[i] == key
}

func (m *stakeIndexMembers) add(slot uint64, key solana.PublicKey) {
	if !m.contains(key) {
		if m.added == nil {
			m.added = make(map[solana.PublicKey]uint64)
		}
		if m.uncommitted == nil {
			m.uncommitted = make(map[uint64][]solana.PublicKey)
		}
		m.added[key] = slot
		m.bloomSet(key)
		m.uncommitted[slot] = append(m.uncommitted[slot], key)
	}
}

// dropFrom forgets keys first added by unwound slots >= from.
func (m *stakeIndexMembers) dropFrom(from uint64) {
	for key, slot := range m.added {
		if slot >= from {
			delete(m.added, key)
		}
	}
	for slot := range m.uncommitted {
		if slot >= from {
			delete(m.uncommitted, slot)
		}
	}
}

// digestThrough is the digest of the members as of slot through.
func (m *stakeIndexMembers) digestThrough(through uint64) stakeIndexDigest {
	d := m.digest
	for slot, keys := range m.uncommitted {
		if slot <= through {
			for _, key := range keys {
				d.add(key)
			}
		}
	}
	return d
}

// commitThrough folds the keys of slots <= through into digest.
func (m *stakeIndexMembers) commitThrough(through uint64) {
	m.digest = m.digestThrough(through)
	for slot := range m.uncommitted {
		if slot <= through {
			delete(m.uncommitted, slot)
		}
	}
}

// stakeTotalsTracker keeps the scan result of durable state current across
// folds. durable is the result at the last fold boundary (or startup);
// pending holds each replayed, unfolded slot's change. A fold applies the
// changes of the slots it commits; an unwind drops those of discarded slots.
// If a change cannot be computed, or a total would become impossible, the
// tracker stops for the rest of the run and later boundaries carry no totals:
// it never writes totals it cannot vouch for.
type stakeTotalsTracker struct {
	members *stakeIndexMembers
	durable map[solana.PublicKey]voteDelegation
	pending map[uint64]map[solana.PublicKey]voteDelegationChange
	broken  bool
}

func newStakeTotalsTracker(initial map[solana.PublicKey]voteDelegation, members *stakeIndexMembers) *stakeTotalsTracker {
	durable := make(map[solana.PublicKey]voteDelegation, len(initial))
	for vote, d := range initial {
		durable[vote] = d
	}
	return &stakeTotalsTracker{
		members: members,
		durable: durable,
		pending: make(map[uint64]map[solana.PublicKey]voteDelegationChange),
	}
}

// recordSlot computes and records a replayed slot's change. modified are the
// accounts the slot writes (as stored), enqueued the keys the slot added to
// the stake index, and readStored returns an account's stored record as of
// the slot's parent (nil when absent; an error when it cannot be read, which
// stops the tracker).
func (t *stakeTotalsTracker) recordSlot(slot uint64, slotCtx *sealevel.SlotCtx, modified []*accounts.Account, enqueued []solana.PublicKey, readStored func(solana.PublicKey) (*accounts.Account, error)) {
	if t == nil || t.broken {
		return
	}
	var addedNow map[solana.PublicKey]struct{}
	if len(enqueued) > 0 {
		addedNow = make(map[solana.PublicKey]struct{}, len(enqueued))
		for _, key := range enqueued {
			addedNow[key] = struct{}{}
		}
	}
	var change map[solana.PublicKey]voteDelegationChange
	add := func(vote solana.PublicKey, stake, accounts int64) {
		if change == nil {
			change = make(map[solana.PublicKey]voteDelegationChange)
		}
		c := change[vote]
		c.stake += stake
		c.accounts += accounts
		if c.stake == 0 && c.accounts == 0 {
			delete(change, vote)
		} else {
			change[vote] = c
		}
	}
	// Newest first, so a key listed twice counts once, with its final value
	// (the working set and the lattice hash keep the last write too).
	// Check index membership first via the Bloom filter + 16-bit prefix index
	// so non-stake accounts (99.5%+ of a mainnet slot) skip map allocation and
	// ParentAccts lookups altogether.
	var counted map[solana.PublicKey]struct{}
	for i := len(modified) - 1; i >= 0; i-- {
		acct := modified[i]
		if acct == nil {
			continue
		}
		key := acct.Key
		enqueuedNow := false
		if len(addedNow) > 0 {
			_, enqueuedNow = addedNow[key]
		}
		if !enqueuedNow && !t.members.mayContain(key) {
			continue
		}
		memberBefore := t.members.contains(key)
		if !memberBefore && !enqueuedNow {
			continue // never in the index: the scan never reads it
		}
		if counted == nil {
			counted = make(map[solana.PublicKey]struct{}, 8)
		}
		if _, dup := counted[key]; dup {
			continue
		}
		counted[key] = struct{}{}
		parent, parentErr := slotCtx.GetParentAccount(key)
		parentIsStored := parentErr == nil && parent != nil && parent.Lamports > 0
		if !mayDelegate(acct.Data) && parentIsStored && !mayDelegate(parent.Data) {
			continue
		}
		if memberBefore {
			if parentErr != nil {
				t.disable("slot %d: no parent image for stake index account %s", slot, key)
				return
			}
			old := parent
			if !parentIsStored {
				stored, err := readStored(key)
				if err != nil {
					t.disable("slot %d: reading stored stake index account %s: %v", slot, key, err)
					return
				}
				old = stored
			}
			if vote, stake, ok := scannedDelegation(old); ok {
				add(vote, -int64(stake), -1)
			}
		}
		if vote, stake, ok := scannedDelegation(acct); ok {
			add(vote, int64(stake), 1)
		}
	}
	for key := range addedNow {
		t.members.add(slot, key)
	}
	if len(change) > 0 {
		t.pending[slot] = change
	} else {
		delete(t.pending, slot)
	}
}

// encodedThrough is totalsThrough(through) encoded for a fold's resume
// context, bound to the stake index members as of through (nil when the
// totals are not tracked).
func (t *stakeTotalsTracker) encodedThrough(through uint64) (map[solana.PublicKey]voteDelegation, *state.DelegatedStakeTotals) {
	totals, ok := t.totalsThrough(through)
	if !ok {
		return nil, nil
	}
	return totals, encodeDelegatedStake(totals, t.members.digestThrough(through))
}

// totalsThrough returns the durable totals with the pending changes of every
// slot <= through applied, without changing the tracker.
func (t *stakeTotalsTracker) totalsThrough(through uint64) (map[solana.PublicKey]voteDelegation, bool) {
	if t == nil || t.broken {
		return nil, false
	}
	signed := make(map[solana.PublicKey]voteDelegationChange, len(t.durable))
	for vote, d := range t.durable {
		signed[vote] = voteDelegationChange{stake: int64(d.stake), accounts: int64(d.accounts)}
	}
	for slot, change := range t.pending {
		if slot > through {
			continue
		}
		for vote, c := range change {
			cur := signed[vote]
			cur.stake += c.stake
			cur.accounts += c.accounts
			signed[vote] = cur
		}
	}
	totals := make(map[solana.PublicKey]voteDelegation, len(signed))
	for vote, c := range signed {
		if c.stake < 0 || c.accounts < 0 || (c.accounts == 0 && c.stake != 0) {
			t.disable("vote account %s would hold %d stake from %d accounts through slot %d", vote, c.stake, c.accounts, through)
			return nil, false
		}
		if c.accounts > 0 {
			totals[vote] = voteDelegation{stake: uint64(c.stake), accounts: uint64(c.accounts)}
		}
	}
	return totals, true
}

// commitThrough makes totals (from totalsThrough(through)) the durable
// totals once the fold through that slot has committed.
func (t *stakeTotalsTracker) commitThrough(through uint64, totals map[solana.PublicKey]voteDelegation) {
	if t == nil || t.broken || totals == nil {
		return
	}
	t.durable = totals
	for slot := range t.pending {
		if slot <= through {
			delete(t.pending, slot)
		}
	}
	t.members.commitThrough(through)
}

// dropFrom discards unwound slots >= from: their changes and the index keys
// they added.
func (t *stakeTotalsTracker) dropFrom(from uint64) {
	if t == nil || t.broken {
		return
	}
	for slot := range t.pending {
		if slot >= from {
			delete(t.pending, slot)
		}
	}
	t.members.dropFrom(from)
}

func (t *stakeTotalsTracker) disable(format string, args ...any) {
	if t.broken {
		return
	}
	t.broken = true
	t.durable, t.pending, t.members = nil, nil, nil
	mlog.Log.Warnf("delegated stake totals: no longer tracked this run; fold boundaries from here on carry none: "+format, args...)
}

// encodeDelegatedStake converts totals, and the digest of the stake index key
// set they cover, to their resume-context encoding.
func encodeDelegatedStake(totals map[solana.PublicKey]voteDelegation, index stakeIndexDigest) *state.DelegatedStakeTotals {
	raw := make(map[[32]byte]state.VoteDelegation, len(totals))
	for vote, d := range totals {
		raw[[32]byte(vote)] = state.VoteDelegation{Stake: d.stake, Accounts: d.accounts}
	}
	encoded := state.EncodeDelegatedStake(raw)
	encoded.IndexKeys, encoded.IndexDigest = index.keys, index.hex()
	return encoded
}

// decodeDelegatedStake converts a resume context's totals back, with the
// digest of the stake index key set they cover. Totals without that binding
// are refused: nothing says which index they match.
func decodeDelegatedStake(encoded *state.DelegatedStakeTotals) (map[solana.PublicKey]voteDelegation, stakeIndexDigest, error) {
	raw, err := encoded.Decode()
	if err != nil {
		return nil, stakeIndexDigest{}, err
	}
	index, err := decodeStakeIndexDigest(encoded)
	if err != nil {
		return nil, stakeIndexDigest{}, err
	}
	totals := make(map[solana.PublicKey]voteDelegation, len(raw))
	for vote, d := range raw {
		totals[solana.PublicKey(vote)] = voteDelegation{stake: d.Stake, accounts: d.Accounts}
	}
	return totals, index, nil
}

func decodeStakeIndexDigest(encoded *state.DelegatedStakeTotals) (stakeIndexDigest, error) {
	if encoded.IndexDigest == "" {
		return stakeIndexDigest{}, errors.New("no stake index binding")
	}
	raw, err := hex.DecodeString(encoded.IndexDigest)
	if err != nil || len(raw) != 32 {
		return stakeIndexDigest{}, fmt.Errorf("bad stake index digest %q", encoded.IndexDigest)
	}
	d := stakeIndexDigest{keys: encoded.IndexKeys}
	for i := range d.sum {
		d.sum[i] = binary.LittleEndian.Uint64(raw[8*i:])
	}
	return d, nil
}

// delegationStakes is the per-vote-account stake the vote cache rebuild takes:
// every vote account with at least one delegation, zero stake included.
func delegationStakes(totals map[solana.PublicKey]voteDelegation) map[solana.PublicKey]uint64 {
	stakes := make(map[solana.PublicKey]uint64, len(totals))
	for vote, d := range totals {
		stakes[vote] = d.stake
	}
	return stakes
}

// diffDelegatedStake describes how two totals differ ("" when identical), for
// verification.
func diffDelegatedStake(tracked, scanned map[solana.PublicKey]voteDelegation) string {
	var diffs []string
	for vote, s := range scanned {
		if t, ok := tracked[vote]; !ok || t != s {
			diffs = append(diffs, fmt.Sprintf("%s scan=%d/%d tracked=%d/%d", vote, s.stake, s.accounts, t.stake, t.accounts))
		}
	}
	for vote, t := range tracked {
		if _, ok := scanned[vote]; !ok {
			diffs = append(diffs, fmt.Sprintf("%s scan=absent tracked=%d/%d", vote, t.stake, t.accounts))
		}
	}
	if len(diffs) == 0 {
		return ""
	}
	sort.Strings(diffs)
	if len(diffs) > 10 {
		diffs = append(diffs[:10], fmt.Sprintf("... %d more", len(diffs)-10))
	}
	return fmt.Sprintf("%d vote accounts differ (stake/accounts): %v", len(diffs), diffs)
}

// recordSlotChanges updates the tail's derived indexes before publication.
func recordSlotChanges(tail unrootedState, slotCtx *sealevel.SlotCtx, modified []*accounts.Account) {
	if t, ok := tail.(*unrootedTail); ok && t != nil {
		if t.accountIndex != nil && !slotCtx.PrivateReplay {
			t.accountIndex.Add(modified)
		}
		t.recordStakeChange(slotCtx, modified)
	}
}

// mayDelegate reports whether data could decode as a Stake-state delegation:
// StakeStateV2 decoding reads the status first, as a little-endian uint32, so
// a delegation's data always starts with StakeStateV2StatusStake. It is a
// necessary condition for scannedDelegation, used only to skip work.
func mayDelegate(data []byte) bool {
	return len(data) >= 4 && binary.LittleEndian.Uint32(data) == sealevel.StakeStateV2StatusStake
}
