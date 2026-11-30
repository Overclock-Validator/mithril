package replay

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestStakeIndexMembersPrefixAndBloomParity(t *testing.T) {
	const n = 20000
	entries := make([]accountsdb.StakeIndexEntry, 0, n+4)
	inSet := make(map[solana.PublicKey]bool, n+4)

	// Include extreme prefix boundary keys 0x0000 and 0xFFFF.
	edgeKeys := []solana.PublicKey{
		{},
		{0x00, 0x00, 0xff},
		{0xff, 0xff, 0x00},
		{0xff, 0xff, 0xff, 0xff},
	}
	for _, k := range edgeKeys {
		entries = append(entries, accountsdb.StakeIndexEntry{Pubkey: k})
		inSet[k] = true
	}
	for i := 0; i < n; i++ {
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(i+1))
		h := sha256.Sum256(buf[:])
		k := solana.PublicKeyFromBytes(h[:])
		entries = append(entries, accountsdb.StakeIndexEntry{Pubkey: k})
		inSet[k] = true
	}

	m := newStakeIndexMembers(entries)

	// Every inserted key must pass both mayContain and contains.
	for k := range inSet {
		require.True(t, m.mayContain(k), "bloom false negative for %s", k)
		require.True(t, m.contains(k), "contains miss for %s", k)
	}

	// Non-members must never pass contains, and Bloom FP rate should be low.
	fp := 0
	const probes = 20000
	for i := 0; i < probes; i++ {
		var buf [16]byte
		binary.LittleEndian.PutUint64(buf[:8], uint64(i+1))
		binary.LittleEndian.PutUint64(buf[8:], 0xdeadbeef)
		h := sha256.Sum256(buf[:])
		k := solana.PublicKeyFromBytes(h[:])
		if inSet[k] {
			continue
		}
		if m.mayContain(k) {
			fp++
		}
		require.False(t, m.contains(k), "false positive in contains for %s", k)
	}
	require.Less(t, fp, probes/10, "unexpectedly high bloom FP count: %d/%d", fp, probes)

	// Dynamically added keys must pass mayContain and contains, and disappear on dropFrom.
	var dynBuf [8]byte
	binary.LittleEndian.PutUint64(dynBuf[:], 999999999)
	dynHash := sha256.Sum256(dynBuf[:])
	dynKey := solana.PublicKeyFromBytes(dynHash[:])
	require.False(t, m.contains(dynKey))
	m.add(500, dynKey)
	require.True(t, m.mayContain(dynKey))
	require.True(t, m.contains(dynKey))
	m.dropFrom(500)
	require.False(t, m.contains(dynKey))
}

func BenchmarkStakeTotalsRecordSlotMainnetScale(b *testing.B) {
	// Mainnet stake_pubkeys.idx has ~3.5M entries (~112 MiB).
	const stakeCount = 3_500_000
	const modifiedCount = 1472
	entries := make([]accountsdb.StakeIndexEntry, stakeCount)
	for i := range entries {
		var k solana.PublicKey
		x := uint64(i+1) * 0x9e3779b97f4a7c15
		y := (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
		z := (y ^ (y >> 27)) * 0x94d049bb133111eb
		binary.LittleEndian.PutUint64(k[0:8], x)
		binary.LittleEndian.PutUint64(k[8:16], y)
		binary.LittleEndian.PutUint64(k[16:24], z)
		binary.LittleEndian.PutUint64(k[24:32], x^z)
		entries[i] = accountsdb.StakeIndexEntry{Pubkey: k}
	}
	members := newStakeIndexMembers(entries)
	tracker := newStakeTotalsTracker(nil, members)

	parentAccts := accounts.NewMemAccounts()
	modified := make([]*accounts.Account, modifiedCount)
	voteData := make([]byte, 3762)
	binary.LittleEndian.PutUint32(voteData[0:4], sealevel.StakeStateV2StatusStake) // simulates VoteStateV3 prefix collision
	for i := range modified {
		var k solana.PublicKey
		x := uint64(i+10_000_000) * 0x517cc1b727220a95
		y := (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
		binary.LittleEndian.PutUint64(k[0:8], x)
		binary.LittleEndian.PutUint64(k[8:16], y)
		binary.LittleEndian.PutUint64(k[16:24], x^y)
		data := voteData
		if i >= 652 {
			data = make([]byte, 165)
		}
		acct := &accounts.Account{Key: k, Lamports: 1_000_000, Data: data}
		modified[i] = acct
		parentLamp := uint64(1_000_000)
		if i < 32 {
			parentLamp = 0 // newly created account
		}
		pk := [32]byte(k)
		_ = parentAccts.SetAccount(&pk, &accounts.Account{Key: k, Lamports: parentLamp, Data: data})
	}
	slotCtx := &sealevel.SlotCtx{Slot: 1000, ParentAccts: parentAccts}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tracker.recordSlot(uint64(1000+i), slotCtx, modified, nil, func(solana.PublicKey) (*accounts.Account, error) {
			return nil, nil
		})
	}
}
