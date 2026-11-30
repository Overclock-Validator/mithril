package replay

import (
	"crypto/sha256"
	"encoding/binary"
	"sync"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/bankhash"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

type testParentReader struct {
	ws *accounts.WorkingSet
}

func (r *testParentReader) GetAccount(slot uint64, pubkey solana.PublicKey) (*accounts.Account, error) {
	acct, ok := r.ws.Lookup([32]byte(pubkey))
	if !ok {
		return nil, accountsdb.ErrNoAccount
	}
	return acct.Clone(), nil
}

func (r *testParentReader) GetAccountShared(slot uint64, pubkey solana.PublicKey) (*accounts.Account, error) {
	acct, ok := r.ws.Lookup([32]byte(pubkey))
	if !ok {
		return nil, accountsdb.ErrNoAccount
	}
	return acct, nil
}

func TestVoteFusedLtHashTwoSlotWeakPointerCacheAndParity(t *testing.T) {
	// Build 16 realistic VoteState4 accounts in a WorkingSet, run 2 consecutive
	// slots of vote rewards with fused LtHash (slot 1 populates cache, slot 2
	// hits weak.Pointer cache via WorkingSet!), and assert bit-for-bit BankHash
	// parity with full uncached CalculateBankHash.
	makeKey := func(i int) solana.PublicKey {
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(i+100))
		h := sha256.Sum256(buf[:])
		return solana.PublicKeyFromBytes(h[:])
	}

	buildVoteData := func(node solana.PublicKey) []byte {
		v := combinedVoteFixture(16)
		v.V4.NodePubkey = node
		v.V4.AuthorizedWithdrawer = node
		data, err := sealevel.MarshalVersionedVoteState(v)
		require.NoError(t, err)
		padded := make([]byte, 3762)
		copy(padded, data)
		return padded
	}

	const nVotes = 16
	wsFused := accounts.NewWorkingSet()
	wsRef := accounts.NewWorkingSet()
	voteKeys := make([]solana.PublicKey, nVotes)
	rewardSet := make(map[solana.PublicKey]struct{}, nVotes)
	finalSet := make(map[solana.PublicKey]struct{}, nVotes)
	stakes := make(map[solana.PublicKey]uint64, nVotes)
	initDeltaFused := make([]*accounts.Account, nVotes)
	initDeltaRef := make([]*accounts.Account, nVotes)
	for i := 0; i < nVotes; i++ {
		k := makeKey(i)
		voteKeys[i] = k
		rewardSet[k] = struct{}{}
		finalSet[k] = struct{}{}
		stakes[k] = 1_000_000_000_000
		data := buildVoteData(makeKey(1000 + i))
		initDeltaFused[i] = &accounts.Account{Key: k, Lamports: 50_000_000, Owner: addresses.VoteProgramAddr, Data: data}
		initDeltaRef[i] = initDeltaFused[i].Clone()
	}
	wsFused.Add(1, initDeltaFused)
	wsRef.Add(1, initDeltaRef)

	f := features.NewFeaturesDefault()
	f.EnableFeature(features.AccountsLtHash, 0)
	f.EnableFeature(features.RemoveAccountsDeltaHash, 0)

	runSlot := func(ws *accounts.WorkingSet, slot uint64, lt *lthash.LtHash, fused bool) []byte {
		prevMode := voteFusedLtHashMode
		if fused {
			voteFusedLtHashMode = voteLtHashModeVerify
		} else {
			voteFusedLtHashMode = voteLtHashModeOff
		}
		defer func() { voteFusedLtHashMode = prevMode }()

		parent := accounts.NewMemAccounts()
		ov := accounts.NewOverlayAccounts(parent)
		slotCtx := &sealevel.SlotCtx{
			Slot:          slot,
			Accounts:      ov,
			ParentAccts:   parent,
			UnrootedRead:  &testParentReader{ws: ws},
			AcctMapsMu:    &sync.Mutex{},
			ModifiedAccts: make(map[solana.PublicKey]bool),
			WritableAccts: make(map[solana.PublicKey]bool),
			Features:      f,
			AcctsLtHash:   lt,
			Replay:        true,
		}
		versions := make(votePublicationVersions)
		_, updated, _, err := applyVoteAccountUpdates(slotCtx, &voteAccountUpdate{
			versions:              &versions,
			slot:                  slot,
			rewardValidators:      rewardSet,
			finalSigners:          finalSet,
			rewardSlot:            slot - 1,
			rewardSlotTimestampNs: int64(slot * 400_000_000),
			finalSlot:             slot - 2,
			finalSlotTimestampNs:  int64((slot - 1) * 400_000_000),
			currentEpoch:          100,
			migrationEpoch:        99,
			inflation:             EpochInflationState{MaxPossibleValidatorReward: 1_000_000, SlotsPerEpoch: 100, Epoch: 100},
			totalStake:            uint64(nVotes) * 1_000_000_000_000,
			stakes:                stakes,
			leaderVote:            voteKeys[0], // exercises leader exclusion
		})
		require.NoError(t, err)
		require.Equal(t, nVotes, updated)
		if fused {
			require.Equal(t, nVotes-1, len(slotCtx.PrehashedSkip))
		}
		modified := appendModifiedAccountCopiesWithVotes(nil, slotCtx, versions)
		bh := bankhash.CalculateBankHash(slotCtx, nil, modified, [32]byte{byte(slot)}, 10, [32]byte{byte(slot + 1)})
		slotCtx.PrehashedLtDeltas = nil
		slotCtx.PrehashedBaseDelta = nil
		slotCtx.PrehashedSkip = nil
		slotCtx.PrehashedVotePublished = nil
		ws.Add(slot, modified)
		return bh
	}

	hitsBefore := voteLtCache.hits.Load()
	ltFused := &lthash.LtHash{}
	ltRef := &lthash.LtHash{}

	bhFused1 := runSlot(wsFused, 10, ltFused, true)
	bhRef1 := runSlot(wsRef, 10, ltRef, false)
	require.Equal(t, bhRef1, bhFused1)
	require.True(t, ltRef.Equals(ltFused))

	bhFused2 := runSlot(wsFused, 11, ltFused, true)
	bhRef2 := runSlot(wsRef, 11, ltRef, false)
	require.Equal(t, bhRef2, bhFused2)
	require.True(t, ltRef.Equals(ltFused))

	// Slot 11 must have hit the weak.Pointer cache for all nVotes-1 non-leader vote accounts!
	require.GreaterOrEqual(t, voteLtCache.hits.Load()-hitsBefore, uint64(nVotes-1))
	require.Zero(t, voteLtCache.mismatches.Load())
}
