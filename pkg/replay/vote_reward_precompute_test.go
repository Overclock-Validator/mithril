package replay

import (
	"crypto/sha256"
	"encoding/binary"
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/bankhash"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestTryApplyPrecomputedVoteAccountUpdatesParityAndDirtyFallback(t *testing.T) {
	makeKey := func(i int) solana.PublicKey {
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(i+500))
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

	const nVotes = 12
	voteKeys := make([]solana.PublicKey, nVotes)
	rewardSet := make(map[solana.PublicKey]struct{}, nVotes)
	finalSet := make(map[solana.PublicKey]struct{}, nVotes)
	stakes := make(map[solana.PublicKey]uint64, nVotes)
	initAccts := make([]*accounts.Account, nVotes)
	for i := 0; i < nVotes; i++ {
		k := makeKey(i)
		voteKeys[i] = k
		rewardSet[k] = struct{}{}
		finalSet[k] = struct{}{}
		stakes[k] = 1_000_000_000_000
		initAccts[i] = &accounts.Account{
			Key:      k,
			Lamports: 50_000_000 + uint64(i*1000),
			Owner:    addresses.VoteProgramAddr,
			Data:     buildVoteData(makeKey(2000 + i)),
		}
	}

	f := features.NewFeaturesDefault()
	f.EnableFeature(features.AccountsLtHash, 0)
	f.EnableFeature(features.RemoveAccountsDeltaHash, 0)

	runCase := func(t *testing.T, touchDirtyVote bool) {
		wsPre := accounts.NewWorkingSet()
		wsRef := accounts.NewWorkingSet()
		deltaPre := make([]*accounts.Account, nVotes)
		deltaRef := make([]*accounts.Account, nVotes)
		for i := range initAccts {
			deltaPre[i] = initAccts[i].Clone()
			deltaRef[i] = initAccts[i].Clone()
		}
		tailPre := &unrootedTail{overlay: wsPre, bankhashes: make(map[uint64][32]byte)}
		tailRef := &unrootedTail{overlay: wsRef, bankhashes: make(map[uint64][32]byte)}
		tailPre.Add(19, deltaPre, make([]byte, 32))
		tailRef.Add(19, deltaRef, make([]byte, 32))

		infl := EpochInflationState{MaxPossibleValidatorReward: 1_000_000, SlotsPerEpoch: 100, Epoch: 100}
		totalStake := uint64(nVotes) * 1_000_000_000_000
		leaderVote := voteKeys[0]

		// Build a precomputed job matching slot 20 on tailPre.
		_, tailVer := tailPre.StateVersion()
		items := make([]precomputedVoteItem, 0, nVotes-1)
		var baseDelta lthash.LtHash
		var preLeaderAccum uint64
		var hasher lthash.AccountHasher
		for i := 1; i < nVotes; i++ {
			pk := voteKeys[i]
			shared, err := tailPre.GetAccountShared(20, pk)
			require.NoError(t, err)
			acct := shared.Clone()
			parentHeader := *shared
			var itemLeader uint64
			applied, err := applyVoteRewardAndFinalCertToAccount(
				acct, 19, 19*400_000_000, 18, 18*400_000_000,
				100, 99, infl, totalStake, stakes[pk], &itemLeader,
			)
			require.NoError(t, err)
			require.True(t, applied)
			acct.Data = acct.Data[:len(acct.Data):len(acct.Data)]
			pubHeader := *acct
			pub := &pubHeader
			var oldH, newH lthash.LtHash
			hasher.HashInto(&oldH, shared)
			hasher.HashInto(&newH, pub)
			baseDelta.Add(&newH)
			baseDelta.Sub(&oldH)
			preLeaderAccum += itemLeader
			items = append(items, precomputedVoteItem{
				key:          pk,
				acct:         acct,
				published:    pub,
				parent:       &parentHeader,
				leaderReward: itemLeader,
				written:      true,
				hasLtDelta:   true,
			})
		}
		job := &voteRewardPrecomputeJob{
			slot:                  20,
			parentSlot:            19,
			tailVersion:           tailVer,
			skipRaw:               []byte{1},
			notarRaw:              []byte{2},
			finalCertRaw:          []byte{3},
			currentEpoch:          100,
			migrationEpoch:        99,
			inflation:             infl,
			totalStake:            totalStake,
			rewardSlot:            19,
			rewardSlotTimestampNs: 19 * 400_000_000,
			finalSlot:             18,
			finalSlotTimestampNs:  18 * 400_000_000,
			leaderVote:            leaderVote,
			rewardValidatorCount:  len(rewardSet),
			finalSignerCount:      len(finalSet),
			leaderInUnion:         true,
			done:                  make(chan struct{}),
			ok:                    true,
			items:                 items,
			leaderRewardAccum:     preLeaderAccum,
			baseLtDelta:           baseDelta,
			hasBaseLtDelta:        true,
		}
		close(job.done)

		execSlot := func(tail *unrootedTail, preJob *voteRewardPrecomputeJob) (uint64, []byte, *lthash.LtHash) {
			parent := accounts.NewMemAccounts()
			ov := accounts.NewOverlayAccounts(parent)
			lt := &lthash.LtHash{}
			slotCtx := &sealevel.SlotCtx{
				Slot:          20,
				Accounts:      ov,
				ParentAccts:   parent,
				UnrootedRead:  tail,
				AcctMapsMu:    &sync.Mutex{},
				ModifiedAccts: make(map[solana.PublicKey]bool),
				WritableAccts: make(map[solana.PublicKey]bool),
				Features:      f,
				AcctsLtHash:   lt,
				Replay:        true,
			}
			if touchDirtyVote {
				// Simulate a same-slot VoteWithdraw touching voteKeys[3].
				dirtyKey := voteKeys[3]
				orig, err := tail.GetAccount(20, dirtyKey)
				require.NoError(t, err)
				pk := [32]byte(dirtyKey)
				_ = parent.SetAccount(&pk, orig.Clone())
				mut := orig.Clone()
				mut.Lamports -= 500
				_ = ov.SetAccount(&pk, mut)
				slotCtx.ModifiedAccts[dirtyKey] = true
			}
			if preJob != nil {
				preJob.buildFastInstallTables()
			}
			tail.votePrecompute = &voteRewardPrecomputeState{pending: preJob}
			var versions votePublicationVersions
			lr, cnt, leaderHit, err := applyVoteAccountUpdates(slotCtx, &voteAccountUpdate{
				versions:              &versions,
				slot:                  20,
				skipRaw:               []byte{1},
				notarRaw:              []byte{2},
				finalCertRaw:          []byte{3},
				rewardValidators:      rewardSet,
				finalSigners:          finalSet,
				rewardSlot:            19,
				rewardSlotTimestampNs: 19 * 400_000_000,
				finalSlot:             18,
				finalSlotTimestampNs:  18 * 400_000_000,
				currentEpoch:          100,
				migrationEpoch:        99,
				inflation:             infl,
				totalStake:            totalStake,
				stakes:                stakes,
				leaderVote:            leaderVote,
			})
			require.NoError(t, err)
			require.Equal(t, nVotes, cnt)
			require.True(t, leaderHit)
			modified := appendModifiedAccountCopiesWithVotes(nil, slotCtx, versions)
			bh := bankhash.CalculateBankHash(slotCtx, nil, modified, [32]byte{7}, 42, [32]byte{8})
			slotCtx.PrehashedLtDeltas = nil
			slotCtx.PrehashedBaseDelta = nil
			slotCtx.PrehashedSkip = nil
			slotCtx.PrehashedVotePublished = nil
			return lr, bh, lt
		}

		lrPre, bhPre, ltPre := execSlot(tailPre, job)
		lrRef, bhRef, ltRef := execSlot(tailRef, nil)
		require.Equal(t, lrRef, lrPre)
		require.Equal(t, bhRef, bhPre)
		require.True(t, ltRef.Equals(ltPre))
	}

	t.Run("all_clean", func(t *testing.T) { runCase(t, false) })
	t.Run("same_slot_tx_dirty_vote", func(t *testing.T) { runCase(t, true) })
}

func TestVotePrecomputeBoundsWorkAfterTakeAndClose(t *testing.T) {
	enabled := voteRewardPrecomputeEnabled
	voteRewardPrecomputeEnabled = true
	defer func() { voteRewardPrecomputeEnabled = enabled }()
	prev := cachedAlpenglowMigrationEpoch.Swap(1)
	defer cachedAlpenglowMigrationEpoch.Store(prev)

	done := make(chan struct{})
	job := &voteRewardPrecomputeJob{slot: 11, done: done}
	state := &voteRewardPrecomputeState{pending: job, active: done}
	tail := &unrootedTail{tipSlot: 10, votePrecompute: state}
	other := &voteRewardPrecomputeState{}
	require.Nil(t, other.take(11))
	require.Same(t, job, state.take(11))
	offer := func() {
		offerVoteRewardPrecomputeFromFooter(11, 10, 1, 1, []byte{1}, nil, nil, tail, &sealevel.SysvarEpochSchedule{})
	}
	offer()
	require.Nil(t, state.take(11))
	closed := make(chan struct{})
	go func() {
		state.close()
		close(closed)
	}()
	require.Eventually(t, func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.closed
	}, time.Second, time.Millisecond)
	select {
	case <-closed:
		t.Fatal("shutdown returned before vote precompute finished")
	default:
	}
	close(done)
	<-closed
	offer()
	require.Nil(t, state.take(11))
}

func TestVotePrecomputeMigrationEpochInputs(t *testing.T) {
	enabled := voteRewardPrecomputeEnabled
	voteRewardPrecomputeEnabled = true
	defer func() { voteRewardPrecomputeEnabled = enabled }()
	prev := cachedAlpenglowMigrationEpoch.Load()
	defer cachedAlpenglowMigrationEpoch.Store(prev)
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 432000, LeaderScheduleSlotOffset: 432000}
	for _, tc := range []struct {
		name        string
		cached      uint64
		skip, notar []byte
		wantJob     bool
		wantEpoch   uint64
	}{
		{"final only before cache is warm", 0, nil, nil, true, 0},
		{"final only after migration", 8, nil, nil, true, 0},
		{"reward before cache is warm", 0, []byte{1}, nil, false, 0},
		{"skip reward after migration", 8, []byte{1}, nil, true, 7},
		{"notar reward after migration", 8, nil, []byte{1}, true, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cachedAlpenglowMigrationEpoch.Store(tc.cached)
			state := &voteRewardPrecomputeState{}
			tail := &unrootedTail{tipSlot: 10, votePrecompute: state}
			defer state.close()
			offerVoteRewardPrecomputeFromFooter(11, 10, 1, 1, tc.skip, tc.notar, []byte{1}, tail, schedule)
			job := state.take(11)
			if !tc.wantJob {
				require.Nil(t, job)
				return
			}
			require.NotNil(t, job)
			require.Equal(t, tc.wantEpoch, job.migrationEpoch)
		})
	}
}
