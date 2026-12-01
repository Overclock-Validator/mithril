package replay

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand"
	"testing"
)

// The in-place update accepts or declines any vote account data, however
// damaged, with the result of decoding and encoding it: the same bytes, the
// same leader reward and the same success.
func TestVoteRewardFastMatchesSlowOnDamagedData(t *testing.T) {
	previous := voteRewardFastPatchEnabled
	defer func() { voteRewardFastPatchEnabled = previous }()
	rng := rand.New(rand.NewSource(371))
	interesting := []uint64{0, 1, 2, 16, 17, 31, 64, 65, math.MaxUint64, 1 << 63, 1100, 1099, 475_000_000}
	taken := 0
	for trial := 0; trial < 60_000; trial++ {
		base := makeTestVoteV4Account(t, trial%2 == 0, 1+rng.Intn(4), 1+rng.Intn(64), 1100, 475_000_000+uint64(rng.Intn(40)), 475_000_000+uint64(rng.Intn(40)), 1_795_000_000)
		if rng.Intn(4) == 0 { // an account with no room to spare, or too little
			base.Data = base.Data[:rng.Intn(len(base.Data)+1)]
		}
		for n := rng.Intn(4); n > 0 && len(base.Data) > 8; n-- {
			at := rng.Intn(min(len(base.Data), 2200) - 7)
			if rng.Intn(2) == 0 {
				base.Data[at] = byte(rng.Intn(4))
			} else {
				binary.LittleEndian.PutUint64(base.Data[at:], interesting[rng.Intn(len(interesting))])
			}
		}
		current, migration := uint64(1100), uint64(1000)
		if rng.Intn(5) == 0 {
			current = 1101
		}
		if rng.Intn(8) == 0 {
			migration = current
		}
		infl := EpochInflationState{MaxPossibleValidatorReward: 1_000_000_000_000, SlotsPerEpoch: 432000, Epoch: current}
		stake := uint64(rng.Intn(3)) * 1_000_000_000_000
		reward, final := 475_000_000+uint64(rng.Intn(60)), 475_000_000+uint64(rng.Intn(60))
		ts := int64(1_795_000_000+rng.Intn(5)-2) * 1_000_000_000

		run := func(fast bool, mode int) (data []byte, leader uint64, ok bool) {
			voteRewardFastPatchEnabled = fast
			acct := base.Clone()
			defer func() {
				if recover() != nil { // the decoder refuses some counts by panicking
					data, leader, ok = base.Data, 0, false
				}
			}()
			var err error
			applied := true
			switch mode {
			case 0:
				applied, err = applyVoteRewardToAccount(acct, reward, ts, current, migration, infl, 400_000_000_000_000, stake, &leader)
			case 1:
				applied, err = applyVoteRewardAndFinalCertToAccount(acct, reward, ts, final, ts, current, migration, infl, 400_000_000_000_000, stake, &leader)
			default:
				err = applyFinalCertToAccount(acct, final, ts)
			}
			return acct.Data, leader, applied && err == nil
		}
		if _, ok := parseVoteStateV4FastLayout(base.Data); !ok {
			continue // both ways decode
		}
		taken++
		for mode := 0; mode < 3; mode++ {
			fastData, fastLeader, fastOK := run(true, mode)
			slowData, slowLeader, slowOK := run(false, mode)
			if fastOK != slowOK || fastLeader != slowLeader || !bytes.Equal(fastData, slowData) {
				t.Fatalf("trial %d mode %d: ok %t/%t, leader %d/%d, same bytes %t", trial, mode, fastOK, slowOK, fastLeader, slowLeader, bytes.Equal(fastData, slowData))
			}
		}
	}
	if taken < 10_000 {
		t.Fatalf("only %d of the cases took the in-place update", taken)
	}
}
