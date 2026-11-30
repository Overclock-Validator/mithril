package replay

import (
	"encoding/binary"
	"math"
	"math/bits"
	"os"

	"github.com/Overclock-Validator/mithril/pkg/sealevel"
)

// MITHRIL_VOTE_REWARD_FAST_PATCH=0 disables the in-place VoteState4 binary
// fast path (falling back to full bincode decode + re-encode for A/B testing).
var voteRewardFastPatchEnabled = os.Getenv("MITHRIL_VOTE_REWARD_FAST_PATCH") != "0"

// voteStateV4Layout locates the mutable fields inside a bincode-encoded
// VersionedVoteState::V4 byte buffer when the fast-path preconditions hold:
//   - version tag == VoteStateVersionV4 (3)
//   - Votes.Len() == 1 (standard Alpenglow single-vote layout)
//   - RootSlot is Some (1)
//   - AuthorizedVoters has <= 16 entries in strictly increasing epoch order
//   - EpochCredits is non-empty and within bounds
//   - LastTimestamp fits within data
//
// Any account not matching these preconditions returns ok=false and uses the
// full bincode decode + WriteVersionedVoteStateInPlace fallback.
type voteStateV4Layout struct {
	voteOff     int // start of single LandedVote (1B latency + 8B slot + 4B conf)
	rootSlotOff int // 8B uint64 LE root slot
	lastEcOff   int // start of last EpochCredits (8B epoch + 8B credits + 8B prev)
	tsOff       int // start of LastTimestamp (8B slot + 8B timestamp)
	endOff      int // exact end of serialized VoteStateVersions (tsOff + 16)
}

func parseVoteStateV4FastLayout(data []byte) (voteStateV4Layout, bool) {
	// Fixed header before BlsPubkeyCompressed option:
	// 4B version + 4*32B pubkeys + 2B infl bps + 2B block rev bps + 8B pending = 144B.
	if len(data) < 145 {
		return voteStateV4Layout{}, false
	}
	if binary.LittleEndian.Uint32(data[0:4]) != sealevel.VoteStateVersionV4 {
		return voteStateV4Layout{}, false
	}
	off := 144
	switch data[off] {
	case 0:
		off++
	case 1:
		off += 1 + 48
	default:
		return voteStateV4Layout{}, false
	}
	// Votes: 8B len + len * 13B (1B latency + 8B slot + 4B conf).
	if off+8+13+9 > len(data) {
		return voteStateV4Layout{}, false
	}
	if binary.LittleEndian.Uint64(data[off:off+8]) != 1 {
		return voteStateV4Layout{}, false
	}
	voteOff := off + 8
	off = voteOff + 13

	// RootSlot: Option<u64>, require Some(1) so writing root never shifts tail.
	if data[off] != 1 {
		return voteStateV4Layout{}, false
	}
	rootSlotOff := off + 1
	off = rootSlotOff + 8

	// AuthorizedVoters: 8B count + count * (8B epoch + 32B pubkey).
	// Verify strictly increasing epochs so skipping B-tree re-serialization is
	// guaranteed bit-for-bit identical.
	if off+8 > len(data) {
		return voteStateV4Layout{}, false
	}
	avLen := binary.LittleEndian.Uint64(data[off : off+8])
	if avLen > 16 {
		return voteStateV4Layout{}, false
	}
	off += 8
	avBytes := int(avLen) * 40
	if off+avBytes+8 > len(data) {
		return voteStateV4Layout{}, false
	}
	var prevEpoch uint64
	for i := uint64(0); i < avLen; i++ {
		ep := binary.LittleEndian.Uint64(data[off+int(i)*40 : off+int(i)*40+8])
		if i > 0 && ep <= prevEpoch {
			return voteStateV4Layout{}, false
		}
		prevEpoch = ep
	}
	off += avBytes

	// EpochCredits: 8B count + count * 24B (epoch, credits, prev_credits).
	ecLen := binary.LittleEndian.Uint64(data[off : off+8])
	if ecLen == 0 || ecLen > 64 {
		return voteStateV4Layout{}, false
	}
	off += 8
	ecBytes := int(ecLen) * 24
	if off+ecBytes+16 > len(data) {
		return voteStateV4Layout{}, false
	}
	lastEcOff := off + int(ecLen-1)*24
	tsOff := off + ecBytes
	endOff := tsOff + 16
	return voteStateV4Layout{
		voteOff:     voteOff,
		rootSlotOff: rootSlotOff,
		lastEcOff:   lastEcOff,
		tsOff:       tsOff,
		endOff:      endOff,
	}, true
}

func patchVotesAndTimestampV4(data []byte, lay voteStateV4Layout, slot uint64, slotTimestampNs int64) {
	latest := slot
	if prevVote := binary.LittleEndian.Uint64(data[lay.voteOff+1 : lay.voteOff+9]); prevVote > latest {
		latest = prevVote
	}
	if rootSlot := binary.LittleEndian.Uint64(data[lay.rootSlotOff : lay.rootSlotOff+8]); rootSlot > latest {
		latest = rootSlot
	}
	data[lay.voteOff] = 0
	binary.LittleEndian.PutUint64(data[lay.voteOff+1:lay.voteOff+9], latest)
	binary.LittleEndian.PutUint32(data[lay.voteOff+9:lay.voteOff+13], 1)

	timestamp := slotTimestampNs / 1_000_000_000
	curTs := int64(binary.LittleEndian.Uint64(data[lay.tsOff+8 : lay.tsOff+16]))
	if timestamp > curTs {
		binary.LittleEndian.PutUint64(data[lay.tsOff:lay.tsOff+8], slot)
		binary.LittleEndian.PutUint64(data[lay.tsOff+8:lay.tsOff+16], uint64(timestamp))
	}
}

func patchEpochCreditsSameEpochV4(data []byte, lay voteStateV4Layout, currentEpoch, migrationEpoch, newCredits uint64) bool {
	if newCredits == 0 {
		return true
	}
	if currentEpoch == migrationEpoch {
		return false
	}
	ep := binary.LittleEndian.Uint64(data[lay.lastEcOff : lay.lastEcOff+8])
	if ep != currentEpoch || ep == math.MaxUint64 {
		return false
	}
	credits := binary.LittleEndian.Uint64(data[lay.lastEcOff+8 : lay.lastEcOff+16])
	binary.LittleEndian.PutUint64(data[lay.lastEcOff+8:lay.lastEcOff+16], credits+newCredits)
	return true
}

func tryApplyVoteRewardFast(
	data []byte,
	rewardSlot uint64, rewardSlotTimestampNs int64,
	currentEpoch, migrationEpoch uint64,
	inflation EpochInflationState,
	totalStake, validatorStake uint64,
	leaderRewardAccum *uint64,
) bool {
	if !voteRewardFastPatchEnabled {
		return false
	}
	lay, ok := parseVoteStateV4FastLayout(data)
	if !ok {
		return false
	}
	validatorReward, leaderReward := calculateAlpenglowRewardFast(inflation, totalStake, validatorStake)
	// Check credit fast-path preconditions BEFORE mutating anything.
	if validatorReward > 0 {
		if currentEpoch == migrationEpoch {
			return false
		}
		ep := binary.LittleEndian.Uint64(data[lay.lastEcOff : lay.lastEcOff+8])
		if ep != currentEpoch || ep == math.MaxUint64 {
			return false
		}
	}
	patchVotesAndTimestampV4(data, lay, rewardSlot, rewardSlotTimestampNs)
	*leaderRewardAccum += leaderReward
	if validatorReward > 0 {
		credits := binary.LittleEndian.Uint64(data[lay.lastEcOff+8 : lay.lastEcOff+16])
		binary.LittleEndian.PutUint64(data[lay.lastEcOff+8:lay.lastEcOff+16], credits+validatorReward)
	}
	clear(data[lay.endOff:])
	return true
}

func tryApplyVoteRewardAndFinalCertFast(
	data []byte,
	rewardSlot uint64, rewardSlotTimestampNs int64,
	finalSlot uint64, finalSlotTimestampNs int64,
	currentEpoch, migrationEpoch uint64,
	inflation EpochInflationState,
	totalStake, validatorStake uint64,
	leaderRewardAccum *uint64,
) bool {
	if !voteRewardFastPatchEnabled {
		return false
	}
	lay, ok := parseVoteStateV4FastLayout(data)
	if !ok {
		return false
	}
	validatorReward, leaderReward := calculateAlpenglowRewardFast(inflation, totalStake, validatorStake)
	if validatorReward > 0 {
		if currentEpoch == migrationEpoch {
			return false
		}
		ep := binary.LittleEndian.Uint64(data[lay.lastEcOff : lay.lastEcOff+8])
		if ep != currentEpoch || ep == math.MaxUint64 {
			return false
		}
	}
	// Apply in exact reward-then-finalization order.
	patchVotesAndTimestampV4(data, lay, rewardSlot, rewardSlotTimestampNs)
	*leaderRewardAccum += leaderReward
	if validatorReward > 0 {
		credits := binary.LittleEndian.Uint64(data[lay.lastEcOff+8 : lay.lastEcOff+16])
		binary.LittleEndian.PutUint64(data[lay.lastEcOff+8:lay.lastEcOff+16], credits+validatorReward)
	}
	if curRoot := binary.LittleEndian.Uint64(data[lay.rootSlotOff : lay.rootSlotOff+8]); finalSlot > curRoot {
		binary.LittleEndian.PutUint64(data[lay.rootSlotOff:lay.rootSlotOff+8], finalSlot)
	}
	patchVotesAndTimestampV4(data, lay, finalSlot, finalSlotTimestampNs)
	clear(data[lay.endOff:])
	return true
}

func tryApplyFinalCertFast(data []byte, finalSlot uint64, finalSlotTimestampNs int64) bool {
	if !voteRewardFastPatchEnabled {
		return false
	}
	lay, ok := parseVoteStateV4FastLayout(data)
	if !ok {
		return false
	}
	if curRoot := binary.LittleEndian.Uint64(data[lay.rootSlotOff : lay.rootSlotOff+8]); finalSlot > curRoot {
		binary.LittleEndian.PutUint64(data[lay.rootSlotOff:lay.rootSlotOff+8], finalSlot)
	}
	patchVotesAndTimestampV4(data, lay, finalSlot, finalSlotTimestampNs)
	clear(data[lay.endOff:])
	return true
}

// div128By128ToUint64 returns floor((nHi<<64 | nLo) / (dHi<<64 | dLo)) truncated
// to uint64 (matching big.Int.Div(...).Uint64()). Caller ensures (dHi|dLo) != 0.
func div128By128ToUint64(nHi, nLo, dHi, dLo uint64) uint64 {
	if dHi == 0 {
		if nHi < dLo {
			q, _ := bits.Div64(nHi, nLo, dLo)
			return q
		}
		_, r := bits.Div64(0, nHi, dLo)
		qLo, _ := bits.Div64(r, nLo, dLo)
		return qLo
	}
	// Since d >= 2^64, quotient fits in 64 bits (<= 2^64 - 1).
	if nHi < dHi || (nHi == dHi && nLo < dLo) {
		return 0
	}
	// Normalize so top bit of dHi is 1, then estimate with 128/64 Div64.
	shift := uint(bits.LeadingZeros64(dHi))
	dNorm := (dHi << shift) | (dLo >> (64 - shift))
	if shift == 0 {
		dNorm = dHi
	}
	// Estimate q = floor((n >> 1) / (d >> 1)) using shifted top word.
	q, _ := bits.Div64(nHi>>1, (nHi<<63)|(nLo>>1), dNorm)
	q >>= (63 - shift)
	// Compute q * d (128-bit; check overflow) and adjust by at most 1.
	mulAndSub := func(q uint64) (underflow bool) {
		pHi, pLo := bits.Mul64(q, dLo)
		pHi2, _ := bits.Mul64(q, dHi)
		if pHi2 != 0 {
			return true
		}
		hi, carry := bits.Add64(pHi, q*dHi, 0)
		if carry != 0 {
			return true
		}
		if hi > nHi || (hi == nHi && pLo > nLo) {
			return true
		}
		return false
	}
	for q > 0 && mulAndSub(q) {
		q--
	}
	for q < math.MaxUint64 && !mulAndSub(q+1) {
		q++
	}
	return q
}

func calculateAlpenglowRewardFast(inflation EpochInflationState, totalStake, validatorStake uint64) (validatorReward, leaderReward uint64) {
	if totalStake == 0 || validatorStake == 0 || inflation.SlotsPerEpoch == 0 {
		return 0, 0
	}
	nHi, nLo := bits.Mul64(inflation.MaxPossibleValidatorReward, validatorStake)
	dHi, dLo := bits.Mul64(inflation.SlotsPerEpoch, totalStake)
	if dHi == 0 && dLo == 0 {
		return 0, 0
	}
	rewardLamports := div128By128ToUint64(nHi, nLo, dHi, dLo)
	validatorReward = rewardLamports / 2
	leaderReward = rewardLamports - validatorReward
	return validatorReward, leaderReward
}
