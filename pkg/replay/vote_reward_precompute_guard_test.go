package replay

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A precomputed job is used only with the stakes and validator set it was
// computed from, even when every total and count agrees.
func TestVotePrecomputeRequiresSameVerifierMaterial(t *testing.T) {
	a, b := &voteRewardVerifierMaterial{}, &voteRewardVerifierMaterial{}
	for _, tc := range []struct {
		name                      string
		jobReward, jobFinal       *voteRewardVerifierMaterial
		updateReward, updateFinal *voteRewardVerifierMaterial
		want                      bool
	}{
		{"same", a, b, a, b, true},
		{"reward differs", a, b, b, b, false},
		{"final differs", a, b, a, a, false},
		{"reward missing", nil, b, a, b, false},
	} {
		job := &voteRewardPrecomputeJob{ok: true, slot: 9, tailVersion: 4, totalStake: 7, rewardMaterial: tc.jobReward, finalMaterial: tc.jobFinal}
		u := &voteAccountUpdate{slot: 9, totalStake: 7, rewardMaterial: tc.updateReward, finalMaterial: tc.updateFinal}
		require.Equal(t, tc.want, job.matches(u, 4), tc.name)
	}
}
