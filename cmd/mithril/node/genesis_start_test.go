package node

import (
	"crypto/ed25519"
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/alpenglow"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestVotingResume(t *testing.T) {
	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	identity := solana.PublicKey(key.Public().(ed25519.PublicKey))
	g := new(genesisNode)

	// Without a history, only a node at genesis knows that it never voted.
	r, err := g.votingResume(t.TempDir(), identity, 0)
	require.NoError(t, err)
	require.Equal(t, votingResume{exactHistory: true}, *r)
	r, err = g.votingResume(t.TempDir(), identity, 30)
	require.NoError(t, err)
	require.False(t, r.exactHistory)

	dir := t.TempDir()
	history := alpenglow.NewVoteHistory(identity, 29)
	require.NoError(t, history.AddVote(alpenglow.NewSkipVote(33)))
	require.NoError(t, alpenglow.SaveVoteHistory(dir, history, key))
	r, err = g.votingResume(dir, identity, 29)
	require.NoError(t, err)
	// It may have broadcast blocks in window 32..35 after its last vote.
	require.Equal(t, votingResume{exactHistory: true, lastSlot: 33, leaderFrom: 36}, *r)

	// The last slot of a window says nothing about the next one.
	require.NoError(t, history.AddVote(alpenglow.NewSkipVote(35)))
	require.NoError(t, alpenglow.SaveVoteHistory(dir, history, key))
	r, err = g.votingResume(dir, identity, 29)
	require.NoError(t, err)
	require.Equal(t, uint64(40), r.leaderFrom)

	history.ReservationRequired = true
	require.NoError(t, alpenglow.SaveVoteHistory(dir, history, key))
	r, err = g.votingResume(dir, identity, 29)
	require.NoError(t, err)
	require.False(t, r.exactHistory, "a reserved history may have lost votes")
}

func TestVotingResumeAdvance(t *testing.T) {
	newest := uint64(48)
	parent := func(slot uint64) alpenglow.BlockProductionParent {
		if slot < newest {
			return alpenglow.BlockProductionParent{Kind: alpenglow.BlockProductionParentMissedWindow}
		}
		return alpenglow.BlockProductionParent{Kind: alpenglow.BlockProductionParentReady}
	}
	r := new(votingResume)
	require.Equal(t, uint64(48), r.advance(33, parent))
	require.Equal(t, uint64(50), r.advance(50, parent), "the clock never moves back")
}

func TestStoredShredFiles(t *testing.T) {
	spool := t.TempDir()
	history := turbine.RepairHistoryDir(spool)
	require.NoError(t, os.MkdirAll(history, 0o755))
	for _, path := range []string{
		filepath.Join(spool, turbine.SpoolFileName(12)), filepath.Join(spool, turbine.SpoolJournalName),
		filepath.Join(history, turbine.SpoolFileName(9)), filepath.Join(history, turbine.SpoolFileName(10)), filepath.Join(history, turbine.SpoolFileName(11)),
	} {
		require.NoError(t, os.WriteFile(path, nil, 0o600))
	}
	var slots []uint64
	for _, file := range storedShredFiles(spool, 9) {
		slots = append(slots, file.slot)
	}
	require.Equal(t, []uint64{10, 11, 12}, slots)
}
