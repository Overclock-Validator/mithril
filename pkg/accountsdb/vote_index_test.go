package accountsdb

import (
	"context"

	"fmt"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/cockroachdb/pebble/v2"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

type voteScanBudgetContext struct {
	context.Context
	cancel context.CancelFunc
	checks atomic.Int64
}

type voteScanPauseContext struct {
	context.Context
	checks  atomic.Int64
	reached chan struct{}
	release chan struct{}
}

func (c *voteScanPauseContext) Err() error {
	if c.checks.Add(1) == 3000 {
		close(c.reached)
		<-c.release
	}
	return c.Context.Err()
}

func (c *voteScanBudgetContext) Err() error {
	if c.checks.Add(1) > 3000 {
		c.cancel()
	}
	return c.Context.Err()
}

func TestVoteIndexSnapshotSeedAndFoldRecovery(t *testing.T) {
	db, dir := newFoldTestDb(t)
	seedVote := solana.PublicKey{1}
	foldVote := &accounts.Account{Key: solana.PublicKey{2}, Owner: addresses.VoteProgramAddr, Lamports: 1}
	require.NoError(t, db.SeedVoteAccountPubkeys([]solana.PublicKey{seedVote}))
	_, err := db.CommitBatch(foldDeltas(accounts.SlotDelta{Slot: 10, Delta: []*accounts.Account{foldVote}}), 10, nil, nil)
	require.NoError(t, err)
	got, err := db.VoteAccountPubkeys(context.Background())
	require.NoError(t, err)
	require.Equal(t, []solana.PublicKey{seedVote, foldVote.Key}, got)

	// Simulate a lost index tail: recovery must restore the candidate from the
	// durable fold manifest along with the account's primary index entry.
	require.NoError(t, db.Index.Delete(voteIndexKey(foldVote.Key), pebble.Sync))
	require.NoError(t, db.Index.Delete(metaKeyLastBatch, pebble.Sync))
	db = reopenFoldTestDb(t, db, dir)
	defer db.CloseDb()
	_, err = db.RecoverFoldState()
	require.NoError(t, err)
	got, err = db.VoteAccountPubkeys(context.Background())
	require.NoError(t, err)
	require.Equal(t, []solana.PublicKey{seedVote, foldVote.Key}, got)
}

func TestVoteIndexRewindCrashRecovery(t *testing.T) {
	if dir := os.Getenv("MITHRIL_VOTE_REWIND_DIR"); dir != "" {
		DisableIndexWAL = os.Getenv("MITHRIL_VOTE_REWIND_WAL_OFF") == "true"
		db, err := OpenDb(dir)
		require.NoError(t, err)
		db.InitCaches()
		_, err = db.RecoverFoldState()
		require.NoError(t, err)
		crash := func() { os.Exit(91) }
		if os.Getenv("MITHRIL_VOTE_REWIND_PHASE") == "before-flush" {
			db.rewindHooks.beforeIndexFlush = crash
		} else {
			db.rewindHooks.afterIndex = crash
		}
		_, err = db.RewindToBatchBoundaryAndPersist(10, func(RewindResult) error { return nil })
		require.NoError(t, err)
		os.Exit(92)
	}
	for _, walOff := range []bool{false, true} {
		for _, phase := range []string{"before-flush", "after-index"} {
			t.Run(fmt.Sprintf("walOff=%t/%s", walOff, phase), func(t *testing.T) {
				previous := DisableIndexWAL
				DisableIndexWAL = walOff
				defer func() { DisableIndexWAL = previous }()
				db, dir := newFoldTestDb(t)
				require.NoError(t, db.SeedVoteAccountPubkeys(nil))
				vote := foldAcct(1, 10, []byte("vote"))
				vote.Owner = addresses.VoteProgramAddr
				commitTestBatch(t, db, 10, vote)
				commitTestBatch(t, db, 20, &accounts.Account{Key: vote.Key})
				writeOpts := pebble.Sync
				if walOff {
					writeOpts = pebble.NoSync
				}
				require.NoError(t, db.Index.Delete(voteIndexKey(vote.Key), writeOpts))
				db.voteIndexChecked = false
				_, err := db.VoteAccountPubkeys(context.Background())
				require.NoError(t, err)
				db.CloseDb()
				cmd := exec.Command(os.Args[0], "-test.run=^TestVoteIndexRewindCrashRecovery$")
				cmd.Env = append(os.Environ(), "MITHRIL_VOTE_REWIND_DIR="+dir, "MITHRIL_VOTE_REWIND_WAL_OFF="+fmt.Sprint(walOff), "MITHRIL_VOTE_REWIND_PHASE="+phase)
				output, err := cmd.CombinedOutput()
				var exit *exec.ExitError
				require.ErrorAs(t, err, &exit, string(output))
				require.Equal(t, 91, exit.ExitCode(), string(output))
				require.NotContains(t, string(output), "WARNING: DATA RACE")
				db, err = OpenDb(dir)
				require.NoError(t, err)
				db.InitCaches()
				defer db.CloseDb()
				recovery, err := db.RecoverFoldState()
				require.NoError(t, err)
				require.True(t, recovery.RewindInProgress)
				_, err = db.RewindToBatchBoundaryAndPersist(10, func(RewindResult) error { return nil })
				require.NoError(t, err)
				got, err := db.VoteAccountPubkeys(context.Background())
				require.NoError(t, err)
				require.Contains(t, got, vote.Key)
			})
		}
	}
}
