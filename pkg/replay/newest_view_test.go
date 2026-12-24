package replay

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// Queries share one view of the durable store at its newest fold boundary
// for as long as nothing is folded, and get a view at the new boundary as
// soon as a fold commits: never one behind it, which would refuse the slots
// just folded.
func TestNewestViewIsKeptUntilAFoldCommits(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	t.Cleanup(db.CloseDb)
	q := &CheckpointQuerier{DB: db}

	view, err := q.newestView()
	require.NoError(t, err)
	require.Nil(t, view, "nothing folded yet")

	fold := func(slot uint64) {
		_, err := db.CommitBatch([]accounts.SlotDelta{{Slot: slot, Delta: []*accounts.Account{{Key: solana.PublicKey{byte(slot)}, Lamports: slot}}}}, slot, nil, nil)
		require.NoError(t, err)
	}
	fold(10)
	first, err := q.newestView()
	require.NoError(t, err)
	require.NotNil(t, first)
	require.EqualValues(t, 10, first.ThroughSlot())
	again, err := q.newestView()
	require.NoError(t, err)
	require.Same(t, first, again, "the view was opened again with nothing folded since")

	fold(12)
	second, err := q.newestView()
	require.NoError(t, err)
	require.EqualValues(t, 12, second.ThroughSlot(), "a view behind the newest fold")
	again, err = q.newestView()
	require.NoError(t, err)
	require.Same(t, second, again)
}

// Readers take the view while folds commit beside them: a reader never gets
// a view behind the watermark it saw before asking. Run with -race.
func TestNewestViewWhileFoldsCommit(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	db.InitCaches()
	t.Cleanup(db.CloseDb)
	q := &CheckpointQuerier{DB: db}
	_, err = db.CommitBatch([]accounts.SlotDelta{{Slot: 10, Delta: []*accounts.Account{{Key: solana.PublicKey{1}, Lamports: 1}}}}, 10, nil, nil)
	require.NoError(t, err)

	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				folded := db.DurableThrough()
				view, err := q.newestView()
				if err != nil || view == nil {
					t.Errorf("no view: %v", err)
					return
				}
				if view.ThroughSlot() < folded {
					t.Errorf("view at %d is behind the fold at %d", view.ThroughSlot(), folded)
					return
				}
			}
		}()
	}
	for slot := uint64(11); slot < 60; slot++ {
		_, err := db.CommitBatch([]accounts.SlotDelta{{Slot: slot, Delta: []*accounts.Account{{Key: solana.PublicKey{byte(slot)}, Lamports: slot}}}}, slot, nil, nil)
		require.NoError(t, err)
	}
	close(stop)
	readers.Wait()
	last, err := q.newestView()
	require.NoError(t, err)
	require.EqualValues(t, 59, last.ThroughSlot())
}
