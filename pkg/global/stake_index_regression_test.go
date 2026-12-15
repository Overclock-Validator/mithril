package global

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// Populate a real index through the same append path used by rooted folds.
func seedIndexForCompaction(t *testing.T, dir string) {
	t.Helper()
	keys := make([]solana.PublicKey, compactThreshold)
	for i := range keys {
		binary.LittleEndian.PutUint64(keys[i][:8], uint64(i+1))
	}
	n, err := FlushPendingStakePubkeysThrough(dir, 10, keys...)
	require.NoError(t, err)
	require.Equal(t, len(keys), n)
}

func TestStakeIndexCompactionPreservesConcurrentFold(t *testing.T) {
	isolateStakeIndexFlushState(t)
	dir := t.TempDir()
	seedIndexForCompaction(t, dir)
	initial, err := LoadStakePubkeyIndex(dir)
	require.NoError(t, err)
	require.Len(t, initial, compactThreshold)
	require.True(t, NeedsStakePubkeyIndexCompaction())

	// Stop after writing the compacted image and before publishing it.
	written := make(chan struct{})
	resume := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- compactStakePubkeyIndex(dir, func(path string, entries []accountsdb.StakeIndexEntry) error {
			if err := accountsdb.WriteStakePubkeyIndex(path, entries); err != nil {
				return err
			}
			close(written)
			<-resume
			return nil
		})
	}()
	select {
	case <-written:
	case err := <-done:
		t.Fatalf("compaction did not reach publication barrier: %v", err)
	}

	// A subsequent fold fsyncs a brand new live stake key during the pause.
	key := solana.PublicKey{0xff, 0xff, 0xff, 0xff}
	n, appendErr := FlushPendingStakePubkeysThrough(dir, 11, key)
	before, readErr := os.Stat(filepath.Join(dir, StakePubkeyIndexFileName))
	close(resume)
	compactErr := <-done
	require.NoError(t, appendErr)
	require.Equal(t, 1, n)
	require.NoError(t, readErr)
	require.EqualValues(t, 8+(compactThreshold+1)*accountsdb.StakeIndexRecordSize, before.Size())
	require.NoError(t, compactErr)

	ResetStakePubkeyIndexCache() // force a fresh read as on restart
	actual, err := LoadStakePubkeyIndex(dir)
	require.NoError(t, err)
	found := false
	for _, entry := range actual {
		if entry.Pubkey == key {
			found = true
		}
	}
	t.Logf("Flushed %d keys, found %d on disk after compact publication, new key present = %t", compactThreshold+1, len(actual), found)
	require.True(t, found, "fsynced fold key disappeared from the stake index")
	require.Len(t, actual, compactThreshold+1)
	require.True(t, NeedsStakePubkeyIndexCompaction(), "skipped compaction should be retried later")
	require.NoError(t, CompactStakePubkeyIndex(dir))
	require.False(t, NeedsStakePubkeyIndexCompaction())
}

func TestStakeIndexCompactsWithoutBoundaryRead(t *testing.T) {
	isolateStakeIndexFlushState(t)
	dir := t.TempDir()
	seedIndexForCompaction(t, dir)
	n, err := FlushPendingStakePubkeysThrough(dir, 11, solana.PublicKey{1})
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.True(t, NeedsStakePubkeyIndexCompaction(), "cache-only boundaries no longer reload the invalidated index")
	require.NoError(t, CompactStakePubkeyIndex(dir))
	require.Len(t, rawStakeIndexEntries(t, dir), compactThreshold)
	require.False(t, NeedsStakePubkeyIndexCompaction())
}

func TestStakeIndexLegacyAppend(t *testing.T) {
	for _, num := range []int{1, 2} {
		t.Run([]string{"odd", "even"}[num-1], func(t *testing.T) {
			isolateStakeIndexFlushState(t)
			dir := t.TempDir()
			seed := solana.PublicKey{0x11}
			require.NoError(t, os.WriteFile(filepath.Join(dir, StakePubkeyIndexFileName), seed[:], 0600))
			keys := []solana.PublicKey{{0x22}, {0x33}}
			n, err := FlushPendingStakePubkeysThrough(dir, 11, keys[:num]...)
			require.NoError(t, err)
			require.Equal(t, num, n)
			ResetStakePubkeyIndexCache()
			entries, err := LoadStakePubkeyIndex(dir)
			require.NoError(t, err)
			actual := make([]solana.PublicKey, 0, len(entries))
			for _, e := range entries {
				actual = append(actual, e.Pubkey)
			}
			t.Logf("After restart decoded %d keys, expected %d", len(actual), num+1)
			require.ElementsMatch(t, append([]solana.PublicKey{seed}, keys[:num]...), actual)
		})
	}
}

func TestStakeIndexLegacyCompactionMigratesToV2(t *testing.T) {
	isolateStakeIndexFlushState(t)
	dir := t.TempDir()
	legacy := solana.PublicKey{0x77, 0x88, 0x99}
	require.NoError(t, os.WriteFile(filepath.Join(dir, StakePubkeyIndexFileName), legacy[:], 0600))
	seedIndexForCompaction(t, dir)
	require.NoError(t, CompactStakePubkeyIndex(dir))
	entries := rawStakeIndexEntries(t, dir)
	require.Len(t, entries, compactThreshold+1)
	require.Contains(t, entries, accountsdb.StakeIndexEntry{Pubkey: legacy})
	appended := solana.PublicKey{0x55, 0xaa, 0xab}
	_, err := FlushPendingStakePubkeysThrough(dir, 11, appended)
	require.NoError(t, err)
	ResetStakePubkeyIndexCache()
	actual, err := LoadStakePubkeyIndex(dir)
	require.NoError(t, err)
	require.Len(t, actual, compactThreshold+2)
	require.Contains(t, actual, accountsdb.StakeIndexEntry{Pubkey: appended})
	require.Contains(t, actual, accountsdb.StakeIndexEntry{Pubkey: legacy})
}
