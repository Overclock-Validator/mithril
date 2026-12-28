package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/gagliardetto/solana-go"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

// Firedancer names appendvecs SLOT.0, each with its own slot, so files share an
// ID within an archive and between a full snapshot and its incremental.
// Compaction keys files by ID and must still work once accounts from all of
// them have been overwritten.
func TestCompactionAfterSnapshotsRepeatFileIDs(t *testing.T) {
	dir := t.TempDir()
	type member struct {
		name string
		data []byte
	}
	appendVec := func(name string, key solana.PublicKey) member {
		var account bytes.Buffer
		require.NoError(t, (&accountsdb.AppendVecAccount{Pubkey: key, Lamports: 1}).Marshal(&account))
		return member{"accounts/" + name, account.Bytes()}
	}
	writeArchive := func(name string, appendVecs ...member) string {
		var archive bytes.Buffer
		zw, err := zstd.NewWriter(&archive)
		require.NoError(t, err)
		tw := tar.NewWriter(zw)
		for _, m := range append([]member{
			{"snapshots/1/1", make([]byte, 8192)}, // all zero: an empty bank and storage map
			{agaveStatusCacheArchiveMember, make([]byte, 8)},
		}, appendVecs...) {
			require.NoError(t, tw.WriteHeader(&tar.Header{Name: m.name, Mode: 0o644, Size: int64(len(m.data))}))
			_, err := tw.Write(m.data)
			require.NoError(t, err)
		}
		require.NoError(t, tw.Close())
		require.NoError(t, zw.Close())
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, archive.Bytes(), 0o644))
		return path
	}
	keys := []solana.PublicKey{{1}, {2}, {3}}
	full := writeArchive("full.tar.zst", appendVec("100.0", keys[0]), appendVec("99.0", keys[1]))
	incr := writeArchive("incr.tar.zst", appendVec("110.0", keys[2]))

	db, _, err := BuildAccountsDbPaths(context.Background(), full, incr, []string{filepath.Join(dir, "db")}, nil)
	require.NoError(t, err)
	defer db.CloseDb()
	db.InitCaches()

	_, err = db.CommitBatch([]accounts.SlotDelta{{Slot: 120, Delta: []*accounts.Account{
		{Key: keys[0], Lamports: 2}, {Key: keys[1], Lamports: 2}, {Key: keys[2], Lamports: 2},
	}}}, 120, nil, nil)
	require.NoError(t, err)
	_, err = db.CompactOnce(accountsdb.CompactionConfig{RewindHorizonBatches: 1})
	require.NoError(t, err)
}
