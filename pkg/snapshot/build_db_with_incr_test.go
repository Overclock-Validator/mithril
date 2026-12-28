package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/snapshotdl"
	"github.com/gagliardetto/solana-go"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

// A build whose incremental is missing or cut short, or whose index flush fails, must
// return an error instead of an incomplete AccountsDB.
func TestBuildAccountsDbAutoReportsIncompleteBuild(t *testing.T) {
	const hash = "11111111111111111111111111111111"
	const fullPath = "/snapshot-100-" + hash + ".tar.zst"
	const incrPath = "/incremental-snapshot-100-1000-" + hash + ".tar.zst"

	// One archive serves as both snapshots; an all-zero manifest is an empty
	// bank and storage map.
	var account, archive bytes.Buffer
	require.NoError(t, (&accountsdb.AppendVecAccount{Pubkey: solana.PublicKey{1}, Lamports: 1}).Marshal(&account))
	zw, err := zstd.NewWriter(&archive)
	require.NoError(t, err)
	tw := tar.NewWriter(zw)
	for _, member := range []struct {
		name string
		data []byte
	}{
		{"snapshots/1/1", make([]byte, 8192)},
		{agaveStatusCacheArchiveMember, make([]byte, 8)},
		{"accounts/90.1", account.Bytes()},
	} {
		require.NoError(t, tw.WriteHeader(&tar.Header{Name: member.name, Mode: 0o644, Size: int64(len(member.data))}))
		_, err := tw.Write(member.data)
		require.NoError(t, err)
	}
	require.NoError(t, tw.Close())
	require.NoError(t, zw.Close())

	var incrementalGone, incrementalCut atomic.Bool
	var incrementalGets atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost: // getSlot
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":1000}`))
		case r.URL.Path == "/incremental-snapshot.tar.zst":
			http.Redirect(w, r, incrPath, http.StatusFound)
		case r.URL.Path == incrPath && r.Method == http.MethodGet && incrementalGone.Load():
			http.NotFound(w, r)
		// Each attempt reads the manifest with one GET and the accounts with the next.
		case r.URL.Path == incrPath && r.Method == http.MethodGet && incrementalGets.Add(1)%2 == 0 && incrementalCut.Load():
			w.Header().Set("Content-Length", strconv.Itoa(archive.Len()))
			_, _ = w.Write(archive.Bytes()[:archive.Len()/2])
		default:
			_, _ = w.Write(archive.Bytes())
		}
	}))
	defer server.Close()

	cfg := snapshotdl.DefaultSnapshotConfig()
	cfg.RPCAddresses = []string{server.URL}
	dbDir := filepath.Join(t.TempDir(), "db")
	build := func() error {
		db, _, err := BuildAccountsDbAuto(context.Background(), server.URL+fullPath, "", 100, 1000,
			[]string{dbDir}, cfg.RPCAddresses, "", cfg, nil)
		if err == nil {
			db.CloseDb()
		}
		return err
	}
	require.NoError(t, build())

	oldHook := OnIncrementalManifestParsed
	t.Cleanup(func() { OnIncrementalManifestParsed = oldHook })
	OnIncrementalManifestParsed = func(*SnapshotManifest) {
		require.NoError(t, os.Remove(filepath.Join(dbDir, "mithril_db_log_shards", "000")))
	}
	require.ErrorContains(t, build(), "closing shard logger")
	OnIncrementalManifestParsed = nil

	incrementalCut.Store(true)
	require.ErrorIs(t, build(), io.ErrUnexpectedEOF)

	incrementalGone.Store(true)
	require.ErrorContains(t, build(), "404")
}
