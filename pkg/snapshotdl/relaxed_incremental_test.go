package snapshotdl

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// When no node passes the strict incremental filters, the relaxed pass must
// rank again, then return a node or report the failure.
func TestRelaxedIncrementalPass(t *testing.T) {
	const hash = "11111111111111111111111111111111"
	const fullPath = "/snapshot-100-" + hash + ".tar.zst"
	var fullGets atomic.Int32
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/snapshot.tar.zst":
			http.Redirect(w, r, fullPath, http.StatusFound)
		case "/incremental-snapshot.tar.zst":
			http.Redirect(w, r, "/incremental-snapshot-100-900-"+hash+".tar.zst", http.StatusFound)
		case fullPath: // speed sample: the first one fails, later ones pass
			if r.Method == http.MethodGet && fullGets.Add(1) == 1 {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(make([]byte, 4<<20))
		default:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": 1, "result": []map[string]any{
				{"pubkey": knownSourceIdentity, "rpc": strings.TrimPrefix(server.URL, "http://"), "version": "4.4.1"},
			}})
		}
	}))
	defer server.Close()

	cfg := DefaultSnapshotConfig()
	cfg.RPCAddresses = []string{server.URL}
	cfg.KnownValidators = []string{knownSourceIdentity}
	cfg.OnlyKnownRPC = true
	cfg.FullThreshold = 10 // full slot 100 is 900 slots behind: both passes reject the node

	for name, find := range map[string]func() (string, int, int, error){
		"url": func() (string, int, int, error) { return GetIncrementalSnapshotURL("", 1000, 100, cfg) },
		"download": func() (string, int, int, error) {
			return DownloadIncrementalSnapshotWithConfig(t.TempDir(), 1000, 100, cfg)
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, _, err := find(); err == nil || !strings.Contains(err.Error(), "within threshold") {
				t.Fatalf("err = %v, want no nodes within threshold", err)
			}
		})
	}

	t.Run("url found", func(t *testing.T) {
		cfg.FullThreshold = 1000
		cfg.MaxRTTMs = 0
		url, _, _, err := GetIncrementalSnapshotURL("", 1000, 100, cfg)
		if err != nil || !strings.Contains(url, "/incremental-snapshot-100-900-") {
			t.Fatalf("url = %q, err = %v, want the node's incremental", url, err)
		}
	})
}
