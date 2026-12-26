package snapshotdl

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// node serves the redirects a snapshot source gives: path -> archive name.
func node(t *testing.T, redirects map[string]string) string {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if to, ok := redirects[r.URL.RequestURI()]; ok {
			http.Redirect(w, r, "/"+to, http.StatusTemporaryRedirect)
			return
		}
		if !strings.Contains(r.URL.Path, "snapshot-") {
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(s.Close)
	return s.URL
}

func TestDirectSnapshotSources(t *testing.T) {
	fullOnly := node(t, map[string]string{"/snapshot.tar.zst": "snapshot-900-AAA.tar.zst"})
	both := node(t, map[string]string{
		"/snapshot.tar.zst":                      "snapshot-800-BBB.tar.zst",
		"/incremental-snapshot.tar.zst?base=800": "incremental-snapshot-800-1000-CCC.tar.zst",
		"/incremental-snapshot.tar.zst?base=900": "incremental-snapshot-800-1000-CCC.tar.zst", // ignores ?base, as Agave does
	})
	broken := node(t, map[string]string{"/snapshot.tar.zst": "snapshot-x-y.tar.zst"})
	empty := node(t, nil)
	cfg := SnapshotConfig{DirectPeers: []string{"http://127.0.0.1:1", empty, broken, fullOnly, both + "/"}}

	info, err := GetSnapshotURLWithInfo(context.Background(), cfg)
	require.NoError(t, err)
	require.Equal(t, both+"/snapshot-800-BBB.tar.zst", info.URL, "the newest state wins, not the newest full snapshot")
	require.Equal(t, 800, info.Slot)
	require.Equal(t, 1000, info.ReferenceSlot)
	slot, err := GetReferenceSlot(cfg)
	require.NoError(t, err)
	require.Equal(t, 1000, slot)

	url, base, end, err := GetIncrementalSnapshotURL(info.URL, slot, 800, cfg)
	require.NoError(t, err)
	require.Equal(t, both+"/incremental-snapshot-800-1000-CCC.tar.zst", url)
	require.Equal(t, []int{800, 1000}, []int{base, end})
	_, _, _, err = GetIncrementalSnapshotURL(fullOnly+"/snapshot-900-AAA.tar.zst", slot, 900, cfg)
	require.ErrorIs(t, err, ErrNoIncremental, "one for another full snapshot is no use")

	require.Empty(t, directOffers(context.Background(), SnapshotConfig{RPCAddresses: []string{both}}), "public clusters keep using discovery")
	require.Empty(t, directOffers(context.Background(), SnapshotConfig{DirectPeers: []string{both}, OnlyKnownRPC: true}))
}

func TestArchiveSlotsRefusesOddNames(t *testing.T) {
	for _, name := range []string{"", "snapshot-.tar.zst", "snapshot-5", "snapshot-5-A.tar.gz", "snapshot--5-A.tar.zst", "snapshot-99999999999999999999-A.tar.zst", "snapshot-5-6-A.tar.zst", "incremental-snapshot-5-6-A.tar.zst"} {
		_, ok := archiveSlots("http://host/"+name, "snapshot-", 1)
		require.False(t, ok, name)
	}
}
