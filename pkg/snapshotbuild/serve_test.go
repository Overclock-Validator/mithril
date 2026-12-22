package snapshotbuild

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestServer(t *testing.T) {
	dir := t.TempDir()
	body := map[string]string{}
	for _, name := range []string{
		"snapshot-100-AAA.tar.zst", "snapshot-200-BBB.tar.zst",
		"incremental-snapshot-100-190-CCC.tar.zst", "incremental-snapshot-200-210-DDD.tar.zst", "incremental-snapshot-200-220-EEE.tar.zst",
	} {
		body[name] = strings.Repeat(name, 200_000)
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(body[name]), 0o644))
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "base.json"), []byte("{}"), 0o644))
	s := NewServer(dir, 1, 0)
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !s.Serve(w, r) {
			w.WriteHeader(http.StatusTeapot)
		}
	}))
	defer web.Close()

	for path, want := range map[string]string{
		"/snapshot.tar.zst":                         "snapshot-200-BBB.tar.zst",
		"/incremental-snapshot.tar.zst":             "incremental-snapshot-200-220-EEE.tar.zst",
		"/incremental-snapshot.tar.zst?base=100":    "incremental-snapshot-100-190-CCC.tar.zst",
		"/snapshot-100-AAA.tar.zst":                 "snapshot-100-AAA.tar.zst",
		"/incremental-snapshot-200-210-DDD.tar.zst": "incremental-snapshot-200-210-DDD.tar.zst",
	} {
		head, err := http.Head(web.URL + path)
		require.NoError(t, err)
		require.Equal(t, 200, head.StatusCode, path)
		require.Equal(t, "/"+want, head.Request.URL.Path)
		require.EqualValues(t, len(body[want]), head.ContentLength)
		get, err := http.Get(web.URL + path)
		require.NoError(t, err)
		got, err := io.ReadAll(get.Body)
		require.NoError(t, err)
		require.True(t, string(got) == body[want], path)
	}

	req, _ := http.NewRequest(http.MethodGet, web.URL+"/snapshot-100-AAA.tar.zst", nil)
	req.Header.Set("Range", "bytes=3000000-3000099")
	part, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	got, err := io.ReadAll(part.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusPartialContent, part.StatusCode)
	require.Equal(t, body["snapshot-100-AAA.tar.zst"][3000000:3000100], string(got))

	for path, status := range map[string]int{
		"/incremental-snapshot.tar.zst?base=150": 404, "/incremental-snapshot.tar.zst?base=x": 400, "/snapshot-300-FFF.tar.zst": 404,
		"/base.json": http.StatusTeapot, "/../secret": http.StatusTeapot, "/snapshot-100-AAA.tar.zst/../base.json": http.StatusTeapot, "/": http.StatusTeapot,
	} {
		res, err := http.Get(web.URL + path)
		require.NoError(t, err)
		require.Equal(t, status, res.StatusCode, path)
	}

	// A second download waits for its turn, and gets it once the first ends.
	s.slots <- struct{}{}
	res, err := http.Get(web.URL + "/snapshot.tar.zst")
	require.NoError(t, err)
	require.Equal(t, http.StatusServiceUnavailable, res.StatusCode)
	head, err := http.Head(web.URL + "/snapshot.tar.zst")
	require.NoError(t, err)
	require.Equal(t, 200, head.StatusCode, "asking what is there costs no download slot")
	<-s.slots
	res, err = http.Get(web.URL + "/snapshot.tar.zst")
	require.NoError(t, err)
	require.Equal(t, 200, res.StatusCode)
	res.Body.Close()
}
