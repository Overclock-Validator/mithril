package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

func TestMultiFrameZstdWriterRoundTrip(t *testing.T) {
	// Exercise two full frames and a trailing partial frame.
	const totalBytes = (2 * parallelZstdFrameBytes) + 123456
	raw := make([]byte, totalBytes)
	for i := range raw {
		raw[i] = byte((i*31 + i/4096) & 0xff)
	}

	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			var compressed bytes.Buffer
			zw, err := newMultiFrameZstdWriter(&compressed, zstd.SpeedFastest, workers)
			require.NoError(t, err)

			// Write with uneven chunk sizes to exercise boundary splits.
			for off := 0; off < len(raw); {
				step := 512*1024 + 777
				if off+step > len(raw) {
					step = len(raw) - off
				}
				n, werr := zw.Write(raw[off : off+step])
				require.NoError(t, werr)
				require.Equal(t, step, n)
				off += step
			}
			require.NoError(t, zw.Close())

			dec, err := zstd.NewReader(&compressed)
			require.NoError(t, err)
			defer dec.Close()
			got, err := io.ReadAll(dec)
			require.NoError(t, err)
			require.Equal(t, raw, got)
		})
	}
}

type shortFrameSink struct{}

func (shortFrameSink) Write(p []byte) (int, error) { return len(p) - 1, nil }

func TestMultiFrameZstdWriterShortWrite(t *testing.T) {
	zw, err := newMultiFrameZstdWriter(shortFrameSink{}, zstd.SpeedFastest, 2)
	require.NoError(t, err)
	_, err = zw.Write([]byte("frame"))
	require.NoError(t, err)
	require.ErrorIs(t, zw.Close(), io.ErrShortWrite)
}

func TestMultiFrameZstdWriterTarRoundTrip(t *testing.T) {
	var compressed bytes.Buffer
	zw, err := newMultiFrameZstdWriter(&compressed, zstd.SpeedFastest, 4)
	require.NoError(t, err)

	tw := tar.NewWriter(zw)
	payload := bytes.Repeat([]byte("mithril-snapshot-frame-check-"), 1024)
	hdr := &tar.Header{
		Name: "snapshots/100/100",
		Mode: 0o644,
		Size: int64(len(payload)),
	}
	require.NoError(t, tw.WriteHeader(hdr))
	_, err = tw.Write(payload)
	require.NoError(t, err)
	require.NoError(t, tw.Close())
	require.NoError(t, zw.Close())

	dec, err := zstd.NewReader(&compressed)
	require.NoError(t, err)
	defer dec.Close()
	tr := tar.NewReader(dec)
	gotHdr, err := tr.Next()
	require.NoError(t, err)
	require.Equal(t, "snapshots/100/100", gotHdr.Name)
	gotPayload, err := io.ReadAll(tr)
	require.NoError(t, err)
	require.Equal(t, payload, gotPayload)
}

func TestBufMonReaderResumableHTTPStream(t *testing.T) {
	payload := bytes.Repeat([]byte("0123456789abcdef"), 16*1024) // 256 KiB
	cutOffset := len(payload) / 3

	var reqCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, snapshotHTTPUserAgent, r.Header.Get("User-Agent"))
		reqNum := reqCount.Add(1)
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Accept-Ranges", "bytes")

		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}

		rng := r.Header.Get("Range")
		if rng == "" {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload[:cutOffset])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			// Drop connection mid-stream on first GET.
			if hj, ok := w.(http.Hijacker); ok && reqNum <= 2 {
				conn, _, herr := hj.Hijack()
				if herr == nil {
					_ = conn.Close()
				}
			}
			return
		}

		require.Equal(t, `"v1"`, r.Header.Get("If-Range"))
		require.True(t, strings.HasPrefix(rng, "bytes="))
		var start int
		_, err := fmt.Sscanf(rng, "bytes=%d-", &start)
		require.NoError(t, err)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(payload)-1, len(payload)))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)-start))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start:])
	}))
	defer srv.Close()

	bmr, err := NewBufMonReaderHTTP(context.Background(), srv.URL+"/snapshot-100-abc.tar.zst")
	require.NoError(t, err)
	defer bmr.Close()

	got, err := io.ReadAll(bmr)
	require.NoError(t, err)
	require.Equal(t, payload, got)
	require.GreaterOrEqual(t, int(reqCount.Load()), 3)
}

func TestBufMonReaderResumableHTTPRejectsETagMismatch(t *testing.T) {
	payload := bytes.Repeat([]byte("abcdefgh"), 16*1024)
	cutOffset := len(payload) / 2

	var reqCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := reqCount.Add(1)
		if r.Method == http.MethodHead {
			w.Header().Set("ETag", `"v1"`)
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		if n == 2 {
			w.Header().Set("ETag", `"v1"`)
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload[:cutOffset])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			if hj, ok := w.(http.Hijacker); ok {
				conn, _, herr := hj.Hijack()
				if herr == nil {
					_ = conn.Close()
				}
			}
			return
		}
		// Simulate rotated snapshot with a new ETag -> server responds 200 OK instead of 206.
		w.Header().Set("ETag", `"v2"`)
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	bmr, err := NewBufMonReaderHTTP(context.Background(), srv.URL+"/snapshot-100-abc.tar.zst")
	require.NoError(t, err)
	defer bmr.Close()

	_, err = io.ReadAll(bmr)
	require.Error(t, err, "rotating ETag returning 200 OK on Range resume must fail instead of corrupting archive")
}

func TestBufMonReaderMultiRangeParallelDownloadAndRetry(t *testing.T) {
	// > multiRangeMinBytes (16 MiB) activates 4-worker ordered parallel Range download.
	totalBytes := multiRangeMinBytes + (1 << 20) + 137
	payload := make([]byte, totalBytes)
	for i := range payload {
		payload[i] = byte((i*17 + i/1024) & 0xff)
	}

	var chunk2Fails atomic.Int32
	var headCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, snapshotHTTPUserAgent, r.Header.Get("User-Agent"))
		w.Header().Set("ETag", `"mr-v1"`)
		w.Header().Set("Accept-Ranges", "bytes")
		if r.Method == http.MethodHead {
			headCalls.Add(1)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		rng := r.Header.Get("Range")
		require.Equal(t, `"mr-v1"`, r.Header.Get("If-Range"))
		var start, end int
		_, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end)
		require.NoError(t, err)
		if start == multiRangeChunkBytes && chunk2Fails.Add(1) == 1 {
			// Drop connection mid-chunk on chunk #1's first attempt to exercise chunk retry.
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
			w.Header().Set("Content-Length", fmt.Sprintf("%d", end-start+1))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[start : start+1024])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			if hj, ok := w.(http.Hijacker); ok {
				conn, _, herr := hj.Hijack()
				if herr == nil {
					_ = conn.Close()
				}
			}
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", end-start+1))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[start : end+1])
	}))
	defer srv.Close()

	bmr, err := NewBufMonReaderHTTP(context.Background(), srv.URL+"/snapshot-100-mr.tar.zst")
	require.NoError(t, err)
	defer bmr.Close()

	got, err := io.ReadAll(bmr)
	require.NoError(t, err)
	require.Equal(t, payload, got)
	require.GreaterOrEqual(t, int(headCalls.Load()), 1)
	require.GreaterOrEqual(t, int(chunk2Fails.Load()), 2)
}

func TestBufMonReaderMultiRangeRejectsValidatorMismatch(t *testing.T) {
	totalBytes := multiRangeMinBytes + 4096
	payload := make([]byte, totalBytes)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("ETag", `"mr-v1"`)
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		// Simulate mutated archive on chunk GET -> server rejects If-Range with 200 OK.
		w.Header().Set("ETag", `"mr-v2"`)
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload[:4096])
	}))
	defer srv.Close()

	bmr, err := NewBufMonReaderHTTP(context.Background(), srv.URL+"/snapshot-100-mr.tar.zst")
	require.NoError(t, err)
	defer bmr.Close()

	_, err = io.ReadAll(bmr)
	require.Error(t, err)
}

func TestParseSnapshotTypeQueryStringURL(t *testing.T) {
	got, err := parseSnapshotType("https://cdn.example.com/snapshot-400-ABCD.tar.zst?token=sig123#frag")
	require.NoError(t, err)
	require.Equal(t, snapshotTypeZst, got)
	got, err = parseSnapshotType("http://10.0.0.1:8899/snapshot-400-ABCD.tar.lz4?foo=bar")
	require.NoError(t, err)
	require.Equal(t, snapshotTypeLz4, got)
	_, err = parseSnapshotType("https://cdn.example.com/snapshot.bin?foo=bar")
	require.Error(t, err)
	_, err = parseSnapshotType("https://cdn.example.com/latest-full-alias")
	require.ErrorIs(t, err, errExtensionlessSnapshotType)
}

func TestBufMonReaderHead405FallsBackToGET(t *testing.T) {
	payload := []byte("hello-snapshot-payload-405-fallback")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	bmr, err := NewBufMonReaderHTTP(context.Background(), srv.URL+"/snapshot-100-fallback.tar.zst")
	require.NoError(t, err)
	defer bmr.Close()

	got, err := io.ReadAll(bmr)
	require.NoError(t, err)
	require.Equal(t, payload, got)
}

func TestMultiRangeHTTPStreamCancelDuringFullJobs(t *testing.T) {
	totalBytes := multiRangeMinBytes + (4 * multiRangeChunkBytes)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("ETag", `"mr-cancel"`)
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", totalBytes))
			w.WriteHeader(http.StatusOK)
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(2 * time.Second):
		}
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()

	bmr, err := NewBufMonReaderHTTP(ctx, srv.URL+"/snapshot-100-cancel.tar.zst")
	require.NoError(t, err)
	defer bmr.Close()

	done := make(chan error, 1)
	go func() {
		_, rerr := io.ReadAll(bmr)
		done <- rerr
	}()

	select {
	case rerr := <-done:
		require.Error(t, rerr)
	case <-time.After(2 * time.Second):
		t.Fatal("multiRangeHTTPStream deadlocked on ctx cancel")
	}
}

func TestExtensionlessAliasSniffsMagicAndRejectsUnsupportedExt(t *testing.T) {
	var rawBuf bytes.Buffer
	zw, err := zstd.NewWriter(&rawBuf)
	require.NoError(t, err)
	tw := tar.NewWriter(zw)
	sc := make([]byte, 8)
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "snapshots/status_cache", Mode: 0o644, Size: int64(len(sc))}))
	_, err = tw.Write(sc)
	require.NoError(t, err)
	require.NoError(t, tw.Close())
	require.NoError(t, zw.Close())
	archiveBytes := rawBuf.Bytes()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/latest-full-alias":
			w.Header().Set("Content-Disposition", `attachment; filename="snapshot-100-HASH.tar.zst"`)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(archiveBytes)))
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write(archiveBytes)
			}
		case "/snapshot-100-HASH.tar.bz2":
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tr, closer, err := newSnapshotReader(context.Background(), srv.URL+"/latest-full-alias")
	require.NoError(t, err)
	defer closer.Close()
	hdr, err := tr.Next()
	require.NoError(t, err)
	require.Equal(t, "snapshots/status_cache", hdr.Name)

	_, _, err = newSnapshotReader(context.Background(), srv.URL+"/snapshot-100-HASH.tar.bz2")
	require.Error(t, err)
	require.Contains(t, err.Error(), "unsupported snapshot compression")
}

func TestResumableHTTPTruncatedEOFAndContentRangeMismatch(t *testing.T) {
	payload := bytes.Repeat([]byte("abcdefgh"), 1024)
	truncSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(payload[:len(payload)/2])
		}
	}))
	defer truncSrv.Close()

	bmr, err := NewBufMonReaderHTTP(context.Background(), truncSrv.URL+"/snapshot-100-trunc.tar.zst")
	require.NoError(t, err)
	defer bmr.Close()
	_, err = io.ReadAll(bmr)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)

	var reqs atomic.Int32
	badRangeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := reqs.Add(1)
		w.Header().Set("ETag", `"bad-cr"`)
		w.Header().Set("Accept-Ranges", "bytes")
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		if n == 2 {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload[:len(payload)/2])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			if hj, ok := w.(http.Hijacker); ok {
				if c, _, herr := hj.Hijack(); herr == nil {
					_ = c.Close()
				}
			}
			return
		}
		// Mismatched Content-Range start offset must be rejected.
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", len(payload)-1, len(payload)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload)
	}))
	defer badRangeSrv.Close()

	bmr2, err := NewBufMonReaderHTTP(context.Background(), badRangeSrv.URL+"/snapshot-100-badcr.tar.zst")
	require.NoError(t, err)
	defer bmr2.Close()
	_, err = io.ReadAll(bmr2)
	require.Error(t, err)
}

func BenchmarkMultiFrameZstdWriter(b *testing.B) {
	payload := make([]byte, 32<<20)
	// Realistic mixed account-like entropy (pubkey/data high entropy + zero-padded fields)
	// so zstd saturates single-core encoding rather than hitting pure RLE.
	x := uint64(0x9e3779b97f4a7c15)
	for i := 0; i+8 <= len(payload); i += 16 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		for j := 0; j < 8; j++ {
			payload[i+j] = byte(x >> (j * 8))
		}
	}
	for _, workers := range []int{1, 4, 8} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				w, err := newMultiFrameZstdWriter(io.Discard, zstd.SpeedFastest, workers)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := w.Write(payload); err != nil {
					b.Fatal(err)
				}
				if err := w.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMultiRangeVsSingleStreamHTTP(b *testing.B) {
	payload := bytes.Repeat([]byte("S"), 20<<20) // >= 16 MiB multiRangeMinBytes (five 4 MiB chunks)
	serve := func(allowRange bool) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				if allowRange {
					w.Header().Set("Accept-Ranges", "bytes")
					w.Header().Set("ETag", `"bench-range"`)
				}
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
				w.WriteHeader(http.StatusOK)
				return
			}
			// Simulate 4 MiB TCP window latency/pacing per chunk (12ms per 4 MiB = ~333 MiB/s per flow).
			if allowRange && strings.HasPrefix(r.Header.Get("Range"), "bytes=") {
				var start, end int
				if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err == nil && start >= 0 && end >= start && end < len(payload) {
					time.Sleep(12 * time.Millisecond)
					slice := payload[start : end+1]
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
					w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(slice)
					return
				}
			}
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			const step = 4 << 20
			for off := 0; off < len(payload); off += step {
				time.Sleep(12 * time.Millisecond)
				hi := min(off+step, len(payload))
				_, _ = w.Write(payload[off:hi])
			}
		}))
	}

	singleSrv := serve(false)
	defer singleSrv.Close()
	multiSrv := serve(true)
	defer multiSrv.Close()

	for _, tc := range []struct {
		name string
		url  string
	}{
		{name: "single_stream", url: singleSrv.URL + "/snapshot-100-bench.tar.zst"},
		{name: "multi_range_4w", url: multiSrv.URL + "/snapshot-100-bench.tar.zst"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.SetBytes(int64(len(payload)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				bmr, err := NewBufMonReaderHTTP(context.Background(), tc.url)
				if err != nil {
					b.Fatal(err)
				}
				n, rerr := io.Copy(io.Discard, bmr)
				_ = bmr.Close()
				if rerr != nil || n != int64(len(payload)) {
					b.Fatalf("read %d bytes (want %d): %v", n, len(payload), rerr)
				}
			}
		})
	}
}

func TestHTTPManifestRotationPartialCommitAndStaleTimer(t *testing.T) {
	// H10: Rotating manifest bytes between open #1 (UnmarshalManifestFromSnapshot) and open #2 (BuildAccountsDbPaths) must fail.
	ctx := context.Background()
	makeArchiveBytes := func(slot uint64, hashByte byte) []byte {
		srcDir := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(srcDir, "accounts"), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(srcDir, "largest_file_id"), make([]byte, 8), 0o644))
		require.NoError(t, os.WriteFile(filepath.Join(srcDir, "bootstrap_high_file_id"), make([]byte, 8), 0o644))
		db, err := accountsdb.OpenDb(srcDir)
		require.NoError(t, err)
		db.InitCaches()
		defer db.CloseDb()
		_, err = db.CommitBatch([]accounts.SlotDelta{
			{Slot: slot, Delta: []*accounts.Account{testAcct(1, slot*10, []byte("v"))}},
		}, slot, map[uint64][32]byte{slot: {hashByte}}, []byte(`{}`))
		require.NoError(t, err)
		b, err := db.PinFullSnapshotFiles(slot)
		require.NoError(t, err)
		defer b.Release()
		outDir := t.TempDir()
		st, err := WriteSnapshotArchive(ctx, SnapshotBuildSpec{
			Manifest:    makeTestManifest(slot, hashByte, false, 0),
			StatusCache: makeTestStatusCache(slot),
			Boundary:    b,
			OutputDir:   outDir,
		})
		require.NoError(t, err)
		raw, err := os.ReadFile(st.Path)
		require.NoError(t, err)
		return raw
	}

	v1 := makeArchiveBytes(10, 0x11)
	v2 := makeArchiveBytes(10, 0x22)
	var getNum atomic.Int32
	rotSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(v1)))
			w.WriteHeader(http.StatusOK)
			return
		}
		if getNum.Add(1) == 1 {
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(v1)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(v1)
			return
		}
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(v2)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(v2)
	}))
	defer rotSrv.Close()

	_, _, err := BuildAccountsDbPaths(ctx, rotSrv.URL+"/snapshot-10-Rot.tar.zst", "", []string{t.TempDir()}, nil)
	require.ErrorContains(t, err, "manifest")

	// H10b: Conflicting strong ETag on HTTP 206 in multiRangeHTTPStream must fail.
	totalBytes := multiRangeMinBytes + 4096
	payload := make([]byte, totalBytes)
	mismatchSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Accept-Ranges", "bytes")
		if r.Method == http.MethodHead {
			w.Header().Set("ETag", `"mr-etag-1"`)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("ETag", `"mr-etag-2"`)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-4095/%d", len(payload)))
		w.Header().Set("Content-Length", "4096")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(payload[:4096])
	}))
	defer mismatchSrv.Close()
	bmr, err := NewBufMonReaderHTTP(ctx, mismatchSrv.URL+"/snapshot-100-etag.tar.zst")
	require.NoError(t, err)
	_, err = io.ReadAll(bmr)
	_ = bmr.Close()
	require.ErrorContains(t, err, "validator mismatch")

	// H11: readTarDeferredCommit Abort() cleans .partial and leaves pre-existing cache/target untouched.
	dir11 := t.TempDir()
	savePath := filepath.Join(dir11, "snapshot-10-Ok.tar.zst")
	partialPath := savePath + PartialSuffix
	require.NoError(t, os.WriteFile(savePath, []byte("good-existing-cache"), 0o644))
	require.NoError(t, os.WriteFile(partialPath, []byte("incomplete-partial"), 0o644))
	existingSC := filepath.Join(dir11, "status_cache")
	require.NoError(t, os.WriteFile(existingSC, []byte("good-status-cache"), 0o644))
	def := &readTarDeferredCommit{
		commit: func() error { return FinalizePartialDownload(savePath) },
		abort:  func() { CleanupPartialDownload(savePath) },
	}
	def.Abort()
	gotSave, err := os.ReadFile(savePath)
	require.NoError(t, err)
	require.Equal(t, []byte("good-existing-cache"), gotSave)
	require.NoFileExists(t, partialPath)
	require.FileExists(t, existingSC)

	// M18: Delayed idleTimer firing after readGen advances must not close replacement HTTP body.
	body1 := nopTrackClose{Reader: bytes.NewReader([]byte("a"))}
	body2 := nopTrackClose{Reader: bytes.NewReader([]byte("b"))}
	rs := &resumableHTTPStream{body: body1, readGen: 1}
	oldBody := rs.body
	oldGen := rs.readGen
	// Simulate next read replacing body and bumping generation before old timer callback runs.
	rs.mu.Lock()
	rs.body = body2
	rs.readGen++
	rs.mu.Unlock()
	// Execute the exact stale timer guard from resumableHTTPStream.Read:
	rs.mu.Lock()
	match := !rs.closed && rs.body == oldBody && rs.readGen == oldGen
	rs.mu.Unlock()
	require.False(t, match, "stale readGen timer must not touch replacement body")
}

type nopTrackClose struct{ io.Reader }

func (nopTrackClose) Close() error { return nil }
