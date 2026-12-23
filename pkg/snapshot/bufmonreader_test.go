package snapshot

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDownloadWaitsForABusySource(t *testing.T) {
	for _, c := range []struct {
		name, retryAfter string
		gets             int
		ok               bool
	}{
		{"asks to come back", "1", 2, true},
		{"does not", "", 1, false},
		{"longer than the limit", "3600", 1, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			gets := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					if gets++; gets == 1 {
						if c.retryAfter != "" {
							w.Header().Set("Retry-After", c.retryAfter)
						}
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
				}
				_, _ = w.Write([]byte("archive"))
			}))
			defer srv.Close()
			r, err := NewBufMonReaderHTTP(context.Background(), srv.URL)
			require.Equal(t, c.gets, gets)
			if !c.ok {
				require.ErrorContains(t, err, "503")
				return
			}
			require.NoError(t, err)
			defer r.Close()
			data, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, "archive", string(data))
		})
	}
	t.Run("stops with the node", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				w.Header().Set("Retry-After", "30")
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		}))
		defer srv.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, err := NewBufMonReaderHTTP(ctx, srv.URL)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}
