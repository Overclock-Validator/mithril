package directio

import (
	"bytes"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRoundTripAtBlockEdges(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for _, size := range []int{0, 1, 4095, 4096, 4097, 8192, 65535, 65536, 65537, 200_001} {
		want := make([]byte, size)
		rng.Read(want)
		path := filepath.Join(t.TempDir(), "f")
		w, err := Create(path, 64<<10)
		require.NoError(t, err)
		for rest := want; len(rest) > 0; {
			n := min(1+rng.Intn(30_000), len(rest))
			_, err := w.Write(rest[:n])
			require.NoError(t, err)
			rest = rest[n:]
		}
		require.EqualValues(t, size, w.Written())
		require.NoError(t, w.Finish())
		plain, err := os.ReadFile(path)
		require.NoError(t, err)
		require.True(t, bytes.Equal(want, plain), "size %d", size)

		r, err := Open(path, 64<<10, nil)
		require.NoError(t, err)
		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.True(t, bytes.Equal(want, got), "size %d", size)
		for i := 0; i < 50 && size > 0; i++ {
			off := rng.Intn(size)
			p := make([]byte, 1+rng.Intn(size-off))
			require.NoError(t, r.ReadFullAt(p, int64(off)))
			require.True(t, bytes.Equal(want[off:off+len(p)], p))
		}
		require.ErrorIs(t, r.ReadFullAt(make([]byte, 1), int64(size)), io.ErrUnexpectedEOF)
		require.NoError(t, r.Close())
	}
}

func TestCreateRefusesExistingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	require.NoError(t, os.WriteFile(path, []byte("x"), 0o644))
	_, err := Create(path, 4096)
	require.ErrorIs(t, err, os.ErrExist)
}
