package snapshot

import (
	"archive/tar"
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

// Firedancer archives carry directory entries, and "snapshots/7/" has as many
// slashes as the manifest path "snapshots/7/7".
func TestUnmarshalManifestSkipsDirectoryEntries(t *testing.T) {
	manifest := make([]byte, 8192) // all zero: an empty bank and storage map
	var archive bytes.Buffer
	zw, err := zstd.NewWriter(&archive)
	require.NoError(t, err)
	tw := tar.NewWriter(zw)
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "snapshots/", Typeflag: tar.TypeDir, Mode: 0o755}))
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "snapshots/7/", Typeflag: tar.TypeDir, Mode: 0o755}))
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "snapshots/7/7", Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(manifest))}))
	_, err = tw.Write(manifest)
	require.NoError(t, err)
	require.NoError(t, tw.Close())
	require.NoError(t, zw.Close())

	dir := t.TempDir()
	file := filepath.Join(dir, "snapshot.tar.zst")
	require.NoError(t, os.WriteFile(file, archive.Bytes(), 0o644))
	_, err = UnmarshalManifestFromSnapshot(context.Background(), file, dir)
	require.NoError(t, err)
	got, err := os.ReadFile(filepath.Join(dir, "manifest"))
	require.NoError(t, err)
	require.Equal(t, manifest, got)
}
