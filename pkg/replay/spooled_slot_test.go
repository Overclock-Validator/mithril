package replay

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/stretchr/testify/require"
)

// A slot the spool has dropped is read from the kept blocks; the spool wins
// when both hold it, and a damaged spool file is an error, not a fallback.
func TestReadSpooledSlotFallsBackToKeptBlocks(t *testing.T) {
	spoolDir, kept := t.TempDir(), t.TempDir()
	write := func(dir string, slot uint64, payload byte) {
		spool, err := turbine.OpenShredSpool(dir, 1<<20)
		require.NoError(t, err)
		spool.Append(slot, []byte{payload})
		spool.Close()
	}
	write(spoolDir, 7, 1)
	write(kept, 7, 2)
	write(kept, 8, 3)

	packets, err := ReadSpooledSlot(7, spoolDir, kept)
	require.NoError(t, err)
	require.Equal(t, [][]byte{{1}}, packets)
	packets, err = ReadSpooledSlot(8, spoolDir, "", kept)
	require.NoError(t, err)
	require.Equal(t, [][]byte{{3}}, packets)

	_, err = ReadSpooledSlot(9, spoolDir, kept)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.ErrorContains(t, err, spoolDir)
	_, err = ReadSpooledSlot(9, spoolDir)
	require.ErrorIs(t, err, os.ErrNotExist)

	// The compact form is read when neither directory has the raw file.
	archive := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(archive, turbine.CompactFileName(9)), []byte("junk"), 0o644))
	_, err = ReadSpooledSlot(9, spoolDir, kept, archive)
	require.ErrorContains(t, err, "compact block")
	require.NoError(t, os.WriteFile(filepath.Join(spoolDir, turbine.SpoolFileName(8)), []byte("junk"), 0o644))
	_, err = ReadSpooledSlot(8, spoolDir, kept)
	require.ErrorContains(t, err, "not a shred spool file")
}

// A running node appends to the files queries read: a record only partly
// written is left out, and whether the rest is a whole block is the decoder's
// question.
func TestReadSpooledSlotSkipsAPartlyWrittenRecord(t *testing.T) {
	dir := t.TempDir()
	spool, err := turbine.OpenShredSpool(dir, 1<<20)
	require.NoError(t, err)
	spool.Append(7, []byte("one"))
	spool.Append(7, []byte("two"))
	spool.Close()
	path := filepath.Join(dir, turbine.SpoolFileName(7))
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(path, info.Size()-1))
	packets, err := ReadSpooledSlot(7, dir)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("one")}, packets)
}
