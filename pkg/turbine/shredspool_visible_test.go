package turbine

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// RPC queries read slot files of a running node without its spool: a slot
// that completed assembles from its file while the spool still holds the file
// open, and shreds arriving later never leave part of a record in it.
func TestShredSpoolCompleteSlotReadableFromItsFile(t *testing.T) {
	all, _ := generatedAlpenglowSlotPackets(t)
	for _, packets := range [][][]byte{all[:4], all} { // under and over the write buffer
		dir := t.TempDir()
		spool, err := OpenShredSpool(dir, 0)
		require.NoError(t, err)
		defer spool.Close()
		for _, packet := range packets {
			spool.Append(100, packet)
		}
		spool.MarkComplete(100, 1, 2)

		path := filepath.Join(dir, SpoolFileName(100))
		require.Eventually(t, func() bool {
			got, err := ReadSpoolFile(path)
			return err == nil && len(got) == len(packets)
		}, 5*time.Second, time.Millisecond)
		got, err := ReadSpoolFile(path)
		require.NoError(t, err)
		if len(packets) == len(all) {
			_, err = BlockFromSpooledPackets(100, got)
			require.NoError(t, err)
		}

		for i := range 300 {
			spool.Append(100, packets[i%len(packets)])
			_, err := ReadSpoolFile(path)
			require.NoError(t, err, "straggler %d", i)
		}
	}
}

// A slot already marked complete by an earlier run is flushed when it
// completes again: what it lacked on disk was appended since.
func TestShredSpoolCompletingAgainFlushes(t *testing.T) {
	dir := t.TempDir()
	spool, err := OpenShredSpool(dir, 0)
	require.NoError(t, err)
	spool.Append(7, []byte("one"))
	spool.MarkComplete(7, 0, 1)
	spool.Close()

	spool, err = OpenShredSpool(dir, 0)
	require.NoError(t, err)
	defer spool.Close()
	spool.Append(7, []byte("two"))
	spool.MarkComplete(7, 0, 1)
	require.Eventually(t, func() bool {
		got, err := ReadSpoolFile(filepath.Join(dir, SpoolFileName(7)))
		return err == nil && len(got) == 2
	}, 5*time.Second, time.Millisecond)
}
