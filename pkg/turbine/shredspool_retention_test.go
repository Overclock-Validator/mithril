package turbine

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// The archive keeps the slots within the retention of the newest archived
// slot, deletes older ones, and counts files an earlier run left.
func TestSpoolArchiveRetentionPrunes(t *testing.T) {
	spoolDir, kept := t.TempDir(), t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(kept, SpoolFileName(90)), []byte("old run"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(kept, "notes.txt"), []byte("not a slot"), 0o644))
	spool, err := OpenShredSpool(spoolDir, 1<<20)
	require.NoError(t, err)
	defer spool.Close()
	require.Error(t, spool.SetArchiveRetention(kept, 0))
	require.NoError(t, spool.SetArchiveRetention(kept, 5))

	held := func() []uint64 {
		entries, err := os.ReadDir(kept)
		require.NoError(t, err)
		var slots []uint64
		for _, entry := range entries {
			if slot, ok := SpoolSlotFromName(entry.Name()); ok {
				slots = append(slots, slot)
			}
		}
		return slots
	}
	for slot := uint64(100); slot <= 110; slot++ {
		spool.Append(slot, []byte{byte(slot)})
	}
	spool.SetFloor(104) // archives 100..103; 90 is more than 5 below 103
	require.Equal(t, []uint64{100, 101, 102, 103}, held())
	spool.SetFloor(111) // archives the rest, in map order
	require.Equal(t, []uint64{105, 106, 107, 108, 109, 110}, held())
	_, err = os.Stat(filepath.Join(kept, "notes.txt"))
	require.NoError(t, err, "only slot files are pruned")
	packets, err := ReadSpoolFile(filepath.Join(kept, SpoolFileName(110)))
	require.NoError(t, err)
	require.Equal(t, [][]byte{{110}}, packets)
}

// ArchiveFromEnv applies the process-wide retention unless the environment
// names an archive, which keeps everything.
func TestArchiveFromEnvPrefersEnvironment(t *testing.T) {
	kept, all := t.TempDir(), t.TempDir()
	SetBlockRetention(kept, 2)
	defer SetBlockRetention("", 0)
	require.Equal(t, kept, BlockRetentionDir())

	spool, err := OpenShredSpool(t.TempDir(), 1<<20)
	require.NoError(t, err)
	defer spool.Close()
	dir, err := ArchiveFromEnv(spool)
	require.NoError(t, err)
	require.Equal(t, kept, dir)
	require.EqualValues(t, 2, spool.archiveKeep)

	t.Setenv(ShredArchiveEnv, all)
	require.Equal(t, all, BlockRetentionDir())
	other, err := OpenShredSpool(t.TempDir(), 1<<20)
	require.NoError(t, err)
	defer other.Close()
	dir, err = ArchiveFromEnv(other)
	require.NoError(t, err)
	require.Equal(t, all, dir)
	require.Zero(t, other.archiveKeep)
}

// At tip the receiver keeps the spool to the slots just behind replay, so it
// never fills and stops taking new slots, and what it drops reaches the
// archive.
func TestAdvanceSpoolBehindReplayArchives(t *testing.T) {
	kept := t.TempDir()
	spool, err := OpenShredSpool(t.TempDir(), 1<<20)
	require.NoError(t, err)
	defer spool.Close()
	require.NoError(t, spool.SetArchiveRetention(kept, 8192))
	receiver := &UDPReceiver{spool: spool}
	const first = uint64(10_000)
	for slot := first; slot < first+600; slot++ {
		spool.Append(slot, []byte{1})
	}
	// The spool is cut only behind the durably committed root.
	receiver.SetDurableSpoolRoot(first + 599)
	receiver.AdvanceSpoolBehindReplay(first + 599)
	floor := first + 599 - SpoolTipKeepSlots
	require.False(t, spool.HasSlot(floor-1))
	require.True(t, spool.HasSlot(floor))
	_, err = os.Stat(filepath.Join(kept, SpoolFileName(floor-1)))
	require.NoError(t, err)
	_, err = os.Stat(filepath.Join(kept, SpoolFileName(floor)))
	require.ErrorIs(t, err, os.ErrNotExist)

	var none *UDPReceiver
	none.AdvanceSpoolBehindReplay(first) // no receiver, no spool, early slots: no-ops
	(&UDPReceiver{}).AdvanceSpoolBehindReplay(first)
	receiver.AdvanceSpoolBehindReplay(100)
	require.True(t, spool.HasSlot(floor))
}
