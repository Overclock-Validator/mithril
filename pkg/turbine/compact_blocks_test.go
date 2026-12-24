package turbine

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A compact block is the slot's data shreds, whichever shreds were received,
// and assembles into the same block as the raw packets.
func TestCompactSlotRoundTrip(t *testing.T) {
	all, want := generatedAlpenglowSlotPackets(t)
	encoded, err := EncodeCompactSlot(100, all)
	require.NoError(t, err)
	got, err := DecodeCompactSlot(encoded)
	require.NoError(t, err)
	require.Equal(t, want, got)

	// Data shreds missing, covered by coding shreds: the same compact form.
	var partial [][]byte
	for _, packet := range all {
		shred, err := ParseShred(packet)
		require.NoError(t, err)
		if shred.Type == ShredTypeData && shred.Index == shred.FECSetIndex {
			continue
		}
		partial = append(partial, packet)
	}
	recovered, err := EncodeCompactSlot(100, partial)
	require.NoError(t, err)
	again, err := DecodeCompactSlot(recovered)
	require.NoError(t, err)
	require.Equal(t, want, again)

	fromRaw, err := BlockFromSpooledPackets(100, all)
	require.NoError(t, err)
	fromCompact, err := BlockFromSpooledPackets(100, got)
	require.NoError(t, err)
	require.Equal(t, fromRaw.Blockhash, fromCompact.Blockhash)
	require.Equal(t, len(fromRaw.Transactions), len(fromCompact.Transactions))

	// A slot that does not assemble has no compact form; junk does not decode.
	_, err = EncodeCompactSlot(100, all[:1])
	require.Error(t, err)
	_, err = DecodeCompactSlot([]byte("junk"))
	require.Error(t, err)
	_, err = DecodeCompactSlot(encoded[:len(encoded)/2])
	require.Error(t, err)
}

// Slots leaving the raw window are compacted in the background, the raw file
// goes once the compact one is in place, and the compact directory stays
// within its size limit by dropping the oldest slots.
func TestSpoolArchiveCompactsOlderSlots(t *testing.T) {
	all, _ := generatedAlpenglowSlotPackets(t)
	one, err := EncodeCompactSlot(100, all)
	require.NoError(t, err)
	raw, compact := t.TempDir(), t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(compact, "c5.shreds.zst.tmp"), []byte("cut short"), 0o644))

	// Room for the one real slot and little else.
	compactor, err := StartBlockCompactor(raw, compact, int64(len(one))+16)
	require.NoError(t, err)
	defer compactor.Close()
	_, err = os.Stat(filepath.Join(compact, "c5.shreds.zst.tmp"))
	require.ErrorIs(t, err, os.ErrNotExist)

	spool, err := OpenShredSpool(t.TempDir(), 64<<20)
	require.NoError(t, err)
	defer spool.Close()
	spool.SetArchiveCompactor(compactor)
	require.NoError(t, spool.SetArchiveRetention(raw, 2))
	// Slot 100 is real; 101..104 hold a byte each and do not assemble.
	for _, packet := range all {
		spool.Append(100, packet)
	}
	for slot := uint64(101); slot <= 104; slot++ {
		spool.Append(slot, []byte{1})
	}
	spool.SetFloor(105) // archives 100..104; the raw window keeps 102..104

	require.Eventually(t, func() bool {
		_, _, compacted, unassembled, _ := compactor.Stats()
		return compacted == 1 && unassembled == 1
	}, 10*time.Second, 10*time.Millisecond)
	packets, err := ReadCompactSlotFile(filepath.Join(compact, CompactFileName(100)))
	require.NoError(t, err)
	block, err := BlockFromSpooledPackets(100, packets)
	require.NoError(t, err)
	require.EqualValues(t, 100, block.Slot)
	for _, gone := range []uint64{100, 101} {
		_, err = os.Stat(filepath.Join(raw, SpoolFileName(gone)))
		require.ErrorIs(t, err, os.ErrNotExist, "raw slot %d", gone)
	}
	_, err = os.Stat(filepath.Join(compact, CompactFileName(101)))
	require.ErrorIs(t, err, os.ErrNotExist, "a slot that does not assemble is not kept")
	_, err = os.Stat(filepath.Join(raw, SpoolFileName(102)))
	require.NoError(t, err)
	slots, bytes, _, _, _ := compactor.Stats()
	require.Equal(t, 1, slots)
	require.EqualValues(t, len(one), bytes)

	// A second run counts what is there, and a newer slot pushes the oldest
	// out once the limit is passed.
	compactor.Close()
	next, err := StartBlockCompactor(raw, compact, int64(len(one))+16)
	require.NoError(t, err)
	defer next.Close()
	slots, _, _, _, _ = next.Stats()
	require.Equal(t, 1, slots)
	require.NoError(t, os.WriteFile(filepath.Join(compact, CompactFileName(200)), one, 0o644))
	next.Close()
	last, err := StartBlockCompactor(raw, compact, int64(len(one))+16)
	require.NoError(t, err)
	defer last.Close()
	slots, _, _, _, evicted := last.Stats()
	require.Equal(t, 1, slots)
	require.EqualValues(t, 1, evicted)
	_, err = os.Stat(filepath.Join(compact, CompactFileName(100)))
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = os.Stat(filepath.Join(compact, CompactFileName(200)))
	require.NoError(t, err)

	// Slots below the floor are refused, so the caller deletes them.
	SetBlockArchiveFloor(150)
	defer SetBlockArchiveFloor(0)
	require.False(t, last.Offer(149))
	require.True(t, last.Offer(150))
	var none *BlockCompactor
	require.False(t, none.Offer(1))
	none.Close()
	_, err = StartBlockCompactor(raw, compact, 0)
	require.Error(t, err)
}

// Encoders and decoders are reused between slots, also by several callers at
// once. Run with -race.
func TestCompactCodecReuseIsConcurrentSafe(t *testing.T) {
	var wg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := 0; round < 50; round++ {
				plain := append([]byte(nil), compactFileMagic[:]...)
				want := bytes.Repeat([]byte{byte(worker), byte(round)}, 300+round)
				plain = binary.LittleEndian.AppendUint32(plain, uint32(len(want)))
				plain = append(plain, want...)
				encoded, err := compressCompact(plain)
				if err != nil {
					t.Error(err)
					return
				}
				packets, err := DecodeCompactSlot(encoded)
				if err != nil || len(packets) != 1 || !bytes.Equal(packets[0], want) {
					t.Errorf("worker %d round %d: %v", worker, round, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}
