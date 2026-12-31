package turbine

import (
	"context"
	"encoding/binary"
	"math"
	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestDiscardUnexpectedDataCompletePlacement(t *testing.T) {
	active := ShredFeatures{DiscardUnexpectedDataComplete: true}
	for _, test := range []struct {
		name    string
		typ     ShredType
		start   uint32
		index   uint32
		flags   byte
		discard bool
	}{
		{"complete on last of set", ShredTypeData, 64, 95, shredFlagDataComplete, false},
		{"last in slot on last of set", ShredTypeData, 64, 95, shredFlagLastShredInSlot, false},
		{"complete on first of set", ShredTypeData, 64, 64, shredFlagDataComplete, true},
		{"complete in middle of set", ShredTypeData, 64, 74, shredFlagDataComplete | 5, true},
		{"complete one before last of set", ShredTypeData, 64, 94, shredFlagDataComplete, true},
		{"complete past set", ShredTypeData, 64, 96, shredFlagDataComplete, true},
		{"complete before set", ShredTypeData, 64, 63, shredFlagDataComplete, true},
		{"last in slot in middle of set", ShredTypeData, 64, 74, shredFlagLastShredInSlot, true},
		{"no flag in middle of set", ShredTypeData, 64, 74, shredFlagTickMask, false},
		{"no flag on last of set", ShredTypeData, 64, 95, 0, false},
		// Set alignment is EnforceFixedFECSet's rule, not this one's.
		{"complete on last of unaligned set", ShredTypeData, 65, 96, shredFlagDataComplete, false},
		{"complete on last of highest set", ShredTypeData, math.MaxUint32 - 32, math.MaxUint32 - 1, shredFlagDataComplete, false},
		{"complete where set end overflows", ShredTypeData, math.MaxUint32 - 31, math.MaxUint32, shredFlagDataComplete, true},
		{"coding shred", ShredTypeCode, 64, 74, shredFlagDataComplete, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			shred := &Shred{Type: test.typ, Slot: 100, FECSetIndex: test.start, Index: test.index, Flags: test.flags}
			require.NoError(t, ShredFeatures{}.validate(shred))
			if test.discard {
				require.ErrorIs(t, active.validate(shred), ErrUnexpectedDataComplete)
			} else {
				require.NoError(t, active.validate(shred))
			}
		})
	}
}

// discardFrom turns the rule on for slots at or after first.
func discardFrom(first uint64) func(uint64) ShredFeatures {
	return func(slot uint64) ShredFeatures {
		return ShredFeatures{DiscardUnexpectedDataComplete: slot >= first}
	}
}

func TestReceiverDiscardsUnexpectedDataCompleteFromActivation(t *testing.T) {
	const firstSlot = 100
	spool, err := OpenShredSpool(t.TempDir(), 0)
	require.NoError(t, err)
	t.Cleanup(spool.Close)
	receiver := NewUDPReceiver("")
	receiver.SetShredSpool(spool)
	receiver.SetShredFeatures(discardFrom(firstSlot))
	packet := func(slot uint64, index uint32) []byte {
		p := make([]byte, dataPayloadSize)
		p[shredVariantOffset] = merkleDataChained | proofEntriesFor32x32
		binary.LittleEndian.PutUint64(p[shredSlotOffset:], slot)
		binary.LittleEndian.PutUint32(p[shredIndexOffset:], index)
		binary.LittleEndian.PutUint16(p[dataParentOffsetOffset:], 1)
		p[dataFlagsOffset] = shredFlagDataComplete
		binary.LittleEndian.PutUint16(p[dataSizeOffset:], dataHeaderSize)
		return p
	}
	var discarded uint64
	for _, test := range []struct {
		slot   uint64
		index  uint32
		repair bool
		keep   bool
	}{
		{firstSlot - 2, 10, false, true},
		{firstSlot - 1, 10, true, true},
		{firstSlot, 10, false, false},
		{firstSlot + 1, 10, true, false},
		{firstSlot + 2, 31, false, true},
		{firstSlot + 3, 31, true, true},
	} {
		require.True(t, receiver.processPacket(context.Background(), nil, packet(test.slot, test.index), nil, test.repair))
		_, held := receiver.assembler.HeadShredDetail(test.slot)
		require.Equal(t, test.keep, held, "slot %d", test.slot)
		require.Equal(t, test.keep, spool.HasSlot(test.slot), "slot %d", test.slot)
		if !test.keep {
			discarded++
			require.ErrorIs(t, <-receiver.errs, ErrUnexpectedDataComplete)
		}
		require.Equal(t, discarded, receiver.parseErrors.Load())
	}

	// A spool may hold shreds written before the rule was known.
	const spooled = firstSlot + 4
	raw := packet(spooled, 10)
	shred, err := ParseShred(raw)
	require.NoError(t, err)
	require.True(t, spool.AppendShred(shred, raw))
	_, read := receiver.hydrateSlot(spooled)
	require.True(t, read)
	_, held := receiver.assembler.HeadShredDetail(spooled)
	require.False(t, held)
	receiver.SetShredFeatures(discardFrom(spooled + 1))
	_, read = receiver.hydrateSlot(spooled)
	require.True(t, read)
	_, held = receiver.assembler.HeadShredDetail(spooled)
	require.True(t, held)
}

// The flagged shred never arrives, so only erasure recovery can expose it.
func TestReceiverDiscardsRecoveredUnexpectedDataComplete(t *testing.T) {
	const slot = 100
	leader, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)
	for _, test := range []struct {
		name      string
		missing   int
		flagged   int
		firstSlot uint64
		recovered uint64
	}{
		{"before activation", 3, 3, slot + 1, 1},
		{"after activation", 3, 3, slot, 0},
		{"after activation, last of set", 31, 31, slot, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			encoder, err := acquireErasureEncoder()
			require.NoError(t, err)
			t.Cleanup(func() { releaseErasureEncoder(encoder) })
			generator := &ShredGenerator{Slot: slot, ParentSlot: slot - 1}
			packets, _, err := generator.makeFECBatch(encoder, leader, nil, dataCapacity(proofEntriesFor32x32, false),
				proofEntriesFor32x32, false, 1, 0, false, false, solana.Hash{}, 0, 0)
			require.NoError(t, err)
			packets[test.flagged][dataFlagsOffset] |= shredFlagDataComplete
			_, err = finishErasureBatch(encoder, leader, packets, solana.Hash{}, proofEntriesFor32x32, false)
			require.NoError(t, err)

			receiver := NewUDPReceiver("")
			receiver.SetLeaderForSlot(func(uint64) (solana.PublicKey, bool) { return leader.PublicKey(), true })
			receiver.SetShredFeatures(discardFrom(test.firstSlot))
			for i, packet := range packets[:dataShredsPerFECBlock+1] {
				if i != test.missing {
					require.True(t, receiver.processPacket(context.Background(), nil, packet, nil, false))
				}
			}
			require.Zero(t, receiver.parseErrors.Load())
			require.Equal(t, test.recovered, receiver.assembler.RecoveredDataShreds())
			if test.recovered == 0 {
				require.EqualValues(t, 1, receiver.assemblyErrors.Load())
				require.ErrorIs(t, <-receiver.errs, ErrUnexpectedDataComplete)
			} else {
				require.Zero(t, receiver.assemblyErrors.Load())
			}
		})
	}
}

func TestUnexpectedDataCompleteAcceptsAgaveAndGeneratedShreds(t *testing.T) {
	leader, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)
	packets := agavePaddedSlot1752420Packets(t)
	generator := &ShredGenerator{Slot: 100, ParentSlot: 99}
	unsignedSet := dataShredsPerFECBlock * dataCapacity(proofEntriesFor32x32, false)
	for _, size := range []int{1, unsignedSet, 2*unsignedSet + 1} {
		for _, last := range []bool{false, true} {
			generated, _, _, _, err := generator.MakeShredsFromData(leader, make([]byte, size), last, solana.Hash{}, 64, 64)
			require.NoError(t, err)
			packets = append(packets, generated...)
		}
	}
	complete := 0
	for _, packet := range packets {
		shred, err := ParseShred(packet)
		require.NoError(t, err)
		require.NoError(t, ShredFeatures{DiscardUnexpectedDataComplete: true}.validate(shred))
		if shred.Type == ShredTypeData && shred.DataComplete() {
			complete++
		}
	}
	require.GreaterOrEqual(t, complete, 7)
}
