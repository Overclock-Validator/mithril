package turbine

import (
	"context"
	"encoding/binary"
	"math"
	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestShredFeaturesApplyGeometryAndProofIndependently(t *testing.T) {
	data := Shred{Type: ShredTypeData, Variant: merkleDataChained | 6, FECSetIndex: 32, Index: 63,
		Flags: shredFlagLastShredInSlot, Payload: make([]byte, dataPayloadSize), Data: make([]byte, 963)}
	code := Shred{Type: ShredTypeCode, Variant: merkleCodeChained | 6, FECSetIndex: 32, Index: 63,
		NumDataShreds: 32, NumCodingShreds: 32, Position: 31}
	fixed := ShredFeatures{EnforceFixedFECSet: true}
	proof := ShredFeatures{EnforceCorrectProofSize: true}
	for _, shred := range []Shred{data, code} {
		require.NoError(t, fixed.validate(&shred))
		require.NoError(t, proof.validate(&shred))
	}
	for _, test := range []struct {
		name   string
		shred  Shred
		mutate func(*Shred)
	}{
		{"misaligned set", data, func(shred *Shred) { shred.FECSetIndex = 33 }},
		{"index before set", data, func(shred *Shred) { shred.Index = 31 }},
		{"index after set", code, func(shred *Shred) { shred.Index = 64 }},
		{"overflowing set", data, func(shred *Shred) { shred.FECSetIndex, shred.Index = math.MaxUint32-31, math.MaxUint32 }},
		{"middle last data", data, func(shred *Shred) { shred.Index = 62 }},
		{"last data without complete", data, func(shred *Shred) { shred.Flags = 0x80 }},
		{"data count", code, func(shred *Shred) { shred.NumDataShreds = 31 }},
		{"coding count", code, func(shred *Shred) { shred.NumCodingShreds = 33 }},
		{"coding position", code, func(shred *Shred) { shred.Position = 32 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.mutate(&test.shred)
			require.ErrorIs(t, fixed.validate(&test.shred), ErrInvalidFixedFECSet)
			require.NoError(t, proof.validate(&test.shred))
		})
	}
	data.Variant = merkleDataChained | 5
	code.Variant = merkleCodeChained | 7
	for _, shred := range []Shred{data, code} {
		require.NoError(t, fixed.validate(&shred))
		require.ErrorIs(t, proof.validate(&shred), ErrInvalidShredProof)
	}
	data.Variant = merkleDataResigned | 6
	require.ErrorIs(t, proof.validate(&data), ErrInvalidDataShred)
	data.Data = data.Data[:899]
	require.NoError(t, proof.validate(&data))
	data.Payload = data.Payload[:dataPayloadSize-1]
	require.ErrorIs(t, proof.validate(&data), ErrInvalidDataShred)
}

func TestReceiverAppliesShredFeaturesToNetworkRepairAndSpool(t *testing.T) {
	spool, err := OpenShredSpool(t.TempDir(), 0)
	require.NoError(t, err)
	t.Cleanup(spool.Close)
	receiver := NewUDPReceiver("")
	receiver.SetShredSpool(spool)
	receiver.SetShredFeatures(func(slot uint64) ShredFeatures {
		return ShredFeatures{EnforceCorrectProofSize: slot >= 100}
	})
	packet := make([]byte, dataPayloadSize)
	packet[shredVariantOffset] = merkleDataChained | 5
	binary.LittleEndian.PutUint16(packet[dataSizeOffset:], dataHeaderSize)
	binary.LittleEndian.PutUint16(packet[dataParentOffsetOffset:], 1)
	for _, tc := range []struct {
		slot   uint64
		repair bool
		keep   bool
	}{
		{99, false, true},
		{100, false, false},
		{101, true, false},
	} {
		binary.LittleEndian.PutUint64(packet[shredSlotOffset:], tc.slot)
		require.True(t, receiver.processPacket(context.Background(), nil, packet, nil, tc.repair))
		require.Equal(t, tc.keep, spool.HasSlot(tc.slot))
		_, held := receiver.assembler.HeadShredDetail(tc.slot)
		require.Equal(t, tc.keep, held)
	}
	require.EqualValues(t, 2, receiver.parseErrors.Load())

	// An existing spool may contain packets accepted by an older build.
	binary.LittleEndian.PutUint64(packet[shredSlotOffset:], 102)
	shred, err := ParseShred(packet)
	require.NoError(t, err)
	require.True(t, spool.AppendShred(shred, packet))
	work, read := receiver.hydrateSlot(102)
	require.True(t, read)
	require.Nil(t, work)
	_, held := receiver.assembler.HeadShredDetail(102)
	require.False(t, held)
	require.EqualValues(t, 3, receiver.parseErrors.Load())

	receiver.SetShredFeatures(nil)
	_, read = receiver.hydrateSlot(102)
	require.True(t, read)
	_, held = receiver.assembler.HeadShredDetail(102)
	require.True(t, held)
}

func TestReceiverRejectsInvalidRecoveredShredDataSize(t *testing.T) {
	const slot = 100
	leader, err := solana.NewRandomPrivateKey()
	require.NoError(t, err)
	encoder, err := acquireErasureEncoder()
	require.NoError(t, err)
	t.Cleanup(func() { releaseErasureEncoder(encoder) })
	generator := &ShredGenerator{Slot: slot, ParentSlot: slot - 1}
	capacity := dataCapacity(6, false)
	packets, _, err := generator.makeFECBatch(encoder, leader, nil, capacity, 6, false, 1, 0, false, false, solana.Hash{}, 0, 0)
	require.NoError(t, err)
	binary.LittleEndian.PutUint16(packets[0][dataSizeOffset:], uint16(dataHeaderSize+capacity+1))
	_, err = finishErasureBatch(encoder, leader, packets, solana.Hash{}, 6, false)
	require.NoError(t, err)

	receiver := NewUDPReceiver("")
	receiver.SetLeaderForSlot(func(uint64) (solana.PublicKey, bool) { return leader.PublicKey(), true })
	receiver.SetShredFeatures(func(uint64) ShredFeatures { return ShredFeatures{EnforceCorrectProofSize: true} })
	// Shred zero was never received. The other 31 data shreds and one
	// coding shred reconstruct its invalid, signed wire data size.
	for _, packet := range packets[1 : dataShredsPerFECBlock+1] {
		require.True(t, receiver.processPacket(context.Background(), nil, packet, nil, false))
	}
	require.Zero(t, receiver.parseErrors.Load())
	require.EqualValues(t, 1, receiver.assemblyErrors.Load())
	require.ErrorIs(t, <-receiver.errs, ErrInvalidDataShred)
	require.Zero(t, receiver.assembler.RecoveredDataShreds())
}
