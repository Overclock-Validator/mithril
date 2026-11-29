package transactionhistory

import (
	"bytes"
	"encoding/binary"
	"encoding/json"

	"runtime"

	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func testMetadata() *Metadata {
	return &Metadata{
		AccountKeys: []solana.PublicKey{{1}}, Fee: 5, ComputeUnitsConsumed: 6,
		Error: json.RawMessage("null"), PreBalances: []uint64{2}, PostBalances: []uint64{3},
		InnerInstructions: []InnerInstructionGroup{{Index: 0, Instructions: []InnerInstruction{{
			ProgramIDIndex: 0, Accounts: []uint8{0}, Data: []byte{7}, StackHeight: 2,
		}}}},
		PreTokenBalances:  []TokenBalance{{AccountIndex: 0, Mint: solana.PublicKey{2}, Owner: solana.PublicKey{3}, ProgramID: solana.PublicKey{4}, Amount: 8, Decimals: 20}},
		PostTokenBalances: []TokenBalance{{AccountIndex: 0, Mint: solana.PublicKey{2}, Owner: solana.PublicKey{3}, ProgramID: solana.PublicKey{4}, Amount: 9, Decimals: 255}},
		ReturnData:        &ReturnData{ProgramID: solana.PublicKey{5}, Data: []byte{10}},
	}
}

func TestMetadataExactBinaryLayout(t *testing.T) {
	m := testMetadata()
	m.InnerInstructions, m.PreTokenBalances, m.PostTokenBalances, m.ReturnData = nil, nil, nil, nil
	wire, err := m.MarshalBinary()
	require.NoError(t, err)
	// Independent fixed-width layout: version, fee, CU, error vector, one
	// key/pre/post row, three empty counts, and the absent-return tag.
	want := make([]byte, 89)
	want[0], want[4], want[12], want[20] = 1, 5, 6, 4
	copy(want[28:], "null")
	want[32], want[34], want[66], want[74] = 1, 1, 2, 3
	require.Equal(t, want, wire)
	require.Equal(t, len(want), cap(wire))
	size, err := m.encodedSize()
	require.NoError(t, err)
	require.Equal(t, len(want), size)

	m = testMetadata()
	wire, err = m.MarshalBinary()
	require.NoError(t, err)
	// One group (3), one instruction (21 + 1 + 1), two token rows
	// (2 * 107), and a present return value (32 + 8 + 1).
	require.Len(t, wire, 89+3+23+214+41)
	require.Equal(t, len(wire), cap(wire))
	size, err = m.encodedSize()
	require.NoError(t, err)
	require.Equal(t, len(wire), size)
	decoded, err := UnmarshalMetadata(wire)
	require.NoError(t, err)
	require.Equal(t, m, decoded)
}

func TestMetadataExactSizeLimitAndEarlyRefusal(t *testing.T) {
	m := testMetadata()
	m.InnerInstructions[0].Instructions[0].Data = nil
	base, err := m.encodedSize()
	require.NoError(t, err)
	m.InnerInstructions[0].Instructions[0].Data = make([]byte, metadataCPIDataBytes)
	wire, err := m.MarshalBinary()
	require.NoError(t, err)
	require.Len(t, wire, base+metadataCPIDataBytes)
	require.Equal(t, len(wire), cap(wire))
	got, err := UnmarshalMetadata(wire)
	require.NoError(t, err)
	require.Equal(t, m, got)

	// Preserve the complete surrounding record while supplying one byte beyond
	// the CPI ceiling. A remaining-bytes check alone must not accept this input.
	dataEnd := 109 + metadataCPIDataBytes
	bad := append(bytes.Clone(wire[:dataEnd]), 0)
	bad = append(bad, wire[dataEnd:]...)
	binary.LittleEndian.PutUint64(bad[101:], metadataCPIDataBytes+1)
	got, err = UnmarshalMetadata(bad)
	require.Error(t, err)
	require.Nil(t, got)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	got, err = UnmarshalMetadata(bad)
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	require.Nil(t, got)
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(8<<10), "oversized CPI payload allocated before its capture limit")

	m.InnerInstructions[0].Instructions[0].Data = append(m.InnerInstructions[0].Instructions[0].Data, 0)
	var rejected []byte
	var refusal error
	allocs := testing.AllocsPerRun(10, func() { rejected, refusal = m.MarshalBinary() })
	require.Error(t, refusal)
	require.Nil(t, rejected)
	require.Zero(t, allocs, "oversized encoding must be refused before allocating its output")
	oversized := make([]byte, MaxMetadataBytes+1)
	allocs = testing.AllocsPerRun(10, func() { got, refusal = UnmarshalMetadata(oversized) })
	require.Error(t, refusal)
	require.Nil(t, got)
	require.Zero(t, allocs, "outer bound must precede decoder allocations")
}

func FuzzUnmarshalMetadata(f *testing.F) {
	wire, err := testMetadata().MarshalBinary()
	if err != nil {
		f.Fatal(err)
	}
	f.Add(wire)
	f.Add([]byte{})
	f.Add([]byte{255, 255, 255, 255})
	f.Fuzz(func(t *testing.T, data []byte) {
		m, err := UnmarshalMetadata(data)
		if err != nil {
			if m != nil {
				t.Fatal("invalid input returned partial metadata")
			}
			return
		}
		encoded, err := m.MarshalBinary()
		if err != nil {
			t.Fatalf("decoded invalid metadata: %v", err)
		}
		if !bytes.Equal(data, encoded) {
			t.Fatal("accepted encoding did not round-trip exactly")
		}
	})
}
