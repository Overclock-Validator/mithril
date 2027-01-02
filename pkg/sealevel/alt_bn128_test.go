package sealevel

import (
	"bytes"
	"math/big"
	"testing"

	"github.com/Overclock-Validator/gnark-crypto/ecc/bn254"
	"github.com/Overclock-Validator/gnark-crypto/ecc/bn254/fp"
	"github.com/stretchr/testify/require"
)

func altBn128TestG1(t *testing.T) (point, negated []byte) {
	t.Helper()
	_, _, g, _ := bn254.Generators()
	var neg bn254.G1Affine
	neg.Neg(&g)
	return altBn128G1Bytes(&g, false), altBn128G1Bytes(&neg, false)
}

// altBn128OffSubgroupG2 finds a point on the G2 curve outside the subgroup.
func altBn128OffSubgroupG2(t *testing.T) *bn254.G2Affine {
	t.Helper()
	for x := uint64(1); x < 100; x++ {
		var p bn254.G2Affine
		p.X.A0.SetUint64(x)
		p.Y.Square(&p.X)
		p.Y.Mul(&p.Y, &p.X)
		p.Y.Add(&p.Y, &altBn128G2B)
		if p.Y.Legendre() != 1 {
			continue
		}
		p.Y.Sqrt(&p.Y)
		if p.IsOnCurve() && !p.IsInSubGroup() {
			return &p
		}
	}
	t.Fatal("no point found")
	return nil
}

// arkworks marks the larger y with 10 in the top bits and infinity with 01.
func TestAltBn128CompressionFlags(t *testing.T) {
	point, negated := altBn128TestG1(t) // y = 2 and y = p - 2
	for _, littleEndian := range []bool{false, true} {
		for _, tc := range []struct {
			name  string
			point []byte
			flags byte
		}{
			{"smaller y", point, 0},
			{"larger y", negated, altBn128FlagNegative},
			{"zero", make([]byte, Bn128G1Len), 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				input := make([]byte, Bn128G1Len)
				altBn128Reverse(input, tc.point, 32, littleEndian)
				compressed, err := altBn128G1Compress(input, littleEndian)
				require.NoError(t, err)
				flagged := compressed[0]
				if littleEndian {
					flagged = compressed[31]
				}
				require.Equal(t, tc.flags, flagged&altBn128FlagMask)
				got, err := altBn128G1Decompress(compressed, littleEndian)
				require.NoError(t, err)
				require.Equal(t, input, got)
			})
		}
	}

	compressed, err := altBn128G1Compress(point, false)
	require.NoError(t, err)
	compressed[0] |= altBn128FlagMask
	_, err = altBn128G1Decompress(compressed, false)
	require.Error(t, err, "both flags at once")
}

func TestAltBn128CompressionSkipsCurveCheck(t *testing.T) {
	offCurve := make([]byte, Bn128G1Len)
	offCurve[31], offCurve[63] = 1, 1
	compressed, err := altBn128G1Compress(offCurve, false)
	require.NoError(t, err)
	require.Equal(t, offCurve[:32], compressed)
	_, err = altBn128G1Add(append(bytes.Clone(offCurve), make([]byte, Bn128G1Len)...), false)
	require.Error(t, err)
}

func TestAltBn128RejectsUnreducedCoordinates(t *testing.T) {
	point, _ := altBn128TestG1(t)
	x := new(big.Int).SetBytes(point[:32])
	x.Add(x, fp.Modulus()).FillBytes(point[:32])
	_, err := altBn128G1Add(append(point, make([]byte, Bn128G1Len)...), false)
	require.Error(t, err)
	_, err = altBn128G1Compress(point, false)
	require.Error(t, err)
}

func TestAltBn128FlaggedInfinityOperand(t *testing.T) {
	point, _ := altBn128TestG1(t)
	infinity := make([]byte, Bn128G1Len)
	infinity[32] = altBn128FlagInfinity
	got, err := altBn128G1Add(append(bytes.Clone(point), infinity...), false)
	require.NoError(t, err)
	require.Equal(t, point, got)
}

// Agave checks the subgroup for multiplication and pairing, not for addition
// or decompression.
func TestAltBn128G2SubgroupChecks(t *testing.T) {
	p := altBn128OffSubgroupG2(t)
	point := altBn128G2Bytes(p, false)

	sum, err := altBn128G2Add(append(bytes.Clone(point), make([]byte, Bn128G2Len)...), false)
	require.NoError(t, err)
	require.Equal(t, point, sum)

	compressed, err := altBn128G2Compress(point, false)
	require.NoError(t, err)
	decompressed, err := altBn128G2Decompress(compressed, false)
	require.NoError(t, err)
	require.Equal(t, point, decompressed)

	scalar := make([]byte, 32)
	scalar[31] = 1
	_, err = altBn128G2Mul(append(bytes.Clone(point), scalar...), false)
	require.Error(t, err)

	g1, _ := altBn128TestG1(t)
	_, err = altBn128PairingCheck(append(g1, point...), true, false)
	require.Error(t, err)
}
