package sealevel

import (
	"errors"
	"math/big"

	"github.com/Overclock-Validator/gnark-crypto/ecc/bn254"
	"github.com/Overclock-Validator/gnark-crypto/ecc/bn254/fp"
	"github.com/Overclock-Validator/gnark-crypto/ecc/bn254/fptower"
	"github.com/Overclock-Validator/gnark-crypto/ecc/bn254/fr"
)

// The alt_bn128 (BN254) operations behind sol_alt_bn128_group_op and
// sol_alt_bn128_compression.
//
// Agave parses and prints points with arkworks (ark-bn254, through the
// solana-bn254 crate), so this file follows arkworks and not EIP-197 where
// the two disagree:
//
//   - Every coordinate must be below the field modulus. Only the last one in
//     little-endian order (y of an uncompressed point, x of a compressed one)
//     carries flags, in its top two bits: 00 or 10 for a finite point, 01 for
//     the point at infinity and 11 for an error. The flags are valid input for
//     uncompressed points too.
//   - In a compressed point, 00 means the smaller of the two y values and 10
//     the larger. The point at infinity is all zeroes when the uncompressed
//     point was all zeroes, and 01 with a zero x when it was flagged.
//   - Compression does not look at the curve equation at all, and
//     decompression does not check that a G2 point is in the subgroup.
//   - G2 addition checks the curve equation only. G2 multiplication and
//     pairing check the subgroup as well.
//
// Points are handled in big-endian order here: a G1 point is x then y, a G2
// point is x1, x0, y1, y0. Little-endian input is the same bytes with each
// coordinate (32 bytes in G1, 64 in G2) reversed.

const (
	altBn128FlagMask     = 0b11 << 6
	altBn128FlagInfinity = 0b01 << 6
	altBn128FlagNegative = 0b10 << 6
)

var (
	errAltBn128InvalidInput = errors.New("AltBn128Error::InvalidInputData")
	errAltBn128Group        = errors.New("AltBn128Error::GroupError")
)

var altBn128G1B, altBn128G2B = altBn128CurveConstants()

// altBn128CurveConstants returns the b coefficients of y² = x³ + b in G1 and G2.
// They are derived from the generators, which gnark does export.
func altBn128CurveConstants() (fp.Element, fptower.E2) {
	_, _, g1, g2 := bn254.Generators()

	var b1, t1 fp.Element
	t1.Square(&g1.X)
	t1.Mul(&t1, &g1.X)
	b1.Square(&g1.Y)
	b1.Sub(&b1, &t1)

	var b2, t2 fptower.E2
	t2.Square(&g2.X)
	t2.Mul(&t2, &g2.X)
	b2.Square(&g2.Y)
	b2.Sub(&b2, &t2)

	return b1, b2
}

// altBn128Reverse copies src to dst with the bytes of each chunk reversed when
// littleEndian is set. It converts in both directions.
func altBn128Reverse(dst, src []byte, chunk int, littleEndian bool) {
	if !littleEndian {
		copy(dst, src)
		return
	}
	for off := 0; off+chunk <= len(src); off += chunk {
		for i := 0; i < chunk; i++ {
			dst[off+i] = src[off+chunk-1-i]
		}
	}
}

func altBn128IsZero(b []byte) bool {
	var acc byte
	for _, v := range b {
		acc |= v
	}
	return acc == 0
}

// altBn128FlaggedField reads a field element whose top two bits are flags.
func altBn128FlaggedField(z *fp.Element, be []byte) (byte, error) {
	flags := be[0] & altBn128FlagMask
	if flags == altBn128FlagMask {
		return 0, errAltBn128InvalidInput
	}
	var buf [fp.Bytes]byte
	copy(buf[:], be)
	buf[0] &^= altBn128FlagMask
	if err := z.SetBytesCanonical(buf[:]); err != nil {
		return 0, errAltBn128InvalidInput
	}
	return flags, nil
}

// altBn128ReadG1 reads an uncompressed G1 point without checking that it is on
// the curve. infinity is reported separately because (0, 0) without the flag is
// not the point at infinity for compression.
func altBn128ReadG1(p *bn254.G1Affine, be []byte) (infinity bool, err error) {
	if p.X.SetBytesCanonical(be[:32]) != nil {
		return false, errAltBn128InvalidInput
	}
	flags, err := altBn128FlaggedField(&p.Y, be[32:64])
	if err != nil {
		return false, err
	}
	if flags == altBn128FlagInfinity {
		p.SetInfinity()
		return true, nil
	}
	return false, nil
}

func altBn128ReadG2(p *bn254.G2Affine, be []byte) (infinity bool, err error) {
	if p.X.A1.SetBytesCanonical(be[:32]) != nil ||
		p.X.A0.SetBytesCanonical(be[32:64]) != nil ||
		p.Y.A0.SetBytesCanonical(be[96:128]) != nil {
		return false, errAltBn128InvalidInput
	}
	flags, err := altBn128FlaggedField(&p.Y.A1, be[64:96])
	if err != nil {
		return false, err
	}
	if flags == altBn128FlagInfinity {
		p.SetInfinity()
		return true, nil
	}
	return false, nil
}

// altBn128G1Point reads an operand of a G1 group operation. G1 has cofactor
// one, so a point on the curve is in the subgroup.
func altBn128G1Point(p *bn254.G1Affine, input []byte, littleEndian bool) error {
	if altBn128IsZero(input) {
		p.SetInfinity()
		return nil
	}
	var be [Bn128G1Len]byte
	altBn128Reverse(be[:], input, 32, littleEndian)
	infinity, err := altBn128ReadG1(p, be[:])
	if err != nil || infinity {
		return err
	}
	// gnark takes (0, 0) for the point at infinity, but it is not on the curve.
	if p.IsInfinity() || !p.IsOnCurve() {
		return errAltBn128Group
	}
	return nil
}

// altBn128G2Point reads an operand of a G2 group operation.
func altBn128G2Point(p *bn254.G2Affine, input []byte, littleEndian, checkSubgroup bool) error {
	if altBn128IsZero(input) {
		p.SetInfinity()
		return nil
	}
	var be [Bn128G2Len]byte
	altBn128Reverse(be[:], input, 64, littleEndian)
	infinity, err := altBn128ReadG2(p, be[:])
	if err != nil || infinity {
		return err
	}
	if p.IsInfinity() || !p.IsOnCurve() {
		return errAltBn128Group
	}
	if checkSubgroup && !p.IsInSubGroup() {
		return errAltBn128Group
	}
	return nil
}

func altBn128G1Bytes(p *bn254.G1Affine, littleEndian bool) []byte {
	var be [Bn128G1Len]byte
	x, y := p.X.Bytes(), p.Y.Bytes()
	copy(be[:32], x[:])
	copy(be[32:], y[:])
	out := make([]byte, Bn128G1Len)
	altBn128Reverse(out, be[:], 32, littleEndian)
	return out
}

func altBn128G2Bytes(p *bn254.G2Affine, littleEndian bool) []byte {
	var be [Bn128G2Len]byte
	x1, x0, y1, y0 := p.X.A1.Bytes(), p.X.A0.Bytes(), p.Y.A1.Bytes(), p.Y.A0.Bytes()
	copy(be[:32], x1[:])
	copy(be[32:64], x0[:])
	copy(be[64:96], y1[:])
	copy(be[96:], y0[:])
	out := make([]byte, Bn128G2Len)
	altBn128Reverse(out, be[:], 64, littleEndian)
	return out
}

func altBn128G1Compress(input []byte, littleEndian bool) ([]byte, error) {
	if len(input) != Bn128G1Len {
		return nil, errAltBn128InvalidInput
	}
	out := make([]byte, Bn128G1CompressedLen)
	if altBn128IsZero(input) {
		return out, nil
	}

	var be [Bn128G1Len]byte
	altBn128Reverse(be[:], input, 32, littleEndian)
	var p bn254.G1Affine
	infinity, err := altBn128ReadG1(&p, be[:])
	if err != nil {
		return nil, err
	}

	x := p.X.Bytes()
	if infinity {
		x[0] |= altBn128FlagInfinity
	} else if p.Y.LexicographicallyLargest() {
		x[0] |= altBn128FlagNegative
	}
	altBn128Reverse(out, x[:], 32, littleEndian)
	return out, nil
}

func altBn128G1Decompress(input []byte, littleEndian bool) ([]byte, error) {
	if len(input) != Bn128G1CompressedLen {
		return nil, errAltBn128InvalidInput
	}
	if altBn128IsZero(input) {
		return make([]byte, Bn128G1Len), nil
	}

	var be [Bn128G1CompressedLen]byte
	altBn128Reverse(be[:], input, 32, littleEndian)
	var p bn254.G1Affine
	flags, err := altBn128FlaggedField(&p.X, be[:])
	if err != nil {
		return nil, err
	}
	if flags == altBn128FlagInfinity {
		return make([]byte, Bn128G1Len), nil
	}

	var ySquared fp.Element
	ySquared.Square(&p.X)
	ySquared.Mul(&ySquared, &p.X)
	ySquared.Add(&ySquared, &altBn128G1B)
	if p.Y.Sqrt(&ySquared) == nil {
		return nil, errAltBn128InvalidInput
	}
	if p.Y.LexicographicallyLargest() != (flags == altBn128FlagNegative) {
		p.Y.Neg(&p.Y)
	}
	return altBn128G1Bytes(&p, littleEndian), nil
}

func altBn128G2Compress(input []byte, littleEndian bool) ([]byte, error) {
	if len(input) != Bn128G2Len {
		return nil, errAltBn128InvalidInput
	}
	out := make([]byte, Bn128G2CompressedLen)
	if altBn128IsZero(input) {
		return out, nil
	}

	var be [Bn128G2Len]byte
	altBn128Reverse(be[:], input, 64, littleEndian)
	var p bn254.G2Affine
	infinity, err := altBn128ReadG2(&p, be[:])
	if err != nil {
		return nil, err
	}

	var x [Bn128G2CompressedLen]byte
	x1, x0 := p.X.A1.Bytes(), p.X.A0.Bytes()
	copy(x[:32], x1[:])
	copy(x[32:], x0[:])
	if infinity {
		x[0] |= altBn128FlagInfinity
	} else if p.Y.LexicographicallyLargest() {
		x[0] |= altBn128FlagNegative
	}
	altBn128Reverse(out, x[:], 64, littleEndian)
	return out, nil
}

func altBn128G2Decompress(input []byte, littleEndian bool) ([]byte, error) {
	if len(input) != Bn128G2CompressedLen {
		return nil, errAltBn128InvalidInput
	}
	if altBn128IsZero(input) {
		return make([]byte, Bn128G2Len), nil
	}

	var be [Bn128G2CompressedLen]byte
	altBn128Reverse(be[:], input, 64, littleEndian)
	var p bn254.G2Affine
	if p.X.A0.SetBytesCanonical(be[32:]) != nil {
		return nil, errAltBn128InvalidInput
	}
	flags, err := altBn128FlaggedField(&p.X.A1, be[:32])
	if err != nil {
		return nil, err
	}
	if flags == altBn128FlagInfinity {
		return make([]byte, Bn128G2Len), nil
	}

	var ySquared, check fptower.E2
	ySquared.Square(&p.X)
	ySquared.Mul(&ySquared, &p.X)
	ySquared.Add(&ySquared, &altBn128G2B)
	// E2.Sqrt returns some value for a non-square, so square it back.
	p.Y.Sqrt(&ySquared)
	if check.Square(&p.Y); !check.Equal(&ySquared) {
		return nil, errAltBn128InvalidInput
	}
	if p.Y.LexicographicallyLargest() != (flags == altBn128FlagNegative) {
		p.Y.Neg(&p.Y)
	}
	return altBn128G2Bytes(&p, littleEndian), nil
}

func altBn128G1Add(input []byte, littleEndian bool) ([]byte, error) {
	if len(input) > AltBn128AdditionInputLen ||
		(littleEndian && len(input) != AltBn128AdditionInputLen) {
		return nil, errAltBn128InvalidInput
	}
	var padded [AltBn128AdditionInputLen]byte
	copy(padded[:], input)

	var p, q bn254.G1Affine
	if err := altBn128G1Point(&p, padded[:Bn128G1Len], littleEndian); err != nil {
		return nil, err
	}
	if err := altBn128G1Point(&q, padded[Bn128G1Len:], littleEndian); err != nil {
		return nil, err
	}
	p.Add(&p, &q)
	return altBn128G1Bytes(&p, littleEndian), nil
}

func altBn128G2Add(input []byte, littleEndian bool) ([]byte, error) {
	if len(input) != AltBn128G2AdditionInputLen {
		return nil, errAltBn128InvalidInput
	}
	var p, q bn254.G2Affine
	if err := altBn128G2Point(&p, input[:Bn128G2Len], littleEndian, false); err != nil {
		return nil, err
	}
	if err := altBn128G2Point(&q, input[Bn128G2Len:], littleEndian, false); err != nil {
		return nil, err
	}
	p.Add(&p, &q)
	return altBn128G2Bytes(&p, littleEndian), nil
}

// altBn128Scalar reads a scalar of any size below 2^256 and reduces it by the
// group order, which gnark's GLV multiplication needs.
func altBn128Scalar(input []byte, littleEndian bool) *big.Int {
	var be [32]byte
	altBn128Reverse(be[:], input, 32, littleEndian)
	var s fr.Element
	s.SetBytes(be[:])
	return s.BigInt(new(big.Int))
}

func altBn128G1Mul(input []byte, maxLen int, littleEndian bool) ([]byte, error) {
	if len(input) > maxLen || (littleEndian && len(input) != maxLen) {
		return nil, errAltBn128InvalidInput
	}
	var padded [96]byte
	copy(padded[:], input)

	var p bn254.G1Affine
	if err := altBn128G1Point(&p, padded[:Bn128G1Len], littleEndian); err != nil {
		return nil, err
	}
	p.ScalarMultiplication(&p, altBn128Scalar(padded[Bn128G1Len:], littleEndian))
	return altBn128G1Bytes(&p, littleEndian), nil
}

func altBn128G2Mul(input []byte, littleEndian bool) ([]byte, error) {
	if len(input) != AltBn128G2MultiplicationInputLen {
		return nil, errAltBn128InvalidInput
	}
	var p bn254.G2Affine
	if err := altBn128G2Point(&p, input[:Bn128G2Len], littleEndian, true); err != nil {
		return nil, err
	}
	p.ScalarMultiplication(&p, altBn128Scalar(input[Bn128G2Len:], littleEndian))
	return altBn128G2Bytes(&p, littleEndian), nil
}

func altBn128PairingCheck(input []byte, checkLen, littleEndian bool) ([]byte, error) {
	if checkLen && len(input)%AltBn128PairingElementLen != 0 {
		return nil, errAltBn128InvalidInput
	}

	n := len(input) / AltBn128PairingElementLen
	ps := make([]bn254.G1Affine, 0, n)
	qs := make([]bn254.G2Affine, 0, n)
	for i := 0; i < n; i++ {
		pair := input[i*AltBn128PairingElementLen:][:AltBn128PairingElementLen]
		var p bn254.G1Affine
		var q bn254.G2Affine
		if err := altBn128G1Point(&p, pair[:Bn128G1Len], littleEndian); err != nil {
			return nil, err
		}
		if err := altBn128G2Point(&q, pair[Bn128G1Len:], littleEndian, true); err != nil {
			return nil, err
		}
		if p.IsInfinity() || q.IsInfinity() {
			continue // contributes a factor of one
		}
		ps = append(ps, p)
		qs = append(qs, q)
	}

	paired := true
	if len(ps) != 0 {
		var err error
		if paired, err = bn254.PairingCheck(ps, qs); err != nil {
			return nil, err
		}
	}

	out := make([]byte, AltBn128PairingOutputLen)
	if paired && littleEndian {
		out[0] = 1
	} else if paired {
		out[len(out)-1] = 1
	}
	return out, nil
}
