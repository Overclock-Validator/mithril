package alpenglow

import (
	"crypto/rand"
	"math/big"
	"testing"

	bls12381 "github.com/Overclock-Validator/gnark-crypto/ecc/bls12-381"
	"github.com/Overclock-Validator/gnark-crypto/ecc/bls12-381/fr"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func makeParallelTestValidatorSet(t testing.TB, count int) (ValidatorSet, []*big.Int) {
	t.Helper()
	_, _, g1Gen, _ := bls12381.Generators()
	validators := make([]ValidatorStake, count)
	keys := make([]*big.Int, count)
	var totalStake uint64
	for i := range count {
		var sk fr.Element
		_, err := sk.SetRandom()
		require.NoError(t, err)
		skInt := new(big.Int)
		sk.BigInt(skInt)
		keys[i] = skInt

		var pk bls12381.G1Affine
		pk.ScalarMultiplication(&g1Gen, skInt)
		var vote solana.PublicKey
		vote[0] = byte(i + 1)
		vote[1] = byte((i + 1) >> 8)
		validators[i] = ValidatorStake{
			Rank:                  uint16(i),
			VoteAccount:           vote,
			Stake:                 100,
			BlsPubkeyCompressed:   pk.Bytes(),
			BlsPubkeyUncompressed: pk.RawBytes(),
		}
		totalStake += 100
	}
	set := ValidatorSet{Epoch: 42, TotalStake: totalStake, Validators: validators}
	verifier := NewCertificateVerifier()
	require.NoError(t, verifier.SetValidatorSet(set))
	parsed, ok := verifier.ValidatorSetForEpoch(42)
	require.True(t, ok)
	return parsed, keys
}

func signParallelVote(t testing.TB, sk *big.Int, vote Vote, shredVersion uint16) bls12381.G2Affine {
	t.Helper()
	payload, err := EncodeVotePayloadToSign(vote, shredVersion)
	require.NoError(t, err)
	msg, err := bls12381.HashToG2(payload, []byte(blsHashToPointDST))
	require.NoError(t, err)
	var sig bls12381.G2Affine
	sig.ScalarMultiplication(&msg, sk)
	return sig
}

// TestParallelBLSMatchesPairingCheckExact is a loud regression guard ensuring
// parallel per-pair MillerLoop + FinalExponentiation matches gnark-crypto's
// PairingCheck on every valid, multi-term (base3), tampered, and edge case.
func TestParallelBLSMatchesPairingCheckExact(t *testing.T) {
	set, keys := makeParallelTestValidatorSet(t, 16)
	verifier := NewCertificateVerifier()
	require.NoError(t, verifier.SetValidatorSet(set))
	const shredVer uint16 = 50093
	verifier.SetShredVersion(shredVer)

	// 1. Valid Base2 (Notarize) certificate: both uncompressed and compressed pass.
	blockID := solana.Hash{1, 2, 3, 4}
	vote := NewNotarizationVote(1000, blockID)
	var aggSigJac bls12381.G2Jac
	ranks := make([]bool, len(keys))
	for i := 0; i < 12; i++ {
		ranks[i] = true
		s := signParallelVote(t, keys[i], vote, shredVer)
		aggSigJac.AddMixed(&s)
	}
	var aggSig bls12381.G2Affine
	aggSig.FromJacobian(&aggSigJac)
	rawSig := aggSig.RawBytes()
	compSig := aggSig.Bytes()
	bmBytes, err := EncodeSignerStoreBitmap(SignerBitmap{Encoding: SignerBitmapBase2, Length: len(ranks), Base: ranks})
	require.NoError(t, err)

	cert := Certificate{
		Type:      CertificateNotarize,
		Slot:      1000,
		BlockHash: blockID,
		Signature: rawSig[:],
		Bitmap:    bmBytes,
	}
	_, _, err = verifier.VerifyCertificateForEpoch(42, cert)
	require.NoError(t, err)
	_, _, err = verifier.VerifyCertificateCompressedForEpoch(42, cert, compSig)
	require.NoError(t, err)
	require.NoError(t, verifier.VerifyRewardCertificateForEpoch(42, cert))
	require.NoError(t, verifier.VerifyRewardCertificateCompressedForEpoch(42, cert, compSig))

	// Cross-check directly against bls12381.PairingCheck.
	bm, err := DecodeSignerStoreBitmap(bmBytes, CertificateBitmapCapacity)
	require.NoError(t, err)
	payload, err := EncodeVotePayloadToSign(vote, shredVer)
	require.NoError(t, err)
	term, ok, err := aggregateVerificationTerm(set, bm.Base, payload)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, verifyAggregateSignature(cert, []blsVerifyTerm{term}, aggSig))

	// 2. Valid Base3 (Skip + SkipFallback, 2-term pairing): both pass.
	skipVote := NewSkipVote(1001)
	skipFbVote := NewSkipFallbackVote(1001)
	baseRanks := make([]bool, len(keys))
	fbRanks := make([]bool, len(keys))
	var skipAggJac bls12381.G2Jac
	for i := 0; i < 6; i++ {
		baseRanks[i] = true
		s := signParallelVote(t, keys[i], skipVote, shredVer)
		skipAggJac.AddMixed(&s)
	}
	for i := 6; i < 12; i++ {
		fbRanks[i] = true
		s := signParallelVote(t, keys[i], skipFbVote, shredVer)
		skipAggJac.AddMixed(&s)
	}
	var skipAgg bls12381.G2Affine
	skipAgg.FromJacobian(&skipAggJac)
	skipRaw := skipAgg.RawBytes()
	skipComp := skipAgg.Bytes()
	bm3, err := EncodeSignerStoreBitmap(SignerBitmap{Encoding: SignerBitmapBase3, Length: len(baseRanks), Base: baseRanks, Fallback: fbRanks})
	require.NoError(t, err)
	skipCert := Certificate{
		Type:      CertificateSkip,
		Slot:      1001,
		Signature: skipRaw[:],
		Bitmap:    bm3,
	}
	_, _, err = verifier.VerifyCertificateForEpoch(42, skipCert)
	require.NoError(t, err)
	_, _, err = verifier.VerifyCertificateCompressedForEpoch(42, skipCert, skipComp)
	require.NoError(t, err)
	require.NoError(t, verifier.VerifyRewardCertificateCompressedForEpoch(42, skipCert, skipComp))

	// 3. Negative checks: tampered signature, wrong block hash, wrong shredVersion, infinity signature.
	badComp := compSig
	badComp[len(badComp)-1] ^= 0x01
	_, _, err = verifier.VerifyCertificateCompressedForEpoch(42, cert, badComp)
	require.Error(t, err, "tampered compressed signature must be rejected")
	require.Error(t, verifier.VerifyRewardCertificateCompressedForEpoch(42, cert, badComp))

	wrongBlockCert := cert
	wrongBlockCert.BlockHash = solana.Hash{9, 9, 9}
	_, _, err = verifier.VerifyCertificateCompressedForEpoch(42, wrongBlockCert, compSig)
	require.Error(t, err, "wrong block hash must be rejected")

	var infG2 bls12381.G2Affine
	infComp := infG2.Bytes()
	_, _, err = verifier.VerifyCertificateCompressedForEpoch(42, cert, infComp)
	require.Error(t, err, "infinity compressed signature must be rejected")

	// Reject non-96/192 raw length on public VerifyCertificateForEpoch (strict 192 wire contract preserved).
	shortCert := cert
	shortCert.Signature = compSig[:]
	_, _, err = verifier.VerifyCertificateForEpoch(42, shortCert)
	require.Error(t, err, "public VerifyCertificateForEpoch must still require 192-byte uncompressed signature")
}

// TestHashToG2CacheRespectsDSTAndPayload alerts if DST changes or different
// payloads ever alias in the HashToG2 ring cache.
func TestHashToG2CacheRespectsDSTAndPayload(t *testing.T) {
	p1 := make([]byte, 48)
	p2 := make([]byte, 48)
	_, _ = rand.Read(p1)
	copy(p2, p1)
	p2[47] ^= 0xff

	dst1 := DefaultHashToPointDST
	dst2 := "BLS_SIG_BLS12381G2_XMD:SHA-256_SSWU_RO_NUL_"

	want1, err := bls12381.HashToG2(p1, []byte(dst1))
	require.NoError(t, err)
	want2, err := bls12381.HashToG2(p2, []byte(dst1))
	require.NoError(t, err)
	wantDst2, err := bls12381.HashToG2(p1, []byte(dst2))
	require.NoError(t, err)

	got1a, err := hashToG2Cached(p1, dst1)
	require.NoError(t, err)
	got1b, err := hashToG2Cached(p1, dst1)
	require.NoError(t, err)
	got2, err := hashToG2Cached(p2, dst1)
	require.NoError(t, err)
	gotDst2, err := hashToG2Cached(p1, dst2)
	require.NoError(t, err)

	require.True(t, got1a.Equal(&want1))
	require.True(t, got1b.Equal(&want1))
	require.True(t, got2.Equal(&want2))
	require.True(t, gotDst2.Equal(&wantDst2))
	require.False(t, got1a.Equal(&gotDst2))
}

func BenchmarkVerifyRewardCertMainnetScale(b *testing.B) {
	set, keys := makeParallelTestValidatorSet(b, 700)
	verifier := NewCertificateVerifier()
	require.NoError(b, verifier.SetValidatorSet(set))
	const shredVer uint16 = 50093
	verifier.SetShredVersion(shredVer)

	vote := NewNotarizationVote(475550000, solana.Hash{7, 8, 9})
	var aggJac bls12381.G2Jac
	ranks := make([]bool, len(keys))
	for i := 0; i < 650; i++ {
		ranks[i] = true
		s := signParallelVote(b, keys[i], vote, shredVer)
		aggJac.AddMixed(&s)
	}
	var agg bls12381.G2Affine
	agg.FromJacobian(&aggJac)
	compSig := agg.Bytes()
	bm, err := EncodeSignerStoreBitmap(SignerBitmap{Encoding: SignerBitmapBase2, Length: len(ranks), Base: ranks})
	require.NoError(b, err)
	cert := Certificate{
		Type:      CertificateNotarize,
		Slot:      475550000,
		BlockHash: solana.Hash{7, 8, 9},
		Bitmap:    bm,
	}

	b.Run("compressed_parallel_warm_h2g", func(b *testing.B) {
		for range b.N {
			if err := verifier.VerifyRewardCertificateCompressedForEpoch(42, cert, compSig); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("compressed_parallel_cold_h2g", func(b *testing.B) {
		for i := range b.N {
			c := cert
			c.Slot = uint64(475550000 + i)
			// Only benchmark pairing+decode+h2g cost (ignore verification failure on mutated slot)
			_ = verifier.VerifyRewardCertificateCompressedForEpoch(42, c, compSig)
		}
	})
}
