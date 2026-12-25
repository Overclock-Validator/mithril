package alpenglow

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHighestFinalCertRoundTrip(t *testing.T) {
	set, keys := testBLSValidatorSet(100, 100)
	cert := func(certType CertificateType, slot uint64, hash byte) Certificate {
		vote := NewFinalizationVote(slot)
		if certType != CertificateFinalize {
			vote = NewNotarizationVote(slot, chainTestHash(hash))
		}
		c := Certificate{Type: certType, Slot: slot, BlockHash: vote.BlockHash,
			Signature: testBLSSignature(t, []testBLSVoteSignature{{Vote: vote, Key: keys[0]}}), Bitmap: testSignerBitmapBase2(1, 0)}
		verifier := NewCertificateVerifier()
		require.NoError(t, verifier.SetValidatorSet(set))
		verified, _, err := verifier.VerifyCertificateForEpoch(set.Epoch, c)
		require.NoError(t, err)
		return verified
	}
	pool := NewConsensusPool(ConsensusPoolConfig{})
	_, _, ok := pool.HighestFinalCert()
	require.False(t, ok)
	add := func(c Certificate) {
		_, err := pool.AddVerifiedCertificate(c)
		require.NoError(t, err)
	}
	check := func(slot uint64, types ...CertificateType) {
		final, notar, ok := pool.HighestFinalCert()
		require.True(t, ok)
		require.Equal(t, slot, final.Slot)
		raw, err := EncodeFinalCert(final, notar)
		require.NoError(t, err)
		// Decode by hand: slot, block ID, then aggregates of 96+2+bitmap bytes.
		aggregate := func(b []byte) (sig, bitmap, rest []byte) {
			n := int(b[96]) | int(b[97])<<8
			return b[:96], b[98 : 98+n], b[98+n:]
		}
		finalSig, finalBitmap, rest := aggregate(raw[40:])
		var notarSig, notarBitmap []byte
		if rest[0] == 1 {
			notarSig, notarBitmap, rest = aggregate(rest[1:])
			require.Empty(t, rest)
		}
		var id [32]byte
		copy(id[:], raw[8:40])
		certs, err := FinalCertToCertificates(slot, id, finalSig, finalBitmap, notarSig, notarBitmap)
		require.NoError(t, err)
		require.Len(t, certs, len(types))
		for i, c := range certs {
			require.Equal(t, types[i], c.Type)
			verifier := NewCertificateVerifier()
			require.NoError(t, verifier.SetValidatorSet(set))
			_, _, err := verifier.VerifyCertificateForEpoch(set.Epoch, c)
			require.NoError(t, err)
		}
	}
	add(cert(CertificateNotarize, 4, 4))
	_, _, ok = pool.HighestFinalCert()
	require.False(t, ok, "a notarization alone is not finality")
	add(cert(CertificateFinalize, 4, 0))
	check(4, CertificateNotarize, CertificateFinalize)
	add(cert(CertificateFinalizeFast, 4, 4))
	check(4, CertificateFinalizeFast)
	add(cert(CertificateFinalizeFast, 6, 6))
	check(6, CertificateFinalizeFast)
}
