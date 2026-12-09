package replay

import (
	"crypto/ed25519"
	"encoding/binary"
	"sync"
	"testing"

	bls12381 "github.com/Overclock-Validator/gnark-crypto/ecc/bls12-381"
	"github.com/Overclock-Validator/mithril/pkg/alpenglow"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func buildTestFinalCertBytes(tb testing.TB, slot uint64, blockID solana.Hash) []byte {
	tb.Helper()
	seed := make([]byte, ed25519.SeedSize)
	binary.LittleEndian.PutUint64(seed, slot)
	priv := ed25519.NewKeyFromSeed(seed)
	signer, err := alpenglow.DeriveBLSSigner(priv)
	require.NoError(tb, err)
	sig192, err := signer.Sign([]byte("test-footer-cert"))
	require.NoError(tb, err)
	var g2 bls12381.G2Affine
	require.NoError(tb, g2.Unmarshal(sig192))
	sig96 := g2.Bytes()

	// Wire format: slot(8) + blockID(32) + sig(96) + bitmapLen(2) + bitmap(1) + notarOption(1=0)
	raw := make([]byte, 0, 8+32+96+2+1+1)
	raw = binary.LittleEndian.AppendUint64(raw, slot)
	raw = append(raw, blockID[:]...)
	raw = append(raw, sig96[:]...)
	raw = binary.LittleEndian.AppendUint16(raw, 1)
	raw = append(raw, 0x01)
	raw = append(raw, 0x00)
	return raw
}

func TestDecodeAlpenglowFooterCertificatesCacheAndSingleflight(t *testing.T) {
	blockID := solana.Hash{1, 2, 3, 4}
	raw := buildTestFinalCertBytes(t, 424242, blockID)

	var wg sync.WaitGroup
	results := make([]footerCertDecodeResult, 8)
	for i := range results {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = decodeAlpenglowFooterCertificates(raw)
		}(i)
	}
	wg.Wait()

	for i, res := range results {
		require.NoError(t, res.err, "worker %d", i)
		require.Len(t, res.certs, 1)
		require.Equal(t, alpenglow.CertificateFinalizeFast, res.certs[0].Type)
		require.Equal(t, uint64(424242), res.certs[0].Slot)
		require.Equal(t, blockID, res.certs[0].BlockHash)
	}

	// Second call hits the ring cache directly.
	cached := decodeAlpenglowFooterCertificates(raw)
	require.NoError(t, cached.err)
	require.Equal(t, results[0].certs, cached.certs)

	// Invalid bytes must return error without poisoning cache.
	bad := decodeAlpenglowFooterCertificates([]byte{1, 2, 3})
	require.Error(t, bad.err)
}

func BenchmarkDecodeAlpenglowFooterCertificates(b *testing.B) {
	raw := buildTestFinalCertBytes(b, 555555, solana.Hash{9, 8, 7})
	b.Run("uncached_g2_decompress", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			footerCertDecodeCache.mu.Lock()
			delete(footerCertDecodeCache.entries, [32]byte{})
			clear(footerCertDecodeCache.entries)
			footerCertDecodeCache.count = 0
			footerCertDecodeCache.nextIdx = 0
			footerCertDecodeCache.mu.Unlock()
			res := decodeAlpenglowFooterCertificates(raw)
			if res.err != nil {
				b.Fatal(res.err)
			}
		}
	})
	b.Run("cached", func(b *testing.B) {
		res := decodeAlpenglowFooterCertificates(raw)
		require.NoError(b, res.err)
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = decodeAlpenglowFooterCertificates(raw)
		}
	})
}
