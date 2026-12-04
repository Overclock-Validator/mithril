package alpenglow

import (
	"fmt"
	"sync"

	bls12381 "github.com/Overclock-Validator/gnark-crypto/ecc/bls12-381"
)

const (
	// BLSSignatureCompressedSize is the 96-byte compressed G2 signature size
	// carried on reward and block-final certificates.
	BLSSignatureCompressedSize = bls12381.SizeOfG2AffineCompressed

	hashToG2CacheEntries    = 64
	hashToG2CacheMaxPayload = 128
)

var (
	blsNegG1Generator bls12381.G1Affine
	blsGTOne          bls12381.GT
)

func init() {
	_, _, g1Gen, _ := bls12381.Generators()
	blsNegG1Generator.Neg(&g1Gen)
	blsGTOne.SetOne()
}

type hashToG2CacheEntry struct {
	dst        string
	payloadLen int
	payload    [hashToG2CacheMaxPayload]byte
	point      bls12381.G2Affine
	valid      bool
}

type hashToG2RingCache struct {
	mu      sync.RWMutex
	next    int
	entries [hashToG2CacheEntries]hashToG2CacheEntry
}

var blsHashToG2Cache hashToG2RingCache

// hashToG2Cached computes bls12381.HashToG2(payload, []byte(dst)) with a small
// fixed-size exact-match ring cache keyed on (dst, payload). Changing dst via
// SetHashToPointDST cannot collide with earlier entries.
func hashToG2Cached(payload []byte, dst string) (bls12381.G2Affine, error) {
	if len(payload) > hashToG2CacheMaxPayload {
		return bls12381.HashToG2(payload, []byte(dst))
	}
	blsHashToG2Cache.mu.RLock()
	for i := range blsHashToG2Cache.entries {
		e := &blsHashToG2Cache.entries[i]
		if e.valid && e.payloadLen == len(payload) && e.dst == dst && string(e.payload[:e.payloadLen]) == string(payload) {
			pt := e.point
			blsHashToG2Cache.mu.RUnlock()
			return pt, nil
		}
	}
	blsHashToG2Cache.mu.RUnlock()

	pt, err := bls12381.HashToG2(payload, []byte(dst))
	if err != nil {
		return bls12381.G2Affine{}, err
	}

	blsHashToG2Cache.mu.Lock()
	// Avoid duplicating if another goroutine raced to insert the same key.
	for i := range blsHashToG2Cache.entries {
		e := &blsHashToG2Cache.entries[i]
		if e.valid && e.payloadLen == len(payload) && e.dst == dst && string(e.payload[:e.payloadLen]) == string(payload) {
			blsHashToG2Cache.mu.Unlock()
			return pt, nil
		}
	}
	idx := blsHashToG2Cache.next
	blsHashToG2Cache.next = (idx + 1) % hashToG2CacheEntries
	e := &blsHashToG2Cache.entries[idx]
	e.dst = dst
	e.payloadLen = len(payload)
	copy(e.payload[:], payload)
	e.point = pt
	e.valid = true
	blsHashToG2Cache.mu.Unlock()
	return pt, nil
}

// decodeBLSSignatureAny decodes either a 96-byte compressed or 192-byte
// uncompressed G2 signature, running gnark-crypto's full curve and subgroup
// checks and rejecting the infinity point.
func decodeBLSSignatureAny(data []byte) (bls12381.G2Affine, error) {
	var signature bls12381.G2Affine
	if len(data) != BLSSignatureSize && len(data) != BLSSignatureCompressedSize {
		return signature, fmt.Errorf("alpenglow verifier: invalid BLS signature length %d", len(data))
	}
	if _, err := signature.SetBytes(data); err != nil {
		return signature, fmt.Errorf("alpenglow verifier: invalid BLS signature: %w", err)
	}
	if signature.IsInfinity() {
		return signature, fmt.Errorf("alpenglow verifier: invalid BLS signature infinity point")
	}
	return signature, nil
}

// verifyCertificateTermsAndSignatureParallel verifies an aggregate BLS
// certificate by running signature decoding + its 1-pair MillerLoop concurrently
// with pubkey aggregation + HashToG2 + each term's 1-pair MillerLoop, then
// combining the MillerLoop outputs in a single gnark-crypto FinalExponentiation.
// Mathematically identical to bls12381.PairingCheck.
func verifyCertificateTermsAndSignatureParallel(
	set ValidatorSet,
	cert Certificate,
	bitmap SignerBitmap,
	shredVersion uint16,
	sigBytes []byte,
	isRewardCert bool,
) error {
	primaryVote, fallbackVote, hasFallback, err := certificateVotePayloads(cert)
	if err != nil {
		return err
	}
	primaryPayload, err := EncodeVotePayloadToSign(primaryVote, shredVersion)
	if err != nil {
		return err
	}
	var fallbackPayload []byte
	if bitmap.Encoding == SignerBitmapBase3 {
		if !hasFallback {
			if isRewardCert {
				return fmt.Errorf("alpenglow verifier: %s reward certificate for slot %d uses fallback signers without a fallback vote", cert.Type, cert.Slot)
			}
			return fmt.Errorf("alpenglow verifier: %s certificate for slot %d uses base3 signer bitmap without fallback vote", cert.Type, cert.Slot)
		}
		if err := bitmap.CheckDisjoint(); err != nil {
			return err
		}
		fallbackPayload, err = EncodeVotePayloadToSign(fallbackVote, shredVersion)
		if err != nil {
			return err
		}
	} else if bitmap.Encoding != SignerBitmapBase2 {
		return fmt.Errorf("alpenglow verifier: unsupported signer bitmap encoding %q", bitmap.Encoding)
	}

	var (
		sigML  bls12381.GT
		sigErr error

		baseTerm blsVerifyTerm
		baseOK   bool
		baseML   bls12381.GT
		baseErr  error

		fbTerm blsVerifyTerm
		fbOK   bool
		fbML   bls12381.GT
		fbErr  error

		wg sync.WaitGroup
	)

	wg.Add(1)
	go func() {
		defer wg.Done()
		sig, derr := decodeBLSSignatureAny(sigBytes)
		if derr != nil {
			sigErr = derr
			return
		}
		sigML, sigErr = bls12381.MillerLoop(
			[]bls12381.G1Affine{blsNegG1Generator},
			[]bls12381.G2Affine{sig},
		)
		if sigErr != nil {
			sigErr = fmt.Errorf("alpenglow verifier: BLS aggregate pairing check failed: %w", sigErr)
		}
	}()

	if bitmap.Encoding == SignerBitmapBase3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fbTerm, fbOK, fbErr = aggregateVerificationTerm(set, bitmap.Fallback, fallbackPayload)
			if fbErr != nil || !fbOK || fbTerm.pubkey.IsInfinity() {
				return
			}
			fbML, fbErr = bls12381.MillerLoop(
				[]bls12381.G1Affine{fbTerm.pubkey},
				[]bls12381.G2Affine{fbTerm.message},
			)
			if fbErr != nil {
				fbErr = fmt.Errorf("alpenglow verifier: BLS aggregate pairing check failed: %w", fbErr)
			}
		}()
	}

	baseTerm, baseOK, baseErr = aggregateVerificationTerm(set, bitmap.Base, primaryPayload)
	if baseErr == nil && baseOK && !baseTerm.pubkey.IsInfinity() {
		baseML, baseErr = bls12381.MillerLoop(
			[]bls12381.G1Affine{baseTerm.pubkey},
			[]bls12381.G2Affine{baseTerm.message},
		)
		if baseErr != nil {
			baseErr = fmt.Errorf("alpenglow verifier: BLS aggregate pairing check failed: %w", baseErr)
		}
	}

	wg.Wait()

	if sigErr != nil {
		return sigErr
	}
	if baseErr != nil {
		return baseErr
	}
	if fbErr != nil {
		return fbErr
	}
	if !baseOK && !fbOK {
		if !isRewardCert && bitmap.Encoding == SignerBitmapBase2 {
			return fmt.Errorf("alpenglow verifier: %s certificate for slot %d has no signers", cert.Type, cert.Slot)
		}
		return fmt.Errorf("alpenglow verifier: %s certificate for slot %d has no aggregate verification terms", cert.Type, cert.Slot)
	}

	var extras [2]*bls12381.GT
	extraCount := 0
	if baseOK && !baseTerm.pubkey.IsInfinity() {
		extras[extraCount] = &baseML
		extraCount++
	}
	if fbOK && !fbTerm.pubkey.IsInfinity() {
		extras[extraCount] = &fbML
		extraCount++
	}
	if extraCount == 0 {
		return fmt.Errorf("alpenglow verifier: %s certificate for slot %d has no non-empty aggregate public key", cert.Type, cert.Slot)
	}

	final := bls12381.FinalExponentiation(&sigML, extras[:extraCount]...)
	if !final.Equal(&blsGTOne) {
		return fmt.Errorf("alpenglow verifier: %s certificate for slot %d failed aggregate BLS signature verification", cert.Type, cert.Slot)
	}
	return nil
}

// VerifyRewardCertificateCompressedForEpoch verifies a reward certificate whose
// G2 signature is in 96-byte compressed form, avoiding a redundant serial
// decompression and second subgroup check before parallel verification.
func (v *CertificateVerifier) VerifyRewardCertificateCompressedForEpoch(epoch uint64, cert Certificate, compressedSig [BLSSignatureCompressedSize]byte) error {
	v.mu.RLock()
	set, ok := v.sets[epoch]
	shredVersion := v.shredVersion
	v.mu.RUnlock()
	if !ok {
		return fmt.Errorf("alpenglow verifier: no validator set for epoch %d", epoch)
	}
	if err := validateChainCertificateForVerifier(cert); err != nil {
		return err
	}
	bitmap, err := DecodeSignerStoreBitmap(cert.Bitmap, CertificateBitmapCapacity)
	if err != nil {
		return err
	}
	return verifyCertificateTermsAndSignatureParallel(set, cert, bitmap, shredVersion, compressedSig[:], true)
}

// VerifyCertificateCompressedForEpoch verifies a full certificate (stake quorum
// + BLS signature) whose G2 signature is in 96-byte compressed form.
func (v *CertificateVerifier) VerifyCertificateCompressedForEpoch(epoch uint64, cert Certificate, compressedSig [BLSSignatureCompressedSize]byte) (Certificate, CertificateVerifyResult, error) {
	v.mu.RLock()
	set, ok := v.sets[epoch]
	shredVersion := v.shredVersion
	v.mu.RUnlock()
	if !ok {
		return cert, CertificateVerifyResult{}, fmt.Errorf("alpenglow verifier: no validator set for epoch %d", epoch)
	}
	return verifyCertificateWithSetAndSignatureBytes(set, cert, true, shredVersion, compressedSig[:])
}
