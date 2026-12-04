package rewardcerts

import (
	"math/big"
	"testing"

	bls12381 "github.com/Overclock-Validator/gnark-crypto/ecc/bls12-381"
	"github.com/Overclock-Validator/gnark-crypto/ecc/bls12-381/fr"
	"github.com/Overclock-Validator/mithril/pkg/alpenglow"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func makeUnverifiedTestSet(t *testing.T, count int) (alpenglow.ValidatorSet, []*big.Int, *alpenglow.CertificateVerifier) {
	t.Helper()
	_, _, g1Gen, _ := bls12381.Generators()
	vals := make([]alpenglow.ValidatorStake, count)
	keys := make([]*big.Int, count)
	var total uint64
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
		vals[i] = alpenglow.ValidatorStake{
			Rank:                  uint16(i),
			VoteAccount:           vote,
			Stake:                 100,
			BlsPubkeyCompressed:   pk.Bytes(),
			BlsPubkeyUncompressed: pk.RawBytes(),
		}
		total += 100
	}
	set := alpenglow.ValidatorSet{Epoch: 7, TotalStake: total, Validators: vals}
	v := alpenglow.NewCertificateVerifier()
	require.NoError(t, v.SetValidatorSet(set))
	v.SetShredVersion(50093)
	parsed, ok := v.ValidatorSetForEpoch(7)
	require.True(t, ok)
	return parsed, keys, v
}

func signTestRewardVote(t *testing.T, sk *big.Int, vote alpenglow.Vote) bls12381.G2Affine {
	t.Helper()
	payload, err := alpenglow.EncodeVotePayloadToSign(vote, 50093)
	require.NoError(t, err)
	msg, err := bls12381.HashToG2(payload, []byte(alpenglow.DefaultHashToPointDST))
	require.NoError(t, err)
	var sig bls12381.G2Affine
	sig.ScalarMultiplication(&msg, sk)
	return sig
}

// TestUnverifiedDecodersMatchVerifiedBitForBit is a loud regression guard: if
// reward/final certificate wire formats, slot math, or bitmap decoding ever
// change, this test fails immediately if the speculative unverified decoders
// diverge from the full BLS-verified validators/signers.
func TestUnverifiedDecodersMatchVerifiedBitForBit(t *testing.T) {
	for _, nVals := range []int{16, 128} {
		t.Run("validators_"+string(rune('0'+nVals/100))+string(rune('0'+(nVals/10)%10))+string(rune('0'+nVals%10)), func(t *testing.T) {
			set, keys, verifier := makeUnverifiedTestSet(t, nVals)
			rewardSlot := uint64(500)
			currentSlot := rewardSlot + SlotsForReward
			blockID := solana.Hash{11, 22, 33}

			// Build valid SkipRewardCertificate (base3: base + fallback)
			skipBase := make([]bool, nVals)
			skipFb := make([]bool, nVals)
			var skipAgg bls12381.G2Jac
			for i := 0; i < nVals/2; i++ {
				skipBase[i] = true
				s := signTestRewardVote(t, keys[i], alpenglow.NewSkipVote(rewardSlot))
				skipAgg.AddMixed(&s)
			}
			for i := nVals / 2; i < (nVals*3)/4; i++ {
				skipFb[i] = true
				s := signTestRewardVote(t, keys[i], alpenglow.NewSkipFallbackVote(rewardSlot))
				skipAgg.AddMixed(&s)
			}
			var skipAff bls12381.G2Affine
			skipAff.FromJacobian(&skipAgg)
			skipBM, err := alpenglow.EncodeSignerStoreBitmap(alpenglow.SignerBitmap{
				Encoding: alpenglow.SignerBitmapBase3, Length: nVals, Base: skipBase, Fallback: skipFb,
			})
			require.NoError(t, err)
			skipRaw, err := EncodeSkipRewardCertificate(SkipRewardCertificate{
				Slot: rewardSlot, Signature: skipAff.Bytes(), Bitmap: skipBM,
			})
			require.NoError(t, err)

			// Build valid NotarRewardCertificate (base2)
			notarRanks := make([]bool, nVals)
			var notarAgg bls12381.G2Jac
			for i := nVals / 4; i < nVals; i++ {
				notarRanks[i] = true
				s := signTestRewardVote(t, keys[i], alpenglow.NewNotarizationVote(rewardSlot, blockID))
				notarAgg.AddMixed(&s)
			}
			var notarAff bls12381.G2Affine
			notarAff.FromJacobian(&notarAgg)
			notarBM, err := alpenglow.EncodeSignerStoreBitmap(alpenglow.SignerBitmap{
				Encoding: alpenglow.SignerBitmapBase2, Length: nVals, Base: notarRanks,
			})
			require.NoError(t, err)
			notarRaw, err := EncodeNotarRewardCertificate(NotarRewardCertificate{
				Slot: rewardSlot, BlockID: blockID, Signature: notarAff.Bytes(), Bitmap: notarBM,
			})
			require.NoError(t, err)

			// Compare skip-only, notar-only, and skip+notar
			for _, tc := range []struct {
				name       string
				skip, notr []byte
			}{
				{"skip_only", skipRaw, nil},
				{"notar_only", nil, notarRaw},
				{"skip_and_notar", skipRaw, notarRaw},
			} {
				want, _, err := ValidateRewardCertificatesWithVerifier(currentSlot, tc.skip, tc.notr, 7, verifier, false)
				require.NoError(t, err, tc.name)
				got, err := DecodeRewardValidatorsUnverified(currentSlot, tc.skip, tc.notr, set)
				require.NoError(t, err, tc.name)
				require.Equal(t, want, got, "unverified reward decoder diverged from verified path on %s", tc.name)
			}

			// Invalid reward slot must fail in BOTH paths
			_, _, verr := ValidateRewardCertificatesWithVerifier(currentSlot+1, skipRaw, nil, 7, verifier, false)
			_, uerr := DecodeRewardValidatorsUnverified(currentSlot+1, skipRaw, nil, set)
			require.Error(t, verr)
			require.Error(t, uerr)

			// Fast-final cert parity
			fastRanks := make([]bool, nVals)
			var fastAgg bls12381.G2Jac
			for i := 0; i < (nVals*9)/10; i++ {
				fastRanks[i] = true
				s := signTestRewardVote(t, keys[i], alpenglow.NewNotarizationVote(currentSlot, blockID))
				fastAgg.AddMixed(&s)
			}
			var fastAff bls12381.G2Affine
			fastAff.FromJacobian(&fastAgg)
			fastBM, err := alpenglow.EncodeSignerStoreBitmap(alpenglow.SignerBitmap{
				Encoding: alpenglow.SignerBitmapBase2, Length: nVals, Base: fastRanks,
			})
			require.NoError(t, err)
			fastFC := FinalCertificate{
				Slot:           currentSlot,
				BlockID:        blockID,
				FinalAggregate: VotesAggregateWire{Signature: fastAff.Bytes(), Bitmap: fastBM},
			}
			wantFast, err := ValidateDecodedBlockFinalCertificateWithVerifier(fastFC, 7, verifier)
			require.NoError(t, err)
			gotFast, err := DecodeBlockFinalSignersUnverified(fastFC, set)
			require.NoError(t, err)
			require.Equal(t, wantFast, gotFast, "unverified fast-final decoder diverged")

			// Slow-final cert parity (Notar + Finalize)
			finRanks := make([]bool, nVals)
			var finAgg bls12381.G2Jac
			for i := nVals / 5; i < nVals; i++ {
				finRanks[i] = true
				s := signTestRewardVote(t, keys[i], alpenglow.NewFinalizationVote(currentSlot))
				finAgg.AddMixed(&s)
			}
			var finAff bls12381.G2Affine
			finAff.FromJacobian(&finAgg)
			finBM, err := alpenglow.EncodeSignerStoreBitmap(alpenglow.SignerBitmap{
				Encoding: alpenglow.SignerBitmapBase2, Length: nVals, Base: finRanks,
			})
			require.NoError(t, err)
			slowFC := FinalCertificate{
				Slot:           currentSlot,
				BlockID:        blockID,
				NotarAggregate: &VotesAggregateWire{Signature: fastAff.Bytes(), Bitmap: fastBM},
				FinalAggregate: VotesAggregateWire{Signature: finAff.Bytes(), Bitmap: finBM},
			}
			wantSlow, err := ValidateDecodedBlockFinalCertificateWithVerifier(slowFC, 7, verifier)
			require.NoError(t, err)
			gotSlow, err := DecodeBlockFinalSignersUnverified(slowFC, set)
			require.NoError(t, err)
			require.Equal(t, wantSlow, gotSlow, "unverified slow-final decoder diverged")
		})
	}
}
