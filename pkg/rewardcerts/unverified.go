package rewardcerts

import (
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/alpenglow"
	"github.com/gagliardetto/solana-go"
)

func collectRewardCertValidators(set alpenglow.ValidatorSet, bitmapRaw []byte, validators map[solana.PublicKey]struct{}) error {
	bitmap, err := alpenglow.DecodeSignerStoreBitmap(bitmapRaw, alpenglow.CertificateBitmapCapacity)
	if err != nil {
		return err
	}
	for rank, included := range bitmap.Union() {
		if !included || rank >= len(set.Validators) {
			continue
		}
		validators[set.Validators[rank].VoteAccount] = struct{}{}
	}
	return nil
}

// DecodeRewardValidatorsUnverified extracts the exact participating reward
// validators and reward slot from raw skip/notar reward certificates WITHOUT
// running BLS signature verification.
//
// Intended ONLY for speculative background precomputation whose results are
// gated behind full BLS verification before any bank state is mutated. Shares
// the exact same wire decoders, slot validation, and bitmap union rules as
// ValidateRewardCertificates (guarded by TestUnverifiedDecodersMatchVerifiedBitForBit).
func DecodeRewardValidatorsUnverified(
	currentSlot uint64,
	skipRaw, notarRaw []byte,
	validatorSet alpenglow.ValidatorSet,
) (*ValidatedRewardCert, error) {
	var skipCert *SkipRewardCertificate
	var notarCert *NotarRewardCertificate
	if len(skipRaw) > 0 {
		decoded, err := DecodeSkipRewardCertificate(skipRaw)
		if err != nil {
			return nil, fmt.Errorf("decode skip reward cert: %w", err)
		}
		skipCert = &decoded
	}
	if len(notarRaw) > 0 {
		decoded, err := DecodeNotarRewardCertificate(notarRaw)
		if err != nil {
			return nil, fmt.Errorf("decode notar reward cert: %w", err)
		}
		notarCert = &decoded
	}
	rewardSlot, err := extractRewardSlot(currentSlot, skipCert, notarCert)
	if err != nil {
		return nil, err
	}
	if rewardSlot == nil {
		return nil, nil
	}
	validators := make(map[solana.PublicKey]struct{})
	if skipCert != nil {
		if err := collectRewardCertValidators(validatorSet, skipCert.Bitmap, validators); err != nil {
			return nil, fmt.Errorf("decode skip reward bitmap: %w", err)
		}
	}
	if notarCert != nil {
		if err := collectRewardCertValidators(validatorSet, notarCert.Bitmap, validators); err != nil {
			return nil, fmt.Errorf("decode notar reward bitmap: %w", err)
		}
	}
	if len(validators) == 0 {
		return nil, nil
	}
	return &ValidatedRewardCert{
		RewardSlot: *rewardSlot,
		Validators: validators,
	}, nil
}

// DecodeBlockFinalSignersUnverified extracts the exact participating final
// certificate signers and slot from a decoded FinalCertificate WITHOUT running
// BLS signature verification.
//
// Intended ONLY for speculative background precomputation whose results are
// gated behind full BLS verification before any bank state is mutated. Shares
// collectFinalCertSigners directly with validateDecodedBlockFinalCertificate
// (guarded by TestUnverifiedDecodersMatchVerifiedBitForBit).
func DecodeBlockFinalSignersUnverified(
	fc FinalCertificate,
	validatorSet alpenglow.ValidatorSet,
) (*ValidatedFinalCert, error) {
	signers := make(map[solana.PublicKey]struct{})
	if fc.NotarAggregate != nil {
		notarCert := alpenglow.Certificate{
			Type:      alpenglow.CertificateNotarize,
			Slot:      fc.Slot,
			BlockHash: fc.BlockID,
			Bitmap:    fc.NotarAggregate.Bitmap,
		}
		finalizeCert := alpenglow.Certificate{
			Type:   alpenglow.CertificateFinalize,
			Slot:   fc.Slot,
			Bitmap: fc.FinalAggregate.Bitmap,
		}
		if err := collectFinalCertSigners(validatorSet, notarCert, signers); err != nil {
			return nil, err
		}
		if err := collectFinalCertSigners(validatorSet, finalizeCert, signers); err != nil {
			return nil, err
		}
	} else {
		fastCert := alpenglow.Certificate{
			Type:      alpenglow.CertificateFinalizeFast,
			Slot:      fc.Slot,
			BlockHash: fc.BlockID,
			Bitmap:    fc.FinalAggregate.Bitmap,
		}
		if err := collectFinalCertSigners(validatorSet, fastCert, signers); err != nil {
			return nil, err
		}
	}
	if len(signers) == 0 {
		return nil, fmt.Errorf("final certificate for slot %d has no signers", fc.Slot)
	}
	return &ValidatedFinalCert{
		FinalSlot: fc.Slot,
		Signers:   signers,
	}, nil
}
