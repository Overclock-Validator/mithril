package alpenglow

import (
	"math/rand"
	"testing"

	bls12381 "github.com/Overclock-Validator/gnark-crypto/ecc/bls12-381"
)

// Above 128 ranks the signers' keys are summed in four parts on separate
// goroutines. The sum must be the one the serial walk gives, for every
// bitmap: group addition does not depend on order, and affine coordinates
// are unique. A signer rank beyond the validator set is still an error.
func TestParallelPubkeyAggregationMatchesSerial(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	for _, validators := range []int{128, 129, 131, 650, 900} {
		keys := randomG1(rng, validators)
		set := ValidatorSet{Validators: make([]ValidatorStake, validators), parsedPubkeys: keys}
		bitmaps := map[string][]bool{"none": make([]bool, validators), "all": make([]bool, validators), "first only": make([]bool, validators), "last only": make([]bool, validators), "short": make([]bool, 128)}
		for i := range bitmaps["all"] {
			bitmaps["all"][i] = true
		}
		bitmaps["first only"][0], bitmaps["last only"][validators-1], bitmaps["short"][5] = true, true, true
		for round := 0; round < 20; round++ {
			ranks := make([]bool, validators)
			for i := range ranks {
				ranks[i] = rng.Intn(3) != 0
			}
			bitmaps["random-"+string(rune('a'+round))] = ranks
		}
		// Padding past the set with no signer there is accepted.
		bitmaps["padded"] = append(append([]bool(nil), bitmaps["random-a"]...), false, false, false)
		for name, ranks := range bitmaps {
			var signers []bls12381.G1Affine
			for rank, included := range ranks {
				if included {
					signers = append(signers, keys[rank])
				}
			}
			got, ok, err := aggregatePubkeys(set, ranks)
			if err != nil {
				t.Fatalf("%d validators, %s: %v", validators, name, err)
			}
			if ok != (len(signers) > 0) {
				t.Fatalf("%d validators, %s: ok=%v with %d signers", validators, name, ok, len(signers))
			}
			if !ok {
				continue
			}
			want := jacobianChain(signers)
			if !want.Equal(&got) || want.Bytes() != got.Bytes() {
				t.Fatalf("%d validators, %s: parallel sum differs from serial", validators, name)
			}
		}
		beyond := append(make([]bool, validators), true)
		if _, _, err := aggregatePubkeys(set, beyond); err == nil {
			t.Fatalf("%d validators: a signer rank beyond the set was accepted", validators)
		}
	}
}
