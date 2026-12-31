package features

import (
	"bytes"
	"fmt"

	bin "github.com/gagliardetto/binary"
)

type FeatureAcct struct {
	ActivatedAt *uint64
}

func (featureAcct *FeatureAcct) UnmarshalWithDecoder(decoder *bin.Decoder) error {
	hasActivatedAt, err := decoder.ReadBool()
	if err != nil {
		return err
	}

	if hasActivatedAt {
		activatedAt, err := decoder.ReadUint64(bin.LE)
		if err != nil {
			return err
		}
		featureAcct.ActivatedAt = &activatedAt
	}

	return nil
}

func (featureAcct *FeatureAcct) MarshalWithEncoder(encoder *bin.Encoder) error {
	var err error

	if featureAcct.ActivatedAt != nil {
		err = encoder.WriteBool(true)
		if err != nil {
			return err
		}
		err = encoder.WriteUint64(*featureAcct.ActivatedAt, bin.LE)
		if err != nil {
			return err
		}

		return nil
	} else {
		panic("why are we trying to write out a feature account without an ActivatedAt?")
	}
}

// featureAcctSize is the size of a feature account: an option byte and a slot.
const featureAcctSize = 9

// UnmarshalFeatureAcct reads a feature account's data. Like Agave, it refuses
// an account shorter than nine bytes, even one whose option byte says the
// feature is pending, and an option byte other than 0 or 1. Callers must treat
// a refused account as an inactive feature. Bytes after the ninth are ignored.
func UnmarshalFeatureAcct(data []byte) (*FeatureAcct, error) {
	if len(data) < featureAcctSize {
		return nil, fmt.Errorf("feature account has %d bytes, need %d", len(data), featureAcctSize)
	}
	if data[0] > 1 {
		return nil, fmt.Errorf("feature account has option byte %d", data[0])
	}
	featureAcct := new(FeatureAcct)
	if err := featureAcct.UnmarshalWithDecoder(bin.NewBinDecoder(data)); err != nil {
		return nil, err
	}
	return featureAcct, nil
}

func MarshalFeatureAcct(featureAcct *FeatureAcct) ([]byte, error) {
	writer := new(bytes.Buffer)
	encoder := bin.NewBinEncoder(writer)

	err := featureAcct.MarshalWithEncoder(encoder)
	if err != nil {
		return nil, err
	}

	return writer.Bytes(), nil
}
