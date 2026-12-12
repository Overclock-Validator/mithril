package replay

import (
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	bin "github.com/gagliardetto/binary"
)

type shredFeatureSlots struct {
	fixedFECSet            uint64
	correctProofSize       uint64
	unexpectedDataComplete uint64
}

// Replay publishes an immutable policy for the receiver whenever the durable
// bank advances. A received shred uses its own slot to select the wire rules.
type rootedShredFeatures struct {
	slots atomic.Pointer[shredFeatureSlots]
}

func (f *rootedShredFeatures) atSlot(slot uint64) turbine.ShredFeatures {
	policy := f.slots.Load()
	if policy == nil {
		return turbine.ShredFeatures{}
	}
	return turbine.ShredFeatures{
		EnforceFixedFECSet:            policy.fixedFECSet != 0 && slot >= policy.fixedFECSet,
		EnforceCorrectProofSize:       policy.correctProofSize != 0 && slot >= policy.correctProofSize,
		DiscardUnexpectedDataComplete: policy.unexpectedDataComplete != 0 && slot >= policy.unexpectedDataComplete,
	}
}

func (f *rootedShredFeatures) refresh(reader sealevel.AccountReader, schedule *sealevel.SysvarEpochSchedule, root uint64) error {
	fixedFECSet, err := firstShredFeatureSlot(reader, schedule, root, features.EnforceFixedFECSet)
	if err != nil {
		return err
	}
	correctProofSize, err := firstShredFeatureSlot(reader, schedule, root, features.EnforceCorrectProofSize)
	if err != nil {
		return err
	}
	unexpectedDataComplete, err := firstShredFeatureSlot(reader, schedule, root, features.DiscardUnexpectedDataCompleteShreds)
	if err != nil {
		return err
	}
	f.slots.Store(&shredFeatureSlots{
		fixedFECSet:            fixedFECSet,
		correctProofSize:       correctProofSize,
		unexpectedDataComplete: unexpectedDataComplete,
	})
	return nil
}

func firstShredFeatureSlot(reader sealevel.AccountReader, schedule *sealevel.SysvarEpochSchedule, root uint64, gate features.FeatureGate) (uint64, error) {
	account, err := reader.GetAccount(root, gate.Address)
	if errors.Is(err, accountsdb.ErrNoAccount) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read %s at rooted slot %d: %w", gate.Name, root, err)
	}
	if account.Lamports == 0 || account.Owner != addresses.FeatureAddr {
		return 0, nil
	}
	var activation features.FeatureAcct
	if err := activation.UnmarshalWithDecoder(bin.NewBinDecoder(account.Data)); err != nil {
		return 0, fmt.Errorf("decode %s at rooted slot %d: %w", gate.Name, root, err)
	}
	if activation.ActivatedAt == nil || *activation.ActivatedAt > root {
		return 0, nil
	}
	// Like Agave's shred filter, enforce the gate starting in the epoch after
	// the feature account was activated. The bank update itself is immediate.
	return schedule.FirstSlotInEpoch(schedule.GetEpoch(*activation.ActivatedAt) + 1), nil
}
