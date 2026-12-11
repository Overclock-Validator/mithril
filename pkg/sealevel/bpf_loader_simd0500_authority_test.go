package sealevel

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/features"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestSIMD0500ProgramDataAuthority(t *testing.T) {
	const elfFlagsOffset = 48
	// This instruction reads e_flags directly, so the fixture needs only the
	// bytes through e_flags. Program loading is tested through deployment.
	header := func(flags uint32) []byte {
		return binary.LittleEndian.AppendUint32(make([]byte, elfFlagsOffset), flags)
	}
	tests := []struct {
		name           string
		program        []byte
		gateDisabled   bool
		checked        bool
		transfer       bool
		wrongAuthority bool
		unsigned       bool
		immutable      bool
		wantErr        error
	}{
		{name: "v0", program: header(0), wantErr: InstrErrInvalidAccountData},
		{name: "v1", program: header(1), wantErr: InstrErrInvalidAccountData},
		{name: "v2", program: header(2), wantErr: InstrErrInvalidAccountData},
		{name: "v3", program: header(3)},
		{name: "reserved_flags", program: header(0x100)},
		{name: "short_header", program: header(0)[:elfFlagsOffset+3]},
		{name: "metadata_only"},
		{name: "before_activation", program: header(0), gateDisabled: true},
		{name: "transfer_v0", program: header(0), transfer: true},
		{name: "checked_transfer_v0", program: header(0), checked: true, transfer: true},
		{name: "checked_missing_new_authority", program: header(0), checked: true, wantErr: InstrErrMissingAccount},
		{name: "wrong_authority", program: header(0), wrongAuthority: true, wantErr: InstrErrIncorrectAuthority},
		{name: "missing_signature", program: header(0), unsigned: true, wantErr: InstrErrMissingRequiredSignature},
		{name: "immutable", program: header(0), immutable: true, wantErr: InstrErrImmutable},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			programDataKey := solana.PublicKey{1}
			oldAuthority := solana.PublicKey{2}
			newAuthority := solana.PublicKey{3}
			presentAuthority := oldAuthority
			if tc.wrongAuthority {
				presentAuthority = solana.PublicKey{4}
			}

			state := UpgradeableLoaderState{
				Type: UpgradeableLoaderStateTypeProgramData,
				ProgramData: UpgradeableLoaderStateProgramData{
					Slot:                    7,
					UpgradeAuthorityAddress: &oldAuthority,
				},
			}
			if tc.immutable {
				state.ProgramData.UpgradeAuthorityAddress = nil
			}
			var stateBytes bytes.Buffer
			require.NoError(t, state.MarshalWithEncoder(bin.NewBinEncoder(&stateBytes)))
			programData := make([]byte, upgradeableLoaderSizeOfProgramDataMetaData+len(tc.program))
			copy(programData, stateBytes.Bytes())
			copy(programData[upgradeableLoaderSizeOfProgramDataMetaData:], tc.program)
			originalData := bytes.Clone(programData)

			txAccounts := NewTransactionAccounts([]accounts.Account{
				{Key: a.BpfLoaderUpgradeableAddr, Owner: a.NativeLoaderAddr, Executable: true},
				{Key: programDataKey, Owner: a.BpfLoaderUpgradeableAddr, Data: programData},
				{Key: presentAuthority, Owner: a.SystemProgramAddr},
				{Key: newAuthority, Owner: a.SystemProgramAddr},
			})
			metas := []AccountMeta{
				{Pubkey: programDataKey, IsWritable: true},
				{Pubkey: presentAuthority, IsSigner: !tc.unsigned},
			}
			if tc.transfer {
				metas = append(metas, AccountMeta{Pubkey: newAuthority, IsSigner: tc.checked})
			}
			f := features.NewFeaturesDefault()
			if !tc.gateDisabled {
				f.EnableFeature(features.DisableSbpfV0V1V2Deployment, 0)
			}
			instruction := uint32(UpgradeableLoaderInstrTypeSetAuthority)
			if tc.checked {
				f.EnableFeature(features.EnableBpfLoaderSetAuthorityCheckedIx, 0)
				instruction = UpgradeableLoaderInstrTypeSetAuthorityChecked
			}
			txCtx := NewTransactionCtx(*txAccounts, 5, 64)
			execCtx := ExecutionCtx{Features: *f, TransactionContext: txCtx, ComputeMeter: cu.NewComputeMeterDefault()}
			initializeLegacyBankFixture(t, &execCtx)
			instructionAccounts := InstructionAcctsFromAccountMetas(metas, *txAccounts)
			err := execCtx.ProcessInstruction(binary.LittleEndian.AppendUint32(nil, instruction), instructionAccounts, []uint64{0})
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			updated, err := txCtx.Accounts.GetAccount(1)
			require.NoError(t, err)
			if tc.wantErr != nil {
				require.Equal(t, originalData, updated.Data)
				return
			}
			after, err := UnmarshalUpgradeableLoaderState(updated.Data)
			require.NoError(t, err)
			require.Equal(t, state.Type, after.Type)
			require.Equal(t, state.ProgramData.Slot, after.ProgramData.Slot)
			if tc.transfer {
				require.Equal(t, &newAuthority, after.ProgramData.UpgradeAuthorityAddress)
			} else {
				require.Nil(t, after.ProgramData.UpgradeAuthorityAddress)
			}
			require.Equal(t, originalData[upgradeableLoaderSizeOfProgramDataMetaData:], updated.Data[upgradeableLoaderSizeOfProgramDataMetaData:])
		})
	}
}
