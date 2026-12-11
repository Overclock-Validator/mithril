package sealevel

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/Overclock-Validator/mithril/fixtures"
	"github.com/Overclock-Validator/mithril/pkg/accounts"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestUpgradeableLoaderUpgradeSIMD0433(t *testing.T) {
	const programDataMetadata = upgradeableLoaderSizeOfProgramDataMetaData
	const clockSlot = 1234
	const spillLamports = 11
	const elfPadding = MaxPermittedDataIncrease + 1
	elf := fixtures.Load(t, "sbpf", "noop_aligned.so")
	elfAccountLen := programDataMetadata + len(elf)
	rent := SysvarRent{LamportsPerUint8Year: 1, ExemptionThreshold: 1}

	for _, tt := range []struct {
		name           string
		enabled        bool
		oldLen         int
		bufferELFLen   int
		bufferLamports uint64
		wantLen        int
		wantErr        error
	}{
		{"inactive preserves padding", false, elfAccountLen + 64, len(elf), 83, elfAccountLen + 64, nil},
		{"inactive rejects growth", false, elfAccountLen - 64, len(elf), 83, 0, InstrErrAccountDataTooSmall},
		{"active shrinks and refunds rent", true, elfAccountLen + 64, len(elf), 83, elfAccountLen, nil},
		{"active grows using buffer funds", true, elfAccountLen - 64, len(elf), 83, elfAccountLen, nil},
		{"active copies trailing buffer bytes", true, elfAccountLen, len(elf) + elfPadding, elfPadding + 1, elfAccountLen + elfPadding, nil},
		{"active rejects underfunded growth", true, elfAccountLen - 64, len(elf), 63, 0, InstrErrInsufficientFunds},
		{"maximum size reaches rent check", true, elfAccountLen, MaxPermittedDataLength - programDataMetadata, 1, 0, InstrErrInsufficientFunds},
		{"above maximum size rejected before rent check", true, elfAccountLen, MaxPermittedDataLength - programDataMetadata + 1, 1, 0, InstrErrInvalidAccountData},
	} {
		t.Run(tt.name, func(t *testing.T) {
			authority := solana.PublicKey{1}
			programDataKey := solana.PublicKey{2}
			programKey := solana.PublicKey{3}
			bufferKey := solana.PublicKey{4}
			spillKey := solana.PublicKey{5}

			programData := bytes.Repeat([]byte{0xab}, tt.oldLen)
			copy(programData, marshalLoaderState(t, UpgradeableLoaderState{
				Type:        UpgradeableLoaderStateTypeProgramData,
				ProgramData: UpgradeableLoaderStateProgramData{Slot: 1, UpgradeAuthorityAddress: &authority},
			}))
			programDataLamports := rent.MinimumBalance(uint64(tt.oldLen))
			program := marshalLoaderState(t, UpgradeableLoaderState{
				Type:    UpgradeableLoaderStateTypeProgram,
				Program: UpgradeableLoaderStateProgram{ProgramDataAddress: programDataKey},
			})
			buffer := loaderBufferAccount(t, bufferKey, authority, loaderBufferTest{bufferOwner: a.BpfLoaderUpgradeableAddr})
			if tt.bufferELFLen > len(elf) {
				buffer.Resize(uint64(upgradeableLoaderSizeOfBufferMetaData+tt.bufferELFLen), 0x4d)
			}
			buffer.Lamports = tt.bufferLamports

			txAccounts := NewTransactionAccounts([]accounts.Account{
				{Key: a.BpfLoaderUpgradeableAddr, Owner: a.NativeLoaderAddr, Executable: true},
				{Key: programDataKey, Data: programData, Owner: a.BpfLoaderUpgradeableAddr, Lamports: programDataLamports},
				{Key: programKey, Data: program, Owner: a.BpfLoaderUpgradeableAddr, Executable: true},
				buffer,
				{Key: spillKey, Owner: a.SystemProgramAddr, Lamports: spillLamports},
				{Key: SysvarRentAddr, Lamports: 1},
				{Key: SysvarClockAddr, Lamports: 1},
				{Key: authority, Owner: a.SystemProgramAddr},
			})
			instructionAccounts := InstructionAcctsFromAccountMetas([]AccountMeta{
				{Pubkey: programDataKey, IsWritable: true},
				{Pubkey: programKey, IsWritable: true},
				{Pubkey: bufferKey, IsWritable: true},
				{Pubkey: spillKey, IsWritable: true},
				{Pubkey: SysvarRentAddr},
				{Pubkey: SysvarClockAddr},
				{Pubkey: authority, IsSigner: true},
			}, *txAccounts)

			txCtx := NewTransactionCtx(*txAccounts, 5, 64)
			execCtx := ExecutionCtx{TransactionContext: txCtx, ComputeMeter: cu.NewComputeMeterDefault(), Accounts: accounts.NewMemAccounts()}
			if tt.enabled {
				execCtx.Features.EnableFeature(features.LoaderV3SetProgramDataToELFLength, 0)
			}
			require.NoError(t, execCtx.Accounts.SetAccount(&SysvarClockAddr, &accounts.Account{Lamports: 1}))
			WriteClockSysvar(&execCtx.Accounts, SysvarClock{Slot: clockSlot})
			require.NoError(t, execCtx.Accounts.SetAccount(&SysvarRentAddr, &accounts.Account{Lamports: 1}))
			WriteRentSysvar(&execCtx.Accounts, rent)
			initializeLegacyBankFixture(t, &execCtx)

			instruction := binary.LittleEndian.AppendUint32(nil, UpgradeableLoaderInstrTypeUpgrade)
			require.Equal(t, tt.wantErr, execCtx.ProcessInstruction(instruction, instructionAccounts, []uint64{0}))
			postData, err := txCtx.Accounts.GetAccount(1)
			require.NoError(t, err)
			postBuffer, err := txCtx.Accounts.GetAccount(3)
			require.NoError(t, err)
			postSpill, err := txCtx.Accounts.GetAccount(4)
			require.NoError(t, err)
			if tt.wantErr != nil {
				require.Equal(t, programData, postData.Data)
				require.Equal(t, programDataLamports, postData.Lamports)
				require.Equal(t, buffer.Data, postBuffer.Data)
				require.Equal(t, tt.bufferLamports, postBuffer.Lamports)
				require.EqualValues(t, spillLamports, postSpill.Lamports)
				return
			}

			require.Len(t, postData.Data, tt.wantLen)
			payloadEnd := programDataMetadata + tt.bufferELFLen
			require.Equal(t, buffer.Data[upgradeableLoaderSizeOfBufferMetaData:], postData.Data[programDataMetadata:payloadEnd])
			require.Equal(t, make([]byte, tt.wantLen-payloadEnd), postData.Data[payloadEnd:])
			state, err := UnmarshalUpgradeableLoaderState(postData.Data)
			require.NoError(t, err)
			require.EqualValues(t, UpgradeableLoaderStateTypeProgramData, state.Type)
			require.EqualValues(t, clockSlot, state.ProgramData.Slot)
			require.Equal(t, &authority, state.ProgramData.UpgradeAuthorityAddress)
			wantRent := rent.MinimumBalance(uint64(tt.wantLen))
			require.Equal(t, wantRent, postData.Lamports)
			require.Equal(t, spillLamports+programDataLamports+tt.bufferLamports-wantRent, postSpill.Lamports)
			require.Zero(t, postBuffer.Lamports)
			require.Equal(t, buffer.Data[:upgradeableLoaderSizeOfBufferMetaData], postBuffer.Data)
			require.EqualValues(t, tt.wantLen-tt.oldLen-tt.bufferELFLen, txCtx.AccountsResizeDelta)
		})
	}
}
