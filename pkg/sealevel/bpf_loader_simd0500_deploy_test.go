package sealevel

import (
	"bytes"
	"debug/elf"
	"encoding/binary"
	"testing"

	"github.com/Overclock-Validator/mithril/fixtures"
	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// simd0500StrictV3ELF has one executable program segment containing EXIT.
func simd0500StrictV3ELF(t *testing.T) []byte {
	t.Helper()
	var header elf.Header64
	copy(header.Ident[:], elf.ELFMAG)
	header.Ident[elf.EI_CLASS] = byte(elf.ELFCLASS64)
	header.Ident[elf.EI_DATA] = byte(elf.ELFDATA2LSB)
	header.Ident[elf.EI_VERSION] = byte(elf.EV_CURRENT)
	header.Type = uint16(elf.ET_DYN)
	header.Machine = uint16(elf.EM_BPF)
	header.Version = uint32(elf.EV_CURRENT)
	header.Entry = sbpf.VaddrProgram
	header.Flags = 3
	header.Ehsize = uint16(binary.Size(header))
	header.Phoff = uint64(header.Ehsize)
	header.Phentsize = uint16(binary.Size(elf.Prog64{}))
	header.Phnum = 1
	textSegment := elf.Prog64{
		Type:   uint32(elf.PT_LOAD),
		Flags:  uint32(elf.PF_X),
		Off:    uint64(header.Ehsize + header.Phentsize),
		Vaddr:  sbpf.VaddrProgram,
		Paddr:  sbpf.VaddrProgram,
		Filesz: sbpf.SlotSize,
		Memsz:  sbpf.SlotSize,
	}
	var data bytes.Buffer
	require.NoError(t, binary.Write(&data, binary.LittleEndian, header))
	require.NoError(t, binary.Write(&data, binary.LittleEndian, textSegment))
	require.NoError(t, binary.Write(&data, binary.LittleEndian, uint64(sbpf.OpExit)))
	return data.Bytes()
}

func TestSIMD0500DeployAndUpgrade(t *testing.T) {
	legacy := fixtures.Load(t, "sbpf", "noop_aligned.so")
	v3 := simd0500StrictV3ELF(t)
	for _, operation := range []struct {
		name    string
		upgrade bool
	}{
		{name: "DeployWithMaxDataLen"},
		{name: "Upgrade", upgrade: true},
	} {
		for _, tc := range []struct {
			name       string
			elf        []byte
			gateActive bool
			wantErr    error
		}{
			{name: "legacy before activation", elf: legacy},
			{name: "legacy after activation", elf: legacy, gateActive: true, wantErr: InstrErrInvalidAccountData},
			{name: "v3 after activation", elf: v3, gateActive: true},
		} {
			t.Run(operation.name+"/"+tc.name, func(t *testing.T) {
				const slot = 1234
				const programDataIndex = 2
				authority := solana.PublicKey{1}
				payerKey := solana.PublicKey{2}
				programKey := solana.PublicKey{3}
				bufferKey := solana.PublicKey{4}
				spillKey := solana.PublicKey{5}
				loader := addresses.BpfLoaderUpgradeableAddr
				programDataKey, _, err := solana.FindProgramAddress([][]byte{programKey[:]}, loader)
				require.NoError(t, err)

				program := accounts.Account{Key: programKey, Lamports: 10000, Data: make([]byte, 36), Owner: loader}
				programData := accounts.Account{Key: programDataKey, Owner: addresses.SystemProgramAddr}
				bufferState := UpgradeableLoaderState{
					Type:   UpgradeableLoaderStateTypeBuffer,
					Buffer: UpgradeableLoaderStateBuffer{AuthorityAddress: &authority},
				}
				buffer := accounts.Account{Key: bufferKey, Lamports: 20000, Data: append(marshalLoaderState(t, bufferState), tc.elf...), Owner: loader}
				var instrData []byte
				var metas []AccountMeta
				if operation.upgrade {
					program.Executable = true
					program.Data = marshalLoaderState(t, UpgradeableLoaderState{
						Type:    UpgradeableLoaderStateTypeProgram,
						Program: UpgradeableLoaderStateProgram{ProgramDataAddress: programDataKey},
					})
					programData.Owner = loader
					programData.Lamports = 10000
					oldState := UpgradeableLoaderState{
						Type:        UpgradeableLoaderStateTypeProgramData,
						ProgramData: UpgradeableLoaderStateProgramData{Slot: slot - 1, UpgradeAuthorityAddress: &authority},
					}
					programData.Data = append(marshalLoaderState(t, oldState), legacy...)
					instrData = binary.LittleEndian.AppendUint32(nil, UpgradeableLoaderInstrTypeUpgrade)
					metas = []AccountMeta{
						{Pubkey: programDataKey, IsWritable: true},
						{Pubkey: programKey, IsWritable: true},
						{Pubkey: bufferKey, IsWritable: true},
						{Pubkey: spillKey, IsWritable: true},
						{Pubkey: SysvarRentAddr},
						{Pubkey: SysvarClockAddr},
						{Pubkey: authority, IsSigner: true},
					}
				} else {
					var instr bytes.Buffer
					deploy := UpgradeableLoaderInstrDeployWithMaxDataLen{MaxDataLen: uint64(len(tc.elf))}
					require.NoError(t, deploy.MarshalWithEncoder(bin.NewBinEncoder(&instr)))
					instrData = instr.Bytes()
					metas = []AccountMeta{
						{Pubkey: payerKey, IsSigner: true, IsWritable: true},
						{Pubkey: programDataKey, IsWritable: true},
						{Pubkey: programKey, IsWritable: true},
						{Pubkey: bufferKey, IsWritable: true},
						{Pubkey: SysvarRentAddr},
						{Pubkey: SysvarClockAddr},
						{Pubkey: addresses.SystemProgramAddr},
						{Pubkey: authority, IsSigner: true},
					}
				}

				txAccounts := NewTransactionAccounts([]accounts.Account{
					{Key: loader, Owner: addresses.NativeLoaderAddr, Executable: true},
					{Key: payerKey, Lamports: 200000, Owner: addresses.SystemProgramAddr},
					programData,
					program,
					buffer,
					{Key: SysvarRentAddr, Lamports: 1},
					{Key: SysvarClockAddr, Lamports: 1},
					{Key: addresses.SystemProgramAddr, Owner: addresses.NativeLoaderAddr, Executable: true},
					{Key: authority, Owner: addresses.SystemProgramAddr},
					{Key: spillKey, Owner: addresses.SystemProgramAddr},
				})
				f := features.NewFeaturesDefault()
				f.EnableFeature(features.EnableSbpfV3DeploymentAndExecution, 0)
				if tc.gateActive {
					f.EnableFeature(features.DisableSbpfV0V1V2Deployment, slot)
				}
				execCtx := ExecutionCtx{
					Accounts:           accounts.NewMemAccounts(),
					ComputeMeter:       cu.NewComputeMeterDefault(),
					Features:           *f,
					SlotCtx:            &SlotCtx{Slot: slot, Features: f},
					TransactionContext: NewTransactionCtx(*txAccounts, 5, 64),
				}
				require.NoError(t, execCtx.Accounts.SetAccount(&SysvarClockAddr, &accounts.Account{Lamports: 1}))
				WriteClockSysvar(&execCtx.Accounts, SysvarClock{Slot: slot})
				require.NoError(t, execCtx.Accounts.SetAccount(&SysvarRentAddr, &accounts.Account{Lamports: 1}))
				WriteRentSysvar(&execCtx.Accounts, SysvarRent{LamportsPerUint8Year: 1, ExemptionThreshold: 1})
				initializeLegacyBankFixture(t, &execCtx)
				err = execCtx.ProcessInstruction(instrData, InstructionAcctsFromAccountMetas(metas, *txAccounts), []uint64{0})
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
					return
				}
				require.NoError(t, err)
				deployed, err := execCtx.TransactionContext.Accounts.GetAccount(programDataIndex)
				require.NoError(t, err)
				state, err := UnmarshalUpgradeableLoaderState(deployed.Data)
				require.NoError(t, err)
				require.Equal(t, uint64(slot), state.ProgramData.Slot)
				start := upgradeableLoaderSizeOfProgramDataMetaData
				require.GreaterOrEqual(t, len(deployed.Data), start+len(tc.elf))
				require.Equal(t, tc.elf, deployed.Data[start:start+len(tc.elf)])
			})
		}
	}
}

func TestSIMD0500AllowsLegacyCoreDeploymentValidation(t *testing.T) {
	f := features.NewFeaturesDefault()
	f.EnableFeature(features.EnableSbpfV3DeploymentAndExecution, 0)
	f.EnableFeature(features.DisableSbpfV0V1V2Deployment, 0)
	legacy := fixtures.Load(t, "sbpf", "noop_aligned.so")
	require.NoError(t, ValidateUpgradeableLoaderProgram(legacy, f))
}
