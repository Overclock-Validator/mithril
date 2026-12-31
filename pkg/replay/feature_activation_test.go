package replay

import (
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/Overclock-Validator/mithril/fixtures"
	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSIMD0500ActivatesInBoundaryBank(t *testing.T) {
	testFeatureActivatesInBoundaryBank(t, features.DisableSbpfV0V1V2Deployment, "B8JJXCy5amZyWG9r7EnUYLwzXSXTxG7GZ1qZ1qggo83g", 479952000)
}

func TestSIMD0433ActivatesInBoundaryBank(t *testing.T) {
	testFeatureActivatesInBoundaryBank(t, features.LoaderV3SetProgramDataToELFLength, "EhisBfVtGvEA8bVCVN5VMaYEaX6iTfoUrmcDi8LY7Kxy", 480384000)
}

func TestSIMD0391ActivatesWithoutProgramBuffer(t *testing.T) {
	// Agave enables fixed-point math even when the program upgrade fails.
	testFeatureActivatesInBoundaryBank(t, features.UpgradeBpfStakeProgramToV5_1, "s51VGwCAgebo2745DSUris72RavoLkXGUmVJosESCXr", 1234)
}

func testFeatureActivatesInBoundaryBank(t *testing.T, gate features.FeatureGate, featureKey string, slot uint64) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	t.Cleanup(db.CloseDb)
	db.InitCaches()

	// Seed the on-chain address independently of the registered gate.
	address := solana.MustPublicKeyFromBase58(featureKey)
	pending := &accounts.Account{Key: address, Owner: a.FeatureAddr, Lamports: 1, Data: make([]byte, 9)}
	seedDurableAccounts(t, db, []*accounts.Account{pending}, slot-1)
	ctx := &ReplayCtx{}

	inactive, writes, parents := scanAndEnableFeatures(db, ctx, slot-1, false)
	require.False(t, inactive.IsActive(gate))
	require.Empty(t, writes)
	require.Empty(t, parents)

	enabled, writes, parents := scanAndEnableFeatures(db, ctx, slot, true)
	activatedAt, ok := enabled.ActivationSlot(gate)
	require.True(t, ok)
	require.Equal(t, slot, activatedAt)
	require.Len(t, writes, 1)
	require.Len(t, parents, 1)
	require.Equal(t, pending.Data, parents[0].Data)
	require.Equal(t, address, writes[0].Key)
	require.Equal(t, a.FeatureAddr, writes[0].Owner)
	require.Equal(t, pending.Lamports, writes[0].Lamports)
	state, err := features.UnmarshalFeatureAcct(writes[0].Data)
	require.NoError(t, err)
	require.NotNil(t, state.ActivatedAt)
	require.Equal(t, slot, *state.ActivatedAt)

	seedDurableAccounts(t, db, writes, slot)
	resumed, writes, parents := scanAndEnableFeatures(db, ctx, slot+1, false)
	require.True(t, resumed.IsActive(gate))
	require.Empty(t, writes)
	require.Empty(t, parents)
}

// Agave reads a feature account only if the feature program owns it, it holds
// at least nine bytes, and its first byte is 0 or 1. Any other account leaves
// the feature inactive, even at an epoch boundary.
func TestInvalidFeatureAccountStaysInactive(t *testing.T) {
	const slot = uint64(479520000)
	gate := features.DisableSbpfV0V1V2Deployment
	pending := make([]byte, 9)
	for _, test := range []struct {
		name  string
		owner solana.PublicKey
		data  []byte
	}{
		{"no data", a.FeatureAddr, nil},
		{"one byte", a.FeatureAddr, pending[:1]},
		{"one byte short", a.FeatureAddr, pending[:8]},
		{"active but cut short", a.FeatureAddr, []byte{1, 0, 0, 0}},
		{"bad option byte", a.FeatureAddr, []byte{2, 1, 0, 0, 0, 0, 0, 0, 0}},
		{"wrong owner", a.SystemProgramAddr, pending},
	} {
		t.Run(test.name, func(t *testing.T) {
			db := newFeatureTestDb(t)
			seedDurableAccounts(t, db, []*accounts.Account{{Key: gate.Address, Owner: test.owner, Lamports: 1, Data: test.data}}, slot-1)
			enabled, writes, parents := scanAndEnableFeatures(db, &ReplayCtx{}, slot, true)
			require.False(t, enabled.IsActive(gate))
			require.Empty(t, writes)
			require.Empty(t, parents)
		})
	}
}

// Agave writes the activation slot into the account's own data, so an account
// longer than nine bytes keeps its length and its other bytes.
func TestFeatureActivationKeepsAccountLength(t *testing.T) {
	const slot = uint64(0x0102)
	gate := features.DisableSbpfV0V1V2Deployment
	db := newFeatureTestDb(t)
	data := []byte{0, 9, 9, 9, 9, 9, 9, 9, 9, 7, 7}
	seedDurableAccounts(t, db, []*accounts.Account{{Key: gate.Address, Owner: a.FeatureAddr, Lamports: 1, Data: data}}, slot-1)
	enabled, writes, parents := scanAndEnableFeatures(db, &ReplayCtx{}, slot, true)
	require.True(t, enabled.IsActive(gate))
	require.Len(t, writes, 1)
	require.Equal(t, []byte{1, 2, 1, 0, 0, 0, 0, 0, 0, 7, 7}, writes[0].Data)
	require.Equal(t, data, parents[0].Data)
}

func newFeatureTestDb(t *testing.T) *accountsdb.AccountsDb {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
	db, err := accountsdb.OpenDb(dir)
	require.NoError(t, err)
	t.Cleanup(db.CloseDb)
	db.InitCaches()
	return db
}

func TestRentReductionActivatesInBoundaryBank(t *testing.T) {
	const slot = uint64(479520000)
	const capitalization = uint64(1_000_000_000)
	type rentCase struct {
		name         string
		parentRate   uint64
		parentFunds  uint64
		previousGate features.FeatureGate
		pending      []features.FeatureGate
		wantRate     uint64
		wantFunds    uint64
	}
	tests := []rentCase{
		{
			name: "mainnet step three", parentRate: 5080, parentFunds: 1009200,
			previousGate: features.SetLamportsPerByteTo5080,
			pending:      []features.FeatureGate{features.SetLamportsPerByteTo2575},
			wantRate:     2575, wantFunds: 1009200,
		},
		{
			name: "simultaneous steps", parentRate: 6960, parentFunds: 1,
			pending: []features.FeatureGate{
				features.SetLamportsPerByteTo696, features.SetLamportsPerByteTo1322, features.SetLamportsPerByteTo6333,
			},
			wantRate: 696, wantFunds: 918285,
		},
		{
			name: "out of order step", parentRate: 696, parentFunds: 100920,
			previousGate: features.SetLamportsPerByteTo696,
			pending:      []features.FeatureGate{features.SetLamportsPerByteTo1322},
			wantRate:     1322, wantFunds: 191690,
		},
		{
			name: "restore the old rent", parentRate: 2575, parentFunds: 1009200,
			previousGate: features.SetLamportsPerByteTo2575,
			pending:      []features.FeatureGate{features.SetLamportsPerByteTo6960},
			wantRate:     6960, wantFunds: 1009200,
		},
		{
			name: "restore overrides a reduction", parentRate: 5080, parentFunds: 736600,
			previousGate: features.SetLamportsPerByteTo5080,
			pending: []features.FeatureGate{
				features.SetLamportsPerByteTo6960, features.SetLamportsPerByteTo696,
			},
			wantRate: 6960, wantFunds: 1009200,
		},
	}
	// Each gate on its own, with the Rent account funded for the new rate.
	for _, step := range []struct {
		gate features.FeatureGate
		rate uint64
	}{
		{features.SetLamportsPerByteTo6333, 6333},
		{features.SetLamportsPerByteTo5080, 5080},
		{features.SetLamportsPerByteTo2575, 2575},
		{features.SetLamportsPerByteTo1322, 1322},
		{features.SetLamportsPerByteTo696, 696},
		{features.SetLamportsPerByteTo6960, 6960},
	} {
		tests = append(tests, rentCase{
			name: "only " + step.gate.Name, parentRate: 3480, parentFunds: 1,
			pending:  []features.FeatureGate{step.gate},
			wantRate: step.rate, wantFunds: step.rate * (128 + 17),
		})
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			oldRent := sealevel.SysvarCache.Rent
			t.Cleanup(func() { sealevel.SysvarCache.Rent = oldRent })
			dir := t.TempDir()
			require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
			db, err := accountsdb.OpenDb(dir)
			require.NoError(t, err)
			db.InitCaches()
			t.Cleanup(db.CloseDb)

			rent := sealevel.SysvarRent{LamportsPerUint8Year: test.parentRate, ExemptionThreshold: 1, BurnPercent: 50}
			rentAccount := &accounts.Account{Key: sealevel.SysvarRentAddr, Owner: a.SysvarOwnerAddr, Lamports: test.parentFunds, Data: rent.MustMarshal(), RentEpoch: math.MaxUint64}
			initialAccounts := []*accounts.Account{rentAccount}
			for _, gate := range test.pending {
				initialAccounts = append(initialAccounts, &accounts.Account{Key: gate.Address, Owner: a.FeatureAddr, Lamports: 1, Data: make([]byte, 9)})
			}
			if test.previousGate.Address != (solana.PublicKey{}) {
				previousSlot := slot - 432000
				data, err := features.MarshalFeatureAcct(&features.FeatureAcct{ActivatedAt: &previousSlot})
				require.NoError(t, err)
				initialAccounts = append(initialAccounts, &accounts.Account{Key: test.previousGate.Address, Owner: a.FeatureAddr, Lamports: 1, Data: data})
			}
			seedDurableAccounts(t, db, initialAccounts, slot-1)
			parent, err := sealevel.NewBankSysvars(slot-1, rentAccount)
			require.NoError(t, err)
			ctx := &ReplayCtx{}
			require.NoError(t, prepareEpochBoundaryFeatureScan(ctx, capitalization, slot-1, parent, db))

			inactive, writes, parents := scanAndEnableFeatures(db, ctx, slot-1, false)
			require.Empty(t, writes)
			require.Empty(t, parents)
			for _, gate := range test.pending {
				require.False(t, inactive.IsActive(gate))
			}

			enabled, writes, parents := scanAndEnableFeatures(db, ctx, slot, true)
			require.Len(t, writes, len(test.pending)+1)
			require.Len(t, parents, len(test.pending)+1)
			for _, gate := range test.pending {
				activatedAt, ok := enabled.ActivationSlot(gate)
				require.True(t, ok)
				require.Equal(t, slot, activatedAt)
			}
			oldRentIndex := slices.IndexFunc(parents, func(acct *accounts.Account) bool { return acct.Key == sealevel.SysvarRentAddr })
			require.NotEqual(t, -1, oldRentIndex)
			require.Equal(t, rentAccount.Data, parents[oldRentIndex].Data)
			require.Equal(t, test.parentFunds, parents[oldRentIndex].Lamports)
			rentIndex := slices.IndexFunc(writes, func(acct *accounts.Account) bool { return acct.Key == sealevel.SysvarRentAddr })
			require.NotEqual(t, -1, rentIndex)
			rentWrite := writes[rentIndex]
			require.Equal(t, test.wantFunds, rentWrite.Lamports)
			require.Equal(t, rentAccount.Owner, rentWrite.Owner)
			require.Equal(t, rentAccount.RentEpoch, rentWrite.RentEpoch)
			require.Equal(t, capitalization+test.wantFunds-test.parentFunds, ctx.Capitalization)
			rent.LamportsPerUint8Year = test.wantRate
			require.Equal(t, rent.MustMarshal(), rentWrite.Data)
			require.Equal(t, rent, *sealevel.SysvarCache.Rent.Sysvar)
			stored, err := db.GetAccount(slot-1, sealevel.SysvarRentAddr)
			require.NoError(t, err)
			require.Equal(t, rentAccount.Data, stored.Data)

			child, err := parent.Derive(slot, rentWrite)
			require.NoError(t, err)
			childRent, ok := child.Rent()
			require.True(t, ok)
			require.Equal(t, rent, childRent)
			for _, size := range []uint64{0, 200, 4096} {
				require.Equal(t, (size+128)*test.wantRate, childRent.MinimumBalance(size))
			}
			parentRent, ok := parent.Rent()
			require.True(t, ok)
			require.Equal(t, test.parentRate, parentRent.LamportsPerUint8Year)

			seedDurableAccounts(t, db, writes, slot)
			require.NoError(t, prepareEpochBoundaryFeatureScan(ctx, ctx.Capitalization, slot, nil, db))
			_, writes, parents = scanAndEnableFeatures(db, ctx, slot+1, false)
			require.Empty(t, writes)
			require.Empty(t, parents)
			require.Equal(t, rent, *sealevel.SysvarCache.Rent.Sysvar)
		})
	}
}

func testPubkey(seed byte) solana.PublicKey {
	var raw [32]byte
	raw[0] = seed
	return solana.PublicKeyFromBytes(raw[:])
}

func stakeProgramUpgradeFixture(t *testing.T, rentSysvar *sealevel.SysvarRent, upgradeAuthority solana.PublicKey, newElf []byte) (*accounts.Account, *accounts.Account, *accounts.Account) {
	t.Helper()
	programDataAddress, err := deriveUpgradeableLoaderProgramDataAddress(a.StakeProgramAddr)
	require.NoError(t, err)

	targetProgramStateBytes, err := marshalUpgradeableLoaderStateSized(&sealevel.UpgradeableLoaderState{
		Type: sealevel.UpgradeableLoaderStateTypeProgram,
		Program: sealevel.UpgradeableLoaderStateProgram{
			ProgramDataAddress: programDataAddress,
		},
	}, upgradeableLoaderProgramStateSize)
	require.NoError(t, err)

	targetProgram := &accounts.Account{
		Key:        a.StakeProgramAddr,
		Lamports:   rentSysvar.MinimumBalance(upgradeableLoaderProgramStateSize),
		Data:       targetProgramStateBytes,
		Owner:      a.BpfLoaderUpgradeableAddr,
		Executable: true,
		RentEpoch:  math.MaxUint64,
	}

	oldProgramDataStateBytes, err := marshalUpgradeableLoaderStateSized(&sealevel.UpgradeableLoaderState{
		Type: sealevel.UpgradeableLoaderStateTypeProgramData,
		ProgramData: sealevel.UpgradeableLoaderStateProgramData{
			Slot:                    55,
			UpgradeAuthorityAddress: &upgradeAuthority,
		},
	}, upgradeableLoaderProgramDataMetadataSize)
	require.NoError(t, err)

	oldElf := []byte{1, 2, 3, 4}
	targetProgramDataBytes := append(oldProgramDataStateBytes, oldElf...)
	targetProgramData := &accounts.Account{
		Key:       programDataAddress,
		Lamports:  rentSysvar.MinimumBalance(uint64(len(targetProgramDataBytes))),
		Data:      targetProgramDataBytes,
		Owner:     a.BpfLoaderUpgradeableAddr,
		RentEpoch: math.MaxUint64,
	}

	sourceBufferStateBytes, err := marshalUpgradeableLoaderStateSized(&sealevel.UpgradeableLoaderState{
		Type: sealevel.UpgradeableLoaderStateTypeBuffer,
		Buffer: sealevel.UpgradeableLoaderStateBuffer{
			AuthorityAddress: &upgradeAuthority,
		},
	}, upgradeableLoaderBufferMetadataSize)
	require.NoError(t, err)

	sourceBufferData := append(sourceBufferStateBytes, newElf...)
	sourceBuffer := &accounts.Account{
		Key:       stakeProgramV5Buffer,
		Lamports:  rentSysvar.MinimumBalance(uint64(len(sourceBufferData))),
		Data:      sourceBufferData,
		Owner:     a.BpfLoaderUpgradeableAddr,
		RentEpoch: math.MaxUint64,
	}

	return targetProgram, targetProgramData, sourceBuffer
}

func TestBuildCoreBpfProgramUpgrade(t *testing.T) {
	slot := uint64(1234)
	upgradeAuthority := testPubkey(9)
	rentSysvar := &sealevel.SysvarRent{
		LamportsPerUint8Year: 1,
		ExemptionThreshold:   2,
	}
	newElf := fixtures.Load(t, "sbpf", "noop_aligned.so")
	targetProgram, targetProgramData, sourceBuffer := stakeProgramUpgradeFixture(t, rentSysvar, upgradeAuthority, newElf)
	migration, err := buildCoreBpfProgramUpgrade(slot, rentSysvar, targetProgram, targetProgramData, sourceBuffer, "Stake")
	require.NoError(t, err)

	require.Len(t, migration.modifiedAccts, 2)
	upgradedProgramData := migration.modifiedAccts[0]
	assert.Equal(t, targetProgramData.Key, upgradedProgramData.Key)
	assert.Equal(t, a.BpfLoaderUpgradeableAddr, upgradedProgramData.Owner)
	assert.False(t, upgradedProgramData.Executable)
	assert.Equal(t, rentSysvar.MinimumBalance(uint64(upgradeableLoaderProgramDataMetadataSize+len(newElf))), upgradedProgramData.Lamports)

	upgradedProgramDataState, err := sealevel.UnmarshalUpgradeableLoaderState(upgradedProgramData.Data)
	require.NoError(t, err)
	assert.Equal(t, uint32(sealevel.UpgradeableLoaderStateTypeProgramData), upgradedProgramDataState.Type)
	assert.Equal(t, slot, upgradedProgramDataState.ProgramData.Slot)
	require.NotNil(t, upgradedProgramDataState.ProgramData.UpgradeAuthorityAddress)
	assert.Equal(t, upgradeAuthority, *upgradedProgramDataState.ProgramData.UpgradeAuthorityAddress)
	assert.Equal(t, newElf, upgradedProgramData.Data[upgradeableLoaderProgramDataMetadataSize:])

	clearedBuffer := migration.modifiedAccts[1]
	assert.Equal(t, solana.PublicKeyFromBytes(stakeProgramV5Buffer[:]), clearedBuffer.Key)
	assert.Zero(t, clearedBuffer.Lamports)
	assert.Empty(t, clearedBuffer.Data)
	assert.False(t, clearedBuffer.Executable)

	require.Len(t, migration.parentAccts, 2)
	assert.Equal(t, targetProgramData.Data, migration.parentAccts[0].Data)
	assert.Equal(t, sourceBuffer.Data, migration.parentAccts[1].Data)
	assert.Equal(t, targetProgramData.Lamports+sourceBuffer.Lamports, migration.lamportsToBurn)
	assert.Equal(t, upgradedProgramData.Lamports, migration.lamportsToFund)
}

func TestStakeProgramFeatureActivation(t *testing.T) {
	const slot, capitalization = uint64(1234), uint64(1_000_000_000)
	oldRent := sealevel.SysvarCache.Rent
	t.Cleanup(func() { sealevel.SysvarCache.Rent = oldRent })
	rent := sealevel.NewDefaultRentSysvar()
	// Seed the on-chain features and buffers independently of the gate registry.
	type upgrade struct {
		gate            features.FeatureGate
		feature, buffer solana.PublicKey
		elf             []byte
	}
	v5 := upgrade{
		gate:    features.UpgradeBpfStakeProgramToV5,
		feature: solana.MustPublicKeyFromBase58("STk5Xj8hdAx3sTzmtJ3QysKkq6X2A3yj73JtxttiRyk"),
		buffer:  solana.MustPublicKeyFromBase58("4EBQBjw1kqF1dqUBb6fc5Ji4tCEQgNf9ESGGX3smwXwh"),
		elf:     fixtures.Load(t, "sbpf", "noop_aligned.so"),
	}
	v51 := upgrade{
		gate:    features.UpgradeBpfStakeProgramToV5_1,
		feature: solana.MustPublicKeyFromBase58("s51VGwCAgebo2745DSUris72RavoLkXGUmVJosESCXr"),
		buffer:  solana.MustPublicKeyFromBase58("p51x11QCYMHwuVS1MBcLHKb3MezWyqGS5BEB41CA1dk"),
		elf:     fixtures.Load(t, "sbpf", "rodata.so"),
	}
	for _, tc := range []struct {
		name    string
		pending []upgrade
	}{
		{"v5", []upgrade{v5}},
		{"v5.1 after v5", []upgrade{v51}},
		{"both at one boundary", []upgrade{v5, v51}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.MkdirAll(filepath.Join(dir, "accounts"), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "largest_file_id"), make([]byte, 8), 0o644))
			db, err := accountsdb.OpenDb(dir)
			require.NoError(t, err)
			t.Cleanup(db.CloseDb)
			db.InitCaches()
			program, oldData, _ := stakeProgramUpgradeFixture(t, &rent, testPubkey(9), nil)
			inputs := []*accounts.Account{program, oldData,
				{Key: sealevel.SysvarRentAddr, Lamports: 1, Data: rent.MustMarshal()}}
			if tc.pending[0].gate == v51.gate {
				previous := slot - 100
				data, err := features.MarshalFeatureAcct(&features.FeatureAcct{ActivatedAt: &previous})
				require.NoError(t, err)
				inputs = append(inputs, &accounts.Account{Key: v5.feature, Owner: a.FeatureAddr, Lamports: 1, Data: data})
			}
			burn := oldData.Lamports
			for _, step := range tc.pending {
				_, _, buffer := stakeProgramUpgradeFixture(t, &rent, testPubkey(9), step.elf)
				buffer.Key = step.buffer
				inputs = append(inputs, buffer, &accounts.Account{Key: step.feature, Owner: a.FeatureAddr, Lamports: 1, Data: make([]byte, 9)})
				burn += buffer.Lamports
			}
			seedDurableAccounts(t, db, inputs, slot-1)
			ctx := &ReplayCtx{Capitalization: capitalization}
			before, writes, parents := scanAndEnableFeatures(db, ctx, slot-1, false)
			require.Empty(t, writes)
			require.Empty(t, parents)
			require.Equal(t, tc.pending[0].gate == v51.gate, before.IsActive(v5.gate))
			require.False(t, before.IsActive(v51.gate))

			require.NoError(t, prepareEpochBoundaryFeatureScan(ctx, capitalization, slot-1, nil, db))
			db.AddProgramToCache(oldData.Key, &accountsdb.ProgramCacheEntry{})
			active, writes, parents := scanAndEnableFeatures(db, ctx, slot, true)
			require.False(t, db.ProgramCached(oldData.Key))
			require.Len(t, writes, 2*len(tc.pending)+1)
			require.Len(t, parents, len(writes))
			byKey := make(map[solana.PublicKey]*accounts.Account)
			for i, acct := range writes {
				require.Equal(t, acct.Key, parents[i].Key)
				require.NotContains(t, byKey, acct.Key)
				byKey[acct.Key] = acct
				if acct.Key == oldData.Key {
					require.Equal(t, oldData.Data, parents[i].Data)
				}
			}
			for _, step := range tc.pending {
				activation, ok := active.ActivationSlot(step.gate)
				require.True(t, ok)
				require.Equal(t, slot, activation)
				require.Contains(t, byKey, step.buffer)
				require.Zero(t, byKey[step.buffer].Lamports)
				require.Empty(t, byKey[step.buffer].Data)
			}
			final := tc.pending[len(tc.pending)-1]
			require.Contains(t, byKey, oldData.Key)
			require.Equal(t, final.elf, byKey[oldData.Key].Data[upgradeableLoaderProgramDataMetadataSize:])
			wantCap := capitalization - burn + rent.MinimumBalance(uint64(upgradeableLoaderProgramDataMetadataSize+len(final.elf)))
			require.Equal(t, wantCap, ctx.Capitalization)

			seedDurableAccounts(t, db, writes, slot)
			for _, boundary := range []bool{false, true} {
				resumed, writes, parents := scanAndEnableFeatures(db, ctx, slot+1, boundary)
				require.True(t, active.Equal(resumed))
				require.Empty(t, writes)
				require.Empty(t, parents)
				require.Equal(t, wantCap, ctx.Capitalization)
			}
		})
	}
}

func TestBuildCoreBpfProgramUpgrade_UpgradeAuthorityMismatch(t *testing.T) {
	slot := uint64(1234)
	rentSysvar := &sealevel.SysvarRent{
		LamportsPerUint8Year: 1,
		ExemptionThreshold:   2,
	}

	programDataAddress, err := deriveUpgradeableLoaderProgramDataAddress(a.StakeProgramAddr)
	require.NoError(t, err)

	targetProgramStateBytes, err := marshalUpgradeableLoaderStateSized(&sealevel.UpgradeableLoaderState{
		Type: sealevel.UpgradeableLoaderStateTypeProgram,
		Program: sealevel.UpgradeableLoaderStateProgram{
			ProgramDataAddress: programDataAddress,
		},
	}, upgradeableLoaderProgramStateSize)
	require.NoError(t, err)

	targetProgram := &accounts.Account{
		Key:        a.StakeProgramAddr,
		Lamports:   rentSysvar.MinimumBalance(upgradeableLoaderProgramStateSize),
		Data:       targetProgramStateBytes,
		Owner:      a.BpfLoaderUpgradeableAddr,
		Executable: true,
		RentEpoch:  math.MaxUint64,
	}

	targetAuthority := testPubkey(1)
	targetProgramDataStateBytes, err := marshalUpgradeableLoaderStateSized(&sealevel.UpgradeableLoaderState{
		Type: sealevel.UpgradeableLoaderStateTypeProgramData,
		ProgramData: sealevel.UpgradeableLoaderStateProgramData{
			Slot:                    55,
			UpgradeAuthorityAddress: &targetAuthority,
		},
	}, upgradeableLoaderProgramDataMetadataSize)
	require.NoError(t, err)

	targetProgramData := &accounts.Account{
		Key:       programDataAddress,
		Lamports:  rentSysvar.MinimumBalance(uint64(len(targetProgramDataStateBytes))),
		Data:      targetProgramDataStateBytes,
		Owner:     a.BpfLoaderUpgradeableAddr,
		RentEpoch: math.MaxUint64,
	}

	bufferAuthority := testPubkey(2)
	sourceBufferStateBytes, err := marshalUpgradeableLoaderStateSized(&sealevel.UpgradeableLoaderState{
		Type: sealevel.UpgradeableLoaderStateTypeBuffer,
		Buffer: sealevel.UpgradeableLoaderStateBuffer{
			AuthorityAddress: &bufferAuthority,
		},
	}, upgradeableLoaderBufferMetadataSize)
	require.NoError(t, err)

	sourceBuffer := &accounts.Account{
		Key:       stakeProgramV5Buffer,
		Lamports:  rentSysvar.MinimumBalance(uint64(len(sourceBufferStateBytes))),
		Data:      sourceBufferStateBytes,
		Owner:     a.BpfLoaderUpgradeableAddr,
		RentEpoch: math.MaxUint64,
	}

	_, err = buildCoreBpfProgramUpgrade(slot, rentSysvar, targetProgram, targetProgramData, sourceBuffer, "Stake")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "upgrade authority mismatch")
}
