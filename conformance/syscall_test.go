package conformance

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/sbpf"
	"github.com/Overclock-Validator/mithril/pkg/sbpf/sbpfver"
	sealevelPkg "github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/cespare/xxhash/v2"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Error numbers in Firedancer's syscall fixtures: one plus the position of the
// error in the Rust enum its kind names.
const (
	fixtureEbpfAccessViolation      = 12
	fixtureEbpfStackAccessViolation = 13

	fixtureSyscallInvalidString                      = 1
	fixtureSyscallAbort                              = 2
	fixtureSyscallPanic                              = 3
	fixtureSyscallBadSeeds                           = 6
	fixtureSyscallProgramNotSupported                = 7
	fixtureSyscallUnalignedPointer                   = 8
	fixtureSyscallTooManySigners                     = 9
	fixtureSyscallInstructionTooLarge                = 10
	fixtureSyscallTooManyAccounts                    = 11
	fixtureSyscallCopyOverlapping                    = 12
	fixtureSyscallReturnDataTooLarge                 = 13
	fixtureSyscallTooManySlices                      = 14
	fixtureSyscallInvalidLength                      = 15
	fixtureSyscallMaxInstructionDataLenExceeded      = 16
	fixtureSyscallMaxInstructionAccountsExceeded     = 17
	fixtureSyscallMaxInstructionAccountInfosExceeded = 18
	fixtureSyscallInvalidAttribute                   = 19
	fixtureSyscallInvalidPointer                     = 20
	// Agave's harness has no number for a Poseidon error.
	fixtureSyscallPoseidon = -1
)

// Protosol v14 replaced the memory in the effects with XXH64 hashes and moved
// the account data. The bindings in vm.pb.go and context.pb.go are older and
// must stay so for the pinned corpus, so these fields are read as unknown ones.
const (
	fixtureAccountDataField  = 9
	fixtureHeapHashField     = 13
	fixtureStackHashField    = 14
	fixtureRodataHashField   = 15
	fixtureContentHashField  = 4
	fixtureStackFrames       = sbpf.StackMax / sbpf.StackFrameSize
	fixtureMaxListedFailures = 20
)

// syscallFixtures returns the paths of the syscall fixtures by folder. Folders
// are named after the syscall and may be nested, as in bls/group_op.
// MITHRIL_SYSCALL_VECTORS names another checkout of the vectors.
func syscallFixtures(t *testing.T) map[string][]string {
	root := os.Getenv("MITHRIL_SYSCALL_VECTORS")
	if root == "" {
		root = "test-vectors"
	}
	folders := make(map[string][]string)
	for _, layout := range []string{"syscall/fixtures", "stable/syscall/fixtures"} {
		base := filepath.Join(root, layout)
		if _, err := os.Stat(base); err != nil {
			continue
		}
		require.NoError(t, filepath.WalkDir(base, func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || filepath.Ext(path) != ".fix" {
				return err
			}
			folder, err := filepath.Rel(base, filepath.Dir(path))
			folder = filepath.ToSlash(folder)
			folders[folder] = append(folders[folder], path)
			return err
		}))
	}
	return folders
}

// TestConformance_Syscall runs Firedancer's syscall fixtures: each sets up the
// memory, registers, accounts, sysvars and features, calls one syscall, and
// gives the error or r0, the compute units left and the memory afterwards.
func TestConformance_Syscall(t *testing.T) {
	folders := syscallFixtures(t)
	if len(folders) == 0 {
		t.Skip("test-vectors not available")
	}
	total := 0
	for _, folder := range slices.Sorted(maps.Keys(folders)) {
		total += len(folders[folder])
		t.Run(folder, func(t *testing.T) { runSyscallFixtures(t, folders[folder]) })
	}
	t.Logf("%d fixtures in %d folders", total, len(folders))
}

func runSyscallFixtures(t *testing.T, paths []string) {
	if filter := os.Getenv("MITHRIL_CONFORMANCE_FIXTURE"); filter != "" {
		paths = slices.DeleteFunc(paths, func(path string) bool { return !strings.Contains(path, filter) })
	}

	mismatches := make([]string, len(paths))
	var workers sync.WaitGroup
	next := make(chan int)
	for range min(runtime.GOMAXPROCS(0), 8) {
		workers.Go(func() {
			for i := range next {
				mismatches[i] = runSyscallFixture(paths[i])
			}
		})
	}
	for i := range paths {
		next <- i
	}
	close(next)
	workers.Wait()

	failed := 0
	for i, mismatch := range mismatches {
		if mismatch == "" {
			continue
		}
		failed++
		if failed <= fixtureMaxListedFailures || os.Getenv("MITHRIL_CONFORMANCE_VERBOSE") != "" {
			t.Errorf("%s: %s", filepath.Base(paths[i]), mismatch)
		}
	}
	t.Logf("%d of %d passed", len(paths)-failed, len(paths))
}

// runSyscallFixture returns how the result differs from the fixture, or "".
func runSyscallFixture(path string) (mismatch string) {
	defer func() {
		if r := recover(); r != nil {
			mismatch = fmt.Sprintf("panic: %v\n%s", r, debug.Stack())
		}
	}()

	data, err := os.ReadFile(path)
	if err != nil {
		return err.Error()
	}
	fixture := new(SyscallFixture)
	if err := proto.Unmarshal(data, fixture); err != nil {
		return err.Error()
	}
	in, want := fixture.GetInput(), fixture.GetOutput()
	regs, call := in.GetVmCtx(), in.GetSyscallInvocation()
	name := string(call.GetFunctionName())

	_, hashed := unknownFixed64(want.ProtoReflect().GetUnknown(), fixtureStackHashField)
	execCtx, err := newSyscallExecCtx(in, !hashed)
	if err != nil {
		return "setup: " + err.Error()
	}

	// Older harnesses always used sBPF v0, whatever the fixture says.
	program := &sbpf.Program{RO: bytes.Clone(regs.GetRodata())}
	if hashed {
		program.SbpfVersion = sbpfver.SbpfVersion{Version: regs.GetSbpfVersion()}
	}
	vm, input, regions, err := sealevelPkg.NewSyscallVM(execCtx, program, int(regs.GetHeapMax()))
	if err != nil {
		return "setup: " + err.Error()
	}
	defer vm.Finish()

	heap, err := vm.Translate(sbpf.VaddrHeap, regs.GetHeapMax(), true)
	if err != nil {
		return "setup: " + err.Error()
	}
	copy(heap, call.GetHeapPrefix())
	stack, err := syscallFixtureStack(vm)
	if err != nil {
		return "setup: " + err.Error()
	}
	prefix := call.GetStackPrefix()
	for _, frame := range stack {
		prefix = prefix[copy(frame, prefix):]
	}

	syscall, ok := sealevelPkg.Syscalls(&execCtx.Features, false, sbpf.SymbolHash(name))
	if !ok {
		return "syscall " + name + " is not registered"
	}
	r0, callErr := syscall.Invoke(vm, regs.GetR1(), regs.GetR2(), regs.GetR3(), regs.GetR4(), regs.GetR5())
	cuAvail := execCtx.ComputeMeter.Remaining()
	if popErr := execCtx.Pop(); callErr == nil {
		callErr = popErr
	}

	var diffs []string
	if diff := diffSyscallError(want, callErr); diff != "" {
		diffs = append(diffs, diff)
	} else if callErr == nil && r0 != want.GetR0() {
		diffs = append(diffs, fmt.Sprintf("r0 %d, want %d", r0, want.GetR0()))
	}
	if cuAvail != want.GetCuAvail() {
		diffs = append(diffs, fmt.Sprintf("compute units left %d, want %d", cuAvail, want.GetCuAvail()))
	}
	unknown := want.ProtoReflect().GetUnknown()
	if !memoryMatches(heap, want.GetHeap(), unknown, fixtureHeapHashField) {
		diffs = append(diffs, "heap differs"+firstDifference(heap, want.GetHeap()))
	}
	if stackMem := bytes.Join(stack, nil); !memoryMatches(stackMem, want.GetStack(), unknown, fixtureStackHashField) {
		diffs = append(diffs, "stack differs"+firstDifference(stackMem, want.GetStack()))
	}
	if !memoryMatches(program.RO, want.GetRodata(), unknown, fixtureRodataHashField) {
		diffs = append(diffs, "rodata differs")
	}
	if diff := diffInputRegions(want.GetInputDataRegions(), input, regions, callErr != nil); diff != "" {
		diffs = append(diffs, diff)
	}
	if len(diffs) == 0 {
		return ""
	}
	return name + ": " + strings.Join(diffs, "; ")
}

// newSyscallExecCtx returns a context in which the fixture's instruction has
// just been entered.
func newSyscallExecCtx(in *SyscallContext, olderHarness bool) (*sealevelPkg.ExecutionCtx, error) {
	instr := in.GetInstrCtx()
	programID := solana.PublicKeyFromBytes(instr.GetProgramId())
	accts := make([]accounts.Account, 0, len(instr.GetAccounts()))
	for _, state := range instr.GetAccounts() {
		acct := fixtureAcctStateToAccount(state)
		if data, ok := unknownBytes(state.ProtoReflect().GetUnknown(), fixtureAccountDataField); ok {
			acct.Data = data
		}
		accts = append(accts, acct)
	}

	// Agave's harness skips a sysvar account that does not decode.
	if olderHarness {
		// It also stored the index of the running instruction, always the
		// first, at the end of the instructions sysvar.
		for i := range accts {
			if data := accts[i].Data; accts[i].Key == sealevelPkg.SysvarInstructionsAddr && len(data) >= 2 {
				clear(data[len(data)-2:])
			}
		}
	}

	var sysvars *sealevelPkg.BankSysvars
	for i := range accts {
		if !sealevelPkg.IsBankSysvarAccount(accts[i].Key) {
			continue
		}
		if next, err := sysvars.Derive(0, &accts[i]); err == nil {
			sysvars = next
		}
	}
	clock, _ := sysvars.Clock()
	sysvars, err := sysvars.Derive(clock.Slot)
	if err != nil {
		return nil, err
	}

	// The transaction has only the accounts its one instruction names. The
	// others stay reachable as accounts of the bank.
	named := make([]bool, len(accts))
	for _, acct := range instr.GetInstrAccounts() {
		named[acct.GetIndex()] = true
	}
	var txAccts []accounts.Account
	for i := range accts {
		if named[i] || accts[i].Key == programID {
			txAccts = append(txAccts, *accts[i].Clone())
		}
	}
	transactionAccts := sealevelPkg.NewTransactionAccounts(txAccts)
	txCtx := sealevelPkg.NewTransactionCtx(*transactionAccts, 5, 64)
	txCtx.ComputeBudgetLimits = &sealevelPkg.ComputeBudgetLimits{
		UpdatedHeapBytes:   sealevelPkg.MinHeapFrameBytes,
		ComputeUnitLimit:   sealevelPkg.MaxComputeUnitLimit,
		LoadedAccountBytes: sealevelPkg.MaxLoadedAccountsDataSizeBytes,
	}
	txCtx.Rent, _ = sysvars.Rent()
	txCtx.AllInstructions = []sealevelPkg.Instruction{{Data: instr.GetData(), ProgramId: programID}}

	execCtx := &sealevelPkg.ExecutionCtx{
		Log:                &sealevelPkg.LogRecorder{},
		Accounts:           accounts.NewMemAccounts(),
		TransactionContext: txCtx,
		Features:           *parsePBFeatures(instr.GetFeatures()),
		ComputeMeter:       cu.NewComputeMeter(instr.GetCuAvail()),
	}
	slotAccts := accounts.NewMemAccounts()
	for i := range accts {
		key := [32]byte(accts[i].Key)
		if err := slotAccts.SetAccount(&key, accts[i].Clone()); err != nil {
			return nil, err
		}
	}
	accountsDb := &accountsdb.AccountsDb{}
	if strings.HasPrefix(string(in.GetSyscallInvocation().GetFunctionName()), "sol_invoke_signed") {
		accountsDb.InitCaches()
	}
	execCtx.SlotCtx = &sealevelPkg.SlotCtx{
		Accounts:      slotAccts,
		ParentAccts:   accounts.NewMemAccounts(),
		AccountsDb:    accountsDb,
		Slot:          clock.Slot,
		Epoch:         clock.Epoch,
		AcctMapsMu:    &sync.Mutex{},
		ModifiedAccts: make(map[solana.PublicKey]bool),
		WritableAccts: make(map[solana.PublicKey]bool),
		Features:      &execCtx.Features,
	}
	if err := execCtx.SlotCtx.PublishBankSysvars(sysvars); err != nil {
		return nil, err
	}

	if ret := in.GetVmCtx().GetReturnData(); ret != nil {
		txCtx.SetReturnData(solana.PublicKeyFromBytes(ret.GetProgramId()), ret.GetData())
	}

	programIndex, err := txCtx.IndexOfAccount(programID)
	if err != nil {
		return nil, err
	}
	instrCtx, err := txCtx.NextInstructionCtx()
	if err != nil {
		return nil, err
	}
	metas := syscallAccountMetas(instr, accts, programID)
	instrAccts := sealevelPkg.InstructionAcctsFromAccountMetas(metas, *transactionAccts)
	instrCtx.Configure([]uint64{programIndex}, instrAccts, instr.GetData())
	return execCtx, execCtx.Push()
}

// syscallAccountMetas gives the instruction's accounts the flags they get in a
// transaction message, as Agave's harness does: an account listed twice has the
// flags of both, and the program is read-only unless the upgradeable loader is
// also there.
func syscallAccountMetas(instr *InstrContext, accts []accounts.Account, programID solana.PublicKey) []sealevelPkg.AccountMeta {
	signer, writable := make([]bool, len(accts)), make([]bool, len(accts))
	upgradeableLoader := programID == addresses.BpfLoaderUpgradeableAddr
	for _, acct := range instr.GetInstrAccounts() {
		signer[acct.GetIndex()] = signer[acct.GetIndex()] || acct.GetIsSigner()
		writable[acct.GetIndex()] = writable[acct.GetIndex()] || acct.GetIsWritable()
		upgradeableLoader = upgradeableLoader || accts[acct.GetIndex()].Key == addresses.BpfLoaderUpgradeableAddr
	}
	metas := make([]sealevelPkg.AccountMeta, 0, len(instr.GetInstrAccounts()))
	for _, acct := range instr.GetInstrAccounts() {
		key := accts[acct.GetIndex()].Key
		metas = append(metas, sealevelPkg.AccountMeta{
			Pubkey:     key,
			IsSigner:   signer[acct.GetIndex()],
			IsWritable: writable[acct.GetIndex()] && (key != programID || upgradeableLoader),
		})
	}
	return metas
}

// syscallFixtureStack returns the stack's memory: one piece, or one piece per
// frame where sBPF v0 leaves a gap in the address space after each frame.
func syscallFixtureStack(vm sbpf.VM) ([][]byte, error) {
	if whole, err := vm.Translate(sbpf.VaddrStack, sbpf.StackMax, true); err == nil {
		return [][]byte{whole}, nil
	}
	frames := make([][]byte, fixtureStackFrames)
	for i := range frames {
		frame, err := vm.Translate(sbpf.VaddrStack+uint64(i)*2*sbpf.StackFrameSize, sbpf.StackFrameSize, true)
		if err != nil {
			return nil, err
		}
		frames[i] = frame
	}
	return frames, nil
}

func diffSyscallError(want *SyscallEffects, err error) string {
	kind, code := syscallFixtureError(err)
	if kind == want.GetErrorKind() && code == want.GetError() {
		return ""
	}
	return fmt.Sprintf("error %v %d (%v), want %v %d", kind, code, err, want.GetErrorKind(), want.GetError())
}

// syscallFixtureError gives err the kind and number Agave's harness would. An
// error with no Agave counterpart gets the kind UNSPECIFIED and the number -1.
func syscallFixtureError(err error) (ErrKind, int64) {
	if err == nil {
		return ErrKind_UNSPECIFIED, 0
	}
	var badAccess sbpf.ExcBadAccess
	if errors.As(err, &badAccess) {
		// Agave names a stack frame in the error for an address in the stack or
		// one frame next to it, unless the frames can grow (sBPF v1 and v2).
		frame := (int64(badAccess.Addr) - int64(sbpf.VaddrStack)) / sbpf.StackFrameSize
		if frame >= -1 && frame < fixtureStackFrames+1 {
			return ErrKind_EBPF, fixtureEbpfStackAccessViolation
		}
		return ErrKind_EBPF, fixtureEbpfAccessViolation
	}
	for _, known := range []struct {
		err  error
		code int64
	}{
		{sealevelPkg.SyscallErrInvalidString, fixtureSyscallInvalidString},
		{sealevelPkg.PubkeyErrIllegalOwner, fixtureSyscallBadSeeds},
		{sealevelPkg.PubkeyErrInvalidSeeds, fixtureSyscallBadSeeds},
		{sealevelPkg.PubkeyErrMaxSeedLengthExceeded, fixtureSyscallBadSeeds},
		{sealevelPkg.SyscallErrMaxSeedLengthExceeded, fixtureSyscallBadSeeds},
		{sealevelPkg.SyscallErrUnalignedPointer, fixtureSyscallUnalignedPointer},
		{sealevelPkg.SyscallErrProgramNotSupported, fixtureSyscallProgramNotSupported},
		{sealevelPkg.SyscallErrTooManySigners, fixtureSyscallTooManySigners},
		{sealevelPkg.SyscallErrInstructionTooLarge, fixtureSyscallInstructionTooLarge},
		{sealevelPkg.SyscallErrTooManyAccounts, fixtureSyscallTooManyAccounts},
		{sealevelPkg.SyscallErrCopyOverlapping, fixtureSyscallCopyOverlapping},
		{sealevelPkg.SyscallErrReturnDataTooLarge, fixtureSyscallReturnDataTooLarge},
		{sealevelPkg.SyscallErrTooManySlices, fixtureSyscallTooManySlices},
		{sealevelPkg.SyscallErrInvalidLength, fixtureSyscallInvalidLength},
		{sealevelPkg.SyscallErrMaxInstructionDataLenExceeded, fixtureSyscallMaxInstructionDataLenExceeded},
		{sealevelPkg.SyscallErrMaxInstructionAccountsExceeded, fixtureSyscallMaxInstructionAccountsExceeded},
		{sealevelPkg.SyscallErrMaxInstructionAccountInfosExceeded, fixtureSyscallMaxInstructionAccountInfosExceeded},
		{sealevelPkg.SyscallErrInvalidPointer, fixtureSyscallInvalidPointer},
	} {
		if errors.Is(err, known.err) {
			return ErrKind_SYSCALL, known.code
		}
	}
	switch text := err.Error(); {
	case text == "SBF program panicked":
		return ErrKind_SYSCALL, fixtureSyscallAbort
	case strings.HasPrefix(text, "SBF program Panicked in "):
		return ErrKind_SYSCALL, fixtureSyscallPanic
	case text == "SyscallError::InvalidLength":
		return ErrKind_SYSCALL, fixtureSyscallInvalidLength
	case text == "SyscallError::InvalidAttribute":
		return ErrKind_SYSCALL, fixtureSyscallInvalidAttribute
	case strings.HasPrefix(text, "PoseidonSyscallError::"):
		return ErrKind_SYSCALL, fixtureSyscallPoseidon
	}
	// TranslateErrToErrCode has no "unknown" result, and 0 is GenericError.
	if sealevelPkg.IsCustomErr(err) || errors.Is(err, sealevelPkg.InstrErrGenericError) || sealevelPkg.TranslateErrToErrCode(err) > 0 {
		return ErrKind_INSTRUCTION, int64(instrResultFromErr(err))
	}
	return ErrKind_UNSPECIFIED, -1
}

func memoryMatches(got, want, unknown []byte, hashField protowire.Number) bool {
	if _, hashed := unknownFixed64(unknown, fixtureStackHashField); hashed {
		wantHash, _ := unknownFixed64(unknown, hashField)
		return hashOrZero(got) == wantHash
	}
	return bytes.Equal(got, want)
}

func firstDifference(got, want []byte) string {
	for i := range min(len(got), len(want)) {
		if got[i] != want[i] {
			end := min(i+32, len(got), len(want))
			return fmt.Sprintf(" at %d: %x, want %x", i, got[i:end], want[i:end])
		}
	}
	return ""
}

func hashOrZero(data []byte) uint64 {
	if len(data) == 0 {
		return 0
	}
	return xxhash.Sum64(data)
}

func diffInputRegions(want []*InputDataRegion, input []byte, regions []sbpf.InputRegion, failed bool) string {
	if len(want) == 0 {
		return ""
	}
	if len(regions) == 0 {
		regions = []sbpf.InputRegion{{RegionSize: uint64(len(input)), Writable: true}}
	}
	if len(regions) != len(want) {
		return fmt.Sprintf("%d input regions, want %d", len(regions), len(want))
	}
	for i, region := range regions {
		data := region.Data
		if data == nil {
			data = input[region.HostOffset:]
		}
		data = data[:region.RegionSize]
		if region.Offset != want[i].GetOffset() || region.Writable != want[i].GetIsWritable() {
			return fmt.Sprintf("input region %d at %d writable %t, want at %d writable %t", i, region.Offset, region.Writable, want[i].GetOffset(), want[i].GetIsWritable())
		}
		if hash, hashed := unknownFixed64(want[i].ProtoReflect().GetUnknown(), fixtureContentHashField); hashed || len(want[i].GetContent()) == 0 {
			if hashOrZero(data) != hash {
				return fmt.Sprintf("input region %d differs (%d bytes)", i, len(data))
			}
		} else if !bytes.Equal(data, want[i].GetContent()) {
			return fmt.Sprintf("input region %d differs (%d bytes, want %d)%s", i, len(data), len(want[i].GetContent()), firstDifference(data, want[i].GetContent()))
		}
	}
	return ""
}

func unknownFixed64(unknown []byte, want protowire.Number) (uint64, bool) {
	for len(unknown) > 0 {
		num, _, n := protowire.ConsumeField(unknown)
		if n < 0 {
			return 0, false
		}
		if num == want {
			_, _, tagLen := protowire.ConsumeTag(unknown)
			value, valueLen := protowire.ConsumeFixed64(unknown[tagLen:])
			return value, valueLen > 0
		}
		unknown = unknown[n:]
	}
	return 0, false
}

func unknownBytes(unknown []byte, want protowire.Number) ([]byte, bool) {
	return consumeBytesField(unknown, want)
}
