package sbpf

import (
	"math"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/sbpf/sbpfver"
	"github.com/stretchr/testify/require"
)

// Exercise the handoff from each execution loop to the shared V2 PQR handler.
func TestUrem32Reg(t *testing.T) {
	const v2 = sbpfver.SbpfVersionV2
	oldFast, oldAsm := useFastLoop, useAsmLoop
	defer func() { useFastLoop, useAsmLoop = oldFast, oldAsm }()
	for _, mode := range []struct {
		name      string
		fast, asm bool
	}{
		{"interpreter", false, false},
		{"fast", true, false},
		{"assembly", true, true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			if mode.asm && !asmLoopAvailable() {
				t.Skip("assembly interpreter unavailable")
			}
			useFastLoop, useAsmLoop = mode.fast, mode.asm
			for _, tc := range []struct {
				name           string
				dst, src, want uint64
				err            error
			}{
				{"ordinary", 5, 3, 2, nil},
				{"zero dividend", 0, 3, 0, nil},
				{"zero divisor", 5, 0, 0, ExcDivideByZero},
				{"zero low divisor", 5, 0x1_00000000, 0, ExcDivideByZero},
				{"high dividend", 0x2_00000005, 3, 2, nil},
				{"high divisor", 5, 0x1_00000003, 2, nil},
				{"both high", 0x2_00000005, 0x1_00000003, 2, nil},
				{"unsigned dividend", 0xffffffff, 7, 3, nil},
				{"unsigned divisor", 0xffffffff, 0x80000000, 0x7fffffff, nil},
				{"zero extended result", 0xffffffff_fffffffe, 0xffffffff, 0xfffffffe, nil},
			} {
				t.Run(tc.name, func(t *testing.T) {
					text := diffLoadImm64(0, tc.dst, v2)
					text = append(text, diffLoadImm64(1, tc.src, v2)...)
					text = append(text, slot(OpUrem32Reg, 0, 1, 0, 0), slot(OpExit, 0, 0, 0, 0))
					p := verifiedProgram(t, text, v2, nil)
					meter := cu.NewComputeMeter(100)
					ip := NewInterpreter(p, &VMOpts{ComputeMeter: &meter, Syscalls: noSyscalls})
					defer ip.Finish()
					got, used, err := ip.Run()
					if tc.err != nil {
						require.ErrorIs(t, err, tc.err)
						var exc *Exception
						require.ErrorAs(t, err, &exc)
						require.Equal(t, int64(5), exc.PC)
						require.Equal(t, uint64(95), meter.Remaining())
						return
					}
					require.NoError(t, err)
					require.Equal(t, tc.want, got)
					require.Equal(t, uint64(6), used)
				})
			}
		})
	}
}

// Check the entire register file, including the unmodified destination on error.
// Derive the remainder from the quotient in uint64, independently of the VM's %.
func checkUrem32Reg(t *testing.T, ip *Interpreter, dst, src uint8, x, y uint64) {
	regs := [16]uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}
	regs[dst], regs[src] = x, y
	want := regs
	a, b := x&math.MaxUint32, y&math.MaxUint32
	var wantErr error
	if b == 0 {
		wantErr = ExcDivideByZero
	} else {
		want[dst] = a - (a/b)*b
	}
	pc, err := ip.executeCold(slot(OpUrem32Reg, dst, src, 0, 0), 7, &regs)
	if err != wantErr || pc != 8 || regs != want {
		t.Fatalf("urem32 r%d=%#x r%d=%#x: pc=%d err=%v regs=%#x, want pc=8 err=%v regs=%#x",
			dst, x, src, y, pc, err, regs, wantErr, want)
	}
}

func TestUrem32RegOperands(t *testing.T) {
	var ip Interpreter
	ip.sbpfVersion.Version = sbpfver.SbpfVersionV2
	var values []uint64
	for _, high := range []uint64{0, 1, 0x80000000, 0xffffffff} {
		for _, low := range []uint64{
			0, 1, 2, 3, 5, 7, 0xffff, 0x10000,
			0x7fffffff, 0x80000000, 0x80000001, 0xfffffffe, 0xffffffff,
		} {
			values = append(values, high<<32|low)
		}
	}

	// Verify all register encodings. r10 can be a source only.
	for dst := uint8(0); dst < 16; dst++ {
		for src := uint8(0); src < 16; src++ {
			p := mkProgram([]Slot{slot(OpUrem32Reg, dst, src, 0, 0), slot(OpExit, 0, 0, 0, 0)}, sbpfver.SbpfVersionV2)
			if dst >= 10 || src > 10 {
				require.Error(t, p.Verify(), "dst=r%d src=r%d", dst, src)
				continue
			}
			require.NoError(t, p.Verify(), "dst=r%d src=r%d", dst, src)
			for _, x := range values {
				if dst == src {
					checkUrem32Reg(t, &ip, dst, src, x, x)
					continue
				}
				for _, y := range values {
					checkUrem32Reg(t, &ip, dst, src, x, y)
				}
			}
		}
	}
}

func TestUrem32RegVersionDispatch(t *testing.T) {
	// Opcode 0x6e is reserved before V2 and JSGT32_REG in V3. A taken
	// branch over the final move must succeed even with a zero source.
	text := []Slot{
		slot(OpMov64Imm, 0, 0, 0, 5),
		slot(OpMov64Imm, 1, 0, 0, 0),
		slot(OpUrem32Reg, 0, 1, 1, 0),
		slot(OpMov64Imm, 0, 0, 0, 1),
		slot(OpExit, 0, 0, 0, 0),
	}
	for _, v := range []uint32{sbpfver.SbpfVersionV0, sbpfver.SbpfVersionV1} {
		require.ErrorContains(t, mkProgram(text, v).Verify(), "invalid opcode 0x6e")
	}
	p := verifiedProgram(t, text, sbpfver.SbpfVersionV3, nil)
	meter := cu.NewComputeMeter(100)
	ip := NewInterpreter(p, &VMOpts{ComputeMeter: &meter, Syscalls: noSyscalls})
	defer ip.Finish()
	got, _, err := ip.Run()
	require.NoError(t, err)
	require.Equal(t, uint64(5), got)
}

func FuzzUrem32Reg(f *testing.F) {
	f.Add(uint64(5), uint64(1)<<32)
	f.Add(uint64(0x2_00000005), uint64(0x1_00000003))
	f.Add(uint64(0xfffffffe), uint64(0xffffffff))
	f.Fuzz(func(t *testing.T, x, y uint64) {
		var ip Interpreter
		ip.sbpfVersion.Version = sbpfver.SbpfVersionV2
		checkUrem32Reg(t, &ip, 0, 1, x, y)
	})
}
