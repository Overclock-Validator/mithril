//go:build amd64 && !purego

package sbpf

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/cu"
)

// TestAsmTextMatchesRunFast exercises the pre-decoded Program.asmText path
// (r10 stack ops including bounds edges, direct internal calls, lddw,
// fall-through conditional branch pairs, and fused 2-op superinstructions)
// against the Go runFast reference across budget boundaries.
func TestAsmTextMatchesRunFast(t *testing.T) {
	text := []Slot{
		slot(OpMov64Imm, 1, 0, 0, 42),     // pc 0: Mov64Imm -> CallDirectFixed (pc 8)
		slot(OpCall, 0, 0, 0, 0x11111111), // pc 1: internal call to pc 8
		slot(OpMov64Reg, 2, 0, 0, 0),      // pc 2: Mov64Reg -> Add64Imm
		slot(OpAdd64Imm, 2, 0, 0, 7),      // pc 3: Add64Imm -> Mov64Reg
		slot(OpMov64Reg, 0, 2, 0, 0),      // pc 4: Mov64Reg
		slot(OpJeqImm, 0, 0, 1, 999),      // pc 5: NOT taken -> falls into pc 6
		slot(OpAdd64Imm, 0, 0, 0, 100),    // pc 6
		slot(OpExit, 0, 0, 0, 0),          // pc 7: entry exit
		// callee at pc 8:
		slot(OpStxdw, 10, 1, -8, 0),       // pc 8: StxdwStack -> LdxdwStack
		slot(OpLdxdw, 3, 10, -8, 0),       // pc 9: LdxdwStack -> StdwStack
		slot(OpStdw, 10, 0, -16, 12345),   // pc 10: StdwStack
		slot(OpLdxw, 4, 10, -16, 0),       // pc 11: LdxwStack -> Lsh64Imm
		slot(OpLsh64Imm, 4, 0, 0, 1),      // pc 12
		slot(OpStxw, 10, 4, -20, 0),       // pc 13: StxwStack
		slot(OpStxb, 10, 1, -24, 0),       // pc 14: StxbStack
		slot(OpLdxb, 5, 10, -24, 0),       // pc 15: LdxbStack
		slot(OpLddw, 6, 0, 0, 0x22222222), // pc 16: Lddw low
		slot(0, 0, 0, 0, 0x00000001),      // pc 17: Lddw high
		slot(OpJneImm, 3, 0, 2, 999999),   // pc 18: TAKEN -> pc 21
		slot(OpMov64Imm, 3, 0, 0, 0),      // pc 19: skipped
		slot(OpMov64Reg, 0, 3, 0, 0),      // pc 20: skipped
		slot(OpAdd64Reg, 3, 5, 0, 0),      // pc 21: 42 + 42 = 84
		slot(OpAdd64Reg, 3, 4, 0, 0),      // pc 22: 84 + 24690 = 24774
		slot(OpMov64Reg, 0, 3, 0, 0),      // pc 23: Mov64Reg -> Exit
		slot(OpExit, 0, 0, 0, 0),          // pc 24: inner return
	}

	for _, ver := range []uint32{0, 1, 2} {
		for _, budget := range []uint64{1, 2, 3, 5, 10, 15, 25, 100} {
			runMode := func(asmOn bool) (uint64, uint64, error) {
				prev := useAsmLoop
				useAsmLoop = asmOn
				defer func() { useAsmLoop = prev }()
				p := mkProgram(text, ver)
				p.Funcs = map[uint32]int64{0x11111111: 8}
				p.ResolveCallTargets()
				cm := cu.NewComputeMeter(budget)
				ip := NewInterpreter(p, &VMOpts{
					HeapMax:               4096,
					Syscalls:              noSyscalls,
					SyscallsID:            uint64(1),
					ComputeMeter:          &cm,
					DisableStackFrameGaps: true,
				})
				defer ip.Finish()
				return ip.Run()
			}
			wantRet, wantCU, wantErr := runMode(false)
			gotRet, gotCU, gotErr := runMode(true)
			if gotRet != wantRet || gotCU != wantCU || (gotErr == nil) != (wantErr == nil) {
				t.Fatalf("ver=%d budget=%d: asm=(ret=%d cu=%d err=%v) != go=(ret=%d cu=%d err=%v)",
					ver, budget, gotRet, gotCU, gotErr, wantRet, wantCU, wantErr)
			}
		}
	}

	// Verify r10 stack underflow (vma = VaddrStack - 8) faults identically to Go.
	underflow := []Slot{
		slot(OpLdxdw, 1, 10, -4104, 0), // r10 = VaddrStack+4096; r10-4104 = VaddrStack-8 -> must fault
		slot(OpExit, 0, 0, 0, 0),
	}
	for _, asmOn := range []bool{false, true} {
		prev := useAsmLoop
		useAsmLoop = asmOn
		p := mkProgram(underflow, 0)
		cm := cu.NewComputeMeter(10)
		ip := NewInterpreter(p, &VMOpts{HeapMax: 4096, Syscalls: noSyscalls, ComputeMeter: &cm, DisableStackFrameGaps: true})
		_, _, err := ip.Run()
		ip.Finish()
		useAsmLoop = prev
		if err == nil {
			t.Fatalf("asmOn=%t: expected stack underflow error, got nil", asmOn)
		}
	}
}
