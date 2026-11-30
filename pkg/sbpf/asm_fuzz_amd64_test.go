//go:build amd64 && !purego

package sbpf

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/sbpf/sbpfver"
)

// asmPairProgram generates a program made of the instructions buildAsmText
// specializes or joins: stack and heap accesses at and over the window edges,
// direct calls, conditional branches forward, and the moves between them. The
// general generator (genProgram) joins too few of them.
func asmPairProgram(rng *rand.Rand, ver uint32) *Program {
	n := 10 + rng.Intn(70)
	fnPC := int64(n + 1)
	reg := func() uint8 { return uint8(rng.Intn(10)) }
	small := func() uint32 {
		return []uint32{0, 1, 7, 8, 63, 0xffffffff, 0x80000000, uint32(rng.Intn(64)), rng.Uint32()}[rng.Intn(9)]
	}
	// Offsets around the edges of a frame, of the whole stack and of a page.
	stackOff := func() int16 {
		edges := []int{-8, -7, -4, -1, 0, -4096, -4097, -4100, -4104, -32768, 32767, 4088, 4089, 8192}
		if rng.Intn(6) == 0 {
			return int16(edges[rng.Intn(len(edges))])
		}
		return int16(-1 - rng.Intn(600))
	}
	ld := []uint8{OpLdxb, OpLdxw, OpLdxdw}
	st := []uint8{OpStxb, OpStxw, OpStxdw, OpStdw}
	if ver == sbpfver.SbpfVersionV2 {
		ld = []uint8{OpLd1BReg, OpLd4BReg, OpLd8BReg}
		st = []uint8{OpSt1BReg, OpSt4BReg, OpSt8BReg, OpSt8BImm}
	}
	mem := func() (uint8, int16) {
		if rng.Intn(3) != 0 {
			return 10, stackOff()
		}
		return 5, int16(rng.Intn(1200) - 20) // r5 is mostly the heap
	}
	branch := []uint8{OpJeqImm, OpJneImm, OpJltReg, OpJeqReg, OpJneReg, OpJgtImm, OpJsgtReg, OpJsleImm, OpJgeReg}
	body := append([]Slot{}, diffLoadImm64(5, VaddrHeap, ver)...)
	for len(body) < n {
		switch rng.Intn(13) {
		case 0, 1, 2:
			b, off := mem()
			body = append(body, slot(ld[rng.Intn(len(ld))], reg(), b, off, 0))
		case 3, 4, 5:
			b, off := mem()
			body = append(body, slot(st[rng.Intn(len(st))], b, reg(), off, small()))
		case 6, 7:
			body = append(body, slot(OpMov64Reg, reg(), reg(), 0, 0))
		case 8:
			body = append(body, slot([]uint8{OpMov64Imm, OpAdd64Imm, OpAnd64Imm}[rng.Intn(3)], reg(), 0, 0, small()))
		case 9:
			body = append(body, slot([]uint8{OpLsh64Imm, OpRsh64Imm}[rng.Intn(2)], reg(), 0, 0, uint32(rng.Intn(64))))
		case 10:
			body = append(body, slot(OpAdd64Reg, reg(), reg(), 0, 0))
		case 11:
			if room := n - len(body) - 2; room > 0 {
				body = append(body, slot(branch[rng.Intn(len(branch))], reg(), reg(), int16(rng.Intn(min(room, 5))), small()))
			}
		default:
			if ver >= sbpfver.SbpfVersionV3 {
				body = append(body, slot(OpCall, 0, 1, 0, uint32(fnPC-int64(len(body))-1)))
			} else {
				body = append(body, slot(OpCall, 0, 0, 0, PCHash(uint64(fnPC))))
			}
		}
	}
	body = append(body, slot(OpExit, 0, 0, 0, 0))
	// The callee, which sometimes calls itself until the shadow stack is full.
	body = append(body, slot(OpMov64Reg, 6, 7, 0, 0), slot(st[2], 10, 6, stackOff(), 0))
	if rng.Intn(4) == 0 {
		if ver >= sbpfver.SbpfVersionV3 {
			body = append(body, slot(OpCall, 0, 1, 0, uint32(fnPC-int64(len(body))-1)))
		} else {
			body = append(body, slot(OpCall, 0, 0, 0, PCHash(uint64(fnPC))))
		}
	}
	body = append(body, slot(ld[2], 8, 10, stackOff(), 0), slot(OpMov64Reg, 0, 8, 0, 0), slot(OpExit, 0, 0, 0, 0))
	p := mkProgram(body, ver)
	if ver < sbpfver.SbpfVersionV3 {
		p.Funcs[PCHash(uint64(fnPC))] = fnPC
	}
	p.RO = make([]byte, 64)
	p.ResolveCallTargets()
	return p
}

func runNoGaps(p *Program, fast, asm bool, budget uint64) (out string) {
	prevFast, prevAsm := useFastLoop, useAsmLoop
	useFastLoop, useAsmLoop = fast, asm
	defer func() { useFastLoop, useAsmLoop = prevFast, prevAsm }()
	input := make([]byte, 256)
	cm := cu.NewComputeMeter(budget)
	var id any
	if fast {
		id = diffRegistryID
	}
	ip := NewInterpreter(p, &VMOpts{
		HeapMax: 1024, Syscalls: diffRegistry, SyscallsID: id, ComputeMeter: &cm, Input: input, DisableStackFrameGaps: true,
	})
	var ret, used uint64
	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("PANIC: %v", r)
			}
		}()
		ret, used, err = ip.Run()
	}()
	pc := int64(-1)
	var exc *Exception
	if errors.As(err, &exc) {
		pc = exc.PC
	}
	stack, heap := ip.stack.mem[:StackMax], ip.heap
	h := memHash(stack, heap, input)
	depth, maxDepth := len(ip.stack.shadow), ip.stack.maxDepth
	ip.Finish()
	dirty := 0
	for _, buf := range [][]byte{stack, heap} {
		for _, b := range buf {
			if b != 0 {
				dirty++
			}
		}
	}
	return fmt.Sprintf("ret=%d cu=%d remaining=%d err=%v pc=%d depth=%d/%d mem=%x left dirty=%d", ret, used, cm.Remaining(), err, pc, depth, maxDepth, h, dirty)
}

// checkAsmText runs one generated program on the reference loop and on the
// assembly loop over its specialized text, at budgets that end on every kind of
// instruction, and requires equal results, memory and clean pooled buffers.
func checkAsmText(t *testing.T, seed int64, ver uint32) {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	p := asmPairProgram(rng, ver)
	if p.Verify() != nil {
		return
	}
	for _, budget := range []uint64{0, 1, 2, 3, uint64(rng.Intn(20)), uint64(rng.Intn(100)), uint64(rng.Intn(400)), 1 << 16} {
		want := runNoGaps(p, false, false, budget)
		if got := runNoGaps(p, true, true, budget); got != want {
			t.Fatalf("seed=%d v%d budget=%d\n run: %s\n asm: %s", seed, ver, budget, want, got)
		}
	}
}

func TestAsmTextMatchesRunOnPairs(t *testing.T) {
	seen := map[uint8]bool{}
	ran := 0
	programs := int64(3000)
	if raceDetector { // single-threaded, and more than ten times as slow there
		programs = 200
	}
	for seed := int64(0); seed < programs; seed++ {
		ver := uint32(seed % 4)
		checkAsmText(t, seed, ver)
		p := asmPairProgram(rand.New(rand.NewSource(seed)), ver)
		if p.Verify() != nil {
			continue
		}
		ran++
		for _, built := range p.asmTextsForTest(ver) {
			for _, s := range built {
				seen[s.Op()] = true
			}
		}
	}
	if int64(ran) < programs/2 {
		t.Fatalf("only %d of %d generated programs verify", ran, programs)
	}
	if raceDetector {
		return
	}
	for _, spec := range asmPairSpecs {
		if !seen[spec.pair] {
			t.Errorf("pair handler %d (%d, %d) was never generated", spec.pair, spec.op1, spec.op2)
		}
	}
}

// asmTextsForTest returns the specialized text of p as the loop would build it.
func (p *Program) asmTextsForTest(ver uint32) [][]Slot {
	ip := &Interpreter{sbpfVersion: sbpfver.SbpfVersion{Version: ver}}
	return [][]Slot{buildAsmText(p.Text, ip.fastFlags(), p.CallTargets, ip.sbpfVersion.DynamicStackFrames())}
}

func FuzzAsmTextMatchesRun(f *testing.F) {
	for seed := int64(0); seed < 8; seed++ {
		f.Add(seed, uint32(seed))
	}
	f.Fuzz(func(t *testing.T, seed int64, ver uint32) { checkAsmText(t, seed, ver%4) })
}
