//go:build amd64 && !purego

package sbpf

import (
	"os"
	"sync/atomic"
	"unsafe"
)

//go:generate go run gen_interp_amd64.go

// useAsmLoop routes the fast loop through the amd64 assembly interpreter
// (interpreter_asm_amd64.s). It is on unless MITHRIL_SBPF_ASM_LOOP=0, so one
// binary can run both arms of a comparison. The Go loops stay the reference:
// the assembly loop executes runFast's instructions with identical results and
// leaves everything else, untouched, to Run.
var useAsmLoop = os.Getenv("MITHRIL_SBPF_ASM_LOOP") != "0"

// asmChunk bounds one call into the assembly loop, in instructions. Assembly
// has no preemption points, so this bounds how long a goroutine can delay a
// stop-the-world; asmYield is the preemption point between chunks.
var asmChunk uint64 = 1 << 14

// runAsmLoop executes instructions starting at pc until rem instructions have
// completed, pc leaves the text, or it reaches an instruction it does not
// handle (which it leaves untouched). It returns the next pc and the unused
// part of rem. text must have textLen elements and table 256 handler entries.
// calls is nil or the first of textLen resolved legacy call targets
// (Interpreter.fastCalls).
//
//go:noescape
func runAsmLoop(text *Slot, textLen int64, r *[16]uint64, regions *[numFastRegions]memRegion, table *[256]uintptr, stack *Stack, pc int64, rem uint64, calls *int32) (newPC int64, newRem uint64)

// asmHandlerTable returns the handler addresses, indexed by handler ID.
func asmHandlerTable() *[numAsmHandlers]uintptr

// asmDirectHandlers maps handler IDs directly to handler addresses for
// pre-decoded Program.asmText streams.
var asmDirectHandlers [256]uintptr

// asmPairLookup maps (op1, op2) handler IDs to a fused pair handler ID (or 0).
var asmPairLookup [numAsmHandlers][numAsmHandlers]uint8
var asmHasPairOp1 [256]bool
var asmIsSpecialHid [256]bool

func init() {
	h := asmHandlerTable()
	for i := range asmDirectHandlers {
		asmDirectHandlers[i] = h[asmBail]
	}
	for i := 0; i < numAsmHandlers; i++ {
		asmDirectHandlers[i] = h[i]
	}
	for _, p := range asmPairSpecs {
		asmPairLookup[p.op1][p.op2] = p.pair
		asmHasPairOp1[p.op1] = true
	}
	for _, h := range []uint8{
		asmLdxdwNoGap, asmLdxwNoGap, asmLdxbNoGap,
		asmStxdwNoGap, asmStxwNoGap, asmStxbNoGap, asmStdwNoGap,
		asmCallLegacy, asmCallStatic,
	} {
		asmIsSpecialHid[h] = true
	}
}

// asmTables caches one opcode table per combination of the version gates that
// change which handler an opcode uses. Tables are immutable once stored.
var asmTables [1 << 8]atomic.Pointer[[256]uintptr]

func asmFlagsIndex(f fastFlags, gaps bool) int {
	idx := 0
	for i, on := range [...]bool{f.moveMem, f.pqr, f.swapSub, f.explicitSext, f.disableLddw, f.staticSyscalls, f.disableNeg, gaps} {
		if on {
			idx |= 1 << i
		}
	}
	return idx
}

// asmVersionTables caches the opcode table per SBPF version number and per
// stack-gap setting, so an invocation finds its table with one load. Every
// version gate is a function of that number alone.
var asmVersionTables [8][2]atomic.Pointer[[256]uintptr]

// The assembly indexes the window table and shadow frames by shifting, so both
// records are 64 bytes, and all handler IDs must fit in a byte.
const _ = uint(64 - unsafe.Sizeof(memRegion{}))
const _ = uint(unsafe.Sizeof(memRegion{}) - 64)
const _ = uint(64 - unsafe.Sizeof(Frame{}))
const _ = uint(unsafe.Sizeof(Frame{}) - 64)
const _ = uint(256 - numAsmHandlers)

// asmRegionsHaveGaps reports whether any window uses stack-frame gap
// translation. Only initRegions sets the gap fields, and only for the stack,
// so the answer cannot change while an interpreter runs: every later write to
// the table stores a record whose gap fields are zero.
func asmRegionsHaveGaps(regions *[numFastRegions]memRegion) bool {
	var g uint64
	for i := range regions {
		g |= regions[i].gapBit | regions[i].gapMask
	}
	return g != 0
}

// asmLoopTable returns the opcode table for this interpreter, whose version
// gates are f, or nil when the assembly loop is disabled or there is no text.
func (ip *Interpreter) asmLoopTable(f fastFlags) *[256]uintptr {
	if !useAsmLoop || len(ip.text) == 0 {
		return nil
	}
	gaps := 0
	if asmRegionsHaveGaps(&ip.regions) {
		gaps = 1
	}
	if v := ip.sbpfVersion.Version; v < uint32(len(asmVersionTables)) {
		if t := asmVersionTables[v][gaps].Load(); t != nil {
			return t
		}
	}
	return asmLoopTableSlow(ip.sbpfVersion.Version, f, gaps == 1)
}

// AsmLoopEnabled reports whether the amd64 assembly loop is currently enabled.
func AsmLoopEnabled() bool { return useAsmLoop }

// asmLoopProgram returns the instruction stream and dispatch table for
// runAsmLoop. When possible it returns a cached pre-decoded, specialized
// instruction stream (r10 stack ops, direct internal calls, and fused pairs)
// paired with the direct handler-ID table; otherwise it falls back to raw text
// and the opcode table.
func (ip *Interpreter) asmLoopProgram(f fastFlags) (*Slot, *[256]uintptr) {
	if !useAsmLoop || len(ip.text) == 0 {
		return nil, nil
	}
	gaps := asmRegionsHaveGaps(&ip.regions)
	if !gaps && ip.program != nil && len(ip.program.Text) == len(ip.text) &&
		&ip.program.Text[0] == &ip.text[0] {
		sr := &ip.regions[VaddrStack>>32]
		if sr.rlen == StackMax && sr.wlen == StackMax && sr.start == 0 && sr.fullStart == VaddrStack {
			dyn := 0
			if ip.stack.dynamicStackFrames {
				dyn = 1
			}
			hasFC := 0
			if len(ip.fastCalls) == len(ip.text) && len(ip.fastCalls) > 0 {
				hasFC = 1
			}
			p := ip.program
			p.asmOnce[dyn][hasFC].Do(func() {
				p.asmSlots[dyn][hasFC] = buildAsmText(p.Text, f, ip.fastCalls, dyn == 1)
			})
			return &p.asmSlots[dyn][hasFC][0], &asmDirectHandlers
		}
	}
	t := ip.asmLoopTable(f)
	if t == nil {
		return nil, nil
	}
	return &ip.text[0], t
}

//go:noinline
func asmLoopTableSlow(version uint32, f fastFlags, gaps bool) *[256]uintptr {
	slot := &asmTables[asmFlagsIndex(f, gaps)]
	t := slot.Load()
	if t == nil {
		slot.CompareAndSwap(nil, buildAsmTable(f, gaps))
		t = slot.Load()
	}
	if version < uint32(len(asmVersionTables)) {
		g := 0
		if gaps {
			g = 1
		}
		asmVersionTables[version][g].Store(t)
	}
	return t
}

// asmLoopAvailable reports whether this build has the assembly loop.
func asmLoopAvailable() bool { return true }

// buildAsmIDTable maps each raw SBPF opcode to its handler ID under (f, gaps).
func buildAsmIDTable(f fastFlags, gaps bool) [256]uint8 {
	var t [256]uint8
	for i := range t {
		t[i] = asmBail
	}
	set := func(op uint8, id int) { t[op] = uint8(id) }
	pick := func(cond bool, yes, no int) int {
		if cond {
			return yes
		}
		return no
	}

	if !f.moveMem {
		set(OpLdxb, pick(gaps, asmLdxb, asmLdxbNoGap))
		set(OpLdxh, pick(gaps, asmLdxh, asmLdxhNoGap))
		set(OpLdxw, pick(gaps, asmLdxw, asmLdxwNoGap))
		set(OpLdxdw, pick(gaps, asmLdxdw, asmLdxdwNoGap))
		set(OpStb, pick(gaps, asmStb, asmStbNoGap))
		set(OpSth, pick(gaps, asmSth, asmSthNoGap))
		set(OpStw, pick(gaps, asmStw, asmStwNoGap))
		set(OpStdw, pick(gaps, asmStdw, asmStdwNoGap))
		set(OpStxb, pick(gaps, asmStxb, asmStxbNoGap))
		set(OpStxh, pick(gaps, asmStxh, asmStxhNoGap))
		set(OpStxw, pick(gaps, asmStxw, asmStxwNoGap))
		set(OpStxdw, pick(gaps, asmStxdw, asmStxdwNoGap))
	}

	// sext32(explicit, v) zero-extends when explicit and sign-extends otherwise.
	zx := f.explicitSext
	set(OpAdd32Imm, pick(zx, asmAdd32ImmZX, asmAdd32ImmSX))
	set(OpAdd32Reg, pick(zx, asmAdd32RegZX, asmAdd32RegSX))
	if f.swapSub {
		set(OpSub32Imm, pick(zx, asmSub32ImmSwapZX, asmSub32ImmSwapSX))
		set(OpSub64Imm, asmSub64ImmSwap)
	} else {
		set(OpSub32Imm, pick(zx, asmSub32ImmZX, asmSub32ImmSX))
		set(OpSub64Imm, asmSub64Imm)
	}
	set(OpSub32Reg, pick(zx, asmSub32RegZX, asmSub32RegSX))
	// mov32 reg is the opposite: it sign-extends under explicit sign extension.
	set(OpMov32Reg, pick(f.explicitSext, asmMov32RegSX, asmMov32RegZX))

	set(OpAdd64Imm, asmAdd64Imm)
	set(OpAdd64Reg, asmAdd64Reg)
	set(OpSub64Reg, asmSub64Reg)
	set(OpMul32Imm, asmMul32Imm)
	set(OpOr32Imm, asmOr32Imm)
	set(OpOr32Reg, asmOr32Reg)
	set(OpOr64Imm, asmOr64Imm)
	set(OpOr64Reg, asmOr64Reg)
	set(OpAnd32Imm, asmAnd32Imm)
	set(OpAnd32Reg, asmAnd32Reg)
	set(OpAnd64Imm, asmAnd64Imm)
	set(OpAnd64Reg, asmAnd64Reg)
	set(OpLsh32Imm, asmLsh32Imm)
	set(OpLsh32Reg, asmLsh32Reg)
	set(OpLsh64Imm, asmLsh64Imm)
	set(OpLsh64Reg, asmLsh64Reg)
	set(OpRsh32Imm, asmRsh32Imm)
	set(OpRsh32Reg, asmRsh32Reg)
	set(OpRsh64Imm, asmRsh64Imm)
	set(OpRsh64Reg, asmRsh64Reg)
	set(OpXor32Imm, asmXor32Imm)
	set(OpXor32Reg, asmXor32Reg)
	set(OpXor64Imm, asmXor64Imm)
	set(OpXor64Reg, asmXor64Reg)
	set(OpMov32Imm, asmMov32Imm)
	set(OpMov64Imm, asmMov64Imm)
	set(OpMov64Reg, asmMov64Reg)
	set(OpArsh32Imm, asmArsh32Imm)
	set(OpArsh32Reg, asmArsh32Reg)
	set(OpArsh64Imm, asmArsh64Imm)
	set(OpArsh64Reg, asmArsh64Reg)
	if !f.disableNeg {
		set(OpNeg64, asmNeg64)
		set(OpNeg32, asmNeg32)
	}
	if f.disableLddw {
		set(OpHor64Imm, asmHor64)
	}
	if !f.disableLddw {
		set(OpLddw, asmLddw)
	}

	set(OpJa, asmJa)
	set(OpJeqImm, asmJeqImmJcc)
	set(OpJeqReg, asmJeqRegJcc)
	set(OpJgtImm, asmJgtImmJcc)
	set(OpJgtReg, asmJgtRegJcc)
	set(OpJgeImm, asmJgeImmJcc)
	set(OpJgeReg, asmJgeRegJcc)
	set(OpJltImm, asmJltImmJcc)
	set(OpJltReg, asmJltRegJcc)
	set(OpJleImm, asmJleImmJcc)
	set(OpJleReg, asmJleRegJcc)
	set(OpJsetImm, asmJsetImm)
	set(OpJsetReg, asmJsetReg)
	set(OpJneImm, asmJneImmJcc)
	set(OpJneReg, asmJneRegJcc)
	set(OpJsgtImm, asmJsgtImmJcc)
	set(OpJsgtReg, asmJsgtRegJcc)
	set(OpJsgeImm, asmJsgeImmJcc)
	set(OpJsgeReg, asmJsgeRegJcc)
	set(OpJsltImm, asmJsltImmJcc)
	set(OpJsltReg, asmJsltRegJcc)
	set(OpJsleImm, asmJsleImmJcc)
	set(OpJsleReg, asmJsleRegJcc)

	if f.pqr {
		// Under pqr these nine encodings are the relocated memory
		// instructions (when moveMem is set too, as runFast requires), with
		// the operands of the legacy loads and stores.
		if f.moveMem {
			set(OpLd1BReg, pick(gaps, asmLdxb, asmLdxbNoGap))
			set(OpLd2BReg, pick(gaps, asmLdxh, asmLdxhNoGap))
			set(OpLd8BReg, pick(gaps, asmLdxdw, asmLdxdwNoGap))
			set(OpSt1BImm, pick(gaps, asmStb, asmStbNoGap))
			set(OpSt2BImm, pick(gaps, asmSth, asmSthNoGap))
			set(OpSt8BImm, pick(gaps, asmStdw, asmStdwNoGap))
			set(OpSt1BReg, pick(gaps, asmStxb, asmStxbNoGap))
			set(OpSt2BReg, pick(gaps, asmStxh, asmStxhNoGap))
			set(OpSt8BReg, pick(gaps, asmStxdw, asmStxdwNoGap))
		}
	} else {
		set(OpMul32Reg, asmMul32Reg)
		set(OpMul64Imm, asmMul64Imm)
		set(OpMul64Reg, asmMul64Reg)
		set(OpDiv32Reg, asmDiv32Reg)
		set(OpDiv64Imm, asmDiv64Imm)
		set(OpDiv64Reg, asmDiv64Reg)
		set(OpMod32Reg, asmMod32Reg)
		set(OpMod64Imm, asmMod64Imm)
		set(OpMod64Reg, asmMod64Reg)
	}
	// The 4-byte relocated forms have encodings of their own; the immediate
	// store's is neg64's, which is neg64 while neg is enabled (mapped above).
	if f.moveMem {
		set(OpLd4BReg, pick(gaps, asmLdxw, asmLdxwNoGap))
		set(OpSt4BReg, pick(gaps, asmStxw, asmStxwNoGap))
		if f.disableNeg {
			set(OpSt4BImm, pick(gaps, asmStw, asmStwNoGap))
		}
	}
	// The static handler computes the target as pc + imm + 1, the
	// static-syscall rule of CalculateCallImmTargetPC; f always comes from the
	// interpreter's version. Legacy call immediates may name a syscall: their
	// handler takes only the calls runAsmLoop's calls argument resolves, and
	// leaves every call to Run when that argument is nil.
	if f.staticSyscalls {
		set(OpCall, asmCallStatic)
	} else {
		set(OpCall, asmCallLegacy)
	}
	set(OpExit, asmExit)
	return t
}

// buildAsmTable maps each opcode to its handler under f. It follows runFast
// case by case: an opcode runFast refuses under f (or always) maps to asmBail.
// gaps must be true if any window has gap fields set (asmRegionsHaveGaps):
// the NoGap memory handlers leave the gap arithmetic out.
func buildAsmTable(f fastFlags, gaps bool) *[256]uintptr {
	h := asmHandlerTable()
	ids := buildAsmIDTable(f, gaps)
	t := new([256]uintptr)
	for i, id := range ids {
		t[i] = h[id]
	}
	return t
}

func replaceSlotOp(s Slot, op uint8) Slot {
	return (s &^ Slot(0xff)) | Slot(op)
}

// buildAsmText builds a pre-decoded, specialized instruction stream for NoGap
// amd64 execution. Byte 0 of every slot holds an asm handler ID directly
// indexing asmDirectHandlers. The original Program.Text is never modified.
func buildAsmText(text []Slot, f fastFlags, fastCalls []int32, dynamicStackFrames bool) []Slot {
	ids := buildAsmIDTable(f, false)
	n := len(text)
	out := make([]Slot, n+1)
	out[n] = Slot(asmBail)

	callDirectID := uint8(asmCallDirectFixed)
	if dynamicStackFrames {
		callDirectID = asmCallDirectDyn
	}
	hasFC := len(fastCalls) == n

	var prevFusable bool
	var prevHid uint8
	var skipLddwSecond bool

	for pc := 0; pc < n; pc++ {
		s := text[pc]
		if skipLddwSecond {
			// Preserve upper 32 bits (high half of lddw immediate) verbatim,
			// while still installing a valid single-op handler ID in byte 0.
			out[pc] = replaceSlotOp(s, ids[s.Op()])
			skipLddwSecond = false
			prevFusable = false
			continue
		}
		hid := ids[s.Op()]
		if hid == asmLddw {
			out[pc] = replaceSlotOp(s, asmLddw)
			skipLddwSecond = true
			prevFusable = false
			continue
		}
		slot := replaceSlotOp(s, hid)
		if asmIsSpecialHid[hid] {
			switch hid {
			case asmLdxdwNoGap:
				if s.Src() == 10 {
					hid = asmLdxdwStack
					slot = replaceSlotOp(s, hid)
				}
			case asmLdxwNoGap:
				if s.Src() == 10 {
					hid = asmLdxwStack
					slot = replaceSlotOp(s, hid)
				}
			case asmLdxbNoGap:
				if s.Src() == 10 {
					hid = asmLdxbStack
					slot = replaceSlotOp(s, hid)
				}
			case asmStxdwNoGap:
				if s.Dst() == 10 {
					hid = asmStxdwStack
					slot = replaceSlotOp(s, hid)
				}
			case asmStxwNoGap:
				if s.Dst() == 10 {
					hid = asmStxwStack
					slot = replaceSlotOp(s, hid)
				}
			case asmStxbNoGap:
				if s.Dst() == 10 {
					hid = asmStxbStack
					slot = replaceSlotOp(s, hid)
				}
			case asmStdwNoGap:
				if s.Dst() == 10 {
					hid = asmStdwStack
					slot = replaceSlotOp(s, hid)
				}
			case asmCallLegacy:
				if hasFC {
					if t := fastCalls[pc]; t >= 0 && int(t) < n {
						// Pack pre-validated target PC in upper 32 bits.
						hid = callDirectID
						slot = (Slot(uint32(t)) << 32) | (s & Slot(0x0000_0000_ffff_ff00)) | Slot(hid)
					} else {
						hid = asmBail
						slot = replaceSlotOp(s, hid)
					}
				} else {
					hid = asmBail
					slot = replaceSlotOp(s, hid)
				}
			case asmCallStatic:
				if s.Src() == 1 {
					t := int64(pc) + int64(s.Imm()) + 1
					if t >= 0 && t < int64(n) {
						hid = callDirectID
						slot = (Slot(uint32(t)) << 32) | (s & Slot(0x0000_0000_ffff_ff00)) | Slot(hid)
					} else {
						hid = asmBail
						slot = replaceSlotOp(s, hid)
					}
				} else {
					hid = asmBail
					slot = replaceSlotOp(s, hid)
				}
			}
		}
		out[pc] = slot
		if prevFusable {
			if pair := asmPairLookup[prevHid][hid]; pair != 0 {
				out[pc-1] = replaceSlotOp(out[pc-1], pair)
			}
		}
		prevFusable = asmHasPairOp1[hid]
		prevHid = hid
	}

	return out
}

// asmCalls returns runAsmLoop's calls argument: the resolved legacy call
// targets, one per text slot, or nil when legacy calls must stay with Run.
func (ip *Interpreter) asmCalls() *int32 {
	if len(ip.fastCalls) == 0 || len(ip.fastCalls) != len(ip.text) {
		return nil
	}
	return &ip.fastCalls[0]
}

// asmYield is a preemption point between chunks: unlike the assembly loop,
// its prologue honours a pending preemption request.
//
//go:noinline
func asmYield() { asmYieldSink() }

//go:noinline
func asmYieldSink() {}

// runAsmChunks continues after the assembly loop used up a whole chunk with
// budget still left. Run makes the first call itself; this keeps the yield and
// the loop out of Run's hot path. It returns when the loop stops at an
// instruction it leaves to Run, or when the budget is spent.
func (ip *Interpreter) runAsmChunks(asmText *Slot, r *[16]uint64, pc int64, due, budget uint64, table *[256]uintptr) (int64, uint64) {
	textLen := int64(len(ip.text))
	calls := ip.asmCalls()
	for {
		asmYield()
		// A chunk of at least one instruction, so the loop always progresses.
		rem := min(budget-due, max(asmChunk, 1))
		newPC, left := runAsmLoop(asmText, textLen, r, &ip.regions, table, &ip.stack, pc, rem, calls)
		pc, due = newPC, due+(rem-left)
		if left != 0 || due == budget {
			return pc, due
		}
	}
}

// setAsmChunk changes the chunk size and returns a function restoring it.
func setAsmChunk(n uint64) func() {
	prev := asmChunk
	asmChunk = n
	return func() { asmChunk = prev }
}
