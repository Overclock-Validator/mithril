package sbpf

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/Overclock-Validator/mithril/pkg/cu"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/sbpf/sbpfver"
	"github.com/Overclock-Validator/wide"
	"github.com/gagliardetto/solana-go"
	//"github.com/Overclock-Validator/mithril/pkg/mlog"
)

const numInputCache = 16

// Interpreter implements the SBF core in pure Go.
type Interpreter struct {
	program        *Program
	cancel         *atomic.Bool
	textVA         uint64
	textBytes      []byte
	text           []Slot
	ro             []byte
	stack          Stack
	heap           []byte
	heapBuffer     *byteBuffer
	input          []byte
	inputRegions   []InputRegion
	inputOnWrite   func(vmCtx any, region *InputRegion, requestedLen uint64) error
	inputDataVaddr uint64

	entry    uint64
	heapSize uint64

	syscalls          func(uint32) (Syscall, bool)
	funcs             map[uint32]int64
	vmContext         any
	trace             TraceSink
	enableTracing     bool
	computeMeter      *cu.ComputeMeter
	dueInstrCount     uint64
	prevInstrMeter    uint64
	initialInstrMeter uint64
	sbpfVersion       sbpfver.SbpfVersion
	programId         solana.PublicKey
	txSignature       solana.Signature

	// callTargets[pc] is the resolved internal-function target of the `call imm`
	// at pc (or -1). Computed once per Program at load time.
	callTargets []int32
	// fastCalls is callTargets when every slot with a target there is an
	// internal call under this invocation's registry, so the registry need
	// not be asked (Program.unshadowedCallTargets); otherwise nil.
	fastCalls []int32

	// Fast-path translation table indexed by (vaddr >> 32); see fastmem.go.
	regions      [numFastRegions]memRegion
	inCache      [numInputCache]memRegion
	inCacheCount uint64
	// dirtyLo/dirtyHi: byte range written through translateInternal;
	// memRegion.dirty: 4 KiB page bitmap of writes through the fast path.
	dirtyLo [numFastRegions]uint64
	dirtyHi [numFastRegions]uint64

	// inputRegionHint and inputRegionHints cache the last 4 inputRegionIndex
	// hits (MRU) so multi-account programs avoid binary search on switches.
	inputRegionHint  int
	inputRegionHints [3]int
	needReprime      bool
}

// dirtyRange returns the union of the byte ranges that may have been written
// in window idx (stack or heap), as [lo, hi).
func (ip *Interpreter) dirtyRange(idx uint64, size uint64) (lo, hi uint64) {
	lo, hi = ip.dirtyLo[idx], ip.dirtyHi[idx]
	if pages := ip.regions[idx].dirty; pages != 0 {
		plo := uint64(bits.TrailingZeros64(pages)) << 12
		phi := uint64(bits.Len64(pages)) << 12
		lo = min(lo, plo)
		hi = max(hi, phi)
	}
	hi = min(hi, size)
	return lo, hi
}

type TraceSink interface {
	Printf(format string, v ...any)
}

func newHeap() []byte {
	return make([]byte /*sealevel.MaxHeapFrameBytes=*/, 256*1024)
}

var (
	heapPool = &sync.Pool{
		New: func() interface{} {
			return &byteBuffer{data: newHeap()}
		},
	}
)

// NewInterpreter creates a new interpreter instance for a program execution.
//
// The caller must create a new interpreter object for every new execution.
// In other words, Run may only be called once per interpreter.
func NewInterpreter(p *Program, opts *VMOpts) *Interpreter {
	ip := new(Interpreter)
	ip.Init(p, opts)
	return ip
}

// Init initializes a zero-value Interpreter in place, allowing callers to
// stack-allocate the Interpreter struct without heap allocation.
func (ip *Interpreter) Init(p *Program, opts *VMOpts) {
	var heap []byte
	var hb *byteBuffer
	if UsePool {
		hb = heapPool.Get().(*byteBuffer)
		heap = hb.data
		if len(heap) < opts.HeapMax {
			heap = slices.Grow(heap, opts.HeapMax-len(heap))
		}
		heap = heap[:opts.HeapMax]
		hb.data = heap
		// Buffers in the pool are zeroed (for their dirty range) in Finish, so
		// no clear is needed here.
	} else {
		heap = newHeap()
	}

	rem := opts.ComputeMeter.Remaining()
	ip.program = p
	ip.textVA = p.TextVA
	ip.textBytes = p.TextBytes
	ip.text = p.Text
	ip.ro = p.RO
	ip.stack = NewStack(p.SbpfVersion, opts.DisableStackFrameGaps)
	ip.heap = heap
	ip.heapBuffer = hb
	ip.input = opts.Input
	ip.inputRegions = opts.InputRegions
	ip.inputOnWrite = opts.InputOnWrite
	ip.inputDataVaddr = opts.InputDataVaddr
	ip.entry = p.Entrypoint
	ip.heapSize = 0
	ip.syscalls = opts.Syscalls
	ip.funcs = p.Funcs
	ip.vmContext = opts.Context
	ip.cancel = opts.Cancel
	ip.trace = opts.Tracer
	ip.computeMeter = opts.ComputeMeter
	ip.dueInstrCount = 0
	ip.prevInstrMeter = rem
	ip.initialInstrMeter = rem
	ip.enableTracing = opts.EnableTracing
	ip.sbpfVersion = p.SbpfVersion
	ip.programId = opts.ProgramId
	ip.txSignature = opts.TxSignature
	ip.callTargets = p.CallTargets
	ip.fastCalls = p.unshadowedCallTargets(opts.SyscallsID, opts.SyscallsGen, opts.Syscalls)
	ip.regions = [numFastRegions]memRegion{}
	clear(ip.inCache[:ip.inCacheCount])
	ip.inCacheCount = 0
	ip.inputRegionHint = 0
	ip.inputRegionHints = [3]int{}
	ip.needReprime = false
	ip.initRegions()
}

// Release clears pointer-bearing fields of a pooled Interpreter so GC does not
// retain transaction/program state, without zeroing the full ~1.7 KB struct.
func (ip *Interpreter) Release() {
	ip.program = nil
	ip.cancel = nil
	ip.textBytes = nil
	ip.text = nil
	ip.ro = nil
	ip.stack = Stack{}
	ip.heap = nil
	ip.heapBuffer = nil
	ip.input = nil
	ip.inputRegions = nil
	ip.inputOnWrite = nil
	ip.syscalls = nil
	ip.funcs = nil
	ip.vmContext = nil
	ip.trace = nil
	ip.computeMeter = nil
	ip.callTargets = nil
	ip.fastCalls = nil
	for i := range ip.regions {
		ip.regions[i].base = nil
	}
	for i := uint64(0); i < ip.inCacheCount; i++ {
		ip.inCache[i].base = nil
	}
	ip.inCacheCount = 0
}

// initRegions fills the fast-path translation table. Windows that need the
// full logic in translateInternal are left empty (rlen = wlen = 0).
func (ip *Interpreter) initRegions() {
	for i := range ip.dirtyLo {
		ip.dirtyLo[i] = math.MaxUint64
		ip.dirtyHi[i] = 0
	}
	if len(ip.ro) != 0 {
		idx := VaddrProgram >> 32
		if ip.sbpfVersion.EnableLowerRodataVaddr() {
			idx = 0
		}
		ip.regions[idx] = memRegion{base: unsafe.Pointer(&ip.ro[0]), rlen: uint64(len(ip.ro))}
	}
	if len(ip.stack.mem) != 0 {
		r := memRegion{base: unsafe.Pointer(&ip.stack.mem[0]), rlen: StackMax, wlen: StackMax}
		if ip.stack.stackFrameGaps {
			r.gapBit = StackFrameSize
			r.gapMask = GapMask
		}
		r.fullStart = VaddrStack
		ip.regions[VaddrStack>>32] = r
	}
	if len(ip.heap) != 0 {
		ip.regions[VaddrHeap>>32] = memRegion{base: unsafe.Pointer(&ip.heap[0]), rlen: uint64(len(ip.heap)), wlen: uint64(len(ip.heap))}
	}
	// Finish relies on complete write tracking before returning pooled storage.
	// Larger heaps (or a future larger stack) must use translateInternal's byte
	// ranges: shifting the fast-path bitmap beyond page 63 silently loses writes.
	// Reads remain fast; current <=256 KiB writable mappings are unchanged.
	for _, idx := range []uint64{VaddrStack >> 32, VaddrHeap >> 32} {
		if ip.regions[idx].wlen > fastDirtyBytes {
			ip.regions[idx].wlen = 0
		}
	}
	if len(ip.inputRegions) == 0 && len(ip.input) != 0 {
		ip.regions[VaddrInput>>32] = memRegion{base: unsafe.Pointer(&ip.input[0]), rlen: uint64(len(ip.input)), wlen: uint64(len(ip.input))}
	}
}

// primeInputCache caches the first mapped regions for interpreter and syscall reads.
func (ip *Interpreter) primeInputCache() {
	regs := ip.inputRegions
	if len(regs) == 0 {
		return
	}
	primarySet := false
	cnt := 0
	for i := range regs {
		r := &regs[i]
		cacheLen := min(r.RegionSize, r.AddressSpaceReserved)
		if cacheLen == 0 {
			continue
		}
		var base unsafe.Pointer
		if r.Data != nil {
			if uint64(len(r.Data)) < cacheLen {
				cacheLen = uint64(len(r.Data))
			}
			if cacheLen == 0 {
				continue
			}
			base = unsafe.Pointer(unsafe.SliceData(r.Data))
		} else {
			if r.HostOffset >= uint64(len(ip.input)) {
				continue
			}
			if avail := uint64(len(ip.input)) - r.HostOffset; avail < cacheLen {
				cacheLen = avail
			}
			if cacheLen == 0 {
				continue
			}
			base = unsafe.Pointer(&ip.input[r.HostOffset])
		}
		mr := memRegion{base: base, start: r.Offset, rlen: cacheLen}
		if r.Writable {
			mr.wlen = cacheLen
		}
		if !primarySet {
			ip.regions[VaddrInput>>32] = mr
			primarySet = true
		} else {
			ip.inCache[cnt] = mr
			cnt++
			if cnt == numInputCache {
				break
			}
		}
	}
	ip.inCacheCount = uint64(cnt)
}

// clearDirtyPages zeroes only the 4 KiB pages set in pages (bounded by size).
func clearDirtyPages(buf []byte, pages uint64, size uint64) {
	for pages != 0 {
		tz := uint64(bits.TrailingZeros64(pages))
		shifted := pages >> tz
		run := uint64(bits.TrailingZeros64(^shifted))
		lo := tz << 12
		hi := min((tz+run)<<12, size)
		if hi > lo {
			clear(buf[lo:hi])
		}
		if tz+run >= 64 {
			break
		}
		pages &^= ((uint64(1) << run) - 1) << tz
	}
}

func (ip *Interpreter) Finish() {
	if UsePool {
		hidx := uint64(VaddrHeap >> 32)
		if ip.dirtyHi[hidx] <= ip.dirtyLo[hidx] {
			if pages := ip.regions[hidx].dirty; pages != 0 {
				clearDirtyPages(ip.heap, pages, uint64(len(ip.heap)))
			}
		} else {
			lo, hi := ip.dirtyRange(hidx, uint64(len(ip.heap)))
			if hi > lo {
				clear(ip.heap[lo:hi])
			}
		}
		heapPool.Put(ip.heapBuffer)
	}
	sidx := uint64(VaddrStack >> 32)
	if UsePool && ip.dirtyHi[sidx] <= ip.dirtyLo[sidx] && ip.stack.dirtyHi <= ip.stack.dirtyLo {
		if pages := ip.regions[sidx].dirty; pages != 0 {
			clearDirtyPages(ip.stack.mem[:StackMax], pages, StackMax)
		}
	} else {
		ip.stack.MarkDirty(ip.dirtyRange(sidx, StackMax))
	}
	ip.stack.Finish()
}

func (ip *Interpreter) executeJmp32(ins Slot, pc int64, r *[16]uint64) (int64, error) {
	var taken bool
	dst := uint32(r[ins.Dst()])
	src := uint32(r[ins.Src()])
	imm := ins.Uimm()

	switch ins.Op() & 0xf0 {
	case JumpEq:
		if ins.Op()&SrcX != 0 {
			taken = dst == src
		} else {
			taken = dst == imm
		}
	case JumpGt:
		if ins.Op()&SrcX != 0 {
			taken = dst > src
		} else {
			taken = dst > imm
		}
	case JumpGe:
		if ins.Op()&SrcX != 0 {
			taken = dst >= src
		} else {
			taken = dst >= imm
		}
	case JumpLt:
		if ins.Op()&SrcX != 0 {
			taken = dst < src
		} else {
			taken = dst < imm
		}
	case JumpLe:
		if ins.Op()&SrcX != 0 {
			taken = dst <= src
		} else {
			taken = dst <= imm
		}
	case JumpSet:
		if ins.Op()&SrcX != 0 {
			taken = dst&src != 0
		} else {
			taken = dst&imm != 0
		}
	case JumpNe:
		if ins.Op()&SrcX != 0 {
			taken = dst != src
		} else {
			taken = dst != imm
		}
	case JumpSgt:
		if ins.Op()&SrcX != 0 {
			taken = int32(dst) > int32(src)
		} else {
			taken = int32(dst) > ins.Imm()
		}
	case JumpSge:
		if ins.Op()&SrcX != 0 {
			taken = int32(dst) >= int32(src)
		} else {
			taken = int32(dst) >= ins.Imm()
		}
	case JumpSlt:
		if ins.Op()&SrcX != 0 {
			taken = int32(dst) < int32(src)
		} else {
			taken = int32(dst) < ins.Imm()
		}
	case JumpSle:
		if ins.Op()&SrcX != 0 {
			taken = int32(dst) <= int32(src)
		} else {
			taken = int32(dst) <= ins.Imm()
		}
	default:
		return pc, ExcUnsupportedInstruction
	}

	if taken {
		pc += int64(ins.Off())
	}
	return pc + 1, nil
}

// Run executes the program.
//
// This function may panic given code that doesn't pass the static verifier.
func (ip *Interpreter) Run() (ret uint64, cuConsumed uint64, err error) {
	var r [16]uint64 // 16 (not 11) so that r[ins.Dst()] (4-bit field) needs no bounds check
	r[1] = VaddrInput
	r[2] = ip.inputDataVaddr

	// initialise fp
	var sz uint64
	if ip.sbpfVersion.DynamicStackFrames() {
		sz = StackMax
	} else {
		sz = StackFrameSize
	}
	r[10] = VaddrStack + sz

	// initialize pc to program entry point
	pc := int64(ip.entry)

	// Loop-invariant state hoisted into locals so the compiler can keep them in
	// registers (fields of ip may alias with the unsafe stores in the loop and
	// would otherwise be reloaded on every instruction).
	text := ip.text
	tracing := ip.enableTracing
	jmp32 := ip.sbpfVersion.EnableJmp32()
	moveMem := ip.sbpfVersion.MoveMemoryInstructionClasses()
	pqr := ip.sbpfVersion.EnablePqr()
	staticSyscalls := ip.sbpfVersion.EnableStaticSyscalls()
	callTargets := ip.callTargets
	fastCalls := ip.fastCalls
	fast := ip.fastFlags()
	// Non-nil when the amd64 assembly loop is enabled.
	asmText, asmTable := ip.asmLoopProgram(fast)
	var asmCalls *int32
	if asmTable != nil {
		asmCalls = ip.asmCalls()
	}

	// Instruction metering (mirrors Agave's due_insn_count / previous_instruction_meter):
	// count executed instructions locally and only sync with the shared compute
	// meter around syscalls and on exit. `budget` is the number of instructions
	// we may still execute before the meter would be exhausted.
	meter := ip.computeMeter
	var budget, due uint64
	cancel := ip.cancel
	var nextPoll uint64
	reloadBudget := func() {
		if meter.Disabled() {
			budget = math.MaxUint64
		} else {
			budget = meter.Remaining()
		}
		due = 0
		nextPoll = 0
		// Only CPI (via SetInputRegionData) mutates inputRegions externally;
		// translateInputRegion's OnWrite already invalidates on COW/growth.
		// Keep regions[4] and inCache warm across ordinary syscalls, and
		// re-prime immediately after CPI invalidations.
		if ip.needReprime {
			ip.needReprime = false
			ip.primeInputCache()
		}
	}
	flushDue := func() {
		if due != 0 {
			_ = meter.Consume(due)
			due = 0
		}
	}
	reloadBudget()
	if len(ip.inputRegions) != 0 {
		ip.primeInputCache()
	}

mainLoop:
	for i := 0; true; i++ {
		// Poll only private attempts. runFast stops at this instruction budget,
		// without turning a poll boundary into CU exhaustion or executing ahead.
		if cancel != nil && due >= nextPoll {
			if cancel.Load() {
				err = ErrCancelled
				break mainLoop
			}
			nextPoll = due + 1024
		}
		// Common instructions run in the call-free loop; it returns at the
		// first instruction that needs the general path below.
		if !tracing && useFastLoop {
			limit := budget
			if cancel != nil {
				limit = min(limit, nextPoll)
			}
			if asmTable != nil {
				// The assembly loop has runFast's contract: it stops, with pc
				// and due exact, at the first instruction it leaves to the
				// general path below. One call covers at most asmChunk
				// instructions, because assembly cannot be preempted.
				rem := min(limit-due, asmChunk)
				var left uint64
				pc, left = runAsmLoop(asmText, int64(len(text)), &r, &ip.regions, asmTable, &ip.stack, pc, rem, asmCalls)
				due += rem - left
				if left == 0 && due != limit {
					pc, due = ip.runAsmChunks(asmText, &r, pc, due, limit, asmTable)
				}
			} else {
				pc, due = ip.runFast(&r, pc, due, limit, fast)
			}
			if cancel != nil && due >= nextPoll {
				continue
			}
		}

		// Fetch
		if pc < 0 || pc >= int64(len(text)) {
			flushDue()
			return 0, 0, &Exception{
				PC:     pc,
				Detail: fmt.Errorf("tx: %s, programId: %s - %w:", ip.txSignature, ip.programId, ExcExecutionOverrun),
			}
		}
		ins := text[pc]
		if tracing {
			regsDump := fmt.Sprintf("%016x, %016x, %016x, %016x, %016x, %016x, %016x, %016x, %016x, %016x, %016x",
				r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7], r[8], r[9], r[10])
			fmt.Printf("% 5d [%s]: %s\n",
				i, strings.ToUpper(regsDump), ip.disassemble(ins, 0))
		}

		// Meter: identical semantics to Consume(1) before each instruction.
		if due == budget {
			err = cu.ErrComputeExceeded
			break mainLoop
		}
		due++

		// Execute
		if jmp32 && ins.Op()&0x07 == ClassPqr {
			pc, err = ip.executeJmp32(ins, pc, &r)
			goto postExecute
		}
		switch ins.Op() {
		case OpLdxb:
			if moveMem {
				err = ExcInvalidInstr
				break
			}
			vma := uint64(int64(r[ins.Src()]) + int64(ins.Off()))
			if p := ip.fastRead(vma, 1); p != nil {
				r[ins.Dst()] = uint64(*(*uint8)(p))
			} else {
				var v uint8
				v, err = ip.Read8(vma)
				r[ins.Dst()] = uint64(v)
			}
			pc++
		case OpLdxh:
			if moveMem {
				err = ExcInvalidInstr
				break
			}
			vma := uint64(int64(r[ins.Src()]) + int64(ins.Off()))
			if p := ip.fastRead(vma, 2); p != nil {
				r[ins.Dst()] = uint64(*(*uint16)(p))
			} else {
				var v uint16
				v, err = ip.Read16(vma)
				r[ins.Dst()] = uint64(v)
			}
			pc++
		case OpLdxw:
			if moveMem {
				err = ExcInvalidInstr
				break
			}
			vma := uint64(int64(r[ins.Src()]) + int64(ins.Off()))
			if p := ip.fastRead(vma, 4); p != nil {
				r[ins.Dst()] = uint64(*(*uint32)(p))
			} else {
				var v uint32
				v, err = ip.Read32(vma)
				r[ins.Dst()] = uint64(v)
			}
			pc++
		case OpLdxdw:
			if moveMem {
				err = ExcInvalidInstr
				break
			}
			vma := uint64(int64(r[ins.Src()]) + int64(ins.Off()))
			if p := ip.fastRead(vma, 8); p != nil {
				r[ins.Dst()] = uint64(*(*uint64)(p))
			} else {
				var v uint64
				v, err = ip.Read64(vma)
				r[ins.Dst()] = uint64(v)
			}
			pc++
		case OpStb:
			if moveMem {
				err = ExcInvalidInstr
				break
			}
			vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
			if p := ip.fastWrite(vma, 1); p != nil {
				*(*uint8)(p) = uint8(ins.Uimm())
			} else {
				err = ip.Write8(vma, uint8(ins.Uimm()))
			}
			pc++
		case OpSth:
			if moveMem {
				err = ExcInvalidInstr
				break
			}
			vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
			if p := ip.fastWrite(vma, 2); p != nil {
				*(*uint16)(p) = uint16(ins.Uimm())
			} else {
				err = ip.Write16(vma, uint16(ins.Uimm()))
			}
			pc++
		case OpStw:
			if moveMem {
				err = ExcInvalidInstr
				break
			}
			vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
			if p := ip.fastWrite(vma, 4); p != nil {
				*(*uint32)(p) = uint32(ins.Uimm())
			} else {
				err = ip.Write32(vma, uint32(ins.Uimm()))
			}
			pc++
		case OpStdw:
			if moveMem {
				err = ExcInvalidInstr
				break
			}
			vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
			if p := ip.fastWrite(vma, 8); p != nil {
				*(*uint64)(p) = uint64(ins.Imm())
			} else {
				err = ip.Write64(vma, uint64(ins.Imm()))
			}
			pc++
		case OpStxb:
			if moveMem {
				err = ExcInvalidInstr
				break
			}
			vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
			if p := ip.fastWrite(vma, 1); p != nil {
				*(*uint8)(p) = uint8(r[ins.Src()])
			} else {
				err = ip.Write8(vma, uint8(r[ins.Src()]))
			}
			pc++
		case OpStxh:
			if moveMem {
				err = ExcInvalidInstr
				break
			}
			vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
			if p := ip.fastWrite(vma, 2); p != nil {
				*(*uint16)(p) = uint16(r[ins.Src()])
			} else {
				err = ip.Write16(vma, uint16(r[ins.Src()]))
			}
			pc++
		case OpStxw:
			if moveMem {
				err = ExcInvalidInstr
				break
			}
			vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
			if p := ip.fastWrite(vma, 4); p != nil {
				*(*uint32)(p) = uint32(r[ins.Src()])
			} else {
				err = ip.Write32(vma, uint32(r[ins.Src()]))
			}
			pc++
		case OpStxdw:
			if moveMem {
				err = ExcInvalidInstr
				break
			}
			vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
			if p := ip.fastWrite(vma, 8); p != nil {
				*(*uint64)(p) = uint64(r[ins.Src()])
			} else {
				err = ip.Write64(vma, uint64(r[ins.Src()]))
			}
			pc++
		case OpAdd32Imm:
			r[ins.Dst()] = ip.signExtension(int32(r[ins.Dst()]) + ins.Imm())
			pc++
		case OpAdd32Reg:
			r[ins.Dst()] = ip.signExtension(int32(r[ins.Dst()]) + int32(r[ins.Src()]))
			pc++
		case OpAdd64Imm:
			r[ins.Dst()] += uint64(ins.Imm())
			pc++
		case OpAdd64Reg:
			r[ins.Dst()] += r[ins.Src()]
			pc++
		case OpSub32Imm:
			if ip.sbpfVersion.SwapSubRegImmOperands() {
				r[ins.Dst()] = ip.signExtension(ins.Imm() - int32(r[ins.Dst()]))
			} else {
				r[ins.Dst()] = ip.signExtension(int32(r[ins.Dst()]) - ins.Imm())
			}
			pc++
		case OpSub32Reg:
			r[ins.Dst()] = ip.signExtension(int32(r[ins.Dst()]) - int32(r[ins.Src()]))
			pc++
		case OpSub64Imm:
			if ip.sbpfVersion.SwapSubRegImmOperands() {
				r[ins.Dst()] = uint64(int64(ins.Imm())) - r[ins.Dst()]
			} else {
				r[ins.Dst()] -= uint64(int64(ins.Imm()))
			}
			pc++
		case OpSub64Reg:
			r[ins.Dst()] -= r[ins.Src()]
			pc++
		case OpMul32Imm:
			r[ins.Dst()] = uint64(int32(r[ins.Dst()]) * ins.Imm())
			pc++
		case OpOr32Imm:
			r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) | ins.Uimm())
			pc++
		case OpOr32Reg:
			r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) | uint32(r[ins.Src()]))
			pc++
		case OpOr64Imm:
			r[ins.Dst()] |= uint64(ins.Imm())
			pc++
		case OpOr64Reg:
			r[ins.Dst()] |= r[ins.Src()]
			pc++
		case OpAnd32Imm:
			r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) & ins.Uimm())
			pc++
		case OpAnd32Reg:
			r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) & uint32(r[ins.Src()]))
			pc++
		case OpAnd64Imm:
			r[ins.Dst()] &= uint64(ins.Imm())
			pc++
		case OpAnd64Reg:
			r[ins.Dst()] &= r[ins.Src()]
			pc++
		case OpLsh32Imm:
			r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) << (ins.Uimm() & 0x1f))
			pc++
		case OpLsh32Reg:
			r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) << (uint32(r[ins.Src()]) & 0x1f))
			pc++
		case OpLsh64Imm:
			r[ins.Dst()] <<= uint64(ins.Imm()) & 0x3f
			pc++
		case OpLsh64Reg:
			r[ins.Dst()] <<= r[ins.Src()] & 0x3f
			pc++
		case OpRsh32Imm:
			r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) >> (ins.Uimm() & 0x1f))
			pc++
		case OpRsh32Reg:
			r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) >> (uint32(r[ins.Src()]) & 0x1f))
			pc++
		case OpRsh64Imm:
			r[ins.Dst()] >>= uint64(ins.Imm()) & 0x3f
			pc++
		case OpRsh64Reg:
			r[ins.Dst()] >>= r[ins.Src()] & 0x3f
			pc++
		case OpXor32Imm:
			r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) ^ ins.Uimm())
			pc++
		case OpXor32Reg:
			r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) ^ uint32(r[ins.Src()]))
			pc++
		case OpXor64Imm:
			r[ins.Dst()] ^= uint64(ins.Imm())
			pc++
		case OpXor64Reg:
			r[ins.Dst()] ^= r[ins.Src()]
			pc++
		case OpMov32Imm:
			r[ins.Dst()] = uint64(ins.Uimm())
			pc++
		case OpMov32Reg:
			if ip.sbpfVersion.ExplicitSignExtensionOfResults() {
				r[ins.Dst()] = uint64(int64(int32(r[ins.Src()])))
			} else {
				r[ins.Dst()] = uint64(uint32(r[ins.Src()]))
			}
			pc++
		case OpMov64Imm:
			r[ins.Dst()] = uint64(ins.Imm())
			pc++
		case OpMov64Reg:
			r[ins.Dst()] = r[ins.Src()]
			pc++
		case OpLddw:
			if ip.sbpfVersion.DisableLddw() {
				err = ExcInvalidInstr
				break
			}
			r[ins.Dst()] = uint64(ins.Uimm()) | (uint64(ip.getSlot(pc+1).Uimm()) << 32)
			pc += 2
		case OpJa:
			pc += int64(ins.Off())
			pc++
		case OpJeqImm:
			if r[ins.Dst()] == uint64(ins.Imm()) {
				pc += int64(ins.Off())
			}
			pc++
		case OpJeqReg:
			if r[ins.Dst()] == r[ins.Src()] {
				pc += int64(ins.Off())
			}
			pc++
		case OpJgtImm:
			if r[ins.Dst()] > uint64(ins.Imm()) {
				pc += int64(ins.Off())
			}
			pc++
		case OpJgtReg:
			if r[ins.Dst()] > r[ins.Src()] {
				pc += int64(ins.Off())
			}
			pc++
		case OpJgeImm:
			if r[ins.Dst()] >= uint64(ins.Imm()) {
				pc += int64(ins.Off())
			}
			pc++
		case OpJgeReg:
			if r[ins.Dst()] >= r[ins.Src()] {
				pc += int64(ins.Off())
			}
			pc++
		case OpJltImm:
			if r[ins.Dst()] < uint64(ins.Imm()) {
				pc += int64(ins.Off())
			}
			pc++
		case OpJltReg:
			if r[ins.Dst()] < r[ins.Src()] {
				pc += int64(ins.Off())
			}
			pc++
		case OpJleImm:
			if r[ins.Dst()] <= uint64(ins.Imm()) {
				pc += int64(ins.Off())
			}
			pc++
		case OpJleReg:
			if r[ins.Dst()] <= r[ins.Src()] {
				pc += int64(ins.Off())
			}
			pc++
		case OpJsetImm:
			if r[ins.Dst()]&uint64(ins.Imm()) != 0 {
				pc += int64(ins.Off())
			}
			pc++
		case OpJsetReg:
			if r[ins.Dst()]&r[ins.Src()] != 0 {
				pc += int64(ins.Off())
			}
			pc++
		case OpJneImm:
			if r[ins.Dst()] != uint64(ins.Imm()) {
				pc += int64(ins.Off())
			}
			pc++
		case OpJneReg:
			if r[ins.Dst()] != r[ins.Src()] {
				pc += int64(ins.Off())
			}
			pc++
		case OpJsgtImm:
			if int64(r[ins.Dst()]) > int64(ins.Imm()) {
				pc += int64(ins.Off())
			}
			pc++
		case OpJsgtReg:
			if int64(r[ins.Dst()]) > int64(r[ins.Src()]) {
				pc += int64(ins.Off())
			}
			pc++
		case OpJsgeImm:
			if int64(r[ins.Dst()]) >= int64(ins.Imm()) {
				pc += int64(ins.Off())
			}
			pc++
		case OpJsgeReg:
			if int64(r[ins.Dst()]) >= int64(r[ins.Src()]) {
				pc += int64(ins.Off())
			}
			pc++
		case OpJsltImm:
			if int64(r[ins.Dst()]) < int64(ins.Imm()) {
				pc += int64(ins.Off())
			}
			pc++
		case OpJsltReg:
			if int64(r[ins.Dst()]) < int64(r[ins.Src()]) {
				pc += int64(ins.Off())
			}
			pc++
		case OpJsleImm:
			if int64(r[ins.Dst()]) <= int64(ins.Imm()) {
				pc += int64(ins.Off())
			}
			pc++
		case OpJsleReg:
			if int64(r[ins.Dst()]) <= int64(r[ins.Src()]) {
				pc += int64(ins.Off())
			}
			pc++
		case OpCall:
			if staticSyscalls {
				if ins.Src() == 0 {
					sc, ok := ip.syscalls(ins.Uimm())
					if !ok {
						err = ExcCallDest{ins.Uimm()}
						break
					}
					flushDue()
					r[0], err = sc.Invoke(ip, r[1], r[2], r[3], r[4], r[5])
					reloadBudget()
					if err != nil {
						err = ExcSyscallError{Err: err}
					}
					pc++
				} else if ins.Src() == 1 {
					targetPC := ip.sbpfVersion.CalculateCallImmTargetPC(pc, ins.Imm())
					if targetPC < 0 || targetPC >= int64(len(ip.text)) {
						err = ExcCallDest{uint32(targetPC)}
						break
					}
					if ok := ip.stack.Push(&r, pc+1); !ok {
						err = ExcCallDepth
					}
					pc = targetPC
				} else {
					err = ExcUnsupportedInstruction
				}
			} else {
				if fastCalls != nil && fastCalls[pc] >= 0 {
					// An internal call that no syscall of this invocation's
					// registry shadows: the lookup below would fail.
					target := int64(fastCalls[pc])
					if !ip.stack.Push(&r, pc+1) {
						err = ExcCallDepth
					}
					pc = target
				} else if sc, ok := ip.syscalls(ins.Uimm()); ok {
					flushDue()
					r[0], err = sc.Invoke(ip, r[1], r[2], r[3], r[4], r[5])
					reloadBudget()
					if err != nil {
						err = ExcSyscallError{Err: err}
					}
					pc++
				} else {
					var target int64
					var ok bool
					if callTargets != nil {
						target = int64(callTargets[pc])
						ok = target >= 0
					} else {
						target, ok = ip.funcs[ins.Uimm()]
					}
					if !ok {
						err = ExcCallDest{ins.Uimm()}
						break
					}
					if !ip.stack.Push(&r, pc+1) {
						err = ExcCallDepth
					}
					pc = target
				}
			}
		case OpExit:
			var ok bool
			pc, ok = ip.stack.Pop(&r)
			if !ok {
				ret = r[0]
				break mainLoop
			}
		case OpMul32Reg:
			if pqr {
				pc, err = ip.executeCold(ins, pc, &r)
				break
			}
			r[ins.Dst()] = uint64(int32(r[ins.Dst()]) * int32(r[ins.Src()]))
			pc++
		case OpMul64Imm:
			if pqr {
				pc, err = ip.executeCold(ins, pc, &r)
				break
			}
			r[ins.Dst()] *= uint64(ins.Imm())
			pc++
		case OpMul64Reg:
			if pqr {
				pc, err = ip.executeCold(ins, pc, &r)
				break
			}
			r[ins.Dst()] *= r[ins.Src()]
			pc++
		case OpDiv32Reg:
			if pqr {
				pc, err = ip.executeCold(ins, pc, &r)
				break
			}
			if src := uint32(r[ins.Src()]); src != 0 {
				r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) / src)
			} else {
				err = ExcDivideByZero
			}
			pc++
		case OpDiv64Imm:
			if pqr {
				pc, err = ip.executeCold(ins, pc, &r)
				break
			}
			r[ins.Dst()] /= uint64(ins.Imm())
			pc++
		case OpDiv64Reg:
			if pqr {
				pc, err = ip.executeCold(ins, pc, &r)
				break
			}
			if src := r[ins.Src()]; src != 0 {
				r[ins.Dst()] /= src
			} else {
				err = ExcDivideByZero
			}
			pc++
		case OpMod32Reg:
			if pqr {
				pc, err = ip.executeCold(ins, pc, &r)
				break
			}
			if src := uint32(r[ins.Src()]); src != 0 {
				r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) % src)
			} else {
				err = ExcDivideByZero
			}
			pc++
		case OpMod64Imm:
			if pqr {
				pc, err = ip.executeCold(ins, pc, &r)
				break
			}
			r[ins.Dst()] %= uint64(ins.Imm())
			pc++
		case OpMod64Reg:
			if pqr {
				pc, err = ip.executeCold(ins, pc, &r)
				break
			}
			if src := r[ins.Src()]; src != 0 {
				r[ins.Dst()] %= src
			} else {
				err = ExcDivideByZero
			}
			pc++
		case OpArsh32Imm:
			r[ins.Dst()] = uint64(uint32(int32(r[ins.Dst()]) >> ins.Uimm()))
			pc++
		case OpArsh32Reg:
			r[ins.Dst()] = uint64(uint32(int32(r[ins.Dst()]) >> uint32(r[ins.Src()])))
			pc++
		case OpArsh64Imm:
			r[ins.Dst()] = uint64(int64(r[ins.Dst()]) >> ins.Imm())
			pc++
		case OpArsh64Reg:
			r[ins.Dst()] = uint64(int64(r[ins.Dst()]) >> (r[ins.Src()]))
			pc++
		default:
			pc, err = ip.executeCold(ins, pc, &r)
			if err == errUnknownOpcode {
				// Preserve the original behaviour for an unknown opcode:
				// a bare (unwrapped) ExcUnsupportedInstruction.
				flushDue()
				return 0, 0, ExcUnsupportedInstruction
			}
		}

		// Post execute
	postExecute:
		if err != nil {
			flushDue()
			if err == cu.ErrComputeExceeded {
				err = ExcOutOfCU
			}
			exc := &Exception{
				PC:     pc,
				Detail: fmt.Errorf("tx: %s, programId: %s - %w:", ip.txSignature, ip.programId, err),
			}
			if IsLongIns(ins.Op()) {
				exc.PC-- // fix reported PC
			}

			return 0, 0, exc
		}
	}

	flushDue()
	// NB: when the loop exits because the meter is exhausted, err is the bare
	// cu.ErrComputeExceeded (not wrapped in an Exception), as before.
	cuConsumed = ip.initialInstrMeter - ip.computeMeter.Remaining()

	return
}

func (ip *Interpreter) signExtension(val int32) uint64 {
	if ip.sbpfVersion.ExplicitSignExtensionOfResults() {
		return uint64(uint32(val))
	} else {
		return uint64(int64(val))
	}
}

func (ip *Interpreter) getSlot(pc int64) Slot {
	return ip.text[pc]
}

func (ip *Interpreter) VMContext() any {
	return ip.vmContext
}

func (ip *Interpreter) HeapMax() uint64 {
	return uint64(len(ip.heap))
}

func (ip *Interpreter) HeapSize() uint64 {
	return ip.heapSize
}

func (ip *Interpreter) UpdateHeapSize(size uint64) {
	ip.heapSize = size
}

var emptyArray [0]byte
var emptySlice = reflect.ValueOf(emptyArray[:]).UnsafePointer()

func (ip *Interpreter) translateInternal(addr uint64, size uint64, write bool) (unsafe.Pointer, error) {
	hi, lo := addr>>32, addr&math.MaxUint32
	switch hi {
	case 0:
		if !ip.sbpfVersion.EnableLowerRodataVaddr() {
			if size == 0 {
				return emptySlice, nil
			}
			return nil, NewExcBadAccess(addr, size, write, "unmapped region")
		}
		if write {
			return nil, NewExcBadAccess(addr, size, write, "write to program")
		}
		if size == 0 {
			return emptySlice, nil
		}
		if addr+size < addr || addr+size > uint64(len(ip.ro)) {
			return nil, NewExcBadAccess(addr, size, write, "out-of-bounds program read")
		}
		return unsafe.Pointer(&ip.ro[addr]), nil
	case VaddrProgram >> 32:
		if ip.sbpfVersion.EnableLowerRodataVaddr() {
			if size == 0 {
				return emptySlice, nil
			}
			return nil, NewExcBadAccess(addr, size, write, "unmapped region")
		}
		if write {
			return nil, NewExcBadAccess(addr, size, write, "write to program")
		}
		if size == 0 {
			return emptySlice, nil
		}
		if lo+size < lo || lo+size > uint64(len(ip.ro)) {
			return nil, NewExcBadAccess(addr, size, write, "out-of-bounds program read")
		}
		return unsafe.Pointer(&ip.ro[lo]), nil
	case VaddrStack >> 32:
		mem := ip.stack.GetFrame(uint32(addr))
		if size > uint64(len(mem)) {
			return nil, NewExcBadAccess(addr, size, write, "out-of-bounds stack access")
		}
		if size == 0 {
			return emptySlice, nil
		}
		if write {
			off := StackMax - uint64(len(mem))
			ip.dirtyLo[VaddrStack>>32] = min(ip.dirtyLo[VaddrStack>>32], off)
			ip.dirtyHi[VaddrStack>>32] = max(ip.dirtyHi[VaddrStack>>32], off+size)
		}
		return unsafe.Pointer(&mem[0]), nil
	case VaddrHeap >> 32:
		if size == 0 {
			return emptySlice, nil
		}
		if lo+size < lo || lo+size > uint64(len(ip.heap)) {
			return nil, NewExcBadAccess(addr, size, write, "out-of-bounds heap access")
		}
		if write {
			ip.dirtyLo[VaddrHeap>>32] = min(ip.dirtyLo[VaddrHeap>>32], lo)
			ip.dirtyHi[VaddrHeap>>32] = max(ip.dirtyHi[VaddrHeap>>32], lo+size)
		}
		return unsafe.Pointer(&ip.heap[lo]), nil
	case VaddrInput >> 32:
		if size == 0 {
			return emptySlice, nil
		}
		if len(ip.inputRegions) != 0 {
			// Check recently mapped regions before searching the region table.
			reg := &ip.regions[VaddrInput>>32]
			limit := reg.rlen
			if write {
				limit = reg.wlen
			}
			if limit != 0 && lo >= reg.start {
				if off := lo - reg.start; off+size >= off && off+size <= limit {
					return unsafe.Add(reg.base, off), nil
				}
			}
			for i := uint64(0); i < ip.inCacheCount; i++ {
				c := &ip.inCache[i]
				clim := c.rlen
				if write {
					clim = c.wlen
				}
				if clim != 0 && lo >= c.start {
					if off := lo - c.start; off+size >= off && off+size <= clim {
						return unsafe.Add(c.base, off), nil
					}
				}
			}
			return ip.translateInputRegion(lo, size, write)
		}
		if lo+size < lo || lo+size > uint64(len(ip.input)) {
			return nil, NewExcBadAccess(addr, size, write, "out-of-bounds input access")
		}
		return unsafe.Pointer(&ip.input[lo]), nil
	default:
		if size == 0 {
			return emptySlice, nil
		}
		return nil, NewExcBadAccess(addr, size, write, "unmapped region")
	}
}

// inputRegionIndex returns the index of the input region whose reserved
// address range holds offset, or -1. Regions are sorted by Offset and do not
// overlap.
//
// With direct mapping this runs for every load and store that leaves the
// region the interpreter has cached, which is several times per instruction of
// a program walking its accounts. Such accesses cluster, so the region found
// last time is tried first; otherwise a plain binary search over the slice,
// with no callback and no copies of the 80-byte elements.
func (ip *Interpreter) inputRegionIndex(offset uint64) int {
	regions := ip.inputRegions
	n := len(regions)
	if n == 0 {
		return -1
	}
	if h0 := ip.inputRegionHint; h0 >= 0 && h0 < n {
		r := &regions[h0]
		if offset >= r.Offset && offset < r.Offset+r.AddressSpaceReserved {
			return h0
		}
	}
	if h1 := ip.inputRegionHints[0]; h1 < n {
		r := &regions[h1]
		if offset >= r.Offset && offset < r.Offset+r.AddressSpaceReserved {
			ip.inputRegionHints[0] = ip.inputRegionHint
			ip.inputRegionHint = h1
			return h1
		}
	}
	if h2 := ip.inputRegionHints[1]; h2 < n {
		r := &regions[h2]
		if offset >= r.Offset && offset < r.Offset+r.AddressSpaceReserved {
			ip.inputRegionHints[1] = ip.inputRegionHints[0]
			ip.inputRegionHints[0] = ip.inputRegionHint
			ip.inputRegionHint = h2
			return h2
		}
	}
	if h3 := ip.inputRegionHints[2]; h3 < n {
		r := &regions[h3]
		if offset >= r.Offset && offset < r.Offset+r.AddressSpaceReserved {
			ip.inputRegionHints[2] = ip.inputRegionHints[1]
			ip.inputRegionHints[1] = ip.inputRegionHints[0]
			ip.inputRegionHints[0] = ip.inputRegionHint
			ip.inputRegionHint = h3
			return h3
		}
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		region := &regions[mid]
		switch {
		case offset < region.Offset:
			hi = mid
		case offset >= region.Offset+region.AddressSpaceReserved:
			lo = mid + 1
		default:
			ip.inputRegionHints[2] = ip.inputRegionHints[1]
			ip.inputRegionHints[1] = ip.inputRegionHints[0]
			ip.inputRegionHints[0] = ip.inputRegionHint
			ip.inputRegionHint = mid
			return mid
		}
	}
	return -1
}

func (ip *Interpreter) evictInputCache(start uint64) {
	if ip.regions[VaddrInput>>32].start == start {
		ip.regions[VaddrInput>>32] = emptyRegion
	}
	for i := 0; i < int(ip.inCacheCount); i++ {
		if ip.inCache[i].start == start {
			last := int(ip.inCacheCount) - 1
			ip.inCache[i] = ip.inCache[last]
			ip.inCache[last] = emptyRegion
			ip.inCacheCount = uint64(last)
			return
		}
	}
}

func (ip *Interpreter) translateInputRegion(offset, size uint64, write bool) (unsafe.Pointer, error) {
	idx := ip.inputRegionIndex(offset)
	if idx < 0 {
		return nil, NewExcBadAccess(VaddrInput+offset, size, write, "unmapped input region")
	}

	region := &ip.inputRegions[idx]
	regionOffset := offset - region.Offset
	requestedLen := regionOffset + size
	if requestedLen < regionOffset || requestedLen > region.AddressSpaceReserved {
		return nil, NewExcBadAccess(VaddrInput+offset, size, write, "out-of-bounds input access")
	}
	if write && (!region.Writable || requestedLen > region.RegionSize) {
		if region.OnWrite != nil {
			// Evict only this region so the other primed accounts stay hot in inCache.
			ip.evictInputCache(region.Offset)
			if err := region.OnWrite(region, requestedLen); err != nil {
				return nil, err
			}
		} else if region.CanWrite && ip.inputOnWrite != nil {
			ip.evictInputCache(region.Offset)
			if err := ip.inputOnWrite(ip.vmContext, region, requestedLen); err != nil {
				return nil, err
			}
		}
	}
	if requestedLen > region.RegionSize {
		if !write || !region.Writable {
			return nil, NewExcBadAccess(VaddrInput+offset, size, write, "out-of-bounds input access")
		}
		ip.evictInputCache(region.Offset)
		region.RegionSize = region.AddressSpaceReserved
	}
	if write && !region.Writable {
		return nil, NewExcBadAccess(VaddrInput+offset, size, write, "write to readonly input region")
	}
	var base unsafe.Pointer
	if region.Data != nil {
		if requestedLen > uint64(len(region.Data)) {
			return nil, NewExcBadAccess(VaddrInput+offset, size, write, "out-of-bounds input access")
		}
		base = unsafe.Pointer(unsafe.SliceData(region.Data))
	} else {
		hostOffset := region.HostOffset + regionOffset
		if hostOffset < region.HostOffset || hostOffset+size < hostOffset || hostOffset+size > uint64(len(ip.input)) {
			return nil, NewExcBadAccess(VaddrInput+offset, size, write, "out-of-bounds input access")
		}
		base = unsafe.Pointer(&ip.input[region.HostOffset])
	}
	// Cache this region for the interpreter's fast path (one-entry cache,
	// same idea as Agave's MappingCache). Only the currently mapped
	// RegionSize bytes are exposed; anything beyond takes the slow path
	// again so that OnWrite / growth semantics are preserved.
	cacheLen := min(region.RegionSize, region.AddressSpaceReserved)
	if region.Data == nil {
		cacheLen = min(cacheLen, uint64(len(ip.input))-region.HostOffset)
	} else {
		cacheLen = min(cacheLen, uint64(len(region.Data)))
	}
	if cacheLen != 0 {
		cached := memRegion{base: base, start: region.Offset, rlen: cacheLen}
		if region.Writable {
			cached.wlen = cacheLen
		}
		if old := ip.regions[VaddrInput>>32]; old.rlen != 0 && old.start != cached.start {
			cnt := int(ip.inCacheCount)
			placed := false
			for i := 0; i < cnt; i++ {
				if ip.inCache[i].start == old.start {
					ip.inCache[i] = old
					placed = true
					break
				}
			}
			if !placed {
				if cnt < numInputCache {
					ip.inCache[cnt] = old
					ip.inCacheCount = uint64(cnt + 1)
				} else {
					copy(ip.inCache[1:], ip.inCache[:numInputCache-1])
					ip.inCache[0] = old
				}
			}
		}
		for i := 0; i < int(ip.inCacheCount); i++ {
			if ip.inCache[i].start == cached.start {
				last := int(ip.inCacheCount) - 1
				ip.inCache[i] = ip.inCache[last]
				ip.inCache[last] = emptyRegion
				ip.inCacheCount = uint64(last)
				break
			}
		}
		ip.regions[VaddrInput>>32] = cached
	}
	return unsafe.Add(base, regionOffset), nil
}

func (ip *Interpreter) TranslateInput(addr uint64, size uint64) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	if addr < VaddrInput {
		return nil, NewExcBadAccess(addr, size, false, "unmapped input region")
	}
	offset := addr - VaddrInput
	if len(ip.inputRegions) != 0 {
		idx := ip.inputRegionIndex(offset)
		if idx < 0 {
			return nil, NewExcBadAccess(addr, size, false, "unmapped input region")
		}
		region := ip.inputRegions[idx]
		regionOffset := offset - region.Offset
		if regionOffset+size < regionOffset || regionOffset+size > region.AddressSpaceReserved {
			return nil, NewExcBadAccess(addr, size, false, "out-of-bounds input access")
		}
		if region.Data != nil {
			if regionOffset+size > uint64(len(region.Data)) {
				return nil, NewExcBadAccess(addr, size, false, "out-of-bounds input access")
			}
			return region.Data[regionOffset : regionOffset+size], nil
		}
		hostOffset := region.HostOffset + regionOffset
		if hostOffset < region.HostOffset || hostOffset+size < hostOffset || hostOffset+size > uint64(len(ip.input)) {
			return nil, NewExcBadAccess(addr, size, false, "out-of-bounds input access")
		}
		return ip.input[hostOffset : hostOffset+size], nil
	}
	if offset+size < offset || offset+size > uint64(len(ip.input)) {
		return nil, NewExcBadAccess(addr, size, false, "out-of-bounds input access")
	}
	return ip.input[offset : offset+size], nil
}

// SetInputRegionData replaces a region's backing and write-fault handler together.
// CPI ownership changes can install or revoke growth/COW permission, so a nil
// handler must clear the previous one as well as invalidate cached permissions.
func (ip *Interpreter) SetInputRegionData(addr uint64, data []byte, length uint64, writable bool, onWrite func(*InputRegion, uint64) error) bool {
	if addr < VaddrInput || len(ip.inputRegions) == 0 {
		return false
	}
	idx := ip.inputRegionIndex(addr - VaddrInput)
	if idx < 0 {
		return false
	}
	region := &ip.inputRegions[idx]
	if addr != VaddrInput+region.Offset || length > region.AddressSpaceReserved {
		return false
	}
	region.Data = data
	region.OnWrite = onWrite
	region.RegionSize = length
	region.Writable = writable
	ip.regions[VaddrInput>>32] = emptyRegion
	clear(ip.inCache[:ip.inCacheCount])
	ip.inCacheCount = 0
	ip.needReprime = true
	return true
}

func (ip *Interpreter) SetInputRegionLength(addr uint64, length uint64, writable bool) bool {
	return ip.SetInputRegionData(addr, nil, length, writable, nil)
}

func (ip *Interpreter) Translate(addr uint64, size uint64, write bool) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}

	ptr, err := ip.translateInternal(addr, size, write)
	if err != nil {
		// The arguments are the cost here, not the logging: runtime.Caller
		// unwinds the stack and FuncForPC looks up a symbol, and Go evaluates
		// both before Debugf can discard the line. A node runs at error level,
		// so every failed translate paid for a line nobody read. A failed
		// translate ends the program with an access violation, which is
		// ordinary for failing mainnet transactions and common in conformance
		// fixtures.
		if mlog.Log.DebugEnabled() {
			pc, filename, line, _ := runtime.Caller(1)
			mlog.Log.Debugf("[error] in %s[%s:%d] %v. calling translate on addr = %x, size = %d", runtime.FuncForPC(pc).Name(), filename, line, err, addr, size)
		}
		return nil, err
	}

	mem := unsafe.Slice((*uint8)(ptr), size)
	return mem, nil
}

func (ip *Interpreter) DueInstrCount() uint64 {
	return ip.dueInstrCount
}

func (ip *Interpreter) PrevInstrMeter() uint64 {
	return ip.prevInstrMeter
}

func (ip *Interpreter) SetPrevInstrMeter(num uint64) {
	ip.prevInstrMeter = num
}

func (ip *Interpreter) ComputeMeter() *cu.ComputeMeter {
	return ip.computeMeter
}

func (ip *Interpreter) Read(addr uint64, p []byte) error {
	ptr, err := ip.translateInternal(addr, uint64(len(p)), false)
	if err != nil {
		return err
	}
	mem := unsafe.Slice((*uint8)(ptr), len(p))
	copy(p, mem)
	return nil
}

func (ip *Interpreter) Read8(addr uint64) (uint8, error) {
	ptr, err := ip.translateInternal(addr, 1, false)
	if err != nil {
		return 0, err
	}
	return *(*uint8)(ptr), nil
}

func (ip *Interpreter) Read16(addr uint64) (uint16, error) {
	ptr, err := ip.translateInternal(addr, 2, false)
	if err != nil {
		return 0, err
	}
	return *(*uint16)(ptr), nil
}

func (ip *Interpreter) Read32(addr uint64) (uint32, error) {
	ptr, err := ip.translateInternal(addr, 4, false)
	if err != nil {
		return 0, err
	}
	return *(*uint32)(ptr), nil
}

func (ip *Interpreter) Read64(addr uint64) (uint64, error) {
	ptr, err := ip.translateInternal(addr, 8, false)
	if err != nil {
		return 0, err
	}
	return *(*uint64)(ptr), nil
}

func (ip *Interpreter) Write(addr uint64, p []byte) error {
	ptr, err := ip.translateInternal(addr, uint64(len(p)), true)
	if err != nil {
		return err
	}
	mem := unsafe.Slice((*uint8)(ptr), len(p))
	copy(mem, p)
	return nil
}

func (ip *Interpreter) Write8(addr uint64, x uint8) error {
	ptr, err := ip.translateInternal(addr, 1, true)
	if err != nil {
		return err
	}
	*(*uint8)(ptr) = x
	return nil
}

func (ip *Interpreter) Write16(addr uint64, x uint16) error {
	ptr, err := ip.translateInternal(addr, 2, true)
	if err != nil {
		return err
	}
	*(*uint16)(ptr) = x
	return nil
}

func (ip *Interpreter) Write32(addr uint64, x uint32) error {
	ptr, err := ip.translateInternal(addr, 4, true)
	if err != nil {
		return err
	}
	*(*uint32)(ptr) = x
	return nil
}

func (ip *Interpreter) Write64(addr uint64, x uint64) error {
	ptr, err := ip.translateInternal(addr, 8, true)
	if err != nil {
		return err
	}
	*(*uint64)(ptr) = x
	return nil
}

// executeCold handles the less frequently executed opcodes. Keeping them out of
// Run keeps that function below the compiler's "big function" threshold so the
// hot helpers (metering, fast memory translation, stack push/pop) stay inlinable.
func (ip *Interpreter) executeCold(ins Slot, pc int64, r *[16]uint64) (int64, error) {
	var err error
	switch ins.Op() {
	// In v2 these encodings are memory operations, not MUL/DIV/MOD.
	// Run dispatches their non-v2 arithmetic forms on the hot path.
	case OpLd1BReg:
		if !ip.sbpfVersion.MoveMemoryInstructionClasses() {
			err = ExcInvalidInstr
			break
		}
		vma := uint64(int64(r[ins.Src()]) + int64(ins.Off()))
		var v uint8
		v, err = ip.Read8(vma)
		r[ins.Dst()] = uint64(v)
		pc++
	case OpSt1BImm:
		if !ip.sbpfVersion.MoveMemoryInstructionClasses() {
			err = ExcInvalidInstr
			break
		}
		vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
		err = ip.Write8(vma, uint8(ins.Uimm()))
		pc++
	case OpSt1BReg:
		if !ip.sbpfVersion.MoveMemoryInstructionClasses() {
			err = ExcInvalidInstr
			break
		}
		vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
		err = ip.Write8(vma, uint8(r[ins.Src()]))
		pc++
	case OpLd2BReg:
		if !ip.sbpfVersion.MoveMemoryInstructionClasses() {
			err = ExcInvalidInstr
			break
		}
		vma := uint64(int64(r[ins.Src()]) + int64(ins.Off()))
		var v uint16
		v, err = ip.Read16(vma)
		r[ins.Dst()] = uint64(v)
		pc++
	case OpSt2BImm:
		if !ip.sbpfVersion.MoveMemoryInstructionClasses() {
			err = ExcInvalidInstr
			break
		}
		vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
		err = ip.Write16(vma, uint16(ins.Uimm()))
		pc++
	case OpSt2BReg:
		if !ip.sbpfVersion.MoveMemoryInstructionClasses() {
			err = ExcInvalidInstr
			break
		}
		vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
		err = ip.Write16(vma, uint16(r[ins.Src()]))
		pc++
	case OpLd8BReg:
		if !ip.sbpfVersion.MoveMemoryInstructionClasses() {
			err = ExcInvalidInstr
			break
		}
		vma := uint64(int64(r[ins.Src()]) + int64(ins.Off()))
		var v uint64
		v, err = ip.Read64(vma)
		r[ins.Dst()] = v
		pc++
	case OpSt8BImm:
		if !ip.sbpfVersion.MoveMemoryInstructionClasses() {
			err = ExcInvalidInstr
			break
		}
		vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
		err = ip.Write64(vma, uint64(ins.Imm()))
		pc++
	case OpSt8BReg:
		if !ip.sbpfVersion.MoveMemoryInstructionClasses() {
			err = ExcInvalidInstr
			break
		}
		vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
		err = ip.Write64(vma, r[ins.Src()])
		pc++
	case OpDiv32Imm:
		r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) / ins.Uimm())
		pc++
	case OpLd4BReg:
		if !ip.sbpfVersion.MoveMemoryInstructionClasses() {
			err = ExcInvalidInstr
			break
		}
		vma := uint64(int64(r[ins.Src()]) + int64(ins.Off()))
		var v uint32
		v, err = ip.Read32(vma)
		r[ins.Dst()] = uint64(v)
		pc++
	case OpSt4BReg:
		if !ip.sbpfVersion.MoveMemoryInstructionClasses() {
			err = ExcInvalidInstr
			break
		}
		vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
		err = ip.Write32(vma, uint32(r[ins.Src()]))
		pc++
	case OpLmul32Imm:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) * ins.Uimm())
		pc++
	case OpLmul32Reg:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) * uint32(r[ins.Src()]))
		pc++
	case OpLmul64Imm:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		r[ins.Dst()] *= uint64(int64(ins.Imm()))
		pc++
	case OpLmul64Reg:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		r[ins.Dst()] *= r[ins.Src()]
		pc++
	case OpUhmul64Imm:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		dst128 := wide.Uint128FromUint64(r[ins.Dst()])
		imm128 := wide.Uint128FromUint64(uint64(ins.Uimm()))
		r[ins.Dst()] = dst128.Mul(imm128).RShiftN(64).Uint64()
		pc++
	case OpUhmul64Reg:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		dst128 := wide.Uint128FromUint64(r[ins.Dst()])
		regSrc128 := wide.Uint128FromUint64(r[ins.Src()])
		r[ins.Dst()] = dst128.Mul(regSrc128).RShiftN(64).Uint64()
		pc++
	case OpShmul64Imm:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		dst128 := wide.Int128FromInt64(int64(r[ins.Dst()]))
		imm128 := wide.Int128FromInt64(int64(ins.Imm()))
		r[ins.Dst()] = dst128.Mul(imm128).Uint128().RShiftN(64).Uint64()
		pc++
	case OpShmul64Reg:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		dst128 := wide.Int128FromInt64(int64(r[ins.Dst()]))
		src128 := wide.Int128FromInt64(int64(r[ins.Src()]))
		r[ins.Dst()] = dst128.Mul(src128).Uint128().RShiftN(64).Uint64()
		pc++
	case OpUdiv32Imm:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) / ins.Uimm())
		pc++
	case OpUdiv32Reg:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		if src := uint32(r[ins.Src()]); src != 0 {
			r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) / src)
		} else {
			err = ExcDivideByZero
		}
		pc++
	case OpUdiv64Imm:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		r[ins.Dst()] /= uint64(ins.Uimm())
		pc++
	case OpUdiv64Reg:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		if src := r[ins.Src()]; src != 0 {
			r[ins.Dst()] /= src
		} else {
			err = ExcDivideByZero
		}
		pc++
	case OpUrem32Imm:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) % ins.Uimm())
		pc++
	case OpUrem32Reg:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		if src := r[ins.Src()]; src != 0 {
			r[ins.Dst()] = uint64(r[ins.Dst()] % src)
		} else {
			err = ExcDivideByZero
		}
		pc++
	case OpUrem64Imm:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		r[ins.Dst()] %= uint64(ins.Uimm())
		pc++
	case OpUrem64Reg:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		if src := r[ins.Src()]; src != 0 {
			r[ins.Dst()] %= r[ins.Src()]
		} else {
			err = ExcDivideByZero
		}
		pc++
	case OpSdiv32Imm:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		if int32(r[ins.Dst()]) == math.MinInt32 && ins.Imm() == -1 {
			err = ExcDivideOverflow
			break
		}
		r[ins.Dst()] = uint64(uint32(int32(r[ins.Dst()]) / ins.Imm()))
		pc++
	case OpSdiv32Reg:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		if src := int32(r[ins.Src()]); src != 0 {
			if int32(r[ins.Dst()]) == math.MinInt32 && src == -1 {
				err = ExcDivideOverflow
				break
			}
			r[ins.Dst()] = uint64(uint32(int32(r[ins.Dst()]) / src))
		} else {
			err = ExcDivideByZero
			break
		}
		pc++
	case OpSdiv64Imm:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		if int64(r[ins.Dst()]) == math.MinInt64 && ins.Imm() == -1 {
			err = ExcDivideOverflow
			break
		}
		r[ins.Dst()] = uint64(int64(r[ins.Dst()]) / int64(ins.Imm()))
		pc++
	case OpSdiv64Reg:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		if src := int64(r[ins.Src()]); src != 0 {
			if int64(r[ins.Dst()]) == math.MinInt64 && src == -1 {
				err = ExcDivideOverflow
				break
			}
			r[ins.Dst()] = uint64(int64(r[ins.Dst()]) / src)
		} else {
			err = ExcDivideByZero
			break
		}
		pc++
	case OpSrem32Imm:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		if int32(r[ins.Dst()]) == math.MinInt32 && ins.Imm() == -1 {
			err = ExcDivideOverflow
			break
		}
		r[ins.Dst()] = uint64(uint32(int32(r[ins.Dst()]) % ins.Imm()))
		pc++
	case OpSrem32Reg:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		if src := int32(r[ins.Src()]); src != 0 {
			if int32(r[ins.Dst()]) == math.MinInt32 && src == -1 {
				err = ExcDivideOverflow
				break
			}
			r[ins.Dst()] = uint64(uint32(int32(r[ins.Dst()]) % int32(r[ins.Src()])))
		} else {
			err = ExcDivideByZero
			break
		}
		pc++
	case OpSrem64Imm:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		if int64(r[ins.Dst()]) == math.MinInt64 && ins.Imm() == -1 {
			err = ExcDivideOverflow
			break
		}
		r[ins.Dst()] = uint64(int64(r[ins.Dst()]) % int64(ins.Imm()))
		pc++
	case OpSrem64Reg:
		if !ip.sbpfVersion.EnablePqr() {
			err = ExcInvalidInstr
			break
		}
		if src := int64(r[ins.Src()]); src != 0 {
			if int64(r[ins.Dst()]) == math.MinInt64 && src == -1 {
				err = ExcDivideOverflow
				break
			}
			r[ins.Dst()] = uint64(int64(r[ins.Dst()]) % int64(r[ins.Src()]))
		} else {
			err = ExcDivideByZero
			break
		}
		pc++
	case OpNeg32:
		if ip.sbpfVersion.DisableNeg() {
			err = ExcInvalidInstr
			break
		}
		r[ins.Dst()] = uint64(-int32(r[ins.Dst()]))
		pc++
	case OpNeg64:
		if !ip.sbpfVersion.DisableNeg() {
			r[ins.Dst()] = uint64(-int64(r[ins.Dst()]))
			pc++
		} else if ip.sbpfVersion.MoveMemoryInstructionClasses() {
			// OpSt4BImm
			vma := uint64(int64(r[ins.Dst()]) + int64(ins.Off()))
			err = ip.Write32(vma, ins.Uimm())
			pc++
		}
	case OpMod32Imm:
		r[ins.Dst()] = uint64(uint32(r[ins.Dst()]) % ins.Uimm())
		pc++
	case OpHor64Imm:
		if !ip.sbpfVersion.DisableLddw() {
			err = ExcInvalidInstr
			break
		}
		r[ins.Dst()] |= uint64(ins.Uimm()) << 32
		pc++
	case OpLe:
		if ip.sbpfVersion.DisableLe() {
			err = ExcInvalidInstr
			break
		}
		switch ins.Uimm() {
		case 16:
			r[ins.Dst()] &= math.MaxUint16
		case 32:
			r[ins.Dst()] &= math.MaxUint32
		case 64:
			r[ins.Dst()] &= math.MaxUint64
		default:
			err = ExcUnsupportedInstruction
		}
		pc++
	case OpBe:
		switch ins.Uimm() {
		case 16:
			r[ins.Dst()] = uint64(bits.ReverseBytes16(uint16(r[ins.Dst()])))
		case 32:
			r[ins.Dst()] = uint64(bits.ReverseBytes32(uint32(r[ins.Dst()])))
		case 64:
			r[ins.Dst()] = bits.ReverseBytes64(r[ins.Dst()])
		default:
			err = ExcUnsupportedInstruction
		}
		pc++
	case OpCallx:
		var target uint64
		if ip.sbpfVersion.CallXUsesSrcReg() {
			target = r[ins.Src()]
		} else if ip.sbpfVersion.CallXUsesDstReg() {
			target = r[ins.Dst()]
		} else {
			target = r[ins.Uimm()]
		}

		if target < ip.textVA || target >= VaddrStack || target >= ip.textVA+uint64(len(ip.text)*8) {
			err = NewExcBadAccess(target, 8, false, "jump out-of-bounds")
			break
		}
		targetPC := int64((target - ip.textVA) / 8)
		if ok := ip.stack.Push(r, pc+1); !ok {
			err = ExcCallDepth
			break
		}
		pc = targetPC
	default:
		err = errUnknownOpcode
	}
	return pc, err
}

// errUnknownOpcode is an internal sentinel returned by executeCold for an
// opcode that is not handled by either switch; Run turns it into the bare
// ExcUnsupportedInstruction return of the original implementation.
var errUnknownOpcode = errors.New("unknown opcode")
