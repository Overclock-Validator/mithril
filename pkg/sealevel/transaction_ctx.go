package sealevel

import (
	"github.com/Overclock-Validator/mithril/pkg/accounts"
	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/arena"
	"github.com/Overclock-Validator/mithril/pkg/safemath"
	"github.com/Overclock-Validator/wide"
	"github.com/gagliardetto/solana-go"
	"sync"
	"unsafe"
)

// One per tx processor.
var BorrowedAccountArenas []*arena.Arena[BorrowedAccount]

type TxReturnData struct {
	programId solana.PublicKey
	data      []byte
}

type TransactionAccounts struct {
	Accounts  []*accounts.Account
	Shared    []bool
	Locked    []bool
	Touched   []bool
	AcctMetas []*AccountMeta
	// OnFirstWriteClone, when set, receives the deep copy installed by a
	// shared account's first write, and SetData then deep-copies too, so the
	// callback always sees detached old data. Replay does not set it; the
	// replacement tests use it as the reference deep-copy path that the
	// header-only path must match.
	OnFirstWriteClone func(*accounts.Account)
	// OnFirstWriteDetach observes each shared account's first write: its old
	// data length and the data bytes copied, which is zero when SetData
	// replaces all data. It is telemetry only and must not touch tx state.
	OnFirstWriteDetach func(oldDataLen, copiedBytes uint64)
	// Originals[idx]: the shared account idx referred to before its first write,
	// kept only when RecordWriteOriginals is set (nil otherwise).
	Originals []*accounts.Account
	// NoPooledBuffers makes writes copy to the heap. Simulations and private
	// replays set it, so they do not empty the pools the node's replay uses.
	NoPooledBuffers bool
	// pooledCowBufs tracks >=32 KiB COW buffers allocated from cowBufPools so
	// failed transactions can recycle them without zeroing or GC churn.
	pooledCowBufs []pooledCowBuf
}

type pooledCowBuf struct {
	txAcctIdx uint16
	bucket    uint8
	holder    *[]byte
}

const (
	cowPoolMinSize = 32 << 10       // 32 KiB (Go mallocgcLarge boundary)
	cowPoolMaxSize = 10<<20 + 16384 // >10 MiB max Solana account size
)

// 18 fine-grained size classes (<=1.33x rounding vs 2.5x for powers of 2).
var cowBucketSizes = [18]int{
	32 << 10, 48 << 10, 64 << 10, 96 << 10,
	128 << 10, 192 << 10, 256 << 10, 384 << 10,
	512 << 10, 768 << 10, 1 << 20, 1536 << 10,
	2 << 20, 3 << 20, 4 << 20, 6 << 20,
	8 << 20, cowPoolMaxSize,
}

// Per-bucket channel capacity: at most about 82 MiB over all 18 buckets. Channels
// rather than sync.Pool, which every collection would empty.
var cowBucketCaps = [18]int{
	32, 24, 24, 16,
	16, 12, 12, 8,
	8, 6, 6, 4,
	4, 2, 2, 1,
	1, 1,
}

var (
	cowBufChans    [18]chan *[]byte
	cowPrefaultReq chan int
	cowPoolOnce    sync.Once
)

func initCowPools() {
	cowPoolOnce.Do(func() {
		for i := range cowBufChans {
			cowBufChans[i] = make(chan *[]byte, cowBucketCaps[i])
		}
		cowPrefaultReq = make(chan int, 64)
		go cowPrefaultWorker()
	})
}

func cowPrefaultWorker() {
	for b := range cowPrefaultReq {
		ch := cowBufChans[b]
		sz := cowBucketSizes[b]
		// Top up bucket off the TxLoop critical path so workers avoid
		// mheap.lock + memclrNoHeapPointers + Linux page faults.
		target := min(cap(ch), 4)
		if sz > 1<<20 {
			target = min(cap(ch), 2)
		}
	fill:
		for len(ch) < target {
			buf := make([]byte, sz)
			// Touch one byte per 4 KiB page off the critical path to commit pages now.
			for off := 0; off < sz; off += 4096 {
				buf[off] = 0
			}
			select {
			case ch <- &buf:
			default: // filled meanwhile
				break fill
			}
		}
	}
}

func cowPoolBucket(n int) (int, int) {
	if n < cowPoolMinSize || n > cowPoolMaxSize {
		return -1, 0
	}
	// Binary/linear scan over 18 entries (~4ns).
	lo, hi := 0, len(cowBucketSizes)-1
	for lo < hi {
		mid := (lo + hi) >> 1
		if cowBucketSizes[mid] < n {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, cowBucketSizes[lo]
}

func allocCowBuf(n int) (*[]byte, int) {
	// A buffer much larger than the account would stay with it, uncounted, for
	// as long as the account is retained.
	b, sz := cowPoolBucket(n)
	if b < 0 || sz-n > n/8 {
		return nil, -1
	}
	initCowPools()
	ch := cowBufChans[b]
	select {
	case h := <-ch:
		if len(ch) <= 1 && sz <= 2<<20 {
			select {
			case cowPrefaultReq <- b:
			default:
			}
		}
		return h, b
	default:
		if sz <= 2<<20 {
			select {
			case cowPrefaultReq <- b:
			default:
			}
		}
		buf := make([]byte, sz)
		return &buf, b
	}
}

// recycleCowBuf returns a previously pooled COW buffer to its persistent bucket channel.
func recycleCowBuf(bucket uint8, holder *[]byte) {
	if holder == nil || int(bucket) >= len(cowBufChans) {
		return
	}
	initCowPools()
	select {
	case cowBufChans[bucket] <- holder:
	default:
	}
}

// ReleaseFailedPooledBufs returns large COW buffers allocated during a failed
// transaction back to cowBufPools. Must ONLY be called when txAccounts will
// never be published to the slot overlay.
func (txAccounts *TransactionAccounts) ReleaseFailedPooledBufs() {
	for i := range txAccounts.pooledCowBufs {
		p := txAccounts.pooledCowBufs[i]
		if p.holder != nil {
			recycleCowBuf(p.bucket, p.holder)
			txAccounts.pooledCowBufs[i].holder = nil
		}
	}
	txAccounts.pooledCowBufs = txAccounts.pooledCowBufs[:0]
}

// ReleaseReplacedPooledBufs returns the buffers that no account of a successful
// transaction refers to any more, because a resize replaced them. A buffer that
// was published belongs to its account from then on: early executions, the bank
// hash, folds and queries may read that account long after a later transaction
// replaced it, so the buffer is left to the garbage collector.
func (txAccounts *TransactionAccounts) ReleaseReplacedPooledBufs() {
	for i := range txAccounts.pooledCowBufs {
		p := &txAccounts.pooledCowBufs[i]
		if p.holder == nil {
			continue
		}
		if acct := txAccounts.Accounts[p.txAcctIdx]; acct == nil || unsafe.SliceData(acct.Data) != unsafe.SliceData(*p.holder) {
			recycleCowBuf(p.bucket, p.holder)
		}
		p.holder = nil
	}
	txAccounts.pooledCowBufs = txAccounts.pooledCowBufs[:0]
}

// RecordWriteOriginals makes transaction accounts keep the shared version each
// account had before its first write, so a commit can tell which writes left an
// account unchanged (replay's work-ahead unchanged-account learning).
var RecordWriteOriginals bool

type TransactionCtx struct {
	InstructionTrace         []InstructionCtx
	InstructionStack         []uint64
	RetData                  TxReturnData
	AccountKeys              []solana.PublicKey
	Accounts                 TransactionAccounts
	ExecutableAccounts       []BorrowedAccount
	InstructionTraceCapacity uint64
	AccountsResizeDelta      int64
	Rent                     SysvarRent
	HeapSize                 uint32
	AllInstructions          []Instruction
	ComputeBudgetLimits      *ComputeBudgetLimits
	Signature                solana.Signature
	ModifiedStakeAccts       bool
	ModifiedVoteAccts        bool
	NonceAcctAdvanced        bool
	BorrowedAccountArena     *arena.Arena[BorrowedAccount]
}

func NewTransactionAccounts(accts []accounts.Account) *TransactionAccounts {
	transactionAccts := new(TransactionAccounts)

	transactionAccts.Accounts = make([]*accounts.Account, 0, len(accts))
	transactionAccts.Shared = make([]bool, len(accts))
	for _, acct := range accts {
		a := acct
		transactionAccts.Accounts = append(transactionAccts.Accounts, &a)
	}

	transactionAccts.Locked = make([]bool, len(accts), len(accts))
	transactionAccts.Touched = make([]bool, len(accts), len(accts))

	return transactionAccts
}

func NewTransactionAccountsFromRefs(accts []*accounts.Account, shared []bool) *TransactionAccounts {
	if len(accts) != len(shared) {
		panic("transaction accounts/shared flags length mismatch")
	}

	transactionAccts := new(TransactionAccounts)

	transactionAccts.Accounts = append(make([]*accounts.Account, 0, len(accts)), accts...)
	transactionAccts.Shared = append(make([]bool, 0, len(shared)), shared...)
	transactionAccts.Locked = make([]bool, len(accts), len(accts))
	transactionAccts.Touched = make([]bool, len(accts), len(accts))
	if RecordWriteOriginals {
		transactionAccts.Originals = make([]*accounts.Account, len(accts))
	}

	return transactionAccts
}

func NewTransactionCtx(txAccts TransactionAccounts, instrStackCapacity uint64, instrTraceCapacity uint64) *TransactionCtx {
	txCtx := new(TransactionCtx)

	txCtx.Accounts = txAccts
	txCtx.InstructionTraceCapacity = instrTraceCapacity
	txCtx.InstructionStack = make([]uint64, 0, instrStackCapacity)
	txCtx.InstructionTrace = append(txCtx.InstructionTrace, InstructionCtx{})
	txCtx.HeapSize = 32 * 1024

	txCtx.AccountKeys = make([]solana.PublicKey, 0, len(txAccts.Accounts))
	for _, acct := range txAccts.Accounts {
		txCtx.AccountKeys = append(txCtx.AccountKeys, acct.Key)
	}

	return txCtx
}

func (txCtx *TransactionCtx) PushInstructionCtx(ixCtx InstructionCtx) {
	txCtx.InstructionTrace = append(txCtx.InstructionTrace, ixCtx)
}

func (txCtx *TransactionCtx) InstructionCtxStackHeight() uint64 {
	return uint64(len(txCtx.InstructionStack))
}

func (txCtx *TransactionCtx) CurrentInstructionCtx() (*InstructionCtx, error) {
	level, err := safemath.CheckedSubU64(txCtx.InstructionCtxStackHeight(), 1)
	if err != nil {
		return nil, InstrErrCallDepth
	}
	return txCtx.InstructionCtxAtNestingLevel(level)
}

func (txCtx *TransactionCtx) ReturnData() (solana.PublicKey, []byte) {
	return txCtx.RetData.programId, txCtx.RetData.data
}

func (txCtx *TransactionCtx) KeyOfAccountAtIndex(index uint64) (solana.PublicKey, error) {
	if len(txCtx.AccountKeys) == 0 || index > uint64(len(txCtx.AccountKeys)-1) {
		return solana.PublicKey{}, InstrErrNotEnoughAccountKeys
	}

	return txCtx.AccountKeys[index], nil
}

func (txCtx *TransactionCtx) SetReturnData(programId solana.PublicKey, data []byte) {
	txCtx.RetData.programId = programId
	txCtx.RetData.data = data
}

func (txCtx *TransactionCtx) IndexOfAccount(pubkey solana.PublicKey) (uint64, error) {
	for index, acctKey := range txCtx.AccountKeys {
		if acctKey == pubkey {
			return uint64(index), nil
		}
	}
	return 0, InstrErrMissingAccount
}

func (txCtx *TransactionCtx) NextInstructionCtx() (*InstructionCtx, error) {
	if len(txCtx.InstructionTrace) == 0 {
		return nil, InstrErrCallDepth
	}
	return &txCtx.InstructionTrace[len(txCtx.InstructionTrace)-1], nil
}

func (txCtx *TransactionCtx) InstructionCtxAtIndexInTrace(idxInTrace uint64) (*InstructionCtx, error) {
	if len(txCtx.InstructionTrace) == 0 || idxInTrace > uint64(len(txCtx.InstructionTrace)-1) {
		return nil, InstrErrCallDepth
	}
	return &txCtx.InstructionTrace[idxInTrace], nil
}

func (txCtx *TransactionCtx) InstructionTraceLength() uint64 {
	l := uint64(len(txCtx.InstructionTrace))
	return safemath.SaturatingSubU64(l, 1)
}

func (txCtx *TransactionCtx) InstructionCtxAtNestingLevel(nestingLevel uint64) (*InstructionCtx, error) {
	if len(txCtx.InstructionStack) == 0 || nestingLevel > uint64(len(txCtx.InstructionStack)-1) {
		return nil, InstrErrCallDepth
	}
	idxInTrace := txCtx.InstructionStack[nestingLevel]
	return txCtx.InstructionCtxAtIndexInTrace(idxInTrace)
}

func (txCtx *TransactionCtx) AccountAtIndex(idxInTx uint64) (*accounts.Account, error) {
	if len(txCtx.Accounts.Accounts) == 0 || idxInTx > uint64(len(txCtx.Accounts.Accounts)-1) {
		return nil, InstrErrNotEnoughAccountKeys
	}
	return txCtx.Accounts.Accounts[idxInTx], nil
}

func (txCtx *TransactionCtx) InstructionAccountsLamportSum(instrCtx *InstructionCtx) (wide.Uint128, error) {
	numInstrAccts := instrCtx.NumberOfInstructionAccounts()

	var instructionAcctsLamportSum wide.Uint128

	for instrAcctIdx := uint64(0); instrAcctIdx < numInstrAccts; instrAcctIdx++ {
		isDupe, _, err := instrCtx.IsInstructionAccountDuplicate(instrAcctIdx)
		if err != nil {
			return wide.NewUint128(0, 0), err
		}
		if isDupe {
			continue
		}

		idxInTx, err := instrCtx.IndexOfInstructionAccountInTransaction(instrAcctIdx)
		if err != nil {
			return wide.NewUint128(0, 0), err
		}

		acct, err := txCtx.AccountAtIndex(idxInTx)
		if err != nil {
			return wide.NewUint128(0, 0), err
		}

		lamportsUint128 := wide.Uint128FromUint64(acct.Lamports)
		instructionAcctsLamportSum, err = safemath.CheckedAddU128(instructionAcctsLamportSum, lamportsUint128)
		if err != nil {
			return wide.NewUint128(0, 0), InstrErrArithmeticOverflow
		}
	}

	return instructionAcctsLamportSum, nil
}

func (txCtx *TransactionCtx) Push() error {
	nestingLevel := txCtx.InstructionCtxStackHeight()

	if len(txCtx.InstructionTrace) == 0 {
		return InstrErrCallDepth
	}

	callerInstrCtx := txCtx.InstructionTrace[len(txCtx.InstructionTrace)-1]
	calleeInstructionAccountsLamportSum, err := txCtx.InstructionAccountsLamportSum(&callerInstrCtx)
	if err != nil {
		return err
	}

	if len(txCtx.InstructionStack) != 0 {
		callerInstrCtx, err := txCtx.CurrentInstructionCtx()
		if err != nil {
			return err
		}

		originalCallerInstrAcctsLamportSum := callerInstrCtx.InstructionAccountsLamportSum
		currentCallerInstructionAccountsLamportSum, err := txCtx.InstructionAccountsLamportSum(callerInstrCtx)
		if err != nil {
			return err
		}

		if originalCallerInstrAcctsLamportSum.Cmp(currentCallerInstructionAccountsLamportSum) != 0 {
			//mlog.Log.Debugf("unbalanced push")
			return InstrErrUnbalancedInstruction
		}
	}

	nextInstrCtx, err := txCtx.NextInstructionCtx()
	if err != nil {
		return err
	}
	nextInstrCtx.NestingLevel = nestingLevel
	nextInstrCtx.InstructionAccountsLamportSum = calleeInstructionAccountsLamportSum

	idxInTrace := txCtx.InstructionTraceLength()
	if idxInTrace >= txCtx.InstructionTraceCapacity {
		return InstrErrCallDepth
	}

	txCtx.InstructionTrace = append(txCtx.InstructionTrace, InstructionCtx{})
	txCtx.InstructionStack = append(txCtx.InstructionStack, idxInTrace)

	return nil
}

func (txCtx *TransactionCtx) Pop() error {
	if len(txCtx.InstructionStack) == 0 {
		return InstrErrCallDepth
	}

	currentInstrCtx, err := txCtx.CurrentInstructionCtx()
	if err != nil {
		return err
	}

	lamportsSum, err := txCtx.InstructionAccountsLamportSum(currentInstrCtx)
	if err != nil {
		return InstrErrUnbalancedInstruction
	}

	unbalanced := currentInstrCtx.InstructionAccountsLamportSum.Cmp(lamportsSum)

	// pop
	txCtx.InstructionStack = txCtx.InstructionStack[:len(txCtx.InstructionStack)-1]

	if unbalanced != 0 {
		return InstrErrUnbalancedInstruction
	}

	return nil
}

func (txAccounts *TransactionAccounts) GetAccount(idx uint64) (*accounts.Account, error) {
	if len(txAccounts.Accounts) == 0 || idx > (uint64(len(txAccounts.Accounts)-1)) {
		return nil, InstrErrMissingAccount
	}

	if txAccounts.IsLocked(idx) {
		return nil, InstrErrAccountBorrowFailed
	}

	txAccounts.Lock(idx)

	return txAccounts.Accounts[idx], nil
}

func (txAccounts *TransactionAccounts) IsLocked(idx uint64) bool {
	return txAccounts.Locked[idx]
}

func (txAccounts *TransactionAccounts) Lock(idx uint64) {
	txAccounts.Locked[idx] = true
}

func (txAccounts *TransactionAccounts) Unlock(idx uint64) {
	txAccounts.Locked[idx] = false
}

func (txAccounts *TransactionAccounts) Touch(idx uint64) (*accounts.Account, error) {
	if len(txAccounts.Touched) == 0 || idx > uint64(len(txAccounts.Touched)-1) {
		return nil, InstrErrNotEnoughAccountKeys
	}

	if txAccounts.Shared[idx] {
		original := txAccounts.Accounts[idx]
		var clonedAcct *accounts.Account
		if txAccounts.OnFirstWriteClone == nil && !txAccounts.NoPooledBuffers && len(original.Data) >= cowPoolMinSize && !original.Executable && original.Owner != a.BpfLoaderUpgradeableAddr {
			if holder, bucket := allocCowBuf(len(original.Data)); holder != nil {
				newCopy := *original
				dst := (*holder)[:len(original.Data):len(original.Data)]
				copy(dst, original.Data)
				newCopy.Data = dst
				clonedAcct = &newCopy
				txAccounts.pooledCowBufs = append(txAccounts.pooledCowBufs, pooledCowBuf{txAcctIdx: uint16(idx), bucket: uint8(bucket), holder: holder})
			}
		}
		if clonedAcct == nil {
			clonedAcct = original.Clone()
		}
		copiedBytes := uint64(len(clonedAcct.Data))
		if txAccounts.Originals != nil {
			txAccounts.Originals[idx] = original
		}
		txAccounts.Accounts[idx] = clonedAcct
		txAccounts.Shared[idx] = false
		if txAccounts.OnFirstWriteClone != nil {
			txAccounts.OnFirstWriteClone(clonedAcct)
		}
		if txAccounts.OnFirstWriteDetach != nil {
			txAccounts.OnFirstWriteDetach(copiedBytes, copiedBytes)
		}
	}

	txAccounts.Touched[idx] = true
	return txAccounts.Accounts[idx], nil
}

// replaceData makes data the indexed account's entire data, marks the account
// touched and returns it with its old data length. A shared account gets a new
// Account header that points at data: copying its old data, as Touch does,
// would be discarded immediately. The caller has already validated the
// replacement, and data keeps its existing lifetime: the slot's final account
// copies detach it before publication.
func (txAccounts *TransactionAccounts) replaceData(idx uint64, data []byte) (*accounts.Account, uint64, error) {
	if txAccounts.OnFirstWriteClone != nil {
		// The legacy callback may mutate or retain the clone, so keep the
		// original Touch, measure, replace sequence exactly.
		acct, err := txAccounts.Touch(idx)
		if err != nil {
			return nil, 0, err
		}
		oldLen := uint64(len(acct.Data))
		acct.SetData(data)
		return acct, oldLen, nil
	}

	if len(txAccounts.Touched) == 0 || idx > uint64(len(txAccounts.Touched)-1) {
		return nil, 0, InstrErrNotEnoughAccountKeys
	}

	acct := txAccounts.Accounts[idx]
	oldLen := uint64(len(acct.Data))
	if txAccounts.Shared[idx] {
		if txAccounts.Originals != nil {
			txAccounts.Originals[idx] = acct
		}
		replaced := *acct
		replaced.Data = data
		acct = &replaced
		txAccounts.Accounts[idx] = acct
		txAccounts.Shared[idx] = false
		if txAccounts.OnFirstWriteDetach != nil {
			txAccounts.OnFirstWriteDetach(oldLen, 0)
		}
	} else {
		acct.SetData(data)
	}

	txAccounts.Touched[idx] = true
	return acct, oldLen, nil
}
