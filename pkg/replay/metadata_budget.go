package replay

import (
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

// These limits govern optional metadata availability, not valid block sizes.
// Charges include conservative slice/map overhead, not allocator or process RSS.
//
// The per-key charge covers what a key can retain: the key and its two lamport
// balances (48 bytes), a token balance before and after (about 110 bytes
// each), and the token snapshots held until the group resolves. The block and
// group ceilings are sized so a full mainnet block (several thousand
// transactions, over 100,000 declared keys) stays inside them.
const (
	metadataRecordLimit      = 1 << 20
	metadataBlockLimit       = 128 << 20
	metadataGroupLimit       = 64 << 20
	metadataTransactionLimit = 16_384
	metadataGroupKeyLimit    = 131_072
	metadataWorkerLimit      = 128
	metadataAccountDataLimit = 64 << 10
	metadataHydrationLimit   = 16 << 20
	metadataRecordBaseCharge = 8192
	metadataRecordKeyCharge  = 512
	metadataErrorTextLimit   = 256
)

var errMetadataBudget = errors.New("transaction metadata capture budget exceeded")

// Which limit refused a capture. Built once: a refusal must not allocate.
var (
	errMetadataRecordBudget = fmt.Errorf("%w: the transaction's record limit", errMetadataBudget)
	errMetadataBlockBudget  = fmt.Errorf("%w: the block's limit", errMetadataBudget)
	errMetadataInnerBudget  = fmt.Errorf("%w: inner instructions over the record limit", errMetadataBudget)
	errMetadataLogBudget    = fmt.Errorf("%w: log lines over the record limit", errMetadataBudget)
	errMetadataReturnBudget = fmt.Errorf("%w: return data over the record limit", errMetadataBudget)
	errMetadataErrorBudget  = fmt.Errorf("%w: the instruction error's text is too long", errMetadataBudget)
)

// Reservations are monotonic for the block, including failed captures. Workers
// only reserve bytes; the replay owner discards the candidate after joining them.
type metadataBudget struct {
	used atomic.Uint64
}

func (budget *metadataBudget) reserve(bytes uint64) bool {
	if budget == nil {
		return true
	}
	for {
		used := budget.used.Load()
		if used > metadataBlockLimit || bytes > metadataBlockLimit-used {
			return false
		}
		if budget.used.CompareAndSwap(used, used+bytes) {
			return true
		}
	}
}

func (metadata *transactionMetadata) reserve(budget *metadataBudget, bytes uint64) error {
	if metadata.charge > metadataRecordLimit || bytes > metadataRecordLimit-metadata.charge {
		return errMetadataRecordBudget
	}
	if !budget.reserve(bytes) {
		return errMetadataBlockBudget
	}
	metadata.charge += bytes
	return nil
}

// Check before allocating the group's capture array or hydrating token maps.
// Two mint-state entries and one reference entry per declared key are possible.
func metadataGroupCharge(txs []*solana.Transaction, previous int) error {
	if previous > metadataTransactionLimit || len(txs) > metadataTransactionLimit-previous {
		return errMetadataBudget
	}
	keys := 0
	for _, tx := range txs {
		if tx == nil || len(tx.Message.AccountKeys) > metadataGroupKeyLimit-keys {
			return errMetadataBudget
		}
		keys += len(tx.Message.AccountKeys)
	}
	if uint64(keys)*384+uint64(len(txs))*128 > metadataGroupLimit {
		return errMetadataBudget
	}
	return nil
}

// Runtime collectors are separately bounded and may overlap across at most
// metadataWorkerLimit workers. Reserve final copies before assembling them.
func (metadata *transactionMetadata) reserveExecution(budget *metadataBudget, execCtx *sealevel.ExecutionCtx) error {
	if execCtx == nil {
		return nil
	}
	bytes := uint64(0)
	add := func(n uint64) bool {
		if n > metadataRecordLimit-bytes {
			return false
		}
		bytes += n
		return true
	}
	for _, instruction := range execCtx.InnerInstrs {
		// Assembly grows byte slices; allow spare capacity without changing the
		// shared simulation encoder merely to tighten this optional budget.
		if !add(256) || !add(uint64(len(instruction.Data))) || !add(uint64(len(instruction.Data))) ||
			!add(uint64(len(instruction.Accounts))) || !add(uint64(len(instruction.Accounts))) {
			return errMetadataInnerBudget
		}
	}
	if recorder, ok := execCtx.Log.(*sealevel.LogRecorder); ok {
		if !add(uint64(len(recorder.Logs)) * 32) {
			return errMetadataLogBudget
		}
		for _, entry := range recorder.Logs {
			if !add(uint64(len(entry))) {
				return errMetadataLogBudget
			}
		}
	}
	_, data := execCtx.TransactionContext.ReturnData()
	if !add(uint64(len(data))) {
		return errMetadataReturnBudget
	}
	return metadata.reserve(budget, bytes)
}
