package rpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/blockhistory"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

// GetTransactionResp uses the same retained transaction and metadata as GetBlock.
type GetTransactionResp struct {
	historyTransactionResponse
	Slot             uint64  `json:"slot"`
	BlockTime        *int64  `json:"blockTime"`
	TransactionIndex *uint32 `json:"transactionIndex,omitempty"`
}

func (server *RpcServer) GetTransaction(ctx context.Context, p jsonrpc.RawParams) (*GetTransactionResp, error) {
	params, err := decodeBoundedParams(p, maxStandardRPCParamsBytes, maxStandardRPCParamElements)
	if err != nil || len(params) < 1 || len(params) > 2 {
		return nil, &InvalidParamsError{Message: "getTransaction requires a signature and optional config"}
	}
	var encodedSignature string
	if err := json.Unmarshal(params[0], &encodedSignature); err != nil {
		return nil, &InvalidParamsError{Message: "invalid transaction signature"}
	}
	signature, err := parseRPCSignature(encodedSignature)
	if err != nil {
		return nil, &InvalidParamsError{Message: "invalid transaction signature"}
	}
	config, err := decodeTransactionHistoryConfig(params)
	if err != nil {
		return nil, err
	}
	if server.transactionHistory == nil && server.transactionReplayer == nil {
		return nil, &transactionHistoryNotAvailableError{}
	}
	ctx = server.withHistoryRead(ctx, historyResponseKey{})
	if err := acquireHistoryResponse(ctx); err != nil {
		return nil, &transactionHistoryNotAvailableError{}
	}
	if server.transactionHistory == nil {
		var result *GetTransactionResp
		err := server.outsideRecoveryGate(func() error {
			if config.minContextSlot > 0 {
				var slot uint64
				known, err := server.readFinalizedTail(ctx, func(r *bankview.Read) error {
					slot = r.View.Slot
					return nil
				})
				if err != nil {
					return err
				}
				if !known {
					root := server.rootedBank.Load()
					if root == nil || server.acctsDb == nil || server.rootedPublicationPending(root.Slot) {
						return &transactionHistoryNotAvailableError{}
					}
					slot = root.Slot
				}
				if slot < config.minContextSlot {
					return &MinContextSlotNotReachedError{ContextSlot: slot}
				}
			}
			var replayErr error
			result, replayErr = server.replayedTransaction(ctx, signature, config)
			return replayErr
		})
		if errors.Is(err, errHistoryRecovering) {
			return nil, &transactionHistoryNotAvailableError{}
		}
		if err != nil {
			return nil, err
		}
		return result, nil
	}
	summary, record, found, err := server.readTransactionHistoryTransaction(ctx, signature, config.minContextSlot)
	if err != nil {
		if floor, ok := errors.AsType[*MinContextSlotNotReachedError](err); ok {
			return nil, floor
		}
		// An unverified lookup is not a miss. Keep storage details local.
		return nil, &transactionHistoryNotAvailableError{}
	}
	if !found {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	transaction, err := encodeHistoryTransaction(record, config.encoding, config.maxVersion)
	if errors.Is(err, transactionhistory.ErrUnavailable) {
		return nil, &transactionHistoryNotAvailableError{}
	}
	if err != nil {
		return nil, err
	}
	return &GetTransactionResp{historyTransactionResponse: transaction, Slot: summary.Slot, BlockTime: summary.BlockTime, TransactionIndex: summary.index}, nil
}

// TransactionReplayer answers for a past transaction by executing it again
// on the state before its block (replay.CheckpointQuerier). A nil result with
// a nil error means no folded block holds the transaction.
type TransactionReplayer interface {
	FindTransaction(ctx context.Context, signature solana.Signature) (*replay.TransactionReplay, error)
	// FindStatus is the same lookup for the outcome alone.
	FindStatus(ctx context.Context, signature solana.Signature) (*replay.TransactionStatus, error)
	// ReplayBlock executes the folded block at a slot again; BlockHeader
	// describes it without executing it where it can.
	ReplayBlock(ctx context.Context, slot uint64) (*replay.BlockReplay, error)
	BlockHeader(ctx context.Context, slot uint64) (*replay.BlockReplay, error)
	// BlockHeaderOnly is BlockHeader without the signatures, which are all
	// that needs the block's shreds.
	BlockHeaderOnly(ctx context.Context, slot uint64) (*replay.BlockReplay, error)
	// BankAt rebuilds the bank after the folded block at a slot, for
	// simulating on past state.
	BankAt(ctx context.Context, slot uint64) (*replay.HistoryBank, error)
	// BlockDependencies lists a folded block's transactions and what each
	// changed, without executing; ReplayBlockTransaction executes one of them
	// with the earlier ones it depends on.
	// The same answers for a finalized block that is not folded yet, which
	// the bank views describe (unfolded_history.go).
	// AcquireTurn waits for an execution turn; ReplayTailBlock and
	// ReplayTailTransaction are called with one held.
	AcquireTurn(ctx context.Context) (release func(), err error)
	ReplayTailBlock(ctx context.Context, block *replay.TailBlock) (*replay.BlockReplay, error)
	TailBlockSignatures(block *replay.TailBlock) ([]solana.Signature, error)
	ReplayTailTransaction(ctx context.Context, block *replay.TailBlock, signature solana.Signature) (*replay.TransactionReplay, error)
	TailStatus(ctx context.Context, block *replay.TailBlock, signature solana.Signature) (*replay.TransactionStatus, error)
	BlockDependencies(ctx context.Context, slot uint64) (*replay.BlockDependencies, error)
	ReplayBlockTransaction(ctx context.Context, slot uint64, index int, maxData int) (*replay.TransactionReplay, error)
	// PrefixBank is the bank the transactions of a folded block ran on;
	// PrefixAccounts gives accounts as they stand after the block's first
	// position transactions. Together they simulate a transaction inside
	// the block.
	PrefixBank(ctx context.Context, slot uint64) (*replay.HistoryBank, error)
	PrefixAccounts(ctx context.Context, slot uint64, position int, keys []solana.PublicKey) (*replay.BlockPrefix, error)
}

// InitTransactionReplayer makes getTransaction answer by replay when the node
// stores no transaction history. Set before the HTTP server starts. It covers
// folded blocks whose shreds the node still holds.
func (server *RpcServer) InitTransactionReplayer(replayer TransactionReplayer) {
	server.transactionReplayer = replayer
	if replayer != nil && server.transactionHistoryResponses == nil {
		server.transactionHistoryResponses = make(chan struct{}, replayedResponsePermits)
		server.historyResponseWait = replayedResponseWait
	}
}

// Answers made by replay hold a response permit from before replay until the
// response is written. Executing queries are serialized by default
// (rpc.concurrent_replays = 1), so permits bound in-memory responses rather
// than execution concurrency (a whole block is a few MiB of JSON). Callers
// that find all permits taken wait briefly before being refused.
const (
	replayedResponsePermits = 16
	replayedResponseWait    = 250 * time.Millisecond
)

func (server *RpcServer) replayedTransaction(ctx context.Context, signature solana.Signature, config blockHistoryConfig) (*GetTransactionResp, error) {
	// The unfolded tail first, then account history: a block that is folded
	// between the two lookups is then found by the second. The other order
	// could miss it in both.
	result, err := server.tailTransaction(ctx, signature)
	if err == nil && result == nil && ctx.Err() == nil {
		result, err = server.transactionReplayer.FindTransaction(ctx, signature)
		if err == nil && result != nil && server.unpublishedFold(result.Slot) {
			err = errHistoryViewChanged
		}
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err != nil {
		// Not a "not found": the index is incomplete, a candidate block
		// could not be read, or the replay could not start.
		return nil, replayUnavailable(err)
	}
	if result == nil {
		return nil, nil
	}
	if result.RecordErr != nil {
		return nil, replayUnavailable(result.RecordErr)
	}
	transaction, err := encodeHistoryTransaction(result.Record, config.encoding, config.maxVersion)
	if err != nil {
		if errors.Is(err, transactionhistory.ErrUnavailable) {
			return nil, &transactionHistoryNotAvailableError{}
		}
		return nil, err
	}
	finishReplayedTransaction(&transaction, result.LogMessages)
	response := &GetTransactionResp{historyTransactionResponse: transaction, Slot: result.Slot, BlockTime: result.BlockTime}
	if result.IndexKnown {
		response.TransactionIndex = new(uint32(result.Index))
	}
	return response, nil
}

func decodeTransactionHistoryConfig(params []json.RawMessage) (blockHistoryConfig, error) {
	var config struct {
		Encoding                       *string `json:"encoding"`
		Commitment                     *string `json:"commitment"`
		MaxSupportedTransactionVersion *uint8  `json:"maxSupportedTransactionVersion"`
		MinContextSlot                 uint64  `json:"minContextSlot"`
	}
	if len(params) == 2 {
		if err := json.Unmarshal(params[1], &config); err != nil {
			var fieldError *json.UnmarshalTypeError
			if errors.As(err, &fieldError) && fieldError.Field != "" {
				return blockHistoryConfig{}, &InvalidParamsError{Message: "invalid " + fieldError.Field}
			}
			var encoding string
			if err := json.Unmarshal(params[1], &encoding); err != nil {
				return blockHistoryConfig{}, &InvalidParamsError{Message: "invalid getTransaction config"}
			}
			config.Encoding = &encoding
		}
	}
	if config.Commitment != nil && *config.Commitment != "confirmed" && *config.Commitment != "finalized" {
		return blockHistoryConfig{}, &InvalidParamsError{Message: "getTransaction requires confirmed or finalized commitment"}
	}
	encoding := "json"
	if config.Encoding != nil {
		encoding = *config.Encoding
	}
	if err := validateHistoryEncoding(encoding, config.MaxSupportedTransactionVersion); err != nil {
		return blockHistoryConfig{}, err
	}
	return blockHistoryConfig{encoding: encoding, maxVersion: config.MaxSupportedTransactionVersion, minContextSlot: config.MinContextSlot}, nil
}

type transactionLocation struct {
	blockhistory.Record
	index *uint32
}

// readTransactionHistoryTransaction selects a unique canonical candidate. An
// orphan is not a match. SignatureCandidates checks every indexed receipt, so damage
// to any candidate fails the query instead of returning a partial lookup.
func (server *RpcServer) readTransactionHistoryTransaction(ctx context.Context, signature solana.Signature, minContextSlot uint64) (summary transactionLocation, record transactionhistory.Record, found bool, err error) {
	start := time.Now()
	for attempt := 0; ; attempt++ {
		if err = server.waitForHistoryRead(ctx, start, attempt != 0); err != nil {
			return transactionLocation{}, transactionhistory.Record{}, false, err
		}
		summary, record, found, err = server.readTransactionHistoryTransactionOnce(ctx, signature, minContextSlot)
		if err != errHistoryViewChanged {
			return summary, record, found, err
		}
		if attempt == 1 {
			return transactionLocation{}, transactionhistory.Record{}, false, transactionhistory.ErrUnavailable
		}
	}
}

func (server *RpcServer) readTransactionHistoryTransactionOnce(ctx context.Context, signature solana.Signature, minContextSlot uint64) (summary transactionLocation, record transactionhistory.Record, found bool, err error) {
	if err := ctx.Err(); err != nil {
		return summary, record, false, err
	}
	stamp, err := server.receiptStamp()
	if err != nil {
		return summary, record, false, err
	}
	tail, tailErr := server.historyTail(ctx, stamp)
	if tailErr != nil && minContextSlot > stamp.bank.Slot {
		return summary, record, false, tailErr
	}
	tip := stamp.bank.Slot
	if tail != nil {
		tip = max(tip, tail.View.Slot)
	}
	if tip < minContextSlot {
		return summary, record, false, &MinContextSlotNotReachedError{ContextSlot: tip}
	}
	snapshot, release, err := server.acquireTransactionHistory(ctx)
	if err != nil {
		return summary, record, false, err
	}
	defer func() {
		if releaseErr := release(); releaseErr != nil {
			err = errors.Join(err, releaseErr)
		}
	}()
	refs, firstRec, hasFirst, err := snapshot.SignatureTransactionCandidates(ctx, signature, nil)
	if err != nil {
		return summary, record, false, err
	}
	// A fold in progress does not invalidate a lookup wholly within the
	// published range. Never turn an unverified newer candidate into a miss.
	if tailErr != nil {
		for i := range refs {
			if refs[i].Ref.Block.Slot > stamp.bank.Slot {
				return summary, record, false, tailErr
			}
		}
	}
	var selectedIdx int
	summary.Record, selectedIdx, err = server.selectTransactionHistoryRef(stamp, tail, refs)
	if err != nil || selectedIdx < 0 {
		return summary, record, false, err
	}
	selected := &refs[selectedIdx].Ref
	if selected.Block.Slot <= stamp.durable {
		verified, err := server.selectTransactionHistoryBlockWithHeader(snapshot, selected.Block, &refs[selectedIdx].Header)
		if err != nil {
			return summary, record, false, err
		}
		var latestIdx int
		summary.Record, latestIdx, err = server.selectTransactionHistoryRef(stamp, tail, refs)
		if err != nil {
			return summary, record, false, err
		}
		if latestIdx < 0 || refs[latestIdx].Ref != *selected || summary.ParentSlot != verified.ParentSlot || summary.PreviousBlockhash != verified.PreviousBlockhash {
			return summary, record, false, transactionhistory.ErrUnavailable
		}
	}
	if hasFirst && selectedIdx == 0 {
		record = firstRec
	} else {
		record, err = snapshot.TransactionWithBudget(ctx, *selected, nil)
	}
	// Watched history numbers only the matching transactions, not the block.
	if err == nil && server.historyWatched.Load() == 0 {
		summary.index = &selected.Position
	}
	return summary, record, err == nil, err
}

// Only in-memory summaries are read under the recovery gate.
func (server *RpcServer) selectTransactionHistoryRef(stamp historyReadStamp, tail *bankview.Read, refs []transactionhistory.Candidate) (blockhistory.Record, int, error) {
	server.historyRecoveryMu.RLock()
	defer server.historyRecoveryMu.RUnlock()
	if !server.historyStampValid(stamp) {
		return blockhistory.Record{}, -1, server.historyReadChange(stamp)
	}
	var result blockhistory.Record
	selected := -1
	for i := range refs {
		ref := &refs[i].Ref
		if ref.Block.Slot > stamp.bank.Slot || ref.Block.Slot > stamp.durable {
			view, parent := finalizedPair(tail, ref.Block.Slot)
			if view == nil || ref.Block.Blockhash != view.Blockhash {
				continue
			}
			if selected >= 0 {
				return blockhistory.Record{}, -1, transactionhistory.ErrUnavailable
			}
			summary, err := finalizedReceipt(stamp, view, parent, refs[i].Header)
			if err != nil {
				return blockhistory.Record{}, -1, err
			}
			result, selected = summary, i
			continue
		}
		summary, err := server.blockHistory.Get(ref.Block.Slot)
		if errors.Is(err, blockhistory.ErrNotAvailable) || errors.Is(err, blockhistory.ErrSlotSkipped) {
			continue
		}
		if err != nil {
			return blockhistory.Record{}, -1, err
		}
		hash, ok := summary.BlockhashBytes()
		if !ok {
			return blockhistory.Record{}, -1, transactionhistory.ErrUnavailable
		}
		if hash != ref.Block.Blockhash {
			continue
		}
		if selected >= 0 {
			return blockhistory.Record{}, -1, fmt.Errorf("multiple canonical transaction records: %w", transactionhistory.ErrUnavailable)
		}
		result, selected = summary, i
	}
	if !server.historyStampValid(stamp) {
		return blockhistory.Record{}, -1, server.historyReadChange(stamp)
	}
	if tail != nil && !tail.Valid() {
		return blockhistory.Record{}, -1, errHistoryViewChanged
	}
	return result, selected, nil
}

// replayUnavailable is the answer to a caller when a replayed lookup could
// not be served: the standard "history not available" error. The cause, which
// can name files on this node, goes to the log only.
func replayUnavailable(cause error) error {
	mlog.Log.FileOnlyf("rpc: replayed lookup unavailable: %v", cause)
	return &transactionHistoryNotAvailableError{}
}

type transactionHistoryNotAvailableError struct{}

func (*transactionHistoryNotAvailableError) Error() string {
	return "Transaction history is not available from this node"
}

func (e *transactionHistoryNotAvailableError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{Code: -32011, Message: e.Error()}, nil
}

func (*transactionHistoryNotAvailableError) FromJSONRPCError(rpcErr jsonrpc.JSONRPCError) error {
	if rpcErr.Code != -32011 {
		return fmt.Errorf("unexpected code %d for unavailable transaction history", rpcErr.Code)
	}
	return nil
}

// A replay can supply logs left out of a stored receipt.
func finishReplayedTransaction(transaction *historyTransactionResponse, logs []string) {
	if logs != nil {
		transaction.Meta.LogMessages = logs
	}
}
