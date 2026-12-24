package rpcserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/blockhistory"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/statsd"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

var (
	jsonNullRaw    = json.RawMessage("null")
	zeroConfirmVal = uint64(0)
)

type GetSignatureStatusesResp struct {
	Context GetBalanceRespContext   `json:"context"`
	Value   []*SignatureStatusValue `json:"value"`
}

// appendJSONString appends s as an RFC 8259 JSON string matching encoding/json.
// Plain ASCII strings without escapes take the zero-allocation fast path.
func appendJSONString(buf []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c >= 0x7f || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			quoted, err := json.Marshal(s)
			if err != nil {
				return append(buf, `""`...)
			}
			return append(buf, quoted...)
		}
	}
	buf = append(buf, '"')
	buf = append(buf, s...)
	return append(buf, '"')
}

// MarshalJSON encodes GetSignatureStatusesResp directly without reflection to
// eliminate per-element marshaling overhead on 256-signature batches.
func (r GetSignatureStatusesResp) MarshalJSON() ([]byte, error) {
	buf := make([]byte, 0, 96+len(r.Value)*112)
	buf = append(buf, `{"context":{"apiVersion":`...)
	buf = appendJSONString(buf, r.Context.APIVersion)
	buf = append(buf, `,"slot":`...)
	buf = strconv.AppendUint(buf, r.Context.Slot, 10)
	buf = append(buf, `},"value":`...)
	if r.Value == nil {
		buf = append(buf, "null}"...)
		return buf, nil
	}
	buf = append(buf, '[')
	for i, v := range r.Value {
		if i > 0 {
			buf = append(buf, ',')
		}
		if v == nil {
			buf = append(buf, "null"...)
			continue
		}
		buf = append(buf, `{"slot":`...)
		buf = strconv.AppendUint(buf, v.Slot, 10)
		buf = append(buf, `,"confirmations":`...)
		if v.Confirmations == nil {
			buf = append(buf, "null"...)
		} else {
			buf = strconv.AppendUint(buf, *v.Confirmations, 10)
		}
		buf = append(buf, `,"err":`...)
		if len(v.Err) == 0 {
			buf = append(buf, "null"...)
		} else {
			buf = append(buf, v.Err...)
		}
		buf = append(buf, `,"status":{`...)
		hasOK := len(v.Status.OK) > 0
		if hasOK {
			buf = append(buf, `"Ok":`...)
			buf = append(buf, v.Status.OK...)
		}
		if len(v.Status.Err) > 0 {
			if hasOK {
				buf = append(buf, ',')
			}
			buf = append(buf, `"Err":`...)
			buf = append(buf, v.Status.Err...)
		}
		buf = append(buf, `},"confirmationStatus":`...)
		buf = appendJSONString(buf, v.ConfirmationStatus)
		buf = append(buf, '}')
	}
	buf = append(buf, "]}"...)
	return buf, nil
}

type SignatureStatusValue struct {
	Slot          uint64          `json:"slot"`
	Confirmations *uint64         `json:"confirmations"`
	Err           json.RawMessage `json:"err"`
	Status        struct {
		OK  json.RawMessage `json:"Ok,omitempty"`
		Err json.RawMessage `json:"Err,omitempty"`
	} `json:"status"`
	ConfirmationStatus string `json:"confirmationStatus"`
}

// signatureStatusUnavailableError is Mithril's bounded optional-status policy,
// not a standard RPC error or a statement that the entire node is unhealthy.
type signatureStatusUnavailableError struct{}

func (*signatureStatusUnavailableError) Error() string { return "Signature status unavailable" }
func (e *signatureStatusUnavailableError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{Code: -32000, Message: e.Error()}, nil
}
func (*signatureStatusUnavailableError) FromJSONRPCError(err jsonrpc.JSONRPCError) error {
	if err.Code != -32000 {
		return fmt.Errorf("unexpected signature status error code %d", err.Code)
	}
	return nil
}

var errStatusReselection = fmt.Errorf("status reselection exhausted: %w", transactionhistory.ErrUnavailable)

// Count only refused RPCs, not internal attempts or subscription polls.
func refuseSignatureStatus(err error) error {
	reason := "unavailable"
	switch {
	case errors.Is(err, errHistoryRecovering):
		reason = "recovery"
	case errors.Is(err, errQueryResponseUnavailable):
		reason = "admission"
	case errors.Is(err, errStatusReselection):
		reason = "view_changed"
	case errors.Is(err, transactionhistory.ErrLimit):
		reason = "limit"
	case errors.Is(err, context.DeadlineExceeded):
		reason = "timeout"
	case errors.Is(err, context.Canceled):
		reason = "canceled"
	}
	_ = statsd.Count(statsd.SignatureStatusRefusals, 1, []string{reason})
	return &signatureStatusUnavailableError{}
}

// GetSignatureStatuses reports outcomes on the selected bank's ancestry.
// Notarization alone does not certify a finalized transaction.
func (server *RpcServer) GetSignatureStatuses(ctx context.Context, p jsonrpc.RawParams) (GetSignatureStatusesResp, error) {
	signatures, config, err := decodeSignatureStatusParams(p)
	if err != nil {
		return GetSignatureStatusesResp{}, err
	}
	if !server.servesSignatureStatuses() {
		return GetSignatureStatusesResp{}, &methodNotServedError{method: "getSignatureStatuses", level: "wallet"}
	}
	if config.history && server.transactionHistory == nil && server.transactionReplayer == nil {
		return GetSignatureStatusesResp{}, &transactionHistoryNotAvailableError{}
	}
	if config.history {
		ctx = server.withHistoryRead(ctx, queryResponseKey{})
	}
	if err := acquireQueryResponse(ctx); err != nil {
		return GetSignatureStatusesResp{}, refuseSignatureStatus(err)
	}
	var view txstatus.ResultView
	err = server.outsideRecoveryGate(func() error {
		var readErr error
		if server.resultCache == nil {
			view, readErr = server.signatureStatusesByReplay(ctx, signatures, config)
		} else {
			view, readErr = server.readSelectedStatuses(ctx, signatures, config)
		}
		return readErr
	})
	if err != nil {
		var floor *MinContextSlotNotReachedError
		if errors.As(err, &floor) {
			return GetSignatureStatusesResp{}, floor
		}
		return GetSignatureStatusesResp{}, refuseSignatureStatus(err)
	}
	response := GetSignatureStatusesResp{Context: GetBalanceRespContext{APIVersion: apiVersion(), Slot: view.Tip.Slot},
		Value: make([]*SignatureStatusValue, len(signatures))}
	foundCount := 0
	for _, result := range view.Results {
		if result.Found {
			foundCount++
		}
	}
	if foundCount > 0 {
		vals := make([]SignatureStatusValue, foundCount)
		nextVal := 0
		for i, result := range view.Results {
			if !result.Found {
				continue
			}
			value := &vals[nextVal]
			nextVal++
			value.Slot = result.Slot
			if result.Finalized {
				value.ConfirmationStatus = "finalized"
			} else {
				value.ConfirmationStatus = "processed"
				value.Confirmations = &zeroConfirmVal
			}
			if len(result.Error) > 0 {
				value.Err = result.Error
				value.Status.Err = result.Error
			} else {
				value.Err = jsonNullRaw
				value.Status.OK = jsonNullRaw
			}
			response.Value[i] = value
		}
	}
	return response, nil
}

type signatureStatusConfig struct {
	history              bool
	commitment           string
	minContextSlot       uint64
	allowUncertainMisses bool
}

func decodeSignatureStatusParams(p jsonrpc.RawParams) ([]solana.Signature, signatureStatusConfig, error) {
	invalid := func(message string) ([]solana.Signature, signatureStatusConfig, error) {
		return nil, signatureStatusConfig{}, &InvalidParamsError{Message: message}
	}
	if len(p) > 32<<10 {
		return invalid("getSignatureStatuses parameters exceed 32 KiB")
	}
	params, err := decodeBoundedParams(p, 32<<10, maxStandardRPCParamElements)
	if err != nil || len(params) < 1 || len(params) > 2 {
		return invalid("getSignatureStatuses requires signatures and optional config")
	}
	values, over, err := decodeBoundedStringArray(params[0], 256)
	if over || values == nil || len(values) > 256 {
		return invalid("getSignatureStatuses requires an array of at most 256 signatures")
	}
	if err != nil {
		return invalid("invalid transaction signature")
	}
	signatures := make([]solana.Signature, len(values))
	for i, encoded := range values {
		signatures[i], err = parseRPCSignature(encoded)
		if err != nil {
			return invalid("invalid transaction signature")
		}
	}
	var config signatureStatusConfig
	if len(params) == 2 {
		var options struct {
			Search         *bool   `json:"searchTransactionHistory"`
			Commitment     *string `json:"commitment"`
			MinContextSlot uint64  `json:"minContextSlot"`
		}
		options.Search = &config.history // Omission defaults to false; explicit null is invalid.
		if err := json.Unmarshal(params[1], &options); err != nil || options.Search == nil {
			return invalid("invalid getSignatureStatuses config")
		}
		if options.Commitment != nil {
			switch *options.Commitment {
			case "processed", "confirmed", "finalized":
				config.commitment = *options.Commitment
			default:
				return invalid("invalid commitment")
			}
		}
		config.minContextSlot = options.MinContextSlot
	}
	return signatures, config, nil
}

type historyReadStamp struct {
	bank             *rootedBankState
	version, durable uint64
}

// The caller holds the recovery gate. This publication fence reads only atomics;
// optional storage reads must finish before the caller checks it again.
func (server *RpcServer) historyStampValid(stamp historyReadStamp) bool {
	version, stable := server.acctsDb.CommittedAccountVersion()
	root := server.rootedBank.Load()
	// Attaching execution parameters does not change a durable receipt.
	// A snapshot bootstrap, new root or second attachment must reselect.
	same := root == stamp.bank || (root != nil && stamp.bank != nil && root.initialRoot == stamp.bank &&
		stamp.durable != 0 && stamp.durable == root.Slot && root.executionReady && root.executionVersion == version)
	return !server.historyRecoveryPending && stable && stamp.version == version &&
		same && stamp.durable == server.acctsDb.DurableThrough()
}

// The caller holds the recovery gate. An odd version means a write is active;
// an even, uncertain version indicates a failed write, not a publication to wait for.
func (server *RpcServer) historyReadChange(stamp historyReadStamp) error {
	if server.historyRecoveryPending || server.acctsDb == nil || stamp.bank == nil {
		return transactionhistory.ErrUnavailable
	}
	version, stable := server.historyAccountVersion()
	bank, durable := server.rootedBank.Load(), server.acctsDb.DurableThrough()
	if bank != nil && bank.Slot >= stamp.bank.Slot && durable >= stamp.durable {
		if version&1 != 0 || (stable && (version != stamp.version || bank != stamp.bank || durable != stamp.durable)) {
			return errHistoryViewChanged
		}
	}
	return transactionhistory.ErrUnavailable
}

func (server *RpcServer) readSelectedStatuses(ctx context.Context, signatures []solana.Signature, config signatureStatusConfig) (txstatus.ResultView, error) {
	budget := transactionhistory.NewReadBudget()
	start := time.Now()
	for attempt := 0; ; attempt++ {
		if err := server.waitForHistoryRead(ctx, start, attempt != 0); err != nil {
			return txstatus.ResultView{}, err
		}
		view, err := server.readSignatureStatusesOnce(ctx, signatures, config, budget)
		if err != errHistoryViewChanged {
			return view, err
		}
		if attempt == 1 {
			return txstatus.ResultView{}, errStatusReselection
		}
	}
}

func (server *RpcServer) readSignatureStatusesOnce(ctx context.Context, signatures []solana.Signature, config signatureStatusConfig, budget *transactionhistory.ReadBudget) (txstatus.ResultView, error) {
	if err := ctx.Err(); err != nil {
		return txstatus.ResultView{}, err
	}
	level := bankview.Processed
	if config.commitment == "confirmed" || config.commitment == "finalized" {
		level = bankview.Finalized
	}
	var selected *bankview.Read
	var bank *txstatus.ResultBankID
	err := server.bankViews.Do(ctx, level, 0, func(r *bankview.Read) error {
		selected = r
		return nil
	})
	if err == nil {
		bank = &txstatus.ResultBankID{Slot: selected.View.Slot, Blockhash: selected.View.Blockhash}
	} else if level == bankview.Processed && errors.Is(err, bankview.ErrNotReady) {
		selected = nil // Without a published processed view, use the accepted cache tip.
	} else {
		return txstatus.ResultView{}, transactionhistory.ErrUnavailable
	}
	var finalized *txstatus.ResultBankID
	if level == bankview.Finalized {
		finalized = bank
	} else if fin, _, err := server.bankViews.Current(bankview.Finalized); err == nil {
		finalized = &txstatus.ResultBankID{Slot: fin.Slot, Blockhash: fin.Blockhash}
	}
	server.historyRecoveryMu.RLock()
	if server.historyRecoveryPending || server.acctsDb == nil || server.resultCache == nil {
		server.historyRecoveryMu.RUnlock()
		return txstatus.ResultView{}, transactionhistory.ErrUnavailable
	}
	version, stable := server.acctsDb.CommittedAccountVersion()
	stamp := historyReadStamp{bank: server.rootedBank.Load(), version: version, durable: server.acctsDb.DurableThrough()}
	if !stable || stamp.bank == nil || !server.historyStampValid(stamp) {
		err := server.historyReadChange(stamp)
		server.historyRecoveryMu.RUnlock()
		return txstatus.ResultView{}, err
	}
	view, uncertain, err := server.resultCache.LookupSelected(signatures, bank, finalized)
	if bank == nil {
		bank = &view.Tip
	}
	rootReady := view.Root.Slot <= stamp.durable
	if stamp.durable == 0 && view.Root.Slot != 0 {
		// Before the first fold, anchor the cache to the published snapshot
		// blockhash. The snapshot proves no historical transaction coverage.
		root := stamp.bank
		rootReady = selected != nil && root.executionReady && root.executionVersion == stamp.version &&
			root.executionBank != nil && root.executionBank.LastBlockhash == view.Root.Blockhash
	}
	valid := err == nil && rootReady && view.Root.Slot == stamp.bank.Slot && bank.Slot >= view.Root.Slot
	// The fold publishes block history and roots the result cache just
	// before publishing its RPC bank. Only that forward split can wait.
	if err == nil && view.Root.Slot > stamp.bank.Slot && view.Root.Slot == stamp.durable &&
		server.blockHistory != nil && server.blockHistory.Rooted() == stamp.durable {
		server.historyRecoveryMu.RUnlock()
		return txstatus.ResultView{}, errHistoryViewChanged
	}
	if valid && !server.historyStampValid(stamp) {
		err = server.historyReadChange(stamp)
	}
	server.historyRecoveryMu.RUnlock()
	if !valid {
		return txstatus.ResultView{}, transactionhistory.ErrUnavailable
	}
	if err != nil {
		return txstatus.ResultView{}, err
	}
	if bank.Slot < config.minContextSlot {
		return txstatus.ResultView{}, &MinContextSlotNotReachedError{ContextSlot: bank.Slot}
	}
	missing := false
	for _, result := range view.Results {
		missing = missing || !result.Found
	}
	if config.history && missing {
		switch {
		case stamp.durable == 0:
			return txstatus.ResultView{}, transactionhistory.ErrUnavailable
		case server.transactionHistory == nil:
			err = server.fillIndexedStatuses(ctx, signatures, &view, stamp)
		default:
			err = server.fillHistoricalStatuses(ctx, signatures, &view, stamp, budget)
		}
		if err != nil {
			return txstatus.ResultView{}, err
		}
	}
	if uncertain && !config.allowUncertainMisses {
		for _, result := range view.Results {
			if !result.Found {
				return txstatus.ResultView{}, transactionhistory.ErrUnavailable
			}
		}
	}
	// A snapshot is already closed before this fence. Cache mutation never
	// holds its mutex while acquiring this gate in reverse order.
	server.historyRecoveryMu.RLock()
	sameView, forwardOnly, latest, lookupErr := server.resultCache.CheckView(view)
	valid = lookupErr == nil && sameView
	if !valid && lookupErr == nil && forwardOnly {
		// A later append cannot change a fully resolved, rooted batch
		// at the explicitly selected bank. Keep its original context, not
		// the newer tip. Misses and unrooted results still need reselection.
		if selected != nil && config.history && missing && server.transactionHistory != nil &&
			latest.Root == view.Root && latest.Tip.Slot > view.Tip.Slot {
			valid = true
			for _, result := range view.Results {
				if !result.Found || !result.Finalized || result.Slot > view.Root.Slot {
					valid = false
					break
				}
			}
		}
		if !valid && (server.historyStampValid(stamp) || server.historyReadChange(stamp) == errHistoryViewChanged) {
			err = errHistoryViewChanged
		}
	}
	if valid && !server.historyStampValid(stamp) {
		err = server.historyReadChange(stamp)
	}
	server.historyRecoveryMu.RUnlock()
	if !valid {
		if err == errHistoryViewChanged {
			return txstatus.ResultView{}, err
		}
		return txstatus.ResultView{}, transactionhistory.ErrUnavailable
	}
	if err != nil {
		return txstatus.ResultView{}, err
	}
	if err := ctx.Err(); err != nil {
		return txstatus.ResultView{}, err
	}
	if selected != nil && !selected.Valid() {
		return txstatus.ResultView{}, transactionhistory.ErrUnavailable
	}
	view.Tip = *bank // The response describes the selected prefix only.
	return view, nil
}

func (server *RpcServer) fillHistoricalStatuses(ctx context.Context, signatures []solana.Signature, view *txstatus.ResultView, stamp historyReadStamp, budget *transactionhistory.ReadBudget) (err error) {
	if server.blockHistory == nil {
		return transactionhistory.ErrUnavailable
	}
	snapshot, release, err := server.acquireTransactionHistory(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, release()) }()
	rawSigs := make([][64]byte, len(signatures))
	skip := make([]bool, len(signatures))
	for i, sig := range signatures {
		rawSigs[i] = sig
		skip[i] = view.Results[i].Found
	}
	// Multiple signatures in a batch frequently share blocks. Reuse verified
	// block headers within this single snapshot and publication stamp.
	verified := make(map[transactionhistory.BlockID]transactionhistory.BlockHeader, 16)
	return snapshot.StatusErrorBatch(ctx, rawSigs, skip, budget, func(i int, candidates []transactionhistory.StatusErrorCandidate) error {
		var selected *transactionhistory.StatusErrorCandidate
		for j := range candidates {
			candidate := &candidates[j]
			ref := candidate.Ref
			if ref.Block.Slot > stamp.bank.Slot || ref.Block.Slot > stamp.durable {
				continue
			}
			if err := budget.Charge(ctx, 1, 0); err != nil {
				return err
			}
			if prev, ok := verified[ref.Block]; ok && candidate.Header == prev {
				// Preserve the batch's work limit even when a read is avoided.
				if err := budget.Charge(ctx, 1, 32); err != nil {
					return err
				}
				if selected != nil {
					return transactionhistory.ErrUnavailable
				}
				selected = candidate
				continue
			}
			summary, err := server.blockHistory.Get(ref.Block.Slot)
			if errors.Is(err, blockhistory.ErrNotAvailable) || errors.Is(err, blockhistory.ErrSlotSkipped) {
				continue
			}
			if err != nil {
				return err
			}
			hash, ok := summary.BlockhashBytes()
			if !ok {
				return transactionhistory.ErrUnavailable
			}
			if hash != ref.Block.Blockhash {
				continue
			}
			previous, ok := summary.PreviousBlockhashBytes()
			if !ok || candidate.Header.ParentSlot != summary.ParentSlot ||
				candidate.Header.PreviousBlockhash != previous ||
				candidate.Header.CaptureVersion != transactionhistory.CaptureVersion {
				return transactionhistory.ErrUnavailable
			}
			// Fixed application-copy charge, not Pebble engine I/O/allocations.
			if err := budget.Charge(ctx, 1, 32); err != nil {
				return err
			}
			bankhash, err := server.acctsDb.GetBankHashForSlot(ref.Block.Slot)
			if err != nil || !bytes.Equal(bankhash, candidate.Header.Bankhash[:]) {
				return transactionhistory.ErrUnavailable
			}
			if selected != nil {
				return transactionhistory.ErrUnavailable
			}
			verified[ref.Block] = candidate.Header
			selected = candidate
		}
		if selected == nil {
			return nil
		}
		if err := budget.Charge(ctx, 0, selected.MetadataBytes); err != nil {
			return err
		}
		view.Results[i] = txstatus.CachedResult{
			Slot:      selected.Ref.Block.Slot,
			Found:     true,
			Finalized: true,
			Error:     selected.Error,
		}
		return nil
	})
}

// fillIndexedStatuses resolves the signatures the result cache does not hold
// through account history's signature index, for a node without stored
// transaction history. A signature the index cannot rule out fails the whole
// call: a null there would claim the transaction does not exist.
func (server *RpcServer) fillIndexedStatuses(ctx context.Context, signatures []solana.Signature, view *txstatus.ResultView, stamp historyReadStamp) error {
	for i, signature := range signatures {
		if view.Results[i].Found {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		status, err := server.transactionReplayer.FindStatus(ctx, signature)
		if err != nil {
			return fmt.Errorf("%w: %v", transactionhistory.ErrUnavailable, err)
		}
		if status == nil {
			continue
		}
		// Folded blocks are rooted and durable; one past this view's root
		// belongs to a later view.
		if status.Slot > stamp.bank.Slot || status.Slot > stamp.durable {
			return errHistoryViewChanged
		}
		view.Results[i] = txstatus.CachedResult{Slot: status.Slot, Found: true, Finalized: true, Error: status.Error}
	}
	return nil
}

// The replay-only profile knows the unfolded finalized tail and (when
// requested) the folded history. It cannot certify a miss in newer banks.
func (server *RpcServer) signatureStatusesByReplay(ctx context.Context, signatures []solana.Signature, config signatureStatusConfig) (txstatus.ResultView, error) {
	var processed *bankview.View
	if config.commitment == "processed" {
		var err error
		processed, err = server.currentView(ctx, commitmentConfig{level: bankview.Processed, minContextSlot: config.minContextSlot})
		if err != nil {
			return txstatus.ResultView{}, err
		}
	}
	results := make([]txstatus.CachedResult, len(signatures))
	finalized, known, err := server.tailStatuses(ctx, signatures, results)
	if err != nil {
		mlog.Log.Debugf("getSignatureStatuses: unfolded tail: %v", err)
		return txstatus.ResultView{}, err
	}
	if !known {
		root := server.rootedBank.Load()
		if root == nil || server.acctsDb == nil || server.rootedPublicationPending(root.Slot) {
			return txstatus.ResultView{}, transactionhistory.ErrUnavailable
		}
		finalized = root.Slot
	}
	contextSlot := finalized
	if processed != nil {
		if processed.Slot < finalized {
			return txstatus.ResultView{}, transactionhistory.ErrUnavailable
		}
		contextSlot = processed.Slot
	}
	if contextSlot < config.minContextSlot {
		return txstatus.ResultView{}, &MinContextSlotNotReachedError{ContextSlot: contextSlot}
	}
	for i, signature := range signatures {
		if err := ctx.Err(); err != nil {
			return txstatus.ResultView{}, err
		}
		if config.history && !results[i].Found {
			status, err := server.transactionReplayer.FindStatus(ctx, signature)
			if err != nil {
				mlog.Log.Debugf("getSignatureStatuses: account history: %v", err)
				return txstatus.ResultView{}, err
			}
			if status != nil {
				results[i] = txstatus.CachedResult{Slot: status.Slot, Found: true, Finalized: true, Error: status.Error}
			}
		}
		if results[i].Slot > finalized || (!results[i].Found && contextSlot > finalized) {
			return txstatus.ResultView{}, transactionhistory.ErrUnavailable
		}
	}
	return txstatus.ResultView{Tip: txstatus.ResultBankID{Slot: contextSlot}, Results: results}, nil
}
