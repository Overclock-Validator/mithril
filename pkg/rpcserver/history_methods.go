package rpcserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/rpcdb"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

const maxSignaturesForAddress = 1000

// historyCommitment parses a history method's commitment; Solana serves
// history at confirmed or finalized only.
func historyCommitment(params []interface{}, idx int) (commitmentConfig, map[string]interface{}, error) {
	conf, m, err := parseCommitmentConfig(params, idx)
	if err != nil {
		return conf, m, err
	}
	if conf.level == bankview.Processed {
		return conf, m, &InvalidParamsError{Message: "Method does not support commitment below `confirmed`"}
	}
	return conf, m, nil
}

func optionalSignature(m map[string]interface{}, key string) (*solana.Signature, error) {
	raw, ok := m[key]
	if !ok || raw == nil {
		return nil, nil
	}
	s, ok := raw.(string)
	if !ok {
		return nil, &InvalidParamsError{Message: fmt.Sprintf("invalid %s", key)}
	}
	sig, err := parseRPCSignature(s)
	if err != nil {
		return nil, &InvalidParamsError{Message: fmt.Sprintf("invalid %s: %v", key, err)}
	}
	return &sig, nil
}

type SignatureForAddress struct {
	Signature          string          `json:"signature"`
	Slot               uint64          `json:"slot"`
	Err                json.RawMessage `json:"err"`
	Memo               *string         `json:"memo"`
	BlockTime          *int64          `json:"blockTime"`
	ConfirmationStatus string          `json:"confirmationStatus"`
}

// GetSignaturesForAddress serves the history of a watched address, newest
// first. Unfinalized entries come from the indexer, finalized ones from rpcdb.
func (rpcServer *RpcServer) GetSignaturesForAddress(ctx context.Context, p jsonrpc.RawParams) ([]SignatureForAddress, error) {
	params, err := decodeParams(p)
	if err != nil {
		return nil, err
	}
	addrStr, ok := firstString(params)
	if !ok {
		return nil, &InvalidParamsError{Message: "getSignaturesForAddress requires an address"}
	}
	addr, err := parseRPCPubkey(addrStr)
	if err != nil {
		return nil, &InvalidParamsError{Message: "Invalid param: Invalid"}
	}
	commitment, m, err := historyCommitment(params, 1)
	if err != nil {
		return nil, err
	}
	limit := maxSignaturesForAddress
	if raw, ok := m["limit"]; ok && raw != nil {
		n, err := rpcUint64(raw, "limit")
		if err != nil || n < 1 || n > maxSignaturesForAddress {
			return nil, &InvalidParamsError{Message: "Invalid limit; max 1000"}
		}
		limit = int(n)
	}
	before, err := optionalSignature(m, "before")
	if err != nil {
		return nil, err
	}
	until, err := optionalSignature(m, "until")
	if err != nil {
		return nil, err
	}
	if err := acquireTransportQueryResponse(ctx); err != nil {
		return nil, err
	}
	var result []SignatureForAddress
	err = rpcServer.readView(ctx, commitment, func(r *bankview.Read) error {
		var readErr error
		result, readErr = rpcServer.signaturesForAddress(ctx, addr, before, until, limit, r.View.Slot)
		return readErr
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (rpcServer *RpcServer) signaturesForAddress(ctx context.Context, addr solana.PublicKey, before, until *solana.Signature, limit int, slot uint64) ([]SignatureForAddress, error) {
	ix, err := rpcServer.historyAvailable()
	if err != nil {
		return nil, err
	}
	if ix.Registry().Kinds(addr) == 0 {
		return nil, &InvalidParamsError{Message: fmt.Sprintf("address %s is not watched by this node", addr)}
	}
	// Replay queues captures before publishing the selected bank.
	if err := ix.WaitCompleted(ctx, indexerWait); err != nil || ix.Recovering() || ix.Err() != nil || ix.SignatureGap() {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, &transactionHistoryNotAvailableError{}
	}
	finalizedSlot := uint64(0)
	if fin, _, err := rpcServer.bankViews.Current(bankview.Finalized); err == nil {
		finalizedSlot = fin.Slot
	}

	out := make([]SignatureForAddress, 0, limit)
	pending := ix.Pending(addr, slot, before, until)
	store := ix.Store()
	// Resolve both bounds before the first row can fill the page. A durable
	// cursor above this bank sorts ahead of every visible pending record.
	position := func(sig *solana.Signature) (int, error) {
		for i, rec := range pending {
			if rec.Signature == *sig {
				return i, nil
			}
		}
		rec, ok, err := store.Transaction(*sig)
		if err != nil {
			return 0, &transactionHistoryNotAvailableError{}
		}
		if !ok {
			return 0, &InvalidParamsError{Message: rpcdb.ErrCursorNotIndexed.Error()}
		}
		if rec.Slot > slot {
			return -1, nil
		}
		return len(pending), nil
	}
	start, end := 0, len(pending)
	if before != nil && len(pending) != 0 {
		i, err := position(before)
		if err != nil {
			return nil, err
		}
		start = i + 1
		if i < len(pending) {
			before = nil
		}
	}
	if until != nil && len(pending) != 0 {
		end, err = position(until)
		if err != nil {
			return nil, err
		}
	}
	for i := start; i < end; i++ {
		rec := pending[i]
		status := "processed"
		if rec.Slot <= finalizedSlot {
			status = "finalized"
		}
		entry, err := signatureEntry(rec, status)
		if err != nil {
			return nil, err
		}
		out = append(out, entry)
		if len(out) == limit {
			return out, nil
		}
	}
	// Finalization commits whole slots before removing them from pending.
	// Do not re-read a cursor or any newer entries during that handoff.
	if len(pending) != 0 {
		oldest := pending[len(pending)-1].Slot
		if end < len(pending) || oldest == 0 {
			return out, nil
		}
		slot = oldest - 1
	}
	entries, err := store.SignaturesForAddress(addr, before, until, limit-len(out), slot)
	if errors.Is(err, rpcdb.ErrCursorNotIndexed) {
		return nil, &InvalidParamsError{Message: err.Error()}
	}
	if err != nil {
		return nil, &transactionHistoryNotAvailableError{}
	}
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rec, ok, err := store.Transaction(e.Signature)
		if err != nil || !ok || rec.Slot != e.Slot || rec.Position != e.Position {
			return nil, &transactionHistoryNotAvailableError{}
		}
		entry, err := signatureEntry(rec, "finalized")
		if err != nil {
			return nil, err
		}
		out = append(out, entry)
	}
	return out, nil
}

var memoProgramV4 = solana.MustPublicKeyFromBase58("Memo4c2pN8afCj432Lb7RMVKi9PbQnnW7ewFFaV3oAH")

func signatureEntry(rec *rpcdb.TxRecord, status string) (SignatureForAddress, error) {
	txErr, err := walletTransactionError(rec)
	if err != nil {
		return SignatureForAddress{}, err
	}
	e := SignatureForAddress{
		Signature:          rec.Signature.String(),
		Slot:               rec.Slot,
		Err:                txErr,
		ConfirmationStatus: status,
	}
	if rec.BlockTime != 0 {
		bt := rec.BlockTime
		e.BlockTime = &bt
	}
	// Top-level program IDs are static keys. Avoid decoding a whole transaction
	// on the common path where no memo program is present.
	if !bytes.Contains(rec.Wire, solana.MemoProgramID[:]) && !bytes.Contains(rec.Wire, solana.MemoProgramIDV1[:]) && !bytes.Contains(rec.Wire, memoProgramV4[:]) {
		return e, nil
	}
	tx, err := solana.TransactionFromBytes(rec.Wire)
	if err != nil || len(tx.Signatures) == 0 || tx.Signatures[0] != rec.Signature {
		return SignatureForAddress{}, &transactionHistoryNotAvailableError{}
	}
	var memos []string
	for _, ix := range tx.Message.Instructions {
		if int(ix.ProgramIDIndex) >= len(tx.Message.AccountKeys) {
			return SignatureForAddress{}, &transactionHistoryNotAvailableError{}
		}
		switch tx.Message.AccountKeys[ix.ProgramIDIndex] {
		case solana.MemoProgramID, solana.MemoProgramIDV1, memoProgramV4:
			body := string(ix.Data)
			if !utf8.ValidString(body) {
				body = "(unparseable)"
			}
			memos = append(memos, fmt.Sprintf("[%d] %s", len(ix.Data), body))
		}
	}
	if len(memos) > 0 {
		memo := strings.Join(memos, "; ")
		e.Memo = &memo
	}
	return e, nil
}

func walletTransactionError(rec *rpcdb.TxRecord) (json.RawMessage, error) {
	var m struct {
		Err json.RawMessage `json:"err"`
	}
	if json.Unmarshal(rec.Meta, &m) != nil || len(m.Err) == 0 || (rec.Flags&rpcdb.Failed != 0) != (string(m.Err) != "null") {
		return nil, &transactionHistoryNotAvailableError{}
	}
	return m.Err, nil
}

// findRecord returns a transaction record visible at maxSlot, unfinalized
// first, and whether it is finalized.
func findRecord(ctx context.Context, rpcServer *RpcServer, sig solana.Signature, maxSlot uint64) (*rpcdb.TxRecord, bool, error) {
	ix, err := rpcServer.historyAvailable()
	if err != nil {
		return nil, false, err
	}
	if rec, ok := ix.PendingTransaction(sig, maxSlot); ok {
		return rec, false, nil
	}
	rec, ok, err := ix.Store().Transaction(sig)
	if err != nil || !ok {
		return nil, false, err
	}
	return rec, true, nil
}
