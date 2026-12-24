package rpcserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/history"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
)

// The pinned endpoint, /at/<slot>, serves the node's state as it was at the
// end of a past slot so stateless historical RPC clients can query a fixed
// slot without passing per-request slot overrides. The slot is in the path, so
// the node keeps no per-client state. Only methods that can answer as of that
// slot are served: past and current state never mix.
const (
	pinnedPathPrefix = "/at/"
	maxPinnedBody    = 64 << 10
)

// pinnedMethods answer as of the pinned slot, or do not depend on a slot.
var pinnedMethods = map[string]struct{}{
	"getAccountInfo":      {},
	"getBalance":          {},
	"getBankHash":         {},
	"getBlockHeight":      {},
	"getEpochInfo":        {},
	"getEpochSchedule":    {},
	"getGenesisHash":      {},
	"getHealth":           {},
	"getMultipleAccounts": {},
	"getSlot":             {},
	"getVersion":          {},
}

type pinnedSlotKey struct{}

// pinnedSlot is the slot the request's endpoint is pinned to.
func pinnedSlot(ctx context.Context) (uint64, bool) {
	slot, ok := ctx.Value(pinnedSlotKey{}).(uint64)
	return slot, ok
}

// pinRequest prepares a request to a pinned endpoint: it returns the request
// with its slot, or writes the answer itself and returns false. A request to
// any other path is returned unchanged.
func pinRequest(w http.ResponseWriter, r *http.Request) (*http.Request, bool) {
	rest, pinned := strings.CutPrefix(r.URL.Path, pinnedPathPrefix)
	if !pinned {
		return r, true
	}
	slot, err := strconv.ParseUint(strings.TrimSuffix(rest, "/"), 10, 64)
	if err != nil {
		http.NotFound(w, r)
		return nil, false
	}
	if r.Method != http.MethodPost || strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade") {
		http.Error(w, "a pinned endpoint takes HTTP POST requests only", http.StatusBadRequest)
		return nil, false
	}
	if r.Body == nil || r.Body == http.NoBody {
		writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, "Invalid request")
		return nil, false
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxPinnedBody))
	if err != nil {
		var over *http.MaxBytesError
		if errors.As(err, &over) {
			http.Error(w, fmt.Sprintf("request body exceeds %d bytes", maxPinnedBody), http.StatusRequestEntityTooLarge)
		} else {
			writeRPCProbeError(w, nil, http.StatusBadRequest, -32700, "Parse error")
		}
		return nil, false
	}
	r.Body, r.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
	var calls []rpcMethodProbe
	body = bytes.TrimSpace(body)
	if len(body) == 0 || bytes.Equal(body, []byte("null")) {
		writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, "Invalid request")
		return nil, false
	}
	if body[0] == '[' {
		err = json.Unmarshal(body, &calls)
	} else {
		calls = make([]rpcMethodProbe, 1)
		err = json.Unmarshal(body, &calls[0])
	}
	if err != nil {
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) {
			writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, "Invalid request")
		} else {
			writeRPCProbeError(w, nil, http.StatusOK, -32700, "Parse error")
		}
		return nil, false
	}
	if len(calls) == 0 {
		writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, "Invalid request")
		return nil, false
	}
	for _, call := range calls {
		if call.ID.invalid || !validRPCID(call.ID.raw) {
			writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, "Invalid request ID")
			return nil, false
		}
		if call.Method == "" {
			writeRPCProbeError(w, call.ID.raw, http.StatusBadRequest, -32600, "Invalid request")
			return nil, false
		}
		if _, ok := pinnedMethods[call.Method]; !ok {
			// One refused call refuses its batch.
			writeRPCProbeError(w, call.ID.raw, http.StatusOK, -32601, fmt.Sprintf("method '%s' is not served as of a past slot", boundedErrorText(call.Method, 64)))
			return nil, false
		}
	}
	return r.WithContext(context.WithValue(r.Context(), pinnedSlotKey{}, slot)), true
}

// pinAccountConfig makes an account read answer as of the pinned slot.
func pinAccountConfig(ctx context.Context, conf *GetAccountInfoConfig) error {
	if slot, pinned := pinnedSlot(ctx); pinned {
		if conf.AtSlot != nil && *conf.AtSlot != slot {
			return &InvalidParamsError{Message: fmt.Sprintf("slot %d asked of an endpoint pinned to slot %d", *conf.AtSlot, slot)}
		}
		conf.AtSlot = &slot
	}
	if conf.AtSlot != nil && conf.MinContextSlot > *conf.AtSlot {
		return &MinContextSlotNotReachedError{ContextSlot: *conf.AtSlot}
	}
	return nil
}

// pinnedBank is the record of the block at the pinned slot; nil when the
// request is not pinned.
func (rpcServer *RpcServer) pinnedBank(ctx context.Context, conf commitmentConfig) (*history.SlotBank, error) {
	slot, pinned := pinnedSlot(ctx)
	if !pinned {
		return nil, nil
	}
	if conf.minContextSlot > slot {
		return nil, &MinContextSlotNotReachedError{ContextSlot: slot}
	}
	var hs *history.Store
	if rpcServer.acctsDb != nil {
		hs = rpcServer.acctsDb.History()
	}
	if hs == nil {
		return nil, &InvalidParamsError{Message: "account history is not enabled on this node (rpc.account_history)"}
	}
	var bank *history.SlotBank
	err := rpcServer.readView(ctx, commitmentConfig{level: bankview.Finalized}, func(r *bankview.Read) error {
		bank = nil
		// History is written before its fold commits.
		if durable := r.DurableSlot(); slot > durable {
			return &InvalidParamsError{Message: fmt.Sprintf("slot %d is not folded yet (folded through slot %d)", slot, durable)}
		}
		if slot > r.View.Slot {
			return &InvalidParamsError{Message: fmt.Sprintf("slot %d is not finalized yet (finalized slot %d)", slot, r.View.Slot)}
		}
		var (
			found history.SlotBank
			err   error
		)
		for attempt := 0; attempt < 3; attempt++ {
			found, err = hs.BankAt(slot)
			if !errors.Is(err, history.ErrViewChanged) {
				break
			}
		}
		if errors.Is(err, history.ErrNoBank) {
			from, through, ok := hs.Range()
			if !ok || slot < from || slot > through {
				return &InvalidParamsError{Message: fmt.Sprintf("slot %d is outside recorded account history (%d to %d)", slot, from, through)}
			}
			var skipped bool
			for attempt := 0; attempt < 3; attempt++ {
				skipped, err = hs.Skipped(slot)
				if !errors.Is(err, history.ErrViewChanged) {
					break
				}
			}
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				mlog.Log.FileOnlyf("rpc: pinned bank skipped check at slot %d: %v", slot, err)
				return errors.New("account history read failed")
			}
			if !skipped {
				return &InvalidParamsError{Message: fmt.Sprintf("slot %d has no bank record on this node; pin a slot that has one", slot)}
			}
			return &InvalidParamsError{Message: fmt.Sprintf("slot %d has no recorded block; pin a slot that has one", slot)}
		}
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			mlog.Log.FileOnlyf("rpc: pinned bank lookup at slot %d: %v", slot, err)
			return errors.New("account history read failed")
		}
		bank = &found
		return nil
	})
	return bank, err
}
