package rpcserver

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/filecoin-project/go-jsonrpc"
)

// maxProcessingAge is how many blocks a blockhash stays valid for
// transactions (MAX_PROCESSING_AGE).
const maxProcessingAge = 150

// BankViews is the publisher replay uses to expose completed banks.
func (rpcServer *RpcServer) BankViews() *bankview.Publisher {
	return &rpcServer.bankViews
}

// commitmentConfig is the commitment and minContextSlot pair most methods take
// in their trailing config object.
type commitmentConfig struct {
	level          bankview.Level
	minContextSlot uint64
}

// parseCommitmentConfig reads commitment and minContextSlot from params[idx]
// when present. Other fields are left to the caller.
func parseCommitmentConfig(params []interface{}, idx int) (commitmentConfig, map[string]interface{}, error) {
	conf := commitmentConfig{level: bankview.Finalized}
	if len(params) > idx+1 {
		return conf, nil, &InvalidParamsError{Message: "too many parameters"}
	}
	if len(params) <= idx || params[idx] == nil {
		return conf, nil, nil
	}
	m, ok := params[idx].(map[string]interface{})
	if !ok {
		return conf, nil, &InvalidParamsError{Message: "invalid config object"}
	}
	if raw, ok := m["commitment"]; ok && raw != nil {
		s, ok := raw.(string)
		if !ok {
			return conf, nil, &InvalidParamsError{Message: "invalid commitment"}
		}
		level, err := bankview.ParseCommitment(s)
		if err != nil {
			return conf, nil, &InvalidParamsError{Message: fmt.Sprintf("invalid commitment %q", boundedErrorText(s, 32))}
		}
		conf.level = level
	}
	if raw, ok := m["minContextSlot"]; ok && raw != nil {
		slot, err := rpcUint64(raw, "minContextSlot")
		if err != nil {
			return conf, nil, err
		}
		conf.minContextSlot = slot
	}
	return conf, m, nil
}

// decodeParams decodes a JSON-RPC positional parameter list. Missing params
// decode as an empty list.
func decodeParams(p jsonrpc.RawParams) ([]interface{}, error) {
	params, err := decodeOptionalParams(p)
	if err != nil {
		return nil, &InvalidParamsError{Message: fmt.Sprintf("decoding params: %s", boundedErrorText(err.Error(), 128))}
	}
	return params, nil
}

// sanitizeStoragePathError hides local filesystem paths from RPC error replies
// while logging the full cause locally and preserving context/typed errors.
func sanitizeStoragePathError(op, publicMsg string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		if err != context.Canceled {
			mlog.Log.FileOnlyf("rpc: %s: %v", op, err)
		}
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		if err != context.DeadlineExceeded {
			mlog.Log.FileOnlyf("rpc: %s: %v", op, err)
		}
		return context.DeadlineExceeded
	}
	if _, ok := err.(jsonrpc.RPCErrorCodec); ok {
		return err
	}
	var codec jsonrpc.RPCErrorCodec
	if errors.As(err, &codec) {
		mlog.Log.FileOnlyf("rpc: %s: %v", op, err)
		if unwrapped, ok := codec.(error); ok {
			return unwrapped
		}
	}
	var pathErr *fs.PathError
	if errors.As(err, &pathErr) || strings.Contains(err.Error(), string(os.PathSeparator)) {
		mlog.Log.FileOnlyf("rpc: %s: %v", op, err)
		return errors.New(publicMsg)
	}
	return err
}

// viewError maps bank-view failures to JSON-RPC errors clients understand.
func viewError(err error) error {
	var mcs *bankview.MinContextSlotError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &mcs):
		return &MinContextSlotNotReachedError{ContextSlot: mcs.ContextSlot}
	case errors.Is(err, bankview.ErrNotReady), errors.Is(err, bankview.ErrInconsistent):
		return &NodeUnhealthyError{}
	case errors.Is(err, accountsdb.ErrAccountDataLimit):
		return accountsdb.ErrAccountDataLimit
	}
	return sanitizeStoragePathError("bank view read", "account storage read failed", err)
}

// currentView selects the view for a method that only needs bank scalars.
// The last published scalars remain readable while the durable store is
// being repaired. Never consult account or history data using this alone.
func (rpcServer *RpcServer) currentView(ctx context.Context, conf commitmentConfig) (*bankview.View, error) {
	var view *bankview.View
	err := rpcServer.bankViews.Do(ctx, conf.level, conf.minContextSlot, func(r *bankview.Read) error {
		view = r.View
		return nil
	})
	return view, viewError(err)
}

// Bank generation protects live reads during a fork switch. A durable
// rewind can outlive that generation, until the new root is published.
func (rpcServer *RpcServer) readView(ctx context.Context, conf commitmentConfig, fn func(*bankview.Read) error) error {
	return rpcServer.outsideRecoveryGate(func() error {
		return viewError(rpcServer.bankViews.Do(ctx, conf.level, conf.minContextSlot, fn))
	})
}

// scalarConfig parses the single optional config object of a method that
// reads only bank scalars, with the strict errors of parseBankReadConfig, and
// returns the bank selection it asks for.
func scalarConfig(ctx context.Context, method string, p jsonrpc.RawParams) (commitmentConfig, error) {
	config, err := parseBankReadConfig(ctx, method, p)
	if err != nil {
		return commitmentConfig{}, err
	}
	conf := commitmentConfig{level: bankview.Finalized}
	if config.Commitment != nil {
		if conf.level, err = bankview.ParseCommitment(*config.Commitment); err != nil {
			return commitmentConfig{}, &InvalidParamsError{Message: err.Error()}
		}
	}
	if config.MinContextSlot != nil {
		conf.minContextSlot = *config.MinContextSlot
	}
	return conf, nil
}
