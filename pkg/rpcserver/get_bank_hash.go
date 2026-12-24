package rpcserver

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/filecoin-project/go-jsonrpc"
	"github.com/mr-tron/base58"
)

func (rpcServer *RpcServer) GetBankHash(ctx context.Context, p jsonrpc.RawParams) (string, error) {
	params, err := decodeBoundedParams(p, maxStandardRPCParamsBytes, maxStandardRPCParamElements)
	if err != nil {
		return "", &InvalidParamsError{Message: fmt.Sprintf("decoding params: %s", boundedErrorText(err.Error(), 128))}
	}

	if len(params) != 1 {
		return "", &InvalidParamsError{Message: "getBankHash requires one slot"}
	}

	var slot *uint64
	if err := json.Unmarshal(params[0], &slot); err != nil || slot == nil {
		return "", &InvalidParamsError{Message: "getBankHash requires an unsigned integer slot"}
	}

	pinned, ok := pinnedSlot(ctx)
	if ok && *slot != pinned {
		return "", &InvalidParamsError{Message: fmt.Sprintf("slot %d asked of an endpoint pinned to slot %d", *slot, pinned)}
	}
	var hash []byte
	err = rpcServer.outsideRecoveryGate(func() error {
		if ok {
			bank, err := rpcServer.pinnedBank(ctx, commitmentConfig{})
			if err != nil {
				return err
			}
			hash = bank.Bankhash[:]
			return nil
		}
		if root := rpcServer.rootedBank.Load(); rpcServer.acctsDb == nil || rpcServer.acctsDb.BankHashStore == nil || (root != nil && *slot > root.Slot) {
			return fmt.Errorf("unable to retrieve bankhash for slot %d", *slot)
		}
		var err error
		hash, err = rpcServer.acctsDb.GetBankHashForSlot(*slot)
		if err != nil || len(hash) != 32 {
			return fmt.Errorf("unable to retrieve bankhash for slot %d", *slot)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return base58.Encode(hash), nil
}
