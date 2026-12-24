package rpcserver

import (
	"context"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/filecoin-project/go-jsonrpc"
)

type IsBlockhashValidResp struct {
	Context GetLatestBlockhashRespContext `json:"context"`
	Value   bool                          `json:"value"`
}

// IsBlockhashValid reports whether the selected bank still accepts a recent hash.
func (rpcServer *RpcServer) IsBlockhashValid(ctx context.Context, p jsonrpc.RawParams) (IsBlockhashValidResp, error) {
	params, err := decodeParams(p)
	if err != nil {
		return IsBlockhashValidResp{}, err
	}
	s, ok := firstString(params)
	if !ok {
		return IsBlockhashValidResp{}, &InvalidParamsError{Message: "isBlockhashValid requires a blockhash string"}
	}
	blockhash, err := parseRPCHash(s)
	if err != nil {
		return IsBlockhashValidResp{}, &InvalidParamsError{Message: "Invalid param: Invalid"}
	}
	commitment, _, err := parseCommitmentConfig(params, 1)
	if err != nil {
		return IsBlockhashValidResp{}, err
	}
	var resp IsBlockhashValidResp
	err = rpcServer.readView(ctx, commitment, func(r *bankview.Read) error {
		valid, err := blockhashValidAt(r, blockhash)
		if err != nil {
			return err
		}
		resp = IsBlockhashValidResp{Context: GetLatestBlockhashRespContext{ApiVersion: apiVersion(), Slot: r.View.Slot}, Value: valid}
		return nil
	})
	return resp, err
}
