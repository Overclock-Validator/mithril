package rpcserver

import (
	"context"
	"encoding/base64"
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/fees"
	"github.com/filecoin-project/go-jsonrpc"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

type GetFeeForMessageResp struct {
	Context GetLatestBlockhashRespContext `json:"context"`
	Value   *uint64                       `json:"value"`
}

// GetFeeForMessage quotes a message at the selected bank. A quote does not
// establish that the blockhash or durable nonce is still usable.
func (rpcServer *RpcServer) GetFeeForMessage(ctx context.Context, p jsonrpc.RawParams) (GetFeeForMessageResp, error) {
	params, err := decodeParams(p)
	if err != nil {
		return GetFeeForMessageResp{}, err
	}
	encoded, ok := firstString(params)
	if !ok {
		return GetFeeForMessageResp{}, &InvalidParamsError{Message: "getFeeForMessage requires a base64 message"}
	}
	maxEncoded, maxRaw := base64TransactionSizeLimits(encoded)
	if len(encoded) > maxEncoded {
		return GetFeeForMessageResp{}, &InvalidParamsError{Message: "message too large"}
	}
	wire, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return GetFeeForMessageResp{}, &InvalidParamsError{Message: fmt.Sprintf("invalid base64 message: %v", err)}
	}
	if len(wire) > maxRaw {
		return GetFeeForMessageResp{}, &InvalidParamsError{Message: "message too large"}
	}
	var msg solana.Message
	decoder := bin.NewBinDecoder(wire)
	if err := msg.UnmarshalWithDecoder(decoder); err != nil {
		return GetFeeForMessageResp{}, &InvalidParamsError{Message: fmt.Sprintf("invalid message: %v", err)}
	}
	if decoder.HasRemaining() {
		return GetFeeForMessageResp{}, &InvalidParamsError{Message: "invalid message: trailing bytes"}
	}
	if err := msg.Sanitize(); err != nil {
		return GetFeeForMessageResp{}, &InvalidParamsError{Message: fmt.Sprintf("invalid message: %v", err)}
	}
	commitment, _, err := parseCommitmentConfig(params, 1)
	if err != nil {
		return GetFeeForMessageResp{}, err
	}
	var resp GetFeeForMessageResp
	err = rpcServer.readView(ctx, commitment, func(r *bankview.Read) error {
		resp = GetFeeForMessageResp{Context: GetLatestBlockhashRespContext{ApiVersion: apiVersion(), Slot: r.View.Slot}}
		feeInfo, err := fees.FeeForTransaction(&solana.Transaction{Message: msg}, r.View.Features)
		if err != nil {
			// A structurally valid message with an invalid fee configuration has no quote.
			return nil
		}
		resp.Value = &feeInfo.TotalFee
		return nil
	})
	return resp, err
}
