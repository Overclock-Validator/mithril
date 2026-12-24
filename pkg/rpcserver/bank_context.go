package rpcserver

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/filecoin-project/go-jsonrpc"
)

type bankReadConfig struct {
	Commitment     *string `json:"commitment"`
	MinContextSlot *uint64 `json:"minContextSlot"`
}

func parseBankReadConfig(ctx context.Context, method string, p jsonrpc.RawParams) (bankReadConfig, error) {
	var config bankReadConfig
	if err := ctx.Err(); err != nil {
		return config, err
	}
	params, err := decodeBoundedParams(p, 4<<10, maxStandardRPCParamElements)
	if err != nil {
		return config, &InvalidParamsError{Message: fmt.Sprintf("decoding params: %s", boundedErrorText(err.Error(), 128))}
	}
	if len(params) > 1 {
		return config, &InvalidParamsError{Message: method + " accepts at most one config object"}
	}
	if len(params) == 1 {
		if err := json.Unmarshal(params[0], &config); err != nil {
			return config, &InvalidParamsError{Message: fmt.Sprintf("invalid %s config: %s", method, boundedErrorText(err.Error(), 128))}
		}
	}
	if config.Commitment != nil && *config.Commitment != "processed" && *config.Commitment != "confirmed" && *config.Commitment != "finalized" {
		return config, &InvalidParamsError{Message: "invalid commitment"}
	}
	return config, nil
}
