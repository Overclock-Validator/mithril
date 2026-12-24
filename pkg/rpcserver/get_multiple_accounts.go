package rpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

// defaultMultipleAccountsDataMiB is how much account data one
// getMultipleAccounts call may read unless the operator sets another limit
// (rpc.multiple_accounts_max_mib). A call can name 100 accounts of up to
// 10 MiB each, so this bound prevents a single request from reading a gigabyte
// while still fitting batches containing several large program accounts.
const defaultMultipleAccountsDataMiB = 64

// SetMultipleAccountsDataLimit sets how many MiB of account data one
// getMultipleAccounts call may read: zero for the default, below zero for no
// limit. Call it before the server starts.
func (rpcServer *RpcServer) SetMultipleAccountsDataLimit(mib int) {
	rpcServer.multipleAccountsMiB = mib
}

// multipleAccountsLimit returns the data budget of one call in bytes and in
// MiB; the MiB figure is zero when there is no limit.
func (rpcServer *RpcServer) multipleAccountsLimit() (bytes uint64, mib int) {
	switch mib = rpcServer.multipleAccountsMiB; {
	case mib < 0:
		return math.MaxUint64, 0
	case mib == 0:
		mib = defaultMultipleAccountsDataMiB
	}
	return uint64(mib) << 20, mib
}

// GetMultipleAccountsResp preserves request order and one bank's context.
type GetMultipleAccountsResp struct {
	Context GetAccountInfoRespContext  `json:"context"`
	Value   []*GetAccountInfoRespValue `json:"value"`
}

// GetMultipleAccounts reads every key from one bank view at the requested
// commitment. Its response permit covers serialization and the final write.
func (rpcServer *RpcServer) GetMultipleAccounts(ctx context.Context, p jsonrpc.RawParams) (GetMultipleAccountsResp, error) {
	if len(p) > 16<<10 {
		return GetMultipleAccountsResp{}, &InvalidParamsError{Message: "getMultipleAccounts parameters exceed 16 KiB"}
	}
	params, err := decodeBoundedParams(p, 16<<10, maxStandardRPCParamElements)
	if err != nil || len(params) < 1 || len(params) > 2 {
		return GetMultipleAccountsResp{}, &InvalidParamsError{Message: "getMultipleAccounts requires keys and optional config"}
	}
	keyValues, err := decodeBoundedParams(jsonrpc.RawParams(params[0]), 16<<10, 100)
	if err != nil || keyValues == nil || len(keyValues) > 100 {
		return GetMultipleAccountsResp{}, &InvalidParamsError{Message: "getMultipleAccounts requires an array of at most 100 keys"}
	}
	keys := make([]solana.PublicKey, len(keyValues))
	for i, value := range keyValues {
		var key string
		if err := json.Unmarshal(value, &key); err != nil || len(key) > 44 {
			return GetMultipleAccountsResp{}, &InvalidParamsError{Message: "invalid account key"}
		}
		keys[i], err = solana.PublicKeyFromBase58(key)
		if err != nil {
			return GetMultipleAccountsResp{}, &InvalidParamsError{Message: "invalid base58 encoding"}
		}
	}
	encoding := GetAccountEncodingBase64
	conf, err := parseAccountConfig(params, &encoding)
	if err != nil {
		return GetMultipleAccountsResp{}, err
	}
	if err := pinAccountConfig(ctx, conf); err != nil {
		return GetMultipleAccountsResp{}, err
	}
	if err := acquireQueryResponse(ctx); err != nil {
		return GetMultipleAccountsResp{}, err
	}
	var accountSet []*accounts.Account
	var slot uint64
	dataLimit, limitMiB := rpcServer.multipleAccountsLimit()
	readLimit := dataLimit
	if remaining, limited := remainingAccountResponseBytes(ctx, dataLimit); limited && remaining < readLimit {
		readLimit = remaining
	}
	if conf.AtSlot != nil {
		slot = *conf.AtSlot
		accountSet, err = rpcServer.accountsAtSlot(ctx, keys, slot, readLimit)
	} else {
		err = rpcServer.readView(ctx, accountReadConfig(conf), func(r *bankview.Read) error {
			var err error
			accountSet, err = r.AccountsWithDataLimit(ctx, keys, readLimit)
			slot = r.View.Slot
			return err
		})
	}
	if err != nil {
		if errors.Is(err, accountsdb.ErrAccountDataLimit) {
			return GetMultipleAccountsResp{}, &InvalidParamsError{Message: fmt.Sprintf("the %d accounts asked for hold more than %d MiB of data, the most this node reads in one getMultipleAccounts call; ask for fewer accounts per call (the node's operator can raise rpc.multiple_accounts_max_mib)", len(keys), limitMiB)}
		}
		return GetMultipleAccountsResp{}, err
	}
	var totalReadBytes uint64
	for _, acct := range accountSet {
		if acct != nil && acct.Lamports != 0 {
			totalReadBytes += uint64(len(acct.Data))
		}
	}
	if err := chargeAccountResponseBytes(ctx, totalReadBytes, dataLimit, limitMiB); err != nil {
		return GetMultipleAccountsResp{}, err
	}
	response := GetMultipleAccountsResp{Context: accountContext(slot), Value: make([]*GetAccountInfoRespValue, len(keys))}
	// A parsed (JSON) answer may be twice the data budget.
	parsedLimited, parsedRemaining := limitMiB > 0, 2*limitMiB<<20
	for i, acct := range accountSet {
		if err := ctx.Err(); err != nil {
			return GetMultipleAccountsResp{}, err
		}
		response.Value[i], err = accountInfoValue(acct, conf)
		if err != nil {
			return GetMultipleAccountsResp{}, err
		}
		if conf.EncodingType != nil && *conf.EncodingType == GetAccountEncodingJson {
			// Charge actual JSON values, including duplicates, nulls and base64
			// fallbacks. This bounds retained output, not marshal scratch space.
			encoded, err := json.Marshal(response.Value[i])
			if err != nil {
				return GetMultipleAccountsResp{}, err
			}
			if parsedLimited && len(encoded) > parsedRemaining {
				return GetMultipleAccountsResp{}, &InvalidParamsError{Message: fmt.Sprintf("the parsed accounts asked for exceed %d MiB, the most this node returns for one getMultipleAccounts call; ask for fewer accounts per call (the node's operator can raise rpc.multiple_accounts_max_mib)", 2*limitMiB)}
			}
			parsedRemaining -= len(encoded)
		}
	}
	if err := ctx.Err(); err != nil {
		return GetMultipleAccountsResp{}, err
	}
	return response, nil
}
