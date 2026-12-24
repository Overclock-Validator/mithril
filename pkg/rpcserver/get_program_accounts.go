package rpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"slices"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

// Both the candidate data and encoded result are bounded even if the
// caller asks for a zero-length slice or for parsed account data.
const indexedAccountBytes = 64 << 20

func indexedAccounts(ctx context.Context, r *bankview.Read, keys []solana.PublicKey) ([]*accounts.Account, error) {
	accts, err := r.AccountsWithDataLimit(ctx, keys, indexedAccountBytes)
	if errors.Is(err, accountsdb.ErrAccountDataLimit) {
		return nil, &InvalidParamsError{Message: "indexed account data exceeds 64 MiB"}
	}
	return accts, err
}

type accountList struct {
	values []KeyedAccount
	bytes  int
}

func (l *accountList) append(key solana.PublicKey, account any) error {
	entry := KeyedAccount{Pubkey: key.String(), Account: account}
	data, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	l.bytes += len(data) + 1
	if l.bytes+1 > indexedAccountBytes {
		return &InvalidParamsError{Message: "indexed account result exceeds 64 MiB"}
	}
	l.values = append(l.values, entry)
	return nil
}

type accountIndexError struct {
	jsonrpc.JSONRPCError
}

func (e *accountIndexError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return e.JSONRPCError, nil
}
func (e *accountIndexError) FromJSONRPCError(v jsonrpc.JSONRPCError) error {
	e.JSONRPCError = v
	return nil
}

func indexKeys(r *bankview.Read, kind string, key solana.PublicKey) ([]solana.PublicKey, error) {
	keys, err := r.Candidates(kind, key)
	return keys, indexLookupError(kind, key, err)
}

func indexLookupError(kind string, key solana.PublicKey, err error) error {
	switch err {
	case rpcindex.ErrNotIndexed:
		if kind == "largest" || kind == "supply" {
			return &accountIndexError{jsonrpc.JSONRPCError{Code: -32010, Message: kind + " index is not enabled on this node"}}
		}
		return &accountIndexError{jsonrpc.JSONRPCError{Code: -32010, Message: key.String() + " is not included in this node's " + kind + " index"}}
	case rpcindex.ErrIndexNotReady:
		return &accountIndexError{jsonrpc.JSONRPCError{Code: rpcCodeNodeUnhealthy, Message: err.Error()}}
	case rpcindex.ErrIndexTooLarge:
		return &InvalidParamsError{Message: err.Error()}
	}
	return err
}

type programRequest struct {
	key         solana.PublicKey
	conf        *GetAccountInfoConfig
	filters     []programFilter
	WithContext bool
	SortResults *bool
}

func parseProgramRequest(p jsonrpc.RawParams, method string) (*programRequest, error) {
	if len(p) > 16<<10 {
		return nil, &InvalidParamsError{Message: method + " parameters exceed 16 KiB"}
	}
	params, err := decodeBoundedParams(p, 16<<10, maxStandardRPCParamElements)
	var address string
	if err != nil || len(params) < 1 || len(params) > 2 || json.Unmarshal(params[0], &address) != nil || len(address) > 44 {
		return nil, &InvalidParamsError{Message: method + " requires a program and optional config"}
	}
	pk, err := solana.PublicKeyFromBase58(address)
	if err != nil {
		return nil, &InvalidParamsError{Message: "invalid program id"}
	}
	var opts struct {
		WithContext bool
		SortResults *bool
		Filters     json.RawMessage
	}
	if len(params) == 2 && json.Unmarshal(params[1], &opts) != nil {
		return nil, &InvalidParamsError{Message: "invalid program config"}
	}
	conf, err := parseAccountConfig(params, nil)
	if err != nil {
		return nil, err
	}
	if conf.AtSlot != nil {
		return nil, &InvalidParamsError{Message: method + " does not support a historical slot"}
	}
	filters, err := parseProgramFilters(opts.Filters)
	if err != nil {
		return nil, err
	}
	return &programRequest{pk, conf, filters, opts.WithContext, opts.SortResults}, nil
}

// GetProgramAccounts filters complete program candidates against one bank.
// Filtering always uses the full account data before applying dataSlice.
func (s *RpcServer) GetProgramAccounts(ctx context.Context, p jsonrpc.RawParams) (any, error) {
	opts, err := parseProgramRequest(p, "getProgramAccounts")
	if err != nil {
		return nil, err
	}
	pk, conf, filters := opts.key, opts.conf, opts.filters
	if err := acquireQueryResponse(ctx); err != nil {
		return nil, err
	}
	var resp any
	dataLimit, limitMiB := s.multipleAccountsLimit()
	var lastMintUsed uint64
	err = s.readView(ctx, accountReadConfig(conf), func(r *bankview.Read) error {
		keys, err := indexKeys(r, "program", pk)
		if err != nil {
			return err
		}
		if opts.SortResults == nil || *opts.SortResults {
			keys = slices.Clone(keys)
			sortAccountKeys(keys)
		}

		accts, err := indexedAccounts(ctx, r, keys)
		if err != nil {
			return err
		}
		parsed := conf.EncodingType != nil && *conf.EncodingType == GetAccountEncodingJson
		mintBudget := newTokenReadBudget(ctx, dataLimit, true)
		mints := make(map[solana.PublicKey]*tokenUI)
		list := accountList{values: []KeyedAccount{}}
		for i, a := range accts {
			if err := ctx.Err(); err != nil {
				return err
			}
			if a == nil || a.Lamports == 0 || a.Owner != pk || !matchesProgramFilters(filters, a) {
				continue
			}
			var value any
			if parsed {
				if mint, owner, amount, program, ok := rpcindex.TokenAccountState(a); ok {
					token, err := parsedIndexedTokenAccount(ctx, r, a, mints, mint, owner, amount, program, mintBudget)
					lastMintUsed = mintBudget.used
					if err != nil {
						return err
					}
					if token == nil {
						continue // the mint is missing or invalid at this bank
					}
					value = token
				}
			}
			if value == nil {
				value, err = accountInfoValue(a, conf)
				if err != nil {
					return err
				}
			}
			if err = list.append(keys[i], value); err != nil {
				return err
			}
		}
		lastMintUsed = mintBudget.used
		if err := ctx.Err(); err != nil {
			return err
		}
		if opts.WithContext {
			resp = KeyedAccountsResp{Context: accountContext(r.View.Slot), Value: list.values}
		} else {
			resp = list.values
		}
		return nil
	})
	if lastMintUsed > 0 {
		_ = chargeAccountResponseBytes(ctx, lastMintUsed, dataLimit, limitMiB)
	}
	if err != nil {
		if errors.Is(err, accountsdb.ErrAccountDataLimit) {
			return nil, &InvalidParamsError{Message: "account data exceeds request read budget"}
		}
		return nil, err
	}
	return resp, nil
}

func sortAccountKeys(keys []solana.PublicKey) {
	slices.SortFunc(keys, func(a, b solana.PublicKey) int { return slices.Compare(a[:], b[:]) })
}
