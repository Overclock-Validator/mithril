package rpcserver

import (
	"context"
	"slices"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

const largestAccountLimit = 20

type rankedBalance struct {
	key    solana.PublicKey
	amount uint64
}

// Compare raw integers and address bytes, never rounded display amounts.
func rankBalance(top []rankedBalance, key solana.PublicKey, amount uint64) []rankedBalance {
	at := len(top)
	for at > 0 {
		prev := top[at-1]
		if prev.amount > amount || prev.amount == amount && slices.Compare(prev.key[:], key[:]) >= 0 {
			break
		}
		at--
	}
	if at == largestAccountLimit {
		return top
	}
	if len(top) < largestAccountLimit {
		top = append(top, rankedBalance{})
	}
	copy(top[at+1:], top[at:])
	top[at] = rankedBalance{key, amount}
	return top
}

func balanceConfig(p jsonrpc.RawParams) (commitmentConfig, map[string]any, error) {
	if len(p) > 4096 {
		return commitmentConfig{}, nil, &InvalidParamsError{Message: "balance query config exceeds 4 KiB"}
	}
	params, err := decodeParams(p)
	if err != nil {
		return commitmentConfig{}, nil, err
	}
	if len(params) > 1 {
		return commitmentConfig{}, nil, &InvalidParamsError{Message: "expected a single optional config"}
	}
	return parseCommitmentConfig(params, 0)
}

func supplyClock(r *bankview.Read) (sealevel.SysvarClock, error) {
	a, err := r.Account(sealevel.SysvarClockAddr)
	if err != nil {
		return sealevel.SysvarClock{}, err
	}
	clock := clockAtSlot(a, r.View.Slot)
	if clock == nil || a.Lamports == 0 || clock.UnixTimestamp < 0 {
		return sealevel.SysvarClock{}, bankview.ErrNotReady
	}
	return *clock, nil
}

type AccountBalance struct {
	Address  solana.PublicKey `json:"address"`
	Lamports uint64           `json:"lamports"`
}

type GetLargestAccountsResp struct {
	Context GetAccountInfoRespContext `json:"context"`
	Value   []AccountBalance          `json:"value"`
}

func (s *RpcServer) GetLargestAccounts(ctx context.Context, p jsonrpc.RawParams) (GetLargestAccountsResp, error) {
	var resp GetLargestAccountsResp
	conf, opts, err := balanceConfig(p)
	if err != nil {
		return resp, err
	}
	filter := opts["filter"]
	if filter != nil && filter != "circulating" && filter != "nonCirculating" {
		return resp, &InvalidParamsError{Message: "invalid largest accounts filter"}
	}
	if err := acquireQueryResponse(ctx); err != nil {
		return resp, err
	}
	err = s.readView(ctx, conf, func(r *bankview.Read) error {
		keys, err := indexKeys(r, "largest", solana.PublicKey{})
		if err != nil {
			return err
		}
		var clock sealevel.SysvarClock
		if filter != nil {
			clock, err = supplyClock(r)
			if err != nil {
				return err
			}
		}
		accts, err := indexedAccounts(ctx, r, keys)
		if err != nil {
			return err
		}
		floor := r.LargestFloor()
		top := make([]rankedBalance, 0, largestAccountLimit)
		for i, a := range accts {
			if err := ctx.Err(); err != nil {
				return err
			}
			if a == nil || a.Lamports < floor {
				continue
			}
			if filter != nil && rpcindex.NonCirculating(keys[i], a, clock) != (filter == "nonCirculating") {
				continue
			}
			top = rankBalance(top, keys[i], a.Lamports)
		}
		// At a higher floor, unseen smaller accounts could fill a short list.
		if floor > 1 && len(top) < largestAccountLimit {
			return bankview.ErrNotReady
		}
		resp = GetLargestAccountsResp{Context: accountContext(r.View.Slot), Value: make([]AccountBalance, len(top))}
		for i, b := range top {
			resp.Value[i] = AccountBalance{Address: b.key, Lamports: b.amount}
		}
		return nil
	})
	if err != nil {
		return GetLargestAccountsResp{}, err
	}
	return resp, nil
}

type Supply struct {
	Total                  uint64   `json:"total"`
	Circulating            uint64   `json:"circulating"`
	NonCirculating         uint64   `json:"nonCirculating"`
	NonCirculatingAccounts []string `json:"nonCirculatingAccounts"`
}

type GetSupplyResp struct {
	Context GetAccountInfoRespContext `json:"context"`
	Value   Supply                    `json:"value"`
}

func (s *RpcServer) GetSupply(ctx context.Context, p jsonrpc.RawParams) (GetSupplyResp, error) {
	var resp GetSupplyResp
	conf, opts, err := balanceConfig(p)
	if err != nil {
		return resp, err
	}
	var exclude bool
	if v, set := opts["excludeNonCirculatingAccountsList"]; set && v != nil {
		var ok bool
		if exclude, ok = v.(bool); !ok {
			return resp, &InvalidParamsError{Message: "invalid excludeNonCirculatingAccountsList"}
		}
	}
	if err := acquireQueryResponse(ctx); err != nil {
		return resp, err
	}
	err = s.readView(ctx, conf, func(r *bankview.Read) error {
		keys, err := indexKeys(r, "supply", solana.PublicKey{})
		if err != nil {
			return err
		}
		if !r.View.CapitalizationKnown {
			return bankview.ErrNotReady
		}
		clock, err := supplyClock(r)
		if err != nil {
			return err
		}
		accts, err := indexedAccounts(ctx, r, keys)
		if err != nil {
			return err
		}
		result := Supply{Total: r.View.Capitalization, NonCirculatingAccounts: []string{}}
		for i, key := range keys {
			if err := ctx.Err(); err != nil {
				return err
			}
			a := accts[i]
			if !rpcindex.NonCirculating(key, a, clock) {
				continue
			}
			if a != nil {
				if a.Lamports > result.Total-result.NonCirculating {
					return bankview.ErrNotReady
				}
				result.NonCirculating += a.Lamports
			}
			if !exclude {
				result.NonCirculatingAccounts = append(result.NonCirculatingAccounts, key.String())
			}
		}
		result.Circulating = result.Total - result.NonCirculating
		slices.Sort(result.NonCirculatingAccounts)
		resp = GetSupplyResp{Context: accountContext(r.View.Slot), Value: result}
		return nil
	})
	if err != nil {
		return GetSupplyResp{}, err
	}
	return resp, nil
}
