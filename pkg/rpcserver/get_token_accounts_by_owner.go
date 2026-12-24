package rpcserver

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/rpcdb"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/watch"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
	"github.com/mr-tron/base58"
)

// TokenEnumerationNotReadyError reports that the node cannot yet list every
// token account of an owner: accounts that existed before the wallet was
// registered and stayed idle are found only by scanning the account store,
// and recent discoveries may still be queued for the indexer.
type TokenEnumerationNotReadyError struct {
	Owner solana.PublicKey
}

func (e *TokenEnumerationNotReadyError) Error() string {
	return fmt.Sprintf("token accounts of %s are still being enumerated on this node; retry shortly, or pass allowPartial to list those found so far", e.Owner)
}

// indexerWait bounds how long a request waits for the indexer to handle
// blocks replay has already handed over.
const indexerWait = 200 * time.Millisecond

func (e *TokenEnumerationNotReadyError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{Code: rpcCodeNodeUnhealthy, Message: e.Error()}, nil
}

func (e *TokenEnumerationNotReadyError) FromJSONRPCError(jerr jsonrpc.JSONRPCError) error {
	if jerr.Code != rpcCodeNodeUnhealthy {
		return fmt.Errorf("unexpected code %d for TokenEnumerationNotReadyError", jerr.Code)
	}
	return nil
}

var _ jsonrpc.RPCErrorCodec = (*TokenEnumerationNotReadyError)(nil)

type KeyedAccount struct {
	Pubkey  string `json:"pubkey"`
	Account any    `json:"account"`
}

type GetTokenAccountsByOwnerResp = KeyedAccountsResp

type KeyedAccountsResp struct {
	Context GetAccountInfoRespContext `json:"context"`
	Value   []KeyedAccount            `json:"value"`
}

// GetTokenAccountsByOwner lists a wallet's token accounts at the
// selected bank. Candidates are every account the node has seen owned by the
// wallet: from the enumeration scan, finalized discoveries, and unfinalized
// discoveries up to the bank. Each is checked against the bank, so the result
// is exactly the accounts the wallet owns there.
func (rpcServer *RpcServer) GetTokenAccountsByOwner(ctx context.Context, p jsonrpc.RawParams) (GetTokenAccountsByOwnerResp, error) {
	return rpcServer.tokenAccounts(ctx, p, false)
}

// GetTokenAccountsByDelegate lists accounts that explicitly approved this
// delegate, regardless of whether their owners are watched.
func (rpcServer *RpcServer) GetTokenAccountsByDelegate(ctx context.Context, p jsonrpc.RawParams) (KeyedAccountsResp, error) {
	return rpcServer.tokenAccounts(ctx, p, true)
}

func (rpcServer *RpcServer) tokenAccounts(ctx context.Context, p jsonrpc.RawParams, byDelegate bool) (KeyedAccountsResp, error) {
	if len(p) > 16<<10 {
		return KeyedAccountsResp{}, &InvalidParamsError{Message: "token account parameters exceed 16 KiB"}
	}
	params, err := decodeOptionalParams(p)
	if err != nil || len(params) < 2 || len(params) > 3 {
		return GetTokenAccountsByOwnerResp{}, &InvalidParamsError{Message: "expected an address, filter and optional config"}
	}
	ownerStr, ok := firstString(params)
	if !ok || len(ownerStr) > 44 {
		return GetTokenAccountsByOwnerResp{}, &InvalidParamsError{Message: "expected a public key"}
	}
	owner, err := solana.PublicKeyFromBase58(ownerStr)
	if err != nil {
		return GetTokenAccountsByOwnerResp{}, &InvalidParamsError{Message: "Invalid param: Invalid"}
	}
	filter, _ := params[1].(map[string]any)
	mintStr, byMint := filter["mint"].(string)
	filterStr, byProgram := filter["programId"].(string)
	if len(filter) != 1 || byMint == byProgram {
		return GetTokenAccountsByOwnerResp{}, &InvalidParamsError{Message: "filter must contain exactly one of mint or programId"}
	}
	if byMint {
		filterStr = mintStr
	}
	if len(filterStr) > 44 {
		return GetTokenAccountsByOwnerResp{}, &InvalidParamsError{Message: "invalid token account filter"}
	}
	filterKey, err := solana.PublicKeyFromBase58(filterStr)
	if err != nil {
		return GetTokenAccountsByOwnerResp{}, &InvalidParamsError{Message: "invalid token account filter"}
	}
	if byProgram && filterKey != rpcindex.SPLTokenProgram && filterKey != rpcindex.Token2022Program {
		return GetTokenAccountsByOwnerResp{}, &InvalidParamsError{Message: "Invalid param: unrecognized Token program id"}
	}
	conf, err := parseGetAccountInfoConfMap(params[1:])
	if err != nil {
		return GetTokenAccountsByOwnerResp{}, err
	}
	if conf.AtSlot != nil {
		return GetTokenAccountsByOwnerResp{}, &InvalidParamsError{Message: "token account queries do not support a historical slot"}
	}
	var allowPartial bool
	if len(params) == 3 {
		m, _ := params[2].(map[string]any)
		if v, present := m["allowPartial"]; present {
			var ok bool
			allowPartial, ok = v.(bool)
			if !ok || byDelegate {
				return KeyedAccountsResp{}, &InvalidParamsError{Message: "allowPartial is a boolean for owner queries only"}
			}
		}
	}
	if err := acquireQueryResponse(ctx); err != nil {
		return KeyedAccountsResp{}, err
	}
	var resp KeyedAccountsResp
	dataLimit, limitMiB := rpcServer.multipleAccountsLimit()
	var lastMintUsed uint64
	err = rpcServer.readView(ctx, accountReadConfig(conf), func(r *bankview.Read) error {
		var candidates []solana.PublicKey
		var err error
		if byDelegate {
			candidates, err = r.Candidates("delegate", owner)
		} else if byMint && (rpcServer.history == nil || rpcServer.history.Registry().Kinds(owner)&watch.Wallet == 0) {
			err = rpcindex.ErrNotIndexed
		}
		// A complete mint bucket covers every authority for this mint,
		// including a mint with zero accounts. Keep the original error
		// when neither selection is available.
		fromMint := false
		if byMint && (err == rpcindex.ErrNotIndexed || err == rpcindex.ErrIndexTooLarge) {
			switch keys, mintErr := r.Candidates("mint", filterKey); mintErr {
			case nil:
				candidates, err, fromMint = keys, nil, true
			case rpcindex.ErrNotIndexed:
			default:
				return indexLookupError("mint", filterKey, mintErr)
			}
		}
		if byDelegate && err != nil {
			return indexLookupError("delegate", owner, err)
		}
		if !byDelegate && !fromMint {
			candidates, err = rpcServer.tokenAccountCandidates(ctx, owner, r.View.Slot, allowPartial)
			// Wallet recovery and enumeration can lag a complete mint index.
			// Use only the index pinned to this read; never mix partial lists.
			if byMint && err != nil {
				_, pending := err.(*TokenEnumerationNotReadyError)
				_, unavailable := err.(*transactionHistoryNotAvailableError)
				if pending || unavailable || errors.Is(err, rpcindex.ErrIndexTooLarge) {
					if keys, mintErr := r.Candidates("mint", filterKey); mintErr == nil {
						candidates, err = keys, nil
					}
				}
			}
			if errors.Is(err, rpcindex.ErrIndexTooLarge) {
				return &InvalidParamsError{Message: err.Error()}
			}
			if err != nil {
				return err
			}
		}
		// Validate mint filters even with no candidates. UI adjustments are
		// bank-specific and unnecessary for a raw account listing.
		programID := filterKey
		parsed := conf.EncodingType != nil && *conf.EncodingType == GetAccountEncodingJson
		mints := make(map[solana.PublicKey]*tokenUI)
		mintBudget := newTokenReadBudget(ctx, dataLimit, true)
		if byMint {
			if parsed {
				var ui tokenUI
				programID, ui, err = tokenMintUI(ctx, r, filterKey, mintBudget)
				mints[filterKey] = &ui
			} else {
				programID, _, err = readTokenMint(ctx, r, filterKey, mintBudget)
			}
			lastMintUsed = mintBudget.used
			if err != nil {
				return err
			}
		}
		list := accountList{values: []KeyedAccount{}}
		accts, err := indexedAccounts(ctx, r, candidates)
		if err != nil {
			return err
		}
		for i, a := range accts {
			if err := ctx.Err(); err != nil {
				return err
			}
			mint, acctOwner, amount, program, ok := rpcindex.TokenAccountState(a)
			if !ok || (!byDelegate && acctOwner != owner) || (byDelegate && (a.Data[72] != 1 || solana.PublicKey(a.Data[76:108]) != owner)) {
				continue // closed or reassigned at this bank
			}
			if program != programID || (byMint && mint != filterKey) {
				continue
			}
			var account any
			if parsed {
				value, err := parsedIndexedTokenAccount(ctx, r, a, mints, mint, acctOwner, amount, program, mintBudget)
				lastMintUsed = mintBudget.used
				if err != nil {
					return err
				}
				if value == nil {
					continue // A parsed listing contains only decodable accounts.
				}
				account = value
			} else {
				if account, err = accountInfoValue(a, conf); err != nil {
					return err
				}
			}
			if err := list.append(candidates[i], account); err != nil {
				return err
			}
		}
		lastMintUsed = mintBudget.used
		resp = GetTokenAccountsByOwnerResp{Context: accountContext(r.View.Slot), Value: list.values}
		return nil
	})
	if lastMintUsed > 0 {
		_ = chargeAccountResponseBytes(ctx, lastMintUsed, dataLimit, limitMiB)
	}
	if err != nil {
		if errors.Is(err, accountsdb.ErrAccountDataLimit) {
			return KeyedAccountsResp{}, &InvalidParamsError{Message: "account data exceeds request read budget"}
		}
		if errors.Is(err, errTokenDisplay) {
			return KeyedAccountsResp{}, &InvalidParamsError{Message: "Invalid param: Token mint could not be unpacked"}
		}
		return KeyedAccountsResp{}, err
	}
	return resp, nil
}

// tokenAccountCandidates returns the finalized token accounts recorded for
// owner plus unfinalized discoveries at or below maxSlot. The caller checks
// each against the bank, which also removes closed ones.
func (rpcServer *RpcServer) tokenAccountCandidates(ctx context.Context, owner solana.PublicKey, maxSlot uint64, allowPartial bool) ([]solana.PublicKey, error) {
	ix, err := rpcServer.historyAvailable()
	if err != nil {
		return nil, err
	}
	if !allowPartial && ix.Registry().Kinds(owner)&watch.Wallet == 0 {
		return nil, &InvalidParamsError{Message: fmt.Sprintf("token accounts are indexed only for watched wallets; add %s to rpc.watch or rpc.index_wallets", owner)}
	}
	// Replay queues discoveries before publishing the corresponding bank.
	if err := ix.WaitCompleted(ctx, indexerWait); err != nil && (!allowPartial || !errors.Is(err, rpcindex.ErrIndexerBehind)) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, &TokenEnumerationNotReadyError{Owner: owner}
	}
	if !allowPartial {
		if err := rpcServer.enumerator.Status(owner); err != nil {
			if err == rpcindex.ErrIndexNotReady {
				return nil, &TokenEnumerationNotReadyError{Owner: owner}
			}
			return nil, err
		}
	}
	// The indexer commits before removing pending entries. Reading pending
	// first can see a discovery twice, but cannot miss it during that handoff.
	set, err := ix.PendingTokenAccounts(ctx, owner, maxSlot)
	if err != nil {
		return nil, err
	}
	err = ix.Store().VisitTokenAccounts(owner, func(row rpcdb.TokenAccount) error {
		set[row.Account] = struct{}{}
		if len(set) > rpcindex.MaxIndexKeys {
			return rpcindex.ErrIndexTooLarge
		}
		return ctx.Err()
	})
	if err != nil {
		return nil, err
	}
	// A later close or transfer can delete a row belonging to this bank.
	// Verify the watermark after the scan, not before it.
	if through, err := ix.Store().Watermark(); err != nil {
		return nil, err
	} else if through > maxSlot {
		return nil, bankview.ErrInconsistent
	}
	out := make([]solana.PublicKey, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sortAccountKeys(out)
	return out, nil
}

// parsedIndexedTokenAccount shares mint resolution within one bank and one
// token program. A nil result means the account cannot be parsed as a token.
func parsedIndexedTokenAccount(ctx context.Context, r *bankview.Read, a *accounts.Account, mints map[solana.PublicKey]*tokenUI, mint, owner solana.PublicKey, amount uint64, program solana.PublicKey, budget *tokenReadBudget) (map[string]any, error) {
	ui, found := mints[mint]
	if !found {
		mintProgram, value, err := tokenMintUI(ctx, r, mint, budget)
		if _, invalid := err.(*InvalidParamsError); err != nil && !invalid && !errors.Is(err, errTokenDisplay) {
			return nil, err
		}
		if err == nil && mintProgram == program {
			ui = &value
		}
		mints[mint] = ui // cache missing and invalid mints too
	}
	if ui == nil {
		return nil, nil
	}
	state := "initialized"
	if a.Data[108] == 2 {
		state = "frozen"
	}
	info := map[string]any{
		"isNative":    a.Data[109] == 1,
		"mint":        mint.String(),
		"owner":       owner.String(),
		"state":       state,
		"tokenAmount": ui.format(amount),
	}
	// TokenAccountState validated the three optional field tags.
	if a.Data[72] == 1 {
		info["delegate"] = base58.Encode(a.Data[76:108])
		info["delegatedAmount"] = ui.format(binary.LittleEndian.Uint64(a.Data[121:129]))
	}
	if a.Data[109] == 1 {
		info["rentExemptReserve"] = uiTokenAmount(binary.LittleEndian.Uint64(a.Data[113:121]), ui.decimals)
	}
	if a.Data[129] == 1 {
		info["closeAuthority"] = base58.Encode(a.Data[133:165])
	}
	programName := "spl-token"
	if program == rpcindex.Token2022Program {
		programName = "spl-token-2022"
	}
	return map[string]any{
		"data": map[string]any{
			"parsed":  map[string]any{"info": info, "type": "account"},
			"program": programName,
			"space":   len(a.Data),
		},
		"executable": a.Executable,
		"lamports":   a.Lamports,
		"owner":      base58.Encode(a.Owner[:]),
		"rentEpoch":  a.RentEpoch,
		"space":      len(a.Data),
	}, nil
}
