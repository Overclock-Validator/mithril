package rpcserver

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"strconv"
	"strings"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

type UITokenAmount struct {
	Amount         string   `json:"amount"`
	Decimals       uint8    `json:"decimals"`
	UIAmount       *float64 `json:"uiAmount"`
	UIAmountString string   `json:"uiAmountString"`
}

type GetTokenAmountResp struct {
	Context GetAccountInfoRespContext `json:"context"`
	Value   UITokenAmount             `json:"value"`
}

func uiTokenAmount(amount uint64, decimals uint8) UITokenAmount {
	return UITokenAmount{
		Amount:         strconv.FormatUint(amount, 10),
		Decimals:       decimals,
		UIAmount:       uiAmountForRaw(amount, decimals),
		UIAmountString: uiAmountStringForRaw(amount, decimals),
	}
}

// tokenReadBudget bounds cumulative token account & mint payload reads within
// one bank-view attempt and coordinates HTTP query admission across batches.
type tokenReadBudget struct {
	limit     uint64
	remaining uint64
	limited   bool
	used      uint64
	admitted  bool
}

func newTokenReadBudget(ctx context.Context, dataLimit uint64, alreadyAdmitted bool) *tokenReadBudget {
	remaining, limited := remainingAccountResponseBytes(ctx, dataLimit)
	if alreadyAdmitted && !limited && dataLimit != math.MaxUint64 {
		remaining, limited = dataLimit, true
	}
	return &tokenReadBudget{
		limit:     dataLimit,
		remaining: remaining,
		limited:   limited,
		admitted:  alreadyAdmitted,
	}
}

// readBoundedTokenAccount checks an account's 136-byte header before reading
// payload bytes so passing an arbitrary large program/data account to token
// balance or supply RPCs cannot allocate megabytes of payload data.
// Budget exhaustion returns accountsdb.ErrAccountDataLimit unwrapped so callers
// can distinguish it from missing/invalid mint params.
func readBoundedTokenAccount(ctx context.Context, r *bankview.Read, pk solana.PublicKey, isMint bool, b *tokenReadBudget) (*accounts.Account, error) {
	hdr, err := r.AccountHeader(pk)
	if err != nil || hdr == nil || hdr.Lamports == 0 {
		return nil, err
	}
	owner := solana.PublicKey(hdr.Owner)
	if owner != rpcindex.SPLTokenProgram && owner != rpcindex.Token2022Program {
		return &accounts.Account{Key: pk, Lamports: hdr.Lamports, Owner: hdr.Owner}, nil
	}
	if owner == rpcindex.SPLTokenProgram {
		wantLen := uint64(165)
		if isMint {
			wantLen = 82
		}
		if hdr.DataLen != wantLen {
			return &accounts.Account{Key: pk, Lamports: hdr.Lamports, Owner: hdr.Owner}, nil
		}
	}
	if b != nil && b.limited && hdr.DataLen > b.remaining {
		return nil, accountsdb.ErrAccountDataLimit
	}
	isWS := ctx.Value(rpcWebSocketKey{}) != nil
	if hdr.DataLen > largeAccountAdmissionBytes {
		if isWS {
			return nil, errQueryResponseUnavailable
		}
		if b == nil || !b.admitted {
			if err := acquireTransportQueryResponse(ctx); err != nil {
				return nil, err
			}
			if b != nil {
				b.admitted = true
			}
		}
	} else if !isWS && (b == nil || !b.admitted) {
		if qOwner, _ := ctx.Value(queryResponseKey{}).(*historyResponseOwner); qOwner != nil && !qOwner.acquired {
			used := uint64(0)
			if b != nil {
				used = b.used
			}
			if hdr.DataLen > largeAccountAdmissionBytes || used > largeAccountAdmissionBytes || qOwner.accountDataBytes+used+hdr.DataLen > largeAccountAdmissionBytes {
				if err := acquireTransportQueryResponse(ctx); err != nil {
					return nil, err
				}
				if b != nil {
					b.admitted = true
				}
			}
		}
	}
	readLimit := bankview.NoDataLimit
	if b != nil && b.limited {
		readLimit = b.remaining
	}
	if hdr.DataLen <= largeAccountAdmissionBytes && readLimit > largeAccountAdmissionBytes {
		readLimit = largeAccountAdmissionBytes
	}
	accts, err := r.AccountsWithDataLimit(ctx, []solana.PublicKey{pk}, readLimit)
	if err != nil {
		return nil, err
	}
	if accts[0] != nil && b != nil {
		n := uint64(len(accts[0].Data))
		if b.limited {
			if n > b.remaining {
				return nil, accountsdb.ErrAccountDataLimit
			}
			b.remaining -= n
		}
		b.used += n
	}
	return accts[0], nil
}

// readTokenMint resolves the mint for token account queries. Wrapped SOL has
// protocol-defined decimals; supply queries still require an actual mint.
func readTokenMint(ctx context.Context, r *bankview.Read, mint solana.PublicKey, b *tokenReadBudget) (program solana.PublicKey, account *accounts.Account, err error) {
	if mint == solana.WrappedSol {
		return solana.TokenProgramID, nil, nil
	}
	a, err := readBoundedTokenAccount(ctx, r, mint, true, b)
	if err != nil {
		return program, nil, err
	}
	if a == nil || a.Lamports == 0 {
		return program, nil, &InvalidParamsError{Message: "Invalid param: could not find mint"}
	}
	if a.Owner != rpcindex.SPLTokenProgram && a.Owner != rpcindex.Token2022Program {
		return program, nil, &InvalidParamsError{Message: "Invalid param: not a Token mint"}
	}
	if _, ok := rpcindex.MintDecimals(a); !ok {
		return program, nil, &InvalidParamsError{Message: "Invalid param: Token mint could not be unpacked"}
	}
	return a.Owner, a, nil
}

type tokenUI struct {
	decimals uint8
	factor   float64
	scaled   bool
}

func (ui tokenUI) format(amount uint64) UITokenAmount {
	if ui.factor == 0 {
		return uiTokenAmount(amount, ui.decimals)
	}
	v := float64(amount) * ui.factor
	if ui.scaled {
		v = math.Trunc(v) / math.Pow10(int(ui.decimals))
	}
	s := strconv.FormatFloat(v, 'f', int(ui.decimals), 64)
	if ui.decimals != 0 {
		s = strings.TrimSuffix(strings.TrimRight(s, "0"), ".")
	}
	// Both UI fields describe the same rounded string, not the raw float.
	v, _ = strconv.ParseFloat(s, 64)
	return UITokenAmount{Amount: strconv.FormatUint(amount, 10), Decimals: ui.decimals, UIAmount: &v, UIAmountString: s}
}

func tokenMintUI(ctx context.Context, r *bankview.Read, mint solana.PublicKey, b *tokenReadBudget) (solana.PublicKey, tokenUI, error) {
	program, a, err := readTokenMint(ctx, r, mint, b)
	if err != nil || a == nil {
		return program, tokenUI{decimals: 9}, err
	}
	ui, err := mintDisplay(r, a)
	return program, ui, err
}

var errTokenDisplay = errors.New("invalid token mint display extension")

// mintDisplay uses the selected bank's clock, never the RPC host's time.
// The caller has already validated the base mint and its account type.
func mintDisplay(r *bankview.Read, a *accounts.Account) (tokenUI, error) {
	ui := tokenUI{decimals: a.Data[44]}
	if len(a.Data) <= 166 {
		return ui, nil
	}
	const interestBearing, scaledUI = 10, 25
	le := binary.LittleEndian
	for rest := a.Data[166:]; len(rest) > 0; {
		if len(rest) < 2 || le.Uint16(rest) == 0 {
			break
		}
		if len(rest) < 4 {
			return ui, errTokenDisplay
		}
		kind, size := le.Uint16(rest), int(le.Uint16(rest[2:]))
		if size > len(rest)-4 {
			return ui, errTokenDisplay
		}
		data := rest[4 : 4+size]
		rest = rest[4+size:]
		if kind != scaledUI && kind != interestBearing {
			continue
		}
		if ui.factor != 0 || (kind == scaledUI && size != 56) || (kind == interestBearing && size != 52) {
			return ui, errTokenDisplay
		}
		clock, err := r.Account(sealevel.SysvarClockAddr)
		if err != nil {
			return ui, err
		}
		now := clockTimeAtSlot(clock, r.View.Slot)
		if now == nil || clock.Lamports == 0 {
			return ui, bankview.ErrNotReady
		}
		if kind == scaledUI {
			ui.scaled = true
			ui.factor = math.Float64frombits(le.Uint64(data[32:]))
			if *now >= int64(le.Uint64(data[40:])) {
				ui.factor = math.Float64frombits(le.Uint64(data[48:]))
			}
		} else {
			start, last := int64(le.Uint64(data[32:])), int64(le.Uint64(data[42:]))
			if (last-start < 0) != (last < start) || (*now-last < 0) != (*now < last) {
				return ui, errTokenDisplay
			}
			rate := func(seconds int64, bps uint16) float64 {
				return math.Exp(float64(seconds) * float64(int16(bps)) / 31_556_736 / 10_000)
			}
			ui.factor = rate(last-start, le.Uint16(data[40:])) * rate(*now-last, le.Uint16(data[50:])) / math.Pow10(int(ui.decimals))
		}
		if !(ui.factor > 0) || ui.factor > math.MaxFloat64/float64(math.MaxUint64) {
			return ui, errTokenDisplay
		}
	}
	return ui, nil
}

func tokenRequest(p jsonrpc.RawParams, name string) (solana.PublicKey, commitmentConfig, error) {
	if len(p) > 16<<10 {
		return solana.PublicKey{}, commitmentConfig{}, &InvalidParamsError{Message: name + " parameters exceed 16 KiB"}
	}
	params, err := decodeParams(p)
	if err != nil {
		return solana.PublicKey{}, commitmentConfig{}, err
	}
	s, ok := firstString(params)
	if !ok || len(s) > 44 || len(params) > 2 {
		return solana.PublicKey{}, commitmentConfig{}, &InvalidParamsError{Message: name + " requires an address and optional config"}
	}
	pk, err := solana.PublicKeyFromBase58(s)
	if err != nil {
		return solana.PublicKey{}, commitmentConfig{}, &InvalidParamsError{Message: "Invalid param: Invalid"}
	}
	commitment, _, err := parseCommitmentConfig(params, 1)
	return pk, commitment, err
}

func (rpcServer *RpcServer) tokenAmountMethod(ctx context.Context, p jsonrpc.RawParams, name string, read func(r *bankview.Read, pk solana.PublicKey, b *tokenReadBudget) (uint64, tokenUI, error)) (GetTokenAmountResp, error) {
	pk, commitment, err := tokenRequest(p, name)
	if err != nil {
		return GetTokenAmountResp{}, err
	}
	dataLimit, limitMiB := rpcServer.multipleAccountsLimit()
	admitted := false
	var lastUsed uint64
	var resp GetTokenAmountResp
	err = rpcServer.readView(ctx, commitment, func(r *bankview.Read) error {
		b := newTokenReadBudget(ctx, dataLimit, admitted)
		amount, ui, readErr := read(r, pk, b)
		admitted = b.admitted
		lastUsed = b.used
		if readErr != nil {
			return readErr
		}
		resp = GetTokenAmountResp{Context: accountContext(r.View.Slot), Value: ui.format(amount)}
		return nil
	})
	if lastUsed > 0 {
		chargeErr := chargeAccountResponseBytes(ctx, lastUsed, dataLimit, limitMiB)
		if err == nil && chargeErr != nil {
			return GetTokenAmountResp{}, chargeErr
		}
	}
	if err != nil {
		if errors.Is(err, accountsdb.ErrAccountDataLimit) {
			return GetTokenAmountResp{}, &InvalidParamsError{Message: "account data exceeds request read budget"}
		}
		if errors.Is(err, errTokenDisplay) {
			return GetTokenAmountResp{}, &InvalidParamsError{Message: "Invalid param: Token mint could not be unpacked"}
		}
		return GetTokenAmountResp{}, err
	}
	return resp, nil
}

// GetTokenAccountBalance returns a token account's balance at the selected bank.
func (rpcServer *RpcServer) GetTokenAccountBalance(ctx context.Context, p jsonrpc.RawParams) (GetTokenAmountResp, error) {
	return rpcServer.tokenAmountMethod(ctx, p, "getTokenAccountBalance", func(r *bankview.Read, pk solana.PublicKey, b *tokenReadBudget) (uint64, tokenUI, error) {
		acct, err := readBoundedTokenAccount(ctx, r, pk, false, b)
		if err != nil {
			return 0, tokenUI{}, err
		}
		mint, _, amount, program, ok := rpcindex.TokenAccountState(acct)
		if !ok {
			return 0, tokenUI{}, &InvalidParamsError{Message: "Invalid param: not a Token account"}
		}
		mintProgram, ui, err := tokenMintUI(ctx, r, mint, b)
		if err != nil {
			return 0, tokenUI{}, err
		}
		if mintProgram != program {
			return 0, tokenUI{}, &InvalidParamsError{Message: "Invalid param: mint could not be unpacked"}
		}
		return amount, ui, nil
	})
}

// GetTokenSupply returns a mint's supply at the selected bank.
func (rpcServer *RpcServer) GetTokenSupply(ctx context.Context, p jsonrpc.RawParams) (GetTokenAmountResp, error) {
	return rpcServer.tokenAmountMethod(ctx, p, "getTokenSupply", func(r *bankview.Read, pk solana.PublicKey, b *tokenReadBudget) (uint64, tokenUI, error) {
		acct, err := readBoundedTokenAccount(ctx, r, pk, true, b)
		if err != nil {
			return 0, tokenUI{}, err
		}
		_, ok := rpcindex.MintDecimals(acct)
		if !ok {
			return 0, tokenUI{}, &InvalidParamsError{Message: "Invalid param: not a Token mint"}
		}
		ui, err := mintDisplay(r, acct)
		return binary.LittleEndian.Uint64(acct.Data[36:44]), ui, err
	})
}

// TokenAccountBalance pairs a token account address with its mint amount.
type TokenAccountBalance struct {
	Address string `json:"address"`
	UITokenAmount
}

// GetTokenLargestAccountsResp reports balances at one bank.
type GetTokenLargestAccountsResp struct {
	Context GetAccountInfoRespContext `json:"context"`
	Value   []TokenAccountBalance     `json:"value"`
}

// GetTokenLargestAccounts keeps the largest twenty raw balances, breaking
// ties by descending public key. Formatting cannot affect the ranking.
func (s *RpcServer) GetTokenLargestAccounts(ctx context.Context, p jsonrpc.RawParams) (GetTokenLargestAccountsResp, error) {
	var resp GetTokenLargestAccountsResp
	mint, conf, err := tokenRequest(p, "getTokenLargestAccounts")
	if err != nil {
		return resp, err
	}
	if err := acquireQueryResponse(ctx); err != nil {
		return resp, err
	}
	dataLimit, limitMiB := s.multipleAccountsLimit()
	var lastMintUsed uint64
	err = s.readView(ctx, conf, func(r *bankview.Read) error {
		keys, err := indexKeys(r, "mint", mint)
		if err != nil {
			return err
		}
		budget := newTokenReadBudget(ctx, dataLimit, true)
		program, ui, err := tokenMintUI(ctx, r, mint, budget)
		lastMintUsed = budget.used
		if err != nil {
			return err
		}
		accts, err := indexedAccounts(ctx, r, keys)
		if err != nil {
			return err
		}

		top := make([]rankedBalance, 0, largestAccountLimit)
		for i, a := range accts {
			if err := ctx.Err(); err != nil {
				return err
			}
			m, _, amount, owner, ok := rpcindex.TokenAccountState(a)
			if !ok || m != mint || owner != program {
				continue
			}
			top = rankBalance(top, keys[i], amount)
		}
		resp = GetTokenLargestAccountsResp{Context: accountContext(r.View.Slot), Value: make([]TokenAccountBalance, len(top))}
		for i, b := range top {
			resp.Value[i] = TokenAccountBalance{Address: b.key.String(), UITokenAmount: ui.format(b.amount)}
		}
		return nil
	})
	if lastMintUsed > 0 {
		_ = chargeAccountResponseBytes(ctx, lastMintUsed, dataLimit, limitMiB)
	}
	if err != nil {
		if errors.Is(err, accountsdb.ErrAccountDataLimit) {
			return GetTokenLargestAccountsResp{}, &InvalidParamsError{Message: "account data exceeds request read budget"}
		}
		if errors.Is(err, errTokenDisplay) {
			return GetTokenLargestAccountsResp{}, &InvalidParamsError{Message: "Invalid param: Token mint could not be unpacked"}
		}
		return GetTokenLargestAccountsResp{}, err
	}
	return resp, nil
}
