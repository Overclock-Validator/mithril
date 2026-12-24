package rpcserver

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/safemath"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
	"github.com/klauspost/compress/zstd"
	"github.com/mr-tron/base58"
)

type GetAccountInfoConfig struct {
	Commitment     string
	EncodingType   *int
	DataSlice      *GetAccountInfoDataSlice
	MinContextSlot uint64
	// AtSlot reads the account as it was at the end of this past slot, from
	// account history (Mithril extension, config field "slot").
	AtSlot *uint64
}

type GetAccountInfoDataSlice struct {
	Len    *uint64
	Offset *uint64
}

type GetAccountInfoRespContext struct {
	ApiVersion string `json:"apiVersion"`
	Slot       uint64 `json:"slot"`
}

type GetAccountInfoRespValue struct {
	Data       any    `json:"data"`
	Executable bool   `json:"executable"`
	Lamports   uint64 `json:"lamports"`
	Owner      string `json:"owner"`
	RentEpoch  uint64 `json:"rentEpoch"`
	Space      uint64 `json:"space"`
}

type GetAccountInfoResp struct {
	Context GetAccountInfoRespContext `json:"context"`
	Value   *GetAccountInfoRespValue  `json:"value"`
}

const (
	GetAccountEncodingBase58 = iota
	GetAccountEncodingBase64
	GetAccountEncodingBase64Zstd
	GetAccountEncodingJson
	GetAccountEncodingBinary
)

func (rpcServer *RpcServer) GetAccountInfo(ctx context.Context, p jsonrpc.RawParams) (GetAccountInfoResp, error) {
	params, err := decodeBoundedParams(p, maxStandardRPCParamsBytes, maxStandardRPCParamElements)
	if err != nil {
		return GetAccountInfoResp{}, &InvalidParamsError{Message: "invalid getAccountInfo parameters"}
	}

	if len(params) < 1 || len(params) > 2 {
		return GetAccountInfoResp{}, &InvalidParamsError{Message: "getAccountInfo requires a key and optional config"}
	}
	var pkStr string
	if err := json.Unmarshal(params[0], &pkStr); err != nil || len(pkStr) > 44 {
		return GetAccountInfoResp{}, &InvalidParamsError{Message: "invalid account key"}
	}
	pk, err := solana.PublicKeyFromBase58(pkStr)
	if err != nil {
		return GetAccountInfoResp{}, &InvalidParamsError{Message: "invalid base58 encoding"}
	}

	conf, err := parseAccountConfig(params, nil)
	if err != nil {
		return GetAccountInfoResp{}, &InvalidParamsError{Message: err.Error()}
	}
	if err := pinAccountConfig(ctx, conf); err != nil {
		return GetAccountInfoResp{}, err
	}
	dataLimit, limitMiB := rpcServer.multipleAccountsLimit()
	remaining, limited := remainingAccountResponseBytes(ctx, dataLimit)
	owner, _ := ctx.Value(queryResponseKey{}).(*historyResponseOwner)
	isWS := ctx.Value(rpcWebSocketKey{}) != nil

	readAccount := func(limit uint64, useLimit bool) (*accounts.Account, uint64, error) {
		if conf.AtSlot != nil {
			readLimit := bankview.NoDataLimit
			if useLimit {
				readLimit = limit
			}
			accts, readErr := rpcServer.accountsAtSlot(ctx, []solana.PublicKey{pk}, *conf.AtSlot, readLimit)
			if readErr != nil {
				return nil, 0, readErr
			}
			return accts[0], *conf.AtSlot, nil
		}
		var acct *accounts.Account
		var slot uint64
		readErr := rpcServer.readView(ctx, accountReadConfig(conf), func(r *bankview.Read) error {
			if useLimit {
				accts, err := r.AccountsWithDataLimit(ctx, []solana.PublicKey{pk}, limit)
				if err != nil {
					return err
				}
				acct = accts[0]
			} else {
				var err error
				acct, err = r.Account(pk)
				if err != nil {
					return err
				}
			}
			slot = r.View.Slot
			return nil
		})
		return acct, slot, readErr
	}

	budgetExceededErr := func() error {
		return &InvalidParamsError{
			Message: fmt.Sprintf("batched account responses exceed %d MiB of data, the most this node returns in one request", limitMiB),
		}
	}

	var (
		acct     *accounts.Account
		slot     uint64
		admitted bool
	)
	switch {
	case conf.AtSlot != nil:
		// Historical account reads may decompress history blocks or rebuild
		// compacted working-set entries; gate them with transport admission
		// before touching history storage.
		if err := acquireTransportQueryResponse(ctx); err != nil {
			return GetAccountInfoResp{}, err
		}
		admitted = true
		acct, slot, err = readAccount(remaining, limited)
		if errors.Is(err, accountsdb.ErrAccountDataLimit) {
			return GetAccountInfoResp{}, budgetExceededErr()
		}
	case isWS:
		// Base-port WebSocket rejects >256 KiB accounts at the header before reading body bytes.
		acct, slot, err = readAccount(largeAccountAdmissionBytes, true)
		if errors.Is(err, accountsdb.ErrAccountDataLimit) {
			return GetAccountInfoResp{}, errQueryResponseUnavailable
		}
	case owner != nil && remaining > largeAccountAdmissionBytes:
		// Probe up to 256 KiB first so >256 KiB accounts acquire HTTP query admission
		// while holding zero payload bytes in RAM.
		acct, slot, err = readAccount(largeAccountAdmissionBytes, true)
		if errors.Is(err, accountsdb.ErrAccountDataLimit) {
			if admitErr := acquireTransportQueryResponse(ctx); admitErr != nil {
				return GetAccountInfoResp{}, admitErr
			}
			admitted = true
			acct, slot, err = readAccount(remaining, limited)
			if errors.Is(err, accountsdb.ErrAccountDataLimit) {
				return GetAccountInfoResp{}, budgetExceededErr()
			}
		}
	default:
		acct, slot, err = readAccount(remaining, limited)
		if errors.Is(err, accountsdb.ErrAccountDataLimit) {
			return GetAccountInfoResp{}, budgetExceededErr()
		}
	}
	if err != nil {
		return GetAccountInfoResp{}, err
	}
	if err := rpcServer.chargeGetAccountInfoBytes(ctx, acct, dataLimit, limitMiB, admitted); err != nil {
		return GetAccountInfoResp{}, err
	}
	val, err := accountInfoValue(acct, conf)
	if err != nil {
		return GetAccountInfoResp{}, err
	}
	return GetAccountInfoResp{Context: accountContext(slot), Value: val}, nil
}

const largeAccountAdmissionBytes = 256 << 10

func (rpcServer *RpcServer) chargeGetAccountInfoBytes(ctx context.Context, acct *accounts.Account, dataLimit uint64, limitMiB int, admitted bool) error {
	if acct == nil || acct.Lamports == 0 {
		return nil
	}
	n := uint64(len(acct.Data))
	// Charge full pre-slice account data (matching getMultipleAccounts) so a
	// 100-call batch with dataSlice cannot bypass the per-request read budget.
	if err := chargeAccountResponseBytes(ctx, n, dataLimit, limitMiB); err != nil {
		return err
	}
	if admitted {
		return nil
	}
	owner, _ := ctx.Value(queryResponseKey{}).(*historyResponseOwner)
	needAdmission := n > largeAccountAdmissionBytes
	if !needAdmission && owner != nil && !owner.acquired && owner.accountDataBytes > largeAccountAdmissionBytes {
		needAdmission = true
	}
	if needAdmission {
		if err := acquireTransportQueryResponse(ctx); err != nil {
			return err
		}
	}
	return nil
}

func accountContext(slot uint64) GetAccountInfoRespContext {
	return GetAccountInfoRespContext{ApiVersion: apiVersion(), Slot: slot}
}

// accountReadConfig selects the bank an account method's parsed config asks
// for. parseAccountConfig has already validated the commitment.
func accountReadConfig(conf *GetAccountInfoConfig) commitmentConfig {
	level := bankview.Finalized
	if conf.Commitment != "" {
		level, _ = bankview.ParseCommitment(conf.Commitment)
	}
	return commitmentConfig{level: level, minContextSlot: conf.MinContextSlot}
}

func accountInfoValue(acct *accounts.Account, conf *GetAccountInfoConfig) (*GetAccountInfoRespValue, error) {
	if acct == nil || acct.Lamports == 0 {
		return nil, nil
	}
	var acctData any
	var err error
	if conf.EncodingType != nil && *conf.EncodingType == GetAccountEncodingJson && acct.Owner == addresses.VoteProgramAddr {
		acctData, err = parsedVoteAccountData(acct.Data, acct.Key)
	}
	if acctData == nil || err != nil {
		acctData, err = encodeAcctDataWithConfig(acct.Data, conf)
	}
	if err != nil {
		return nil, err
	}

	return accountValue(acct, acctData), nil
}

func accountValue(acct *accounts.Account, acctData any) *GetAccountInfoRespValue {
	return &GetAccountInfoRespValue{
		Data:       acctData,
		Executable: acct.Executable,
		Lamports:   acct.Lamports,
		Owner:      base58.Encode(acct.Owner[:]),
		RentEpoch:  acct.RentEpoch,
		Space:      uint64(len(acct.Data))}
}

func parseAccountConfig(params []json.RawMessage, defaultEncoding *int) (*GetAccountInfoConfig, error) {
	var input struct {
		Commitment     *string `json:"commitment"`
		Encoding       *string `json:"encoding"`
		MinContextSlot *uint64 `json:"minContextSlot"`
		Slot           *uint64 `json:"slot"`
		DataSlice      *struct {
			Length *uint64 `json:"length"`
			Offset *uint64 `json:"offset"`
		} `json:"dataSlice"`
	}
	if len(params) > 1 {
		if err := json.Unmarshal(params[1], &input); err != nil {
			return nil, &InvalidParamsError{Message: "invalid account config"}
		}
	}
	conf := &GetAccountInfoConfig{EncodingType: defaultEncoding}
	if input.Commitment != nil {
		if _, err := bankview.ParseCommitment(*input.Commitment); err != nil {
			return nil, &InvalidParamsError{Message: "invalid commitment"}
		}
		conf.Commitment = *input.Commitment
	}
	if input.MinContextSlot != nil {
		conf.MinContextSlot = *input.MinContextSlot
	}
	conf.AtSlot = input.Slot
	if input.Encoding != nil {
		encoding, err := parseGetAcctDataEncodingType(*input.Encoding)
		if err != nil {
			return nil, &InvalidParamsError{Message: err.Error()}
		}
		conf.EncodingType = &encoding
	}
	if input.DataSlice != nil {
		if input.DataSlice.Length == nil || input.DataSlice.Offset == nil {
			return nil, &InvalidParamsError{Message: "dataSlice requires length and offset"}
		}
		conf.DataSlice = &GetAccountInfoDataSlice{Len: input.DataSlice.Length, Offset: input.DataSlice.Offset}
		if conf.EncodingType != nil && *conf.EncodingType == GetAccountEncodingJson {
			return nil, &InvalidParamsError{Message: "cannot use jsonParsed with dataSlice"}
		}
	}
	return conf, nil
}

func parseGetAcctDataEncodingType(encodingStr string) (int, error) {
	switch encodingStr {
	case "binary":
		return GetAccountEncodingBinary, nil
	case "base58":
		return GetAccountEncodingBase58, nil

	case "base64":
		return GetAccountEncodingBase64, nil

	case "base64+zstd":
		return GetAccountEncodingBase64Zstd, nil

	case "jsonParsed":
		return GetAccountEncodingJson, nil

	default:
		return 0, fmt.Errorf("invalid data encoding %s", boundedErrorText(encodingStr, 64))
	}
}

func encodeAcctDataWithConfig(data []byte, config *GetAccountInfoConfig) (interface{}, error) {
	var offset uint64
	var length uint64

	length = uint64(len(data))
	if config.DataSlice != nil {
		if config.DataSlice.Len != nil {
			length = *config.DataSlice.Len
		}

		if config.DataSlice.Offset != nil {
			offset = *config.DataSlice.Offset
		}
	}
	selected := extractRequestedAcctData(data, length, offset)
	if (config.EncodingType == nil || *config.EncodingType == GetAccountEncodingBase58 || *config.EncodingType == GetAccountEncodingBinary) && len(selected) > 128 {
		return nil, &accountEncodingError{}
	}

	var encodingTypeStr string
	var dataStr string
	var dataObj interface{}

	if config.EncodingType != nil {
		switch *config.EncodingType {
		case GetAccountEncodingBinary:
			return base58.Encode(selected), nil
		case GetAccountEncodingBase58:
			{
				encodingTypeStr = "base58"
				acctData := extractRequestedAcctData(data, length, offset)
				if len(acctData) != 0 {
					dataStr = base58.Encode(acctData)
				}
			}

		case GetAccountEncodingJson:
			{
				if config.DataSlice != nil {
					return nil, fmt.Errorf("cannot use jsonParsed with dataSlice")
				}
			}

			fallthrough
		case GetAccountEncodingBase64:
			{
				encodingTypeStr = "base64"
				acctData := extractRequestedAcctData(data, length, offset)
				if len(acctData) != 0 {
					dataStr = base64.StdEncoding.EncodeToString(acctData)
				}
			}

		case GetAccountEncodingBase64Zstd:
			{
				encodingTypeStr = "base64+zstd"
				acctData := extractRequestedAcctData(data, length, offset)
				dataStr = base64.StdEncoding.EncodeToString(accountDataZstd.EncodeAll(acctData, nil))
			}
		}

		dataObj = []string{dataStr, encodingTypeStr}
	} else {
		dataObj = base58.Encode(selected)
	}

	return dataObj, nil
}

type accountEncodingError struct{}

func (*accountEncodingError) Error() string {
	return "Encoded binary (base 58) data should be less than 128 bytes, please use Base64 encoding."
}
func (e *accountEncodingError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{Code: -32600, Message: e.Error()}, nil
}
func (*accountEncodingError) FromJSONRPCError(value jsonrpc.JSONRPCError) error {
	if value.Code != -32600 {
		return fmt.Errorf("unexpected account encoding error code %d", value.Code)
	}
	return nil
}

func extractRequestedAcctData(data []byte, length uint64, offset uint64) []byte {
	if offset > uint64(len(data)) {
		return nil
	}

	end := safemath.SaturatingAddU64(length, offset)
	if end > uint64(len(data)) {
		return data[offset:]
	}

	return data[offset : offset+length]
}

// parseGetAccountInfoConfMap parses the account config object at params[1] of
// an already decoded parameter list, with parseAccountConfig's rules.
func parseGetAccountInfoConfMap(params []interface{}) (*GetAccountInfoConfig, error) {
	raw := make([]json.RawMessage, len(params))
	for i, param := range params {
		encoded, err := json.Marshal(param)
		if err != nil {
			return nil, err
		}
		raw[i] = encoded
	}
	return parseAccountConfig(raw, nil)
}

// accountDataZstd compresses account data for the base64+zstd encoding: the
// pure-Go zstd the rest of the node uses, at its default level. One encoder
// serves every request; EncodeAll may be called concurrently.
var accountDataZstd = func() *zstd.Encoder {
	// Empty data needs a whole frame: the encoder leaves it out by default, and
	// Solana clients decode what they get and fail on no bytes at all.
	encoder, err := zstd.NewWriter(nil, zstd.WithZeroFrames(true))
	if err != nil {
		panic(fmt.Sprintf("zstd encoder: %v", err)) // only for invalid options
	}
	return encoder
}()
