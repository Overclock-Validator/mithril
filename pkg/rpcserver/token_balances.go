package rpcserver

import (
	"strconv"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

const tokenAccountMintOffset = 0

// tokenBalancesFromAccounts resolves each mint from the transaction snapshot
// first, then the selected bank. Missing or closed mints have no reportable
// balance. A nil snapshot (no accounts loaded) is distinct from an empty list.
func tokenBalancesFromAccounts(txAccts []*accounts.Account, reader sealevel.AccountReader, slot uint64) []TokenBalancePayload {
	if txAccts == nil {
		return nil
	}
	byKey := make(map[solana.PublicKey]*accounts.Account, len(txAccts))
	for _, a := range txAccts {
		if a != nil {
			byKey[a.Key] = a
		}
	}
	out := make([]TokenBalancePayload, 0)
	for idx, acct := range txAccts {
		mint, owner, amount, programID, ok := rpcindex.TokenAccountState(acct)
		if !ok {
			continue
		}
		mintAcct, seen := byKey[mint]
		if !seen && reader != nil {
			var err error
			mintAcct, err = reader.GetAccount(slot, mint)
			if err != nil {
				mintAcct = nil
			}
			byKey[mint] = mintAcct
		}
		decimals, valid := rpcindex.MintDecimals(mintAcct)
		if !valid || mintAcct.Owner != programID {
			continue
		}

		out = append(out, TokenBalancePayload{
			AccountIndex: uint8(idx),
			Mint:         mint.String(),
			Owner:        owner.String(),
			ProgramId:    programID.String(),
			UiTokenAmount: UiTokenAmountPayload{
				Amount:         strconv.FormatUint(amount, 10),
				Decimals:       decimals,
				UiAmount:       uiAmountForRaw(amount, decimals),
				UiAmountString: uiAmountStringForRaw(amount, decimals),
			},
		})
	}
	return out
}

func publicKeyFromOffset(data []byte, off int) solana.PublicKey {
	var pk solana.PublicKey
	copy(pk[:], data[off:off+32])
	return pk
}

func uiAmountForRaw(amount uint64, decimals uint8) *float64 {
	return rpcindex.UIAmount(amount, decimals)
}

func uiAmountStringForRaw(amount uint64, decimals uint8) string {
	return rpcindex.UIAmountString(amount, decimals)
}
