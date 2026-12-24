package rpcserver

import (
	"slices"

	a "github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/gagliardetto/solana-go"
)

type accountsListTransaction struct {
	Signatures  []string             `json:"signatures"`
	AccountKeys []parsedAccountEntry `json:"accountKeys"`
}

type parsedAccountEntry struct {
	Pubkey   string `json:"pubkey"`
	Writable bool   `json:"writable"`
	Signer   bool   `json:"signer"`
	Source   string `json:"source"`
}

// transactionAccountList uses sanitized wire indices and the retained keys in
// static, writable lookup, readonly lookup order. A reserved key is never writable.
func transactionAccountList(message *solana.Message, keys []solana.PublicKey) []parsedAccountEntry {
	var called [256]bool
	for _, instruction := range message.Instructions {
		called[instruction.ProgramIDIndex] = true
	}
	hasLoader := slices.Contains(keys, solana.PublicKey(a.BpfLoaderUpgradeableAddr))
	signers := int(message.Header.NumRequiredSignatures)
	static := len(message.AccountKeys)
	writableEnd := static + message.NumWritableLookups()
	out := make([]parsedAccountEntry, len(keys))
	for i, key := range keys {
		source := "transaction"
		var writable bool
		switch {
		case i < signers:
			writable = i < signers-int(message.Header.NumReadonlySignedAccounts)
		case i < static:
			writable = i < static-int(message.Header.NumReadonlyUnsignedAccounts)
		default:
			source = "lookupTable"
			writable = i < writableEnd
		}
		out[i] = parsedAccountEntry{
			Pubkey: key.String(), Signer: i < signers, Source: source,
			Writable: writable && (!called[i] || hasLoader) && !everReserved(key),
		}
	}
	return out
}

// everReserved reports whether key is a reserved account once every pending
// reservation is active.
func everReserved(key solana.PublicKey) bool {
	_, reserved := sealevel.NewReservedAcctsSet[key]
	return reserved || sealevel.IsNativeProgram(key) || sealevel.IsSysvar(key) || key == solana.PublicKey(a.Secp256r1PrecompileAddr)
}
