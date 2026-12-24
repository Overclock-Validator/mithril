package rpcserver

import (
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

// readSysvar decodes a sysvar account as of the read's bank.
func readSysvar(r *bankview.Read, addr solana.PublicKey, into interface {
	UnmarshalWithDecoder(*bin.Decoder) error
}) error {
	acct, err := r.Account(addr)
	if err != nil {
		return err
	}
	if acct == nil {
		return fmt.Errorf("sysvar %s missing at slot %d", addr, r.View.Slot)
	}
	return into.UnmarshalWithDecoder(bin.NewBinDecoder(acct.Data))
}

// The 150-entry sysvar includes the bank's own hash. Replay also accepts
// the most recently evicted hash at the inclusive age limit.
func blockhashValidAt(r *bankview.Read, blockhash solana.Hash) (bool, error) {
	if blockhash.IsZero() {
		return false, nil
	}
	if r.View.Blockhash == blockhash || r.View.LatestEvictedBlockhash == blockhash {
		return true, nil
	}
	var recent sealevel.SysvarRecentBlockhashes
	if err := readSysvar(r, solana.PublicKey(sealevel.SysvarRecentBlockHashesAddr), &recent); err != nil {
		return false, err
	}
	return recent.IsBlockhashAgeValid(blockhash), nil
}
