package rpcserver

import (
	"context"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

var agGenesisCertAddr, _, agGenesisCertAddrErr = solana.FindProgramAddress(
	[][]byte{[]byte("carlgration")}, solana.PublicKey(features.Alpenglow.Address))

// AgGenesisCert encodes all byte sequences as JSON arrays, not base58 or base64.
type AgGenesisCert struct {
	Block struct {
		Slot    uint64   `json:"slot"`
		BlockID [32]byte `json:"blockId"`
	} `json:"block"`
	Signature struct {
		Signature [192]byte `json:"signature"`
		Bitmap    []uint16  `json:"bitmap"`
	} `json:"signature"`
}

func (server *RpcServer) GetAgGenesisCert(ctx context.Context, p jsonrpc.RawParams) (*AgGenesisCert, error) {
	if err := noParams("getAgGenesisCert", p); err != nil {
		return nil, err
	}
	if agGenesisCertAddrErr != nil {
		return nil, agGenesisCertAddrErr
	}
	var result *AgGenesisCert
	err := server.readView(ctx, commitmentConfig{level: bankview.Finalized}, func(r *bankview.Read) error {
		result = nil
		if err := ctx.Err(); err != nil {
			return err
		}
		acct, err := r.Account(agGenesisCertAddr)
		if err != nil || acct != nil && (acct.Key != agGenesisCertAddr || acct.Executable || acct.Owner != solana.SystemProgramID) {
			return bankview.ErrNotReady
		}
		if acct == nil || len(acct.Data) == 0 {
			// Prefunding can create an empty account before migration. A populated
			// nanosecond clock on this bank rules out a pre-migration result.
			clock, err := r.Account(replay.NanosecondClockAccountAddr())
			if err != nil || clock != nil && len(clock.Data) != 0 {
				return bankview.ErrNotReady
			}
			return nil
		}
		cert, err := turbine.UnmarshalGenesisCert(acct.Data)
		if err != nil || cert.Slot > r.View.Slot {
			return bankview.ErrNotReady
		}
		result = &AgGenesisCert{}
		result.Block.Slot = cert.Slot
		result.Block.BlockID = cert.BlockID
		result.Signature.Signature = cert.BLSSignature
		result.Signature.Bitmap = make([]uint16, len(cert.Bitmap))
		for i, b := range cert.Bitmap {
			result.Signature.Bitmap[i] = uint16(b)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}
