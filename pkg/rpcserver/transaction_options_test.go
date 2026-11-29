package rpcserver

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/replay"

	"github.com/gagliardetto/solana-go"
	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"
)

func transactionOptionsServer(t *testing.T) *RpcServer {
	t.Helper()
	oldSlot := global.Slot()
	t.Cleanup(func() { global.SetSlot(oldSlot) })
	global.SetSlot(150)
	server := transactionBankServer(t)
	bank := replay.ChainTipParentContext()
	server.SetRootedBankState(bank.Slot, bank.BlockHeight, 0)
	server.SetRootedExecutionBank(&bank)
	return server
}

func TestTransactionOptionsExactMinimum(t *testing.T) {
	s := transactionOptionsServer(t)
	bank := simulationBankFixtureAt(t, 1<<53, solana.Hash{12}, 6000)
	bank.BlockHeight = 120
	ctx, err := newSimulationBankContext(bank, s.acctsDb, s.acctsDb)
	require.NoError(t, err)
	ctx.UnrootedRead = nil
	replay.UpdateChainTipFromSlotCtxWithBankMetadata(ctx, ctx.Features, nil, replay.ChainTipIdentity{}, replay.ChainTipBankMetadata{BlockHeight: bank.BlockHeight})
	s.SetSlotCtx(ctx)
	s.SetRootedBankState(bank.Slot, bank.BlockHeight, 0)
	s.SetRootedExecutionBank(bank)
	_, wire := testLegacyTransaction(t)
	params := mustRawParams(t, []any{base58.Encode(wire), map[string]any{"minContextSlot": uint64(1<<53) + 1}})
	_, sendErr := s.SendTransaction(t.Context(), params)
	_, simulateErr := s.SimulateTransaction(t.Context(), params)
	for _, err := range []error{sendErr, simulateErr} {
		var minimum *MinContextSlotNotReachedError
		require.ErrorAs(t, err, &minimum)
		require.Equal(t, uint64(1<<53), minimum.ContextSlot)
	}
}
