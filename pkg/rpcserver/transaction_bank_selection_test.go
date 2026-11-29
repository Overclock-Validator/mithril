package rpcserver

import (
	"context"

	"sync"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

type simulationHandoffContext struct {
	context.Context
	publish func()
}

func (c simulationHandoffContext) Done() <-chan struct{} {
	c.publish()
	return c.Context.Done()
}

func transactionBankServer(t *testing.T) *RpcServer {
	t.Helper()
	db := newRPCAccountsDB(t)
	root := simulationBankFixtureAt(t, 100, solana.Hash{11}, 5000)
	root.BlockHeight = 70
	server := &RpcServer{acctsDb: db}
	server.SetRootedBankState(root.Slot, root.BlockHeight, 0)
	server.SetRootedExecutionBank(root)
	processed := simulationBankFixtureAt(t, 150, solana.Hash{12}, 6000)
	ctx, err := newSimulationBankContext(processed, db, db)
	require.NoError(t, err)
	ctx.UnrootedRead = nil
	replay.ResetChainTip()
	t.Cleanup(func() { replay.ResetChainTip() })
	replay.UpdateChainTipFromSlotCtxWithBankMetadata(ctx, ctx.Features, nil, replay.ChainTipIdentity{}, replay.ChainTipBankMetadata{BlockHeight: 120})
	server.SetSlotCtx(ctx)
	return server
}

func TestPrepareSimulationWaitsForProcessedHandoff(t *testing.T) {
	server := transactionBankServer(t)
	bank := simulationBankFixtureAt(t, 151, solana.Hash{13}, 6000)
	completed, err := newSimulationBankContext(bank, server.acctsDb, server.acctsDb)
	require.NoError(t, err)
	completed.UnrootedRead = nil
	replay.UpdateChainTipFromSlotCtxWithBankMetadata(completed, completed.Features, nil, replay.ChainTipIdentity{}, replay.ChainTipBankMetadata{BlockHeight: 121})
	ctx := simulationHandoffContext{
		Context: t.Context(),
		publish: sync.OnceFunc(func() { server.SetSlotCtx(completed) }),
	}
	tx, _ := testLegacyTransaction(t)
	slot, _, _, _, lookupErr, err := server.prepareSimulation(ctx, tx, "processed", nil, nil, false, false)
	require.NoError(t, err)
	require.Nil(t, lookupErr)
	require.Equal(t, bank.Slot, slot.Slot)
}

// Keep an account delta in the fixture's real database, rather than relying on
// the slot argument to make AccountsDb act as a historical account store.
func commitTransactionBankAccount(t *testing.T, server *RpcServer, slot uint64, account *accounts.Account) {
	t.Helper()
	root := server.rootedBank.Load()
	var hashes map[uint64][32]byte
	if root != nil && root.Slot == slot && root.executionBank != nil {
		hashes = map[uint64][32]byte{slot: root.executionBank.Bankhash}
	}
	_, err := server.acctsDb.CommitBatch([]accounts.SlotDelta{{Slot: slot, Delta: []*accounts.Account{account}}}, slot, hashes, nil)
	require.NoError(t, err)
	if hashes != nil {
		server.SetRootedExecutionBank(root.executionBank)
	}
}
