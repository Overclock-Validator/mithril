package rpcserver

import (
	"context"
	"encoding/base64"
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

func TestTransactionBankCommitmentMinimum(t *testing.T) {
	server := transactionBankServer(t)
	_, wire := testLegacyTransaction(t)
	for _, commitment := range []string{"", "processed", "confirmed", "finalized"} {
		t.Run(commitment, func(t *testing.T) {
			options := map[string]any{"encoding": "base64", "minContextSlot": 149}
			if commitment != "" {
				options["commitment"] = commitment
			}
			response, err := server.SimulateTransaction(t.Context(), mustRawParams(t, []any{base64.StdEncoding.EncodeToString(wire), options}))
			if commitment == "processed" {
				require.NoError(t, err)
				require.Equal(t, uint64(150), response.Context.Slot)
			} else {
				var minimum *MinContextSlotNotReachedError
				require.ErrorAs(t, err, &minimum)
				require.Equal(t, uint64(100), minimum.ContextSlot)
			}
			delete(options, "commitment")
			if commitment != "" {
				options["preflightCommitment"] = commitment
			}
			_, err = server.SendTransaction(t.Context(), mustRawParams(t, []any{base64.StdEncoding.EncodeToString(wire), options}))
			if commitment == "processed" {
				var signature *SendTransactionPreflightFailureError
				require.ErrorAs(t, err, &signature)
			} else {
				var minimum *MinContextSlotNotReachedError
				require.ErrorAs(t, err, &minimum)
				require.Equal(t, uint64(100), minimum.ContextSlot)
			}
		})
	}
}

func TestSimulationMinimumRequiresUsableBank(t *testing.T) {
	for _, state := range []struct {
		name       string
		invalidate func(*testing.T, *RpcServer)
	}{
		{"recovering", func(t *testing.T, server *RpcServer) {
			server.SetHistoryRecoveryPending(true)
		}},
		{"fold ahead of RPC publication", func(t *testing.T, server *RpcServer) {
			commitTransactionBankAccount(t, server, 101, &accounts.Account{Key: solana.PublicKey{21}, Lamports: 1})
		}},
	} {
		t.Run(state.name, func(t *testing.T) {
			server := transactionBankServer(t)
			state.invalidate(t, server)
			minimum := uint64(151)
			for _, commitment := range []string{"processed", "confirmed", "finalized", ""} {
				t.Run(commitment, func(t *testing.T) {
					bank, _, _, err := server.selectSimulationBank(commitment, &minimum)
					require.Error(t, err)
					var floorError *MinContextSlotNotReachedError
					require.NotErrorAs(t, err, &floorError)
					require.Nil(t, bank)
				})
			}
		})
	}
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

func TestTransactionBankReplacementUsesRootedBank(t *testing.T) {
	server := transactionBankServer(t)
	_, wire := testLegacyTransaction(t)
	response, err := server.SimulateTransaction(t.Context(), mustRawParams(t, []any{base64.StdEncoding.EncodeToString(wire), map[string]any{
		"encoding": "base64", "commitment": "finalized", "replaceRecentBlockhash": true,
	}}))
	require.NoError(t, err)
	require.Equal(t, uint64(100), response.Context.Slot)
	require.Equal(t, &ReplacementBlockhashPayload{Blockhash: (solana.Hash{11}).String(), LastValidBlockHeight: 220}, response.Value.ReplacementBlockhash)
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
