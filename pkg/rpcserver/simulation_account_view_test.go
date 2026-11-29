package rpcserver

import (
	"context"
	"encoding/base64"
	"sync"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"

	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/replay"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

type simulationTestReader struct {
	mu       sync.Mutex
	revision uint64
	stored   map[solana.PublicKey]*accounts.Account
	source   simulationAccountSource
	reads    int
	err      error
	hook     func(solana.PublicKey)
}

func (reader *simulationTestReader) AccountReadVersion() uint64 {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	return reader.revision
}

func (reader *simulationTestReader) replace(acct *accounts.Account) {
	reader.mu.Lock()
	defer reader.mu.Unlock()
	reader.stored[acct.Key] = acct.Clone()
	reader.revision++
}

func (reader *simulationTestReader) GetAccount(slot uint64, key solana.PublicKey) (*accounts.Account, error) {
	return reader.GetAccountWithDataLimit(slot, key, ^uint64(0))
}

func (reader *simulationTestReader) GetAccountWithDataLimit(slot uint64, key solana.PublicKey, limit uint64) (*accounts.Account, error) {
	reader.mu.Lock()
	reader.reads++
	acct, found := reader.stored[key]
	err, hook := reader.err, reader.hook
	reader.mu.Unlock()
	if hook != nil {
		hook(key)
	}
	if err != nil {
		return nil, err
	}
	if found {
		if acct == nil {
			return nil, nil
		}
		if uint64(len(acct.Data)) > limit {
			return nil, accountsdb.ErrAccountDataLimit
		}
		return acct.Clone(), nil
	}
	if reader.source != nil {
		return reader.source.GetAccountWithDataLimit(slot, key, limit)
	}
	return nil, accountsdb.ErrNoAccount
}

func publishSimulationTestTip(t *testing.T, server *RpcServer, reader *simulationTestReader, gates ...features.FeatureGate) {
	t.Helper()
	bank := simulationBankFixtureAt(t, 150, solana.Hash{12}, 6000)
	for _, gate := range gates {
		bank.Features.EnableFeature(gate, 0)
	}
	ctx, err := newSimulationBankContext(bank, server.acctsDb, reader)
	require.NoError(t, err)
	replay.UpdateChainTipFromSlotCtxWithBankMetadata(ctx, ctx.Features, nil, replay.ChainTipIdentity{}, replay.ChainTipBankMetadata{BlockHeight: 120})
	server.SetSlotCtx(ctx)
}

func TestSimulationAccountFenceRejectsUnpublishedReplacement(t *testing.T) {
	server := transactionBankServer(t)
	tx, _ := testLegacyTransaction(t)
	key := tx.Message.AccountKeys[0]
	reader := &simulationTestReader{stored: make(map[solana.PublicKey]*accounts.Account)}
	reader.replace(&accounts.Account{Key: key, Lamports: 10})
	publishSimulationTestTip(t, server, reader)
	reader.replace(&accounts.Account{Key: key, Lamports: 20})
	_, _, _, _, _, err := server.prepareSimulation(t.Context(), tx, "processed", nil, nil, true, false)
	require.ErrorIs(t, err, errSimulationViewChanged)
	require.Zero(t, reader.reads, "old parameters must not read an unpublished replacement")
	publishSimulationTestTip(t, server, reader)
	_, _, view, _, _, err := server.prepareSimulation(t.Context(), tx, "processed", nil, nil, true, false)
	require.NoError(t, err)
	acct, err := view.GetAccount(150, key)
	require.NoError(t, err)
	require.Equal(t, uint64(20), acct.Lamports)
	reader.replace(&accounts.Account{Key: key, Lamports: 30})
	acct.Lamports = 999
	acct, err = view.GetAccount(150, key)
	require.NoError(t, err)
	require.Equal(t, uint64(20), acct.Lamports, "sealed input is independent of live updates and caller writes")
	_, err = view.GetAccount(150, solana.PublicKey{99})
	require.ErrorContains(t, err, "was not captured")
	require.Error(t, view.err)
}

func TestSimulationCaptureBoundsAndAdmission(t *testing.T) {
	server := transactionBankServer(t)
	tx, _ := testLegacyTransaction(t)
	reader := &simulationTestReader{stored: map[solana.PublicKey]*accounts.Account{tx.Message.AccountKeys[0]: {Key: tx.Message.AccountKeys[0], Data: make([]byte, 16)}}}
	bank := simulationBankFixture(t)
	view := &simulationAccounts{bank: bank, source: reader, accounts: make(map[solana.PublicKey]*accounts.Account), remaining: 8}
	view.capture(t.Context(), tx.Message.AccountKeys[0])
	require.ErrorIs(t, view.err, accountsdb.ErrAccountDataLimit)
	first, err := server.acquireSimulation(t.Context())
	require.NoError(t, err)
	defer first()
	second, err := server.acquireSimulation(t.Context())
	require.NoError(t, err)
	defer second()
	_, err = server.acquireSimulation(t.Context())
	require.ErrorContains(t, err, "capacity")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = server.acquireSimulation(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

func TestSignatureFailurePrecedesExecutionAccountReads(t *testing.T) {
	server := transactionBankServer(t)
	reader := &simulationTestReader{}
	publishSimulationTestTip(t, server, reader)
	_, wire := testLegacyTransaction(t)
	encoded := base64.StdEncoding.EncodeToString(wire)
	response, err := server.SimulateTransaction(t.Context(), mustRawParams(t, []any{encoded, map[string]any{
		"encoding": "base64", "commitment": "processed", "sigVerify": true,
	}}))
	require.NoError(t, err)
	require.Equal(t, "SignatureFailure", response.Value.Err)
	_, err = server.SendTransaction(t.Context(), mustRawParams(t, []any{encoded, map[string]any{
		"encoding": "base64", "preflightCommitment": "processed",
	}}))
	var preflight *SendTransactionPreflightFailureError
	require.ErrorAs(t, err, &preflight)
	require.Equal(t, "SignatureFailure", preflight.Result.Err)
	require.Zero(t, reader.reads)
}
