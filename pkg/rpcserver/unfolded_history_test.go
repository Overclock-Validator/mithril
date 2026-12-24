package rpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http/httptest"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

// unfoldedBank is simBank with a finalized tail the node has not folded:
// blocks at slots 10, 12 and 14 are finalized, 20 is only processed, and
// nothing is folded. The payer holds 10 SOL at slot 10, 8 at 12, 7 at 14 and
// 5 at 20.
func newUnfoldedBank(t *testing.T) (*simBank, *pastBankReplayer) {
	t.Helper()
	b := newSimBank(t)
	payer := func(lamports uint64) *accounts.Account {
		return &accounts.Account{Key: b.payer.PublicKey(), Lamports: lamports, Owner: [32]byte(solana.SystemProgramID), RentEpoch: math.MaxUint64}
	}
	b.accts.ws.Add(12, append(simBankSysvars(t, 12, b.older), payer(8_000_000_000)))
	b.accts.ws.Add(14, append(simBankSysvars(t, 14, b.older), payer(7_000_000_000)))
	publishUnfoldedViews(t, b, true)
	// Account history holds nothing of these slots: asking it is a miss.
	replayer := &pastBankReplayer{bank: &replay.HistoryBank{Bank: &replay.ChainTipSnapshot{Slot: 1}}}
	b.server.InitTransactionReplayer(replayer)
	return b, replayer
}

// publishUnfoldedViews publishes the fixture's banks. rootReplayed is false
// for a node that started from the bank at slot 10 and did not replay it.
func publishUnfoldedViews(t *testing.T, b *simBank, rootReplayed bool) {
	t.Helper()
	feats := features.NewFeaturesDefault()
	feats.EnableFeature(features.FormalizeLoadedTransactionDataSize, 0)
	views := b.server.BankViews()
	views.Reset(b.accts)
	parent := uint64(9)
	for _, slot := range []uint64{10, 12, 14, 20} {
		v := testView(t, slot, slot)
		v.BlockTime = 1_700_000_000 + int64(slot)
		v.ParentSlot, parent = parent, slot
		v.Features = feats
		v.LamportsPerSignature = 5000
		v.FeeRateGovernor = sealevel.FeeRateGovernor{LamportsPerSignature: 5000, PrevLamportsPerSignature: 5000}
		v.LatestEvictedBlockhash = solana.Hash{0xee}
		v.EpochStakes, v.TotalEpochStake = map[solana.PublicKey]uint64{{1}: 9}, 9
		// As replay publishes a bank: its signature count and the
		// signatures of its block (tailSignature of the slot, and one every
		// block shares the first bytes of).
		v.Replayable, v.NumSignatures = rootReplayed || slot != 10, slot
		own := tailSignatureOf(slot)
		v.SignaturePrefixes = []uint64{bankview.SignaturePrefix(sharedPrefixSignature[:]), bankview.SignaturePrefix(own[:])}
		views.PublishProcessed(v)
	}
	views.MarkFinalized(14)
}

// A simulation on a finalized slot the node has not folded yet runs on that
// slot's accounts, read from the working set, without asking account history.
func TestSimulationOnUnfoldedFinalizedSlot(t *testing.T) {
	b, replayer := newUnfoldedBank(t)
	tx := b.transfer(t, b.older)
	for _, tc := range []struct {
		slot  uint64
		payer uint64
	}{{12, 8_000_000_000}, {14, 7_000_000_000}} {
		for _, frozen := range []bool{true, false} {
			resp, err := b.simulate(t, tx, map[string]any{"slot": tc.slot, "frozenClock": frozen})
			require.NoError(t, err, "slot %d", tc.slot)
			require.Nil(t, resp.Value.Err, "slot %d", tc.slot)
			require.Equal(t, tc.payer, (*resp.Value.PreBalances)[0], "slot %d", tc.slot)
		}
	}
	require.Empty(t, replayer.asked)

	// An override applies there as on a folded slot.
	resp, err := b.simulate(t, tx, map[string]any{"slot": 12, "accountOverrides": map[string]any{
		b.payer.PublicKey().String(): map[string]any{"lamports": 3_000_000_000},
	}})
	require.NoError(t, err)
	require.Equal(t, uint64(3_000_000_000), (*resp.Value.PreBalances)[0])

	// A processed slot can still be replaced by another fork, and a skipped
	// slot has no bank: both go to account history, which refuses them.
	for _, slot := range []uint64{20, 13} {
		_, err = b.simulate(t, tx, map[string]any{"slot": slot})
		require.Error(t, err, "slot %d", slot)
	}
	require.Equal(t, []uint64{20, 13}, replayer.asked)
}

func TestBypassedFinalizedTail(t *testing.T) {
	b, _ := newTailBank(t)
	next := testView(t, 16, 13)
	next.ParentSlot, next.Replayable = 12, true
	views := b.server.BankViews()
	views.Abandon(20)
	views.PublishProcessed(next)
	views.MarkFinalized(16)

	// Slot 14 is retained but the finalized chain goes from 12 to 16.
	ctx := t.Context()
	block, err := b.server.tailReplayedBlock(ctx, 14, true)
	require.NoError(t, err)
	require.Nil(t, block)
	sig := tailSignatureOf(14)
	_, err = b.server.tailTransaction(ctx, sig)
	require.ErrorIs(t, err, errTailUndescribed)
	_, _, err = b.server.tailStatuses(ctx, []solana.Signature{sig}, make([]txstatus.CachedResult, 1))
	require.ErrorIs(t, err, errTailUndescribed)
	_, err = b.simulate(t, b.transfer(t, b.older), map[string]any{"slot": 14, "frozenClock": true})
	require.Error(t, err)
}

// The bank a past-slot simulation runs on: the slot's own with frozenClock,
// otherwise the one a transaction of the following block sees.
func TestUnfoldedExecutionBankSlot(t *testing.T) {
	b, _ := newUnfoldedBank(t)
	for _, tc := range []struct {
		slot   uint64
		frozen bool
		want   uint64
	}{
		{12, true, 12},
		{12, false, 14}, // the following finalized block
		{14, false, 15}, // slot 20 is not finalized: the next slot number
		{14, true, 14},
	} {
		err := b.server.readView(context.Background(), commitmentConfig{level: bankview.Finalized}, func(r *bankview.Read) error {
			at, next, ok := unfoldedSlot(r, tc.slot)
			require.True(t, ok)
			bank, err := unfoldedExecutionBank(context.Background(), r, at, next, tc.frozen)
			require.NoError(t, err)
			require.Equal(t, tc.want, bank.Slot)
			clock, ok := bank.BankSysvars.Clock()
			require.True(t, ok)
			require.Equal(t, tc.want, clock.Slot)
			return nil
		})
		require.NoError(t, err)
	}
}

// getBlockTime and a getBlock that asks for no transactions answer for an
// unfolded finalized block from the bank views.
func TestBlockHeaderOfUnfoldedFinalizedSlot(t *testing.T) {
	b, _ := newUnfoldedBank(t)
	blockTime, err := b.server.GetBlockTime(context.Background(), mustRawParams(t, []interface{}{12}))
	require.NoError(t, err)
	require.NotNil(t, blockTime)

	block, err := b.server.GetBlock(context.Background(), mustRawParams(t, []interface{}{14, map[string]any{"transactionDetails": "none", "rewards": false}}))
	require.NoError(t, err)
	require.Equal(t, solana.Hash{14}.String(), block.Blockhash)
	require.Equal(t, solana.Hash{12}.String(), block.PreviousBlockhash)
	require.Equal(t, uint64(12), block.ParentSlot)
	require.Equal(t, uint64(14), block.BlockHeight)

	// Not finalized: not served from the views.
	_, err = b.server.GetBlockTime(context.Background(), mustRawParams(t, []interface{}{20}))
	require.Error(t, err)

	// An account replayer can coexist with stored block summaries. The
	// stored time comes from the block, not the execution clock.
	require.NoError(t, b.server.EnableBlockHistory(t.TempDir(), 100, 10))
	b.server.SetRootedBankState(10, 10, 0)
	at, err := b.server.GetBlockTime(t.Context(), mustRawParams(t, []any{14}))
	require.NoError(t, err)
	require.NotNil(t, at)
	require.EqualValues(t, 1_700_000_014, *at)
}

func TestStoredHistoryFinalizedHeaderBeforeFold(t *testing.T) {
	b, _ := newUnfoldedBank(t)
	stored, _ := transactionHistoryReadFixture(t)
	s := b.server
	s.InitTransactionReplayer(nil)
	s.InitTransactionHistory(stored.transactionHistory)
	s.blockHistory = stored.blockHistory // includes a record for the still processed slot 20
	s.SetRootedBankState(10, 10, 0)

	header := func(slot int, rewards bool) (GetBlockResp, error) {
		return s.GetBlock(t.Context(), mustRawParams(t, []any{slot, map[string]any{"transactionDetails": "none", "rewards": rewards}}))
	}
	block, err := header(14, false)
	require.NoError(t, err)
	require.Equal(t, solana.Hash{14}.String(), block.Blockhash)
	require.Equal(t, solana.Hash{12}.String(), block.PreviousBlockhash)
	require.Equal(t, uint64(12), block.ParentSlot)
	require.Equal(t, uint64(14), block.BlockHeight)
	at, err := s.GetBlockTime(t.Context(), mustRawParams(t, []any{14}))
	require.NoError(t, err)
	require.NotNil(t, at)
	require.Equal(t, at, block.BlockTime)
	require.EqualValues(t, 1_700_000_014, *at)
	_, err = header(14, true)
	require.Error(t, err) // the bank alone cannot supply rewards
	for _, slot := range []int{13, 20} {
		_, err = header(slot, false)
		require.Error(t, err)
		_, err = s.GetBlockTime(t.Context(), mustRawParams(t, []any{slot}))
		require.Error(t, err)
	}
	// A retained view is not proof of ancestry: slot 16 bypasses slot 14.
	next := testView(t, 16, 13)
	next.ParentSlot, next.Replayable = 12, true
	s.BankViews().Abandon(20)
	s.BankViews().PublishProcessed(next)
	s.BankViews().MarkFinalized(16)
	_, err = header(14, false)
	require.Error(t, err)
	s.SetHistoryRecoveryPending(true)
	_, err = header(12, false)
	require.Error(t, err)
	_, err = s.GetBlockTime(t.Context(), mustRawParams(t, []any{12}))
	require.Error(t, err)
}

// A node that has published no finalized bank has no tail to answer from:
// a past-slot simulation and a header go to account history, not to an
// "unhealthy" error.
func TestUnfoldedPathYieldsWithoutAFinalizedBank(t *testing.T) {
	b, replayer := newUnfoldedBank(t)
	b.server.BankViews().Reset(b.accts)
	_, err := b.simulate(t, b.transfer(t, b.older), map[string]any{"slot": 12})
	require.Error(t, err)
	require.Equal(t, []uint64{12}, replayer.asked)
	var unhealthy *NodeUnhealthyError
	require.NotErrorAs(t, err, &unhealthy)
	_, err = b.server.GetBlockTime(context.Background(), mustRawParams(t, []interface{}{12}))
	require.Error(t, err)
	require.NotErrorAs(t, err, &unhealthy)
}

// tailSignatureOf is the signature the fixture lists in slot's block alone.
func tailSignatureOf(slot uint64) solana.Signature {
	return solana.Signature{byte(slot), 0xaa, 1, 2, 3, 4, 5, 6, 7}
}

// sharedPrefixSignature is listed in every block of the fixture.
var sharedPrefixSignature = solana.Signature{0xcc, 1, 2, 3, 4, 5, 6, 7}

// tailReplayer answers tail queries from canned results and records the
// blocks it was handed.
type tailReplayer struct {
	fakeTransactionReplayer
	blocks      []*replay.TailBlock
	holds       map[uint64]bool // slots whose block holds sharedPrefixSignature
	notHeld     map[uint64]bool // slots whose shreds are gone
	historyAsks int
	statusAsks  int
	blockErr    error
	panics      bool
	// turnsTaken counts AcquireTurn calls; turnsHeld those not released.
	turnsTaken, turnsHeld int
}

func (f *tailReplayer) AcquireTurn(context.Context) (func(), error) {
	f.turnsTaken++
	f.turnsHeld++
	return func() { f.turnsHeld-- }, nil
}

func (f *tailReplayer) holdsSignature(block *replay.TailBlock, signature solana.Signature) bool {
	return signature == tailSignatureOf(block.Slot) || (signature == sharedPrefixSignature && f.holds[block.Slot])
}

func (f *tailReplayer) ReplayTailTransaction(_ context.Context, block *replay.TailBlock, signature solana.Signature) (*replay.TransactionReplay, error) {
	if f.panics {
		panic("torn read")
	}
	if f.turnsHeld == 0 {
		return nil, errors.New("replayed without a turn")
	}
	f.blocks = append(f.blocks, block)
	if f.notHeld[block.Slot] {
		return nil, replay.ErrTailBlockNotHeld
	}
	if !f.holdsSignature(block, signature) {
		return nil, replay.ErrTransactionNotInBlock
	}
	return &replay.TransactionReplay{Slot: block.Slot, Signature: signature}, nil
}

func (f *tailReplayer) TailStatus(_ context.Context, block *replay.TailBlock, signature solana.Signature) (*replay.TransactionStatus, error) {
	f.blocks = append(f.blocks, block)
	if f.notHeld[block.Slot] {
		return nil, replay.ErrTailBlockNotHeld
	}
	if !f.holdsSignature(block, signature) {
		return nil, nil
	}
	status := &replay.TransactionStatus{Slot: block.Slot}
	if block.Slot == 14 {
		status.Error = []byte(`{"InstructionError":[0,"Custom"]}`)
	}
	return status, nil
}

func (f *tailReplayer) ReplayTailBlock(_ context.Context, block *replay.TailBlock) (*replay.BlockReplay, error) {
	f.blocks = append(f.blocks, block)
	if f.blockErr != nil {
		return nil, f.blockErr
	}
	if f.notHeld[block.Slot] {
		return nil, replay.ErrTailBlockNotHeld
	}
	return &replay.BlockReplay{Slot: block.Slot, ParentSlot: block.ParentSlot, Executed: true}, nil
}

func (f *tailReplayer) TailBlockSignatures(block *replay.TailBlock) ([]solana.Signature, error) {
	f.blocks = append(f.blocks, block)
	if f.notHeld[block.Slot] {
		return nil, replay.ErrTailBlockNotHeld
	}
	return []solana.Signature{tailSignatureOf(block.Slot)}, nil
}

func (f *tailReplayer) FindTransaction(context.Context, solana.Signature) (*replay.TransactionReplay, error) {
	f.historyAsks++
	return nil, nil
}

func (f *tailReplayer) FindStatus(context.Context, solana.Signature) (*replay.TransactionStatus, error) {
	f.statusAsks++
	return nil, nil
}

func newTailBank(t *testing.T) (*simBank, *tailReplayer) {
	t.Helper()
	b, _ := newUnfoldedBank(t)
	replayer := &tailReplayer{holds: map[uint64]bool{}, notHeld: map[uint64]bool{}}
	b.server.transactionReplayer = replayer
	return b, replayer
}

// A transaction of a finalized block that is not folded yet is found through
// the bank views, and the querier is handed that block's parent bank and
// accounts as of either slot.
func TestTailTransactionIsFoundThroughTheViews(t *testing.T) {
	b, replayer := newTailBank(t)
	got, err := b.server.tailTransaction(context.Background(), tailSignatureOf(12))
	require.NoError(t, err)
	require.NotNil(t, got)
	require.EqualValues(t, 12, got.Slot)
	require.Len(t, replayer.blocks, 1)
	block := replayer.blocks[0]
	require.EqualValues(t, 12, block.Slot)
	require.EqualValues(t, 10, block.ParentSlot)
	require.Equal(t, [32]byte(solana.Hash{12}), block.Blockhash)
	require.Equal(t, [32]byte(solana.Hash{10}), block.PreviousBlockhash)
	require.EqualValues(t, 10, block.ParentBank.Slot)
	require.EqualValues(t, 10, block.ParentNumSignatures)

	// A signature only the processed block lists, and one no block lists,
	// are not in the tail.
	for _, signature := range []solana.Signature{tailSignatureOf(20), {0x55}} {
		got, err = b.server.tailTransaction(context.Background(), signature)
		require.NoError(t, err)
		require.Nil(t, got)
	}

	// Several blocks list the same first bytes: each is asked, newest
	// first, until one holds the signature.
	replayer.blocks, replayer.holds[12] = nil, true
	got, err = b.server.tailTransaction(context.Background(), sharedPrefixSignature)
	require.NoError(t, err)
	require.EqualValues(t, 12, got.Slot)
	require.Len(t, replayer.blocks, 2)
	require.EqualValues(t, 14, replayer.blocks[0].Slot)

	// A block whose shreds are gone may hold the transaction: an error,
	// never "not found".
	replayer.notHeld[14] = true
	_, err = b.server.tailTransaction(context.Background(), sharedPrefixSignature)
	require.ErrorIs(t, err, replay.ErrTailBlockNotHeld)
}

// The accounts a tail query reads are those of the slot it names.
func TestTailBlockReadsAccountsAsOfEitherSlot(t *testing.T) {
	b, replayer := newTailBank(t)
	payer := b.payer.PublicKey()
	balances := map[uint64]uint64{}
	replayer.holds[14] = true
	err := b.server.readView(context.Background(), commitmentConfig{level: bankview.Finalized}, func(r *bankview.Read) error {
		view, _, ok := unfoldedSlot(r, 14)
		require.True(t, ok)
		block, ok, err := tailBlock(context.Background(), r, view)
		require.NoError(t, err)
		require.True(t, ok)
		for _, slot := range []uint64{block.ParentSlot, block.Slot} {
			found, err := block.Accounts(context.Background(), slot, []solana.PublicKey{payer, {0x77}})
			require.NoError(t, err)
			require.Nil(t, found[1])
			balances[slot] = found[0].Lamports
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, map[uint64]uint64{12: 8_000_000_000, 14: 7_000_000_000}, balances)
}

// getBlock for an unfolded finalized block: signatures come from its shreds
// with the header from the views, a whole block is executed again, and a
// block the tail cannot answer for is left to account history.
func TestTailBlockAnswersGetBlock(t *testing.T) {
	b, replayer := newTailBank(t)
	listed, err := b.server.tailReplayedBlock(context.Background(), 12, false)
	require.NoError(t, err)
	require.Equal(t, []solana.Signature{tailSignatureOf(12)}, listed.Signatures)
	require.False(t, listed.SignaturesMissing)
	require.EqualValues(t, 10, listed.ParentSlot)
	require.Equal(t, [32]byte(solana.Hash{12}), listed.Blockhash)
	require.Equal(t, [32]byte(solana.Hash{10}), listed.PreviousBlockhash)
	require.NotNil(t, listed.BlockTime)
	replayedTime, err := b.server.GetBlockTime(t.Context(), mustRawParams(t, []any{12}))
	require.NoError(t, err)
	require.Equal(t, listed.BlockTime, replayedTime)

	// Retained summaries stop at the fold, not at the latest finalized bank.
	require.NoError(t, b.server.EnableBlockHistory(t.TempDir(), 100, 10))
	b.server.SetRootedBankState(10, 10, 0)
	endpoint := httptest.NewServer(b.server)
	defer endpoint.Close()
	clock := getBlockHistoryHTTPCall(t, endpoint, "getBlockTime", "[12]")
	require.Equal(t, "1700000012", string(clock["result"]), "%s", clock["error"])
	header := getBlockHistoryHTTPCall(t, endpoint, "getBlock", `[12,{"transactionDetails":"none","rewards":false}]`)
	require.JSONEq(t, string(clock["result"]), string(historyResponseObject(t, header["result"])["blockTime"]))
	requireGetBlockHistoryError(t, getBlockHistoryHTTPCall(t, endpoint, "getBlockTime", "[20]"), -32004, "Block not available for slot 20")

	executed, err := b.server.tailReplayedBlock(context.Background(), 14, true)
	require.NoError(t, err)
	require.True(t, executed.Executed)
	require.EqualValues(t, 14, executed.Slot)
	replayer.blockErr = fmt.Errorf("missing reward plan: %w", replay.ErrSlotNotCheckpointed)
	requireGetBlockHistoryError(t, getBlockHistoryHTTPCall(t, endpoint, "getBlock", "[14]"), -32004, "Block not available for slot 14")
	replayer.blockErr = nil

	for _, slot := range []uint64{20, 13, 9} { // processed only, skipped, before the tail
		none, err := b.server.tailReplayedBlock(context.Background(), slot, true)
		require.NoError(t, err)
		require.Nil(t, none, "slot %d", slot)
	}
	replayer.notHeld[14] = true
	none, err := b.server.tailReplayedBlock(context.Background(), 14, true)
	require.NoError(t, err)
	require.Nil(t, none, "a block whose shreds are gone waits for account history")
}

// getSignatureStatuses on a node that keeps no outcomes in memory: a
// transaction of an unfolded finalized block is reported finalized, and
// account history is searched only when asked.
func TestSignatureStatusesFromTheTail(t *testing.T) {
	b, replayer := newTailBank(t)
	coverage, err := b.server.GetHistoryCoverage(t.Context(), nil)
	require.NoError(t, err)
	require.True(t, coverage.SignatureStatuses)
	endpoint := httptest.NewServer(b.server)
	t.Cleanup(endpoint.Close)
	params := func(search bool) string {
		return fmt.Sprintf(`[[%q,%q,%q],{"searchTransactionHistory":%t}]`, tailSignatureOf(12), tailSignatureOf(14), solana.Signature{0x55}, search)
	}
	body := getBlockHistoryHTTPCall(t, endpoint, "getSignatureStatuses", params(false))
	require.NotContains(t, body, "error")
	var result struct {
		Context struct{ Slot uint64 }
		Value   []*struct {
			Slot               uint64
			Err                json.RawMessage
			ConfirmationStatus string
		}
	}
	require.NoError(t, json.Unmarshal(body["result"], &result))
	require.EqualValues(t, 14, result.Context.Slot)
	require.Len(t, result.Value, 3)
	require.EqualValues(t, 12, result.Value[0].Slot)
	require.JSONEq(t, "null", string(result.Value[0].Err))
	require.Equal(t, "finalized", result.Value[0].ConfirmationStatus)
	require.EqualValues(t, 14, result.Value[1].Slot)
	require.JSONEq(t, `{"InstructionError":[0,"Custom"]}`, string(result.Value[1].Err))
	require.Nil(t, result.Value[2])
	require.Zero(t, replayer.statusAsks, "account history was searched without being asked")

	body = getBlockHistoryHTTPCall(t, endpoint, "getSignatureStatuses", params(true))
	require.NotContains(t, body, "error")
	require.Equal(t, 1, replayer.statusAsks, "only the signature the tail does not hold is looked up in history")

	const processed = `,{"commitment":"processed"}`
	body = statusCall(t, endpoint, []solana.Signature{tailSignatureOf(12)}, processed)
	require.NoError(t, json.Unmarshal(body["result"], &result))
	require.EqualValues(t, 20, result.Context.Slot)
	require.Equal(t, "finalized", result.Value[0].ConfirmationStatus)
	miss := statusCall(t, endpoint, []solana.Signature{{0x55}}, processed)
	require.JSONEq(t, "-32000", string(historyResponseObject(t, miss["error"])["code"]))

	// A block that may hold the signature but cannot be read fails the
	// call: null would say the transaction does not exist.
	replayer.notHeld[12] = true
	body = getBlockHistoryHTTPCall(t, endpoint, "getSignatureStatuses", params(false))
	require.Contains(t, body, "error")
}

// getTransaction asks the tail before account history, so a block folded
// between the two lookups is still found.
func TestGetTransactionAsksTheTailFirst(t *testing.T) {
	b, replayer := newTailBank(t)
	got, err := b.server.replayedTransaction(context.Background(), solana.Signature{0x55}, blockHistoryConfig{encoding: "json"})
	require.NoError(t, err)
	require.Nil(t, got)
	require.Equal(t, 1, replayer.historyAsks)
}

// The first block after a start runs on a bank the node did not replay, so
// the views cannot describe it to the querier. A transaction it may hold is
// "not available", never "not found": account history cannot know an
// unfolded block.
func TestTailLookupFailsForABlockItCannotDescribe(t *testing.T) {
	b, replayer := newTailBank(t)
	publishUnfoldedViews(t, b, false)

	_, err := b.server.tailTransaction(context.Background(), tailSignatureOf(12))
	require.ErrorIs(t, err, errTailUndescribed)
	require.Empty(t, replayer.blocks)
	_, err = b.server.replayedTransaction(context.Background(), tailSignatureOf(12), blockHistoryConfig{encoding: "json"})
	require.Error(t, err)
	require.Zero(t, replayer.historyAsks, "account history was asked about a block it cannot know")

	results := make([]txstatus.CachedResult, 1)
	_, _, err = b.server.tailStatuses(context.Background(), []solana.Signature{tailSignatureOf(12)}, results)
	require.ErrorIs(t, err, errTailUndescribed)

	// The next block's parent was replayed: it is answered as usual.
	got, err := b.server.tailTransaction(context.Background(), tailSignatureOf(14))
	require.NoError(t, err)
	require.EqualValues(t, 14, got.Slot)
}

// When the node's state changes during every attempt the tail was not
// looked in: a lookup then fails to be retried, it does not answer "not
// found". A panic in a tail run is an error too, not the end of the request.
func TestTailLookupDoesNotGuessWhenTheReadKeepsChanging(t *testing.T) {
	b, replayer := newTailBank(t)
	// A generation the published banks were not made for: every read
	// attempt is refused.
	b.accts.ws.Add(30, nil)
	b.accts.ws.EvictFrom(30)
	_, err := b.server.tailTransaction(context.Background(), tailSignatureOf(12))
	require.ErrorIs(t, err, bankview.ErrInconsistent)
	results := make([]txstatus.CachedResult, 1)
	_, known, err := b.server.tailStatuses(context.Background(), []solana.Signature{tailSignatureOf(12)}, results)
	require.ErrorIs(t, err, bankview.ErrInconsistent)
	require.False(t, known)
	require.False(t, results[0].Found)
	require.Empty(t, replayer.blocks)

	b2, replayer2 := newTailBank(t)
	replayer2.panics = true
	_, err = b2.server.tailTransaction(context.Background(), tailSignatureOf(12))
	require.ErrorContains(t, err, "unfolded tail query failed")
}

// The execution turn is taken before the querier runs and given back after.
func TestTailTransactionHoldsATurn(t *testing.T) {
	b, replayer := newTailBank(t)
	_, err := b.server.tailTransaction(context.Background(), tailSignatureOf(12))
	require.NoError(t, err)
	require.Equal(t, 1, replayer.turnsTaken)
	require.Zero(t, replayer.turnsHeld)
	// Nothing to execute: no turn is taken.
	_, err = b.server.tailTransaction(context.Background(), solana.Signature{0x55})
	require.NoError(t, err)
	require.Equal(t, 1, replayer.turnsTaken)
}

// Accounts handed to the querier come from one state: once a fold or fork
// switch has overtaken the read, a further read is an error, so the querier
// never executes on accounts of two states.
func TestTailBlockStopsReadingOnceTheStateChanged(t *testing.T) {
	b, _ := newTailBank(t)
	payer := b.payer.PublicKey()
	var before, after error
	_ = b.server.BankViews().Do(context.Background(), bankview.Finalized, 0, func(r *bankview.Read) error {
		view, _, ok := unfoldedSlot(r, 14)
		if !ok {
			return nil // a retry after the change below
		}
		block, ok, err := tailBlock(context.Background(), r, view)
		require.NoError(t, err)
		require.True(t, ok)
		_, before = block.Accounts(context.Background(), 12, []solana.PublicKey{payer})
		// A fork switch: the working set moves to another generation.
		b.accts.ws.Add(30, nil)
		b.accts.ws.EvictFrom(30)
		_, after = block.Accounts(context.Background(), 12, []solana.PublicKey{payer})
		return after
	})
	require.NoError(t, before)
	require.ErrorIs(t, after, errTailReadChanged)
}

// A tail read that a fold outlasts is tried again, a bounded number of times;
// only then does the caller go on to account history.
func TestFinalizedTailReadIsTriedAgain(t *testing.T) {
	b, _ := newTailBank(t)
	read := func(ctx context.Context, failures int) (calls int, answered bool, err error) {
		answered, err = b.server.readFinalizedTail(ctx, func(*bankview.Read) error {
			if calls++; calls <= failures {
				return bankview.ErrInconsistent
			}
			return nil
		})
		return calls, answered, err
	}
	calls, answered, err := read(context.Background(), tailReadRounds-1)
	require.NoError(t, err)
	require.True(t, answered)
	require.Equal(t, tailReadRounds, calls)

	calls, answered, err = read(context.Background(), tailReadRounds)
	require.NoError(t, err)
	require.False(t, answered)
	require.Equal(t, tailReadRounds, calls)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, answered, err = read(ctx, 1)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, answered)
}
