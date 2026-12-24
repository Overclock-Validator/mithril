package rpcserver

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestHistoryReadDuringSplitPublication(t *testing.T) {
	server, block := transactionHistoryReadFixture(t)
	require.NoError(t, server.transactionHistory.WriteBlock(block))
	ctx := &blocksReadinessContext{Context: t.Context(), owner: &historyResponseOwner{acquired: true}}
	publish := func() { server.SetRootedBankState(30, 8, 1) }
	fs := historyReselectionHook(t, server, func(read int) error {
		if read == 1 {
			require.NoError(t, historyReselectionCommit(server, 30))
			require.NoError(t, server.RecordBlockHistory(&b.Block{Slot: 30, ParentSlot: 20, Blockhash: solana.Hash{30}, LastBlockhash: solana.Hash{20}}))
			require.NoError(t, server.PrepareBlockHistory(30))
			require.NoError(t, server.SetRootedBlockHistorySlot(30))
			// Storage is ready. The node publishes the RPC root one tick later.
			ctx.onWait = func() {
				ctx.onWait = func() {
					require.Empty(t, server.transactionHistoryReads)
					publish()
				}
			}
		} else if server.rootedBank.Load().Slot != 30 {
			// Starting the second lookup too soon exhausts its selection.
			publish()
		}
		return nil
	})
	_, got, err := server.readTransactionHistoryBlock(ctx, block.ID.Slot)
	require.NoError(t, err)
	require.Equal(t, block, got)
	require.Equal(t, 2, fs.reads)
}

func TestStatusRetryWaitsForPreparedRoot(t *testing.T) {
	server, block, _, _ := signatureStatusFixture(t)
	require.NoError(t, server.transactionHistory.WriteBlock(block))
	next := statusPublish(t, server, 30, true)
	require.NoError(t, server.RecordBlockHistory(&b.Block{Slot: next.Slot, ParentSlot: 20, Blockhash: next.Blockhash, LastBlockhash: solana.Hash(block.ID.Blockhash)}))
	require.NoError(t, server.PrepareBlockHistory(next.Slot))
	ctx := &blocksReadinessContext{Context: t.Context(), owner: &historyResponseOwner{acquired: true}}
	var stamp historyReadStamp
	execution := &replay.ChainTipSnapshot{Slot: next.Slot, BlockHeight: 8}
	historyReselectionHook(t, server, func(read int) error {
		if read == 2 {
			// Complete the new root while its receipts are being reselected.
			stamp.bank = server.rootedBank.Load()
			stamp.version, _ = server.acctsDb.CommittedAccountVersion()
			stamp.durable = server.acctsDb.DurableThrough()
			server.SetRootedExecutionBank(execution)
		}
		if read == 1 {
			require.NoError(t, historyReselectionCommit(server, next.Slot))
			// The fold is durable before replay publishes history, cache and RPC.
			ctx.onWait = func() {
				require.NoError(t, server.SetRootedBlockHistorySlot(next.Slot))
				require.NoError(t, server.resultCache.Root(next))
				server.SetRootedBankState(next.Slot, 8, 1)
			}
		}
		return nil
	})
	view, err := server.readSignatureStatuses(ctx, []solana.Signature{block.Records[0].FirstSignature}, true)
	require.NoError(t, err)
	require.Equal(t, next, view.Root)
	require.True(t, view.Results[0].Found && view.Results[0].Finalized)
	require.NotNil(t, stamp.bank)
	require.True(t, server.historyStampValid(stamp))
	server.SetRootedExecutionBank(execution)
	require.False(t, server.historyStampValid(stamp), "a second attachment cannot reuse the original fence")
	server.SetRootedBankState(next.Slot, 8, 1)
	server.SetRootedExecutionBank(execution)
	require.False(t, server.historyStampValid(stamp), "a new publication at the same slot must reselect")
}

func TestSignatureStatusesDuringSplitPublication(t *testing.T) {
	server, block, _, _ := signatureStatusFixture(t)
	require.NoError(t, server.transactionHistory.WriteBlock(block))
	next := statusPublish(t, server, 30, true)
	require.NoError(t, historyReselectionCommit(server, next.Slot))
	require.NoError(t, server.RecordBlockHistory(&b.Block{Slot: next.Slot, ParentSlot: 20, Blockhash: next.Blockhash, LastBlockhash: solana.Hash(block.ID.Blockhash)}))
	require.NoError(t, server.PrepareBlockHistory(next.Slot))
	require.NoError(t, server.SetRootedBlockHistorySlot(next.Slot))
	require.NoError(t, server.resultCache.Root(next))
	ctx := &blocksReadinessContext{Context: t.Context(), owner: &historyResponseOwner{acquired: true}}
	ctx.onWait = func() { server.SetRootedBankState(next.Slot, 8, 1) }
	view, err := server.readSignatureStatuses(ctx, []solana.Signature{block.Records[0].FirstSignature}, true)
	require.NoError(t, err)
	require.Positive(t, ctx.waits)
	require.Equal(t, next.Slot, server.rootedBank.Load().Slot)
	require.Equal(t, next, view.Root)
	require.True(t, view.Results[0].Found && view.Results[0].Finalized)
	require.Equal(t, block.ID.Slot, view.Results[0].Slot)
}

func TestHistoryDuringForwardFold(t *testing.T) {
	server, block := transactionHistoryReadFixture(t)
	require.NoError(t, server.transactionHistory.WriteBlock(block))
	// The fold can finish before the corresponding bank is published.
	fs := historyReselectionHook(t, server, func(read int) error {
		if read == 1 {
			server.SetRootedBankState(21, 8, 1)
		}
		return nil
	})
	barrier := &blocksCommitBarrier{entered: make(chan struct{}), release: make(chan struct{})}
	defer server.acctsDb.ObserveAccountState(barrier)()
	done := make(chan error, 1)
	go func() {
		_, err := server.acctsDb.CommitBatch([]accounts.SlotDelta{{Slot: 21}}, 21, nil, nil)
		done <- err
	}()
	select {
	case <-barrier.entered:
	case err := <-done:
		t.Fatalf("fold ended before publication: %v", err)
	}
	defer func() {
		select {
		case <-barrier.release:
		default:
			close(barrier.release)
		}
		require.NoError(t, <-done)
	}()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, server.waitForHistoryRead(canceled, time.Now(), false), context.Canceled)
	expired := time.Now().Add(-time.Second)
	require.ErrorIs(t, server.waitForHistoryRead(t.Context(), expired, true), transactionhistory.ErrUnavailable)
	ctx := &blocksReadinessContext{Context: t.Context(), owner: &historyResponseOwner{acquired: true}}
	ctx.onWait = func() {
		require.Empty(t, server.transactionHistoryReads)
		close(barrier.release)
	}
	require.NoError(t, server.waitForHistoryRead(ctx, time.Now().Add(-200*time.Millisecond), false))
	_, got, err := server.readTransactionHistoryBlock(ctx, block.ID.Slot)
	require.NoError(t, err)
	require.Positive(t, ctx.waits)
	require.Equal(t, 2, fs.reads)
	require.Equal(t, block, got)
	// A slow first read can use up the wait budget. A stable bank needs no wait.
	require.NoError(t, server.waitForHistoryRead(t.Context(), expired, true))
}

// The same retained transaction must remain available after one fresh selection
// when a forward fold invalidates the first read. The cold-SST pause reaches
// actual HTTP and storage code.
func TestHistoryReadHTTPForwardFoldReselection(t *testing.T) {
	server, block, endpoint := getBlockHistoryHTTPFixture(t)
	record, _, _ := historyResponseFixture(t, solana.MessageVersionV1)
	block.Records[0] = record
	require.NoError(t, server.transactionHistory.WriteBlock(block))
	endpoint.Client().Timeout = 5 * time.Second
	params := func(encoding string) string {
		return fmt.Sprintf(`[%q,{"encoding":%q,"commitment":"finalized","maxSupportedTransactionVersion":1}]`, solana.Signature(record.FirstSignature).String(), encoding)
	}
	before := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", params("json"))
	require.NotContains(t, before, "error")
	beforeResult := historyResponseObject(t, before["result"])
	require.JSONEq(t, `20`, string(beforeResult["slot"]))
	require.JSONEq(t, `1`, string(beforeResult["version"]))

	fs := pauseHistoryBankhashRead(t, server)
	type response struct {
		status int
		body   []byte
		err    error
	}
	readDone := make(chan struct{})
	var paused response
	go func() {
		defer close(readDone)
		request := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"getTransaction","params":%s}`, params("base64"))
		got, err := endpoint.Client().Post(endpoint.URL, "application/json", strings.NewReader(request))
		if err != nil {
			paused.err = err
			return
		}
		paused.status = got.StatusCode
		paused.body, paused.err = io.ReadAll(io.LimitReader(got.Body, 64<<10))
		paused.err = errors.Join(paused.err, got.Body.Close())
	}()
	t.Cleanup(func() {
		fs.resume()
		select {
		case <-readDone:
		case <-time.After(6 * time.Second):
			t.Error("HTTP request did not join during cleanup")
		}
	})
	select {
	case <-fs.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("HTTP request did not reach the cold bankhash read")
	}
	require.Equal(t, 1, len(server.transactionHistoryResponses), "one response permit covers the paused request and its reselection")

	foldDone := make(chan struct{})
	var foldErr error
	go func() {
		defer close(foldDone)
		_, foldErr = server.acctsDb.CommitBatch([]accounts.SlotDelta{{Slot: 30, Delta: []*accounts.Account{{Key: solana.PublicKey{201}, Lamports: 30}}}}, 30, nil, nil)
		if foldErr == nil {
			foldErr = server.RecordBlockHistory(&b.Block{Slot: 30, ParentSlot: 20, Blockhash: solana.Hash{40}, LastBlockhash: solana.Hash(block.ID.Blockhash)})
		}
		if foldErr == nil {
			foldErr = server.PrepareBlockHistory(30)
		}
		if foldErr == nil {
			foldErr = server.SetRootedBlockHistorySlot(30)
		}
		if foldErr == nil {
			server.SetRootedBankState(30, 8, 1)
		}
	}()
	t.Cleanup(func() {
		fs.resume()
		select {
		case <-foldDone:
		case <-time.After(6 * time.Second):
			t.Error("forward fold did not join during cleanup")
		}
	})
	select {
	case <-foldDone:
		require.NoError(t, foldErr)
	case <-time.After(time.Second):
		t.Fatal("forward publication waited for the optional history read")
	}
	fs.resume()
	select {
	case <-readDone:
	case <-time.After(5 * time.Second):
		t.Fatal("HTTP request did not finish after the read resumed")
	}
	require.NoError(t, paused.err)
	t.Logf("paused HTTP status=%d body=%s", paused.status, paused.body)
	require.Equal(t, http.StatusOK, paused.status)
	var reply map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(paused.body, &reply))
	require.JSONEq(t, `"2.0"`, string(reply["jsonrpc"]))
	require.JSONEq(t, `1`, string(reply["id"]))
	require.NotContains(t, reply, "error", "stable historical transaction should remain available across a forward fold")
	selected := historyResponseObject(t, reply["result"])
	var selectedWire []string
	require.NoError(t, json.Unmarshal(selected["transaction"], &selectedWire))
	require.Equal(t, []string{base64.StdEncoding.EncodeToString(record.Transaction), "base64"}, selectedWire)
	for _, field := range []string{"slot", "version", "blockTime", "meta"} {
		require.JSONEq(t, string(beforeResult[field]), string(selected[field]), field)
	}

	after := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", params("base64"))
	require.NotContains(t, after, "error")
	afterResult := historyResponseObject(t, after["result"])
	for _, field := range []string{"slot", "version", "blockTime", "meta"} {
		require.JSONEq(t, string(beforeResult[field]), string(afterResult[field]), field)
	}
	var wire []string
	require.NoError(t, json.Unmarshal(afterResult["transaction"], &wire))
	require.Equal(t, []string{base64.StdEncoding.EncodeToString(record.Transaction), "base64"}, wire)
	require.Zero(t, len(server.transactionHistoryReads))
	require.Eventually(t, func() bool { return len(server.transactionHistoryResponses) == 0 }, time.Second, time.Millisecond)
}
