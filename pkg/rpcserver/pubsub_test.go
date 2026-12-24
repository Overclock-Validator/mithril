package rpcserver

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/gagliardetto/solana-go"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

type wsTestClient struct {
	t       *testing.T
	conn    *websocket.Conn
	next    int
	pending []wsFrame // notifications read while waiting for something else
}

func startPubSub(t *testing.T, server *RpcServer) *wsTestClient {
	t.Helper()
	return startTestSubscriptions(t, NewPubSub(server))
}

func startTestSubscriptions(t *testing.T, ps *PubSub) *wsTestClient {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	go func() { done <- ps.Serve(ctx, listener) }()
	conn, _, err := websocket.DefaultDialer.Dial("ws://"+listener.Addr().String(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return &wsTestClient{t: t, conn: conn}
}

// call sends a request and returns its result, skipping notifications.
func (c *wsTestClient) call(method string, params ...any) json.RawMessage {
	c.t.Helper()
	c.next++
	require.NoError(c.t, c.conn.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": c.next, "method": method, "params": params}))
	for {
		msg := c.read()
		if msg.ID != nil && *msg.ID == c.next {
			require.Nil(c.t, msg.Error, "%s failed", method)
			return msg.Result
		}
		c.pending = append(c.pending, msg)
	}
}

type wsFrame struct {
	ID     *int            `json:"id"`
	Method string          `json:"method"`
	Result json.RawMessage `json:"result"`
	Error  any             `json:"error"`
	Params struct {
		Result       json.RawMessage `json:"result"`
		Subscription uint64          `json:"subscription"`
	} `json:"params"`
}

func (c *wsTestClient) read() wsFrame {
	c.t.Helper()
	require.NoError(c.t, c.conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	var f wsFrame
	require.NoError(c.t, c.conn.ReadJSON(&f))
	return f
}

// notification waits for the next notification of method.
func (c *wsTestClient) notification(method string) json.RawMessage {
	c.t.Helper()
	for i, f := range c.pending {
		if f.Method == method {
			c.pending = append(c.pending[:i], c.pending[i+1:]...)
			return f.Params.Result
		}
	}
	for {
		require.NoError(c.t, c.conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		var f wsFrame
		require.NoError(c.t, c.conn.ReadJSON(&f), "waiting for %s", method)
		if f.Method == method {
			return f.Params.Result
		}
		c.pending = append(c.pending, f)
	}
}

func TestPubSubAccountChanges(t *testing.T) {
	server, _, accts := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32})
	key := solana.PublicKey{1}
	acct := lamportsAccount(key, 1)
	acct.Data = make([]byte, 129)
	accts.durable[key] = acct
	views := server.BankViews()
	views.PublishProcessed(testView(t, 10, 10))
	c := startPubSub(t, server)
	c.call("accountSubscribe", key.String(), map[string]any{"commitment": "processed"})
	c.call("accountSubscribe", key.String(), map[string]any{"commitment": "processed", "encoding": "base58"})
	c.call("accountSubscribe", key.String(), map[string]any{"commitment": "processed", "encoding": "base64", "dataSlice": map[string]int{"offset": 0, "length": 1}})
	c.call("slotSubscribe")
	views.PublishProcessed(testView(t, 11, 11))
	require.Equal(t, "slotNotification", c.read().Method, "an unchanged account must not trigger a notification")

	next := acct.Clone()
	next.Data[128] = 1 // outside the requested slice
	accts.ws.Add(12, []*accounts.Account{next})
	views.PublishProcessed(testView(t, 12, 12))
	const msg = "error: data too large for bs58 encoding"
	for _, data := range []any{msg, []any{msg, "base58"}, []any{"AA==", "base64"}} {
		var got GetAccountInfoResp
		require.NoError(t, json.Unmarshal(c.notification("accountNotification"), &got))
		require.EqualValues(t, 12, got.Context.Slot)
		require.EqualValues(t, 129, got.Value.Space)
		require.Equal(t, data, got.Value.Data)
	}
	accts.ws.Add(13, []*accounts.Account{lamportsAccount(key, 0)})
	views.PublishProcessed(testView(t, 13, 13))
	var closed GetAccountInfoResp
	require.NoError(t, json.Unmarshal(c.notification("accountNotification"), &closed))
	require.EqualValues(t, 13, closed.Context.Slot)
	require.NotNil(t, closed.Value)
	require.Zero(t, closed.Value.Lamports)
}

func TestPubSubSlotAccountAndSignature(t *testing.T) {
	server, block, _, _ := signatureStatusFixture(t)
	ws := accounts.NewWorkingSet()
	server.BankViews().Reset(bankview.StoreAccounts{WorkingSet: ws, DB: server.acctsDb})
	wallet, other := solana.PublicKey{1}, solana.PublicKey{2}
	enableTestWallet(t, server, wallet)
	ws.Add(20, []*accounts.Account{lamportsAccount(wallet, 100)})
	views := server.BankViews()
	base := testView(t, 20, 20)
	base.Blockhash = solana.Hash(block.ID.Blockhash)
	views.PublishProcessed(base)
	views.MarkFinalized(20)
	c := startPubSub(t, server)
	tx := historyTx(t, wallet, other, 7)

	c.call("slotSubscribe")
	c.call("accountSubscribe", wallet.String(), map[string]any{"commitment": "processed", "encoding": "base64"})
	c.call("signatureSubscribe", tx.Signatures[0].String(), map[string]any{"commitment": "confirmed"})

	// Slot 21 credits the wallet and lands the transaction.
	ws.Add(21, []*accounts.Account{lamportsAccount(wallet, 250)})
	server.RPCIndexer().CompletedBlock(21, solana.Hash{21}, &b.Block{Slot: 21, Transactions: []*solana.Transaction{tx}},
		[]*rpcindex.Captured{{Signature: tx.Signatures[0], Keys: tx.Message.AccountKeys, Fee: 5000}}, nil)
	server.RPCIndexer().Sync()
	v := testView(t, 21, 21)
	v.Blockhash = statusPublish(t, server, 21, true, txstatus.SignatureResult{Signature: tx.Signatures[0]}).Blockhash
	views.PublishProcessed(v)

	var slot struct{ Parent, Root, Slot uint64 }
	require.NoError(t, json.Unmarshal(c.notification("slotNotification"), &slot))
	require.EqualValues(t, 21, slot.Slot)
	require.EqualValues(t, 20, slot.Parent)

	var acct GetAccountInfoResp
	require.NoError(t, json.Unmarshal(c.notification("accountNotification"), &acct))
	require.EqualValues(t, 21, acct.Context.Slot)
	require.EqualValues(t, 250, acct.Value.Lamports)

	// A confirmed subscription waits for finalization.
	views.MarkFinalized(21)
	var sig struct {
		Context struct{ Slot uint64 }
		Value   struct{ Err any }
	}
	require.NoError(t, json.Unmarshal(c.notification("signatureNotification"), &sig))
	require.EqualValues(t, 21, sig.Context.Slot)
	require.Nil(t, sig.Value.Err)

	id := c.call("signatureSubscribe", tx.Signatures[0].String())
	require.Empty(t, c.pending, "subscription ID must precede even an immediately known result")
	notification := c.read()
	require.Equal(t, "signatureNotification", notification.Method)
	require.Equal(t, string(id), fmt.Sprint(notification.Params.Subscription))
	root := c.call("rootSubscribe")
	require.JSONEq(t, "false", string(c.call("slotUnsubscribe", root)))
	require.JSONEq(t, "true", string(c.call("rootUnsubscribe", root)))
}

func TestPubSubRejectsIncompleteSources(t *testing.T) {
	server, _, _ := newViewServer(t, sealevel.SysvarEpochSchedule{})
	enableTestWallet(t, server, solana.PublicKey{1})
	ps := NewPubSub(server)
	for method, key := range map[string]string{
		"signatureSubscribe": solana.Signature{2}.String(),
		"programSubscribe":   solana.SystemProgramID.String(),
		"logsSubscribe":      "all",
	} {
		params, err := json.Marshal([]string{key})
		require.NoError(t, err)
		err = ps.handle(&pubsubClient{ctx: t.Context(), out: make(chan [][]byte, 1)}, &pubsubRequest{Method: method, Params: params})
		require.ErrorAs(t, err, new(*InvalidParamsError))
	}
	require.Empty(t, ps.snapshotSubs(false))
}

func TestPubSubSignatureWithoutWatchList(t *testing.T) {
	server, _, _, _ := signatureStatusFixture(t)
	views := server.BankViews()
	views.Reset(bankview.DurableAccounts{DB: server.acctsDb})
	sig := solana.Signature{42}
	v := testView(t, 21, 21)
	v.Blockhash = statusPublish(t, server, 21, true, txstatus.SignatureResult{Signature: sig}).Blockhash
	views.PublishProcessed(v)
	views.MarkFinalized(21)
	c := startPubSub(t, server)
	id := c.call("signatureSubscribe", sig.String())
	require.Empty(t, c.pending)
	require.JSONEq(t, `{"context":{"slot":21},"value":{"err":null}}`, string(c.notification("signatureNotification")))
	require.JSONEq(t, "false", string(c.call("signatureUnsubscribe", id)))
}

func TestPubSubSignatureReceipt(t *testing.T) {
	server, root, _, _ := signatureStatusFixture(t)
	views := server.BankViews()
	views.Reset(bankview.DurableAccounts{DB: server.acctsDb})
	base := testView(t, 20, 20)
	base.Blockhash = solana.Hash(root.ID.Blockhash)
	views.PublishProcessed(base)
	views.MarkFinalized(20)
	ps := NewPubSub(server)
	ps.EnableSlotUpdates(new(replay.TransactionResultSession))
	c := startTestSubscriptions(t, ps)
	sig := solana.Signature{42}
	opts := map[string]any{"enableReceivedNotification": true}
	id := c.call("signatureSubscribe", sig.String(), opts)
	other := c.call("signatureSubscribe", sig.String(), opts)
	require.JSONEq(t, "true", string(c.call("signatureUnsubscribe", other)))
	plain := c.call("signatureSubscribe", sig.String())
	c.call("slotSubscribe")
	txs := []*solana.Transaction{{Signatures: []solana.Signature{{3}, sig}}, {Signatures: []solana.Signature{sig}}}
	ps.publishReceipts(19, txs[:1]) // a second signer is not the transaction ID
	ps.publishReceipts(21, txs)
	ps.publishReceipts(21, txs)
	first := c.read()
	require.Equal(t, "signatureNotification", first.Method)
	require.Equal(t, string(id), fmt.Sprint(first.Params.Subscription))
	require.JSONEq(t, `{"context":{"slot":21},"value":"receivedSignature"}`, string(first.Params.Result))

	failure := json.RawMessage(`{"InstructionError":[1,{"Custom":6001}]}`)
	v := testView(t, 21, 21)
	v.Blockhash = statusPublish(t, server, 21, true, txstatus.SignatureResult{Signature: sig, Error: failure}).Blockhash
	views.PublishProcessed(v)
	require.Equal(t, "slotNotification", c.read().Method, "no duplicate or unsolicited receipt")
	views.MarkFinalized(21)
	for _, want := range []json.RawMessage{id, plain} {
		f := c.read()
		require.Equal(t, "signatureNotification", f.Method)
		require.Equal(t, string(want), fmt.Sprint(f.Params.Subscription))
		require.JSONEq(t, `{"context":{"slot":21},"value":{"err":`+string(failure)+`}}`, string(f.Params.Result))
	}
	require.JSONEq(t, "false", string(c.call("signatureUnsubscribe", id)))
	require.JSONEq(t, "false", string(c.call("signatureUnsubscribe", plain)))
}

func TestPubSubQueuedSignatureReceipt(t *testing.T) {
	server, _, _ := newViewServer(t, sealevel.SysvarEpochSchedule{})
	ps := NewPubSub(server)
	ps.EnableSlotUpdates(new(replay.TransactionResultSession))
	c := &pubsubClient{ctx: t.Context(), out: make(chan [][]byte, 2), done: make(chan struct{})}
	sig := solana.Signature{4}
	subscribe := func() *subscription {
		sub := &subscription{kind: "signature", sig: sig, wantReceipt: true}
		require.NoError(t, ps.subscribe(c, json.RawMessage("1"), sub))
		return sub
	}
	first := subscribe()
	<-c.out
	txs := []*solana.Transaction{{Signatures: []solana.Signature{sig}}}
	ps.publishReceipts(21, txs)
	require.True(t, ps.unsubscribe(c, first.id, "signature"))
	replacement := subscribe()
	<-c.out
	ps.handleEvent(t.Context(), <-ps.events)
	require.Empty(t, c.out, "old receipt delivered to replacement subscription")
	c.send([]byte("in flight"))
	ps.publishReceipts(22, txs)
	ps.handleEvent(t.Context(), <-ps.events)
	require.Len(t, c.out, 1, "receipt must leave space for the terminal result")
	ps.notify(replacement, "signatureNotification", nil)
	require.Len(t, c.out, 2)
	require.Zero(t, ps.receiptListeners)
	require.Empty(t, ps.snapshotSubs(false))
}

func TestPubSubProgramChanges(t *testing.T) {
	server, _, accts := newViewServer(t, sealevel.SysvarEpochSchedule{})
	views := server.BankViews()
	views.Reset(bankview.StoreAccounts{WorkingSet: accts.ws, DB: newRPCAccountsDB(t)})
	program, key := solana.PublicKey{9}, solana.PublicKey{2}
	c := startPubSub(t, server)
	id := c.call("programSubscribe", program.String(), map[string]any{
		"encoding": "base64", "dataSlice": map[string]int{"offset": 1, "length": 1},
		"filters": []any{map[string]int{"dataSize": 512}, map[string]any{"memcmp": map[string]any{"offset": 0, "bytes": []int{5}}}},
	})
	c.call("rootSubscribe")
	c.call("slotSubscribe")
	for slot := uint64(11); slot <= 12; slot++ {
		data := make([]byte, 512)
		data[0], data[1] = byte(slot-6), byte(slot)
		accts.ws.Add(slot, []*accounts.Account{
			{Key: key, Owner: program, Lamports: 10, Data: data},
			{Key: solana.PublicKey{3}, Lamports: 1, Data: data},
			{Key: solana.PublicKey{4}, Owner: program, Lamports: 1, Data: data[:2]},
		})
		views.PublishProcessed(testView(t, slot, slot))
		require.Equal(t, "slotNotification", c.read().Method, "default commitment waits for finality")
	}
	// Only the older, compacted write matches both filters. The memcmp
	// byte is outside the returned slice.
	require.Positive(t, accts.ws.CompactThrough(12))
	views.MarkFinalized(11)
	msg := c.read()
	require.Equal(t, "programNotification", msg.Method)
	require.Equal(t, string(id), fmt.Sprint(msg.Params.Subscription))
	var got struct {
		Context GetAccountInfoRespContext
		Value   struct {
			Pubkey  string
			Account GetAccountInfoRespValue
		}
	}
	require.NoError(t, json.Unmarshal(msg.Params.Result, &got))
	require.EqualValues(t, 11, got.Context.Slot)
	require.Equal(t, key.String(), got.Value.Pubkey)
	require.EqualValues(t, 512, got.Value.Account.Space)
	require.Equal(t, []any{"Cw==", "base64"}, got.Value.Account.Data)
	require.Equal(t, "rootNotification", c.read().Method)
	views.MarkFinalized(12)
	require.Equal(t, "rootNotification", c.read().Method)
	// A single finality update covers two banks, only the first matches.
	data := make([]byte, 512)
	data[0] = 5
	accts.ws.Add(13, []*accounts.Account{{Key: key, Owner: program, Lamports: 12, Data: data}})
	accts.ws.Add(14, nil)
	for slot := uint64(13); slot <= 14; slot++ {
		views.PublishProcessed(testView(t, slot, slot))
		require.Equal(t, "slotNotification", c.read().Method)
	}
	views.MarkFinalized(14)
	next := c.read()
	require.Equal(t, "programNotification", next.Method)
	require.NoError(t, json.Unmarshal(next.Params.Result, &got))
	require.EqualValues(t, 13, got.Context.Slot)
	require.Equal(t, "rootNotification", c.read().Method)
	require.JSONEq(t, "true", string(c.call("programUnsubscribe", id)))
	c.call("programSubscribe", program.String(), map[string]any{"commitment": "processed", "minContextSlot": 16})
	accts.ws.Add(15, []*accounts.Account{{Key: key, Owner: program, Lamports: 15}})
	views.PublishProcessed(testView(t, 15, 15))
	require.Equal(t, "slotNotification", c.read().Method)
	accts.ws.Add(16, []*accounts.Account{{Key: key, Owner: program, Lamports: 16}})
	views.PublishProcessed(testView(t, 16, 16))
	require.Equal(t, "slotNotification", c.read().Method)
	require.Equal(t, "programNotification", c.read().Method)
	accts.ws.EvictFrom(15)
	views.Abandon(15)
	require.NoError(t, c.conn.SetReadDeadline(time.Now().Add(3*time.Second)))
	_, _, err := c.conn.ReadMessage()
	require.Error(t, err)
	require.False(t, os.IsTimeout(err), "the client must know to resync")
}

func TestPubSubLogs(t *testing.T) {
	server, _, _ := newViewServer(t, sealevel.SysvarEpochSchedule{})
	views := server.BankViews()
	views.Logs = new(bankview.LogWindow)
	views.PublishProcessed(testView(t, 10, 10))
	views.MarkFinalized(10)
	c := startPubSub(t, server)
	key := solana.SystemProgramID // zero is an address, not a wildcard
	for i, filter := range []any{"other", map[string]any{"mentions": []string{}},
		map[string]any{"mentions": []string{"bad"}}, map[string]any{"mentions": []string{key.String(), key.String()}}} {
		require.NoError(t, c.conn.WriteJSON(map[string]any{"id": 10 + i, "method": "logsSubscribe", "params": []any{filter}}))
		require.EqualValues(t, -32602, c.read().Error.(map[string]any)["code"])
	}
	proc := c.call("logsSubscribe", "allWithVotes", map[string]string{"commitment": "processed"})
	fin := c.call("logsSubscribe", map[string]any{"mentions": []string{key.String()}})
	c.call("rootSubscribe")
	first, second := solana.Signature{1}, solana.Signature{2}
	v := testView(t, 11, 11)
	views.Logs.Attach(v, []bankview.TransactionLog{
		{Signature: first, Keys: []solana.PublicKey{{1}}, Messages: []string{}},
		{Signature: second, Keys: []solana.PublicKey{{1}, key}, Err: json.RawMessage(`{"InstructionError":[0,{"Custom":1}]}`), Messages: []string{"failed"}},
	}, 1024)
	views.PublishProcessed(v)
	msg := c.read()
	require.Equal(t, "logsNotification", msg.Method)
	require.Equal(t, string(proc), fmt.Sprint(msg.Params.Subscription))
	require.JSONEq(t, fmt.Sprintf(`{"context":{"slot":11},"value":{"signature":"%s","err":null,"logs":[]}}`, first), string(msg.Params.Result))
	failure := fmt.Sprintf(`{"context":{"slot":11},"value":{"signature":"%s","err":{"InstructionError":[0,{"Custom":1}]},"logs":["failed"]}}`, second)
	require.JSONEq(t, failure, string(c.read().Params.Result))
	require.JSONEq(t, "true", string(c.call("logsUnsubscribe", proc)))
	v = testView(t, 13, 12)
	v.ParentSlot = 11 // skipped slot, empty produced bank
	views.Logs.Attach(v, nil, 0)
	views.PublishProcessed(v)
	views.MarkFinalized(13)
	msg = c.read()
	require.Equal(t, string(fin), fmt.Sprint(msg.Params.Subscription))
	require.JSONEq(t, failure, string(msg.Params.Result))
	require.Equal(t, "rootNotification", c.read().Method)
	views.PublishProcessed(testView(t, 14, 13)) // missing capture is not an empty bank
	views.MarkFinalized(14)
	require.NoError(t, c.conn.SetReadDeadline(time.Now().Add(3*time.Second)))
	_, _, err := c.conn.ReadMessage()
	require.Error(t, err)
	require.False(t, os.IsTimeout(err))
}

func TestPubSubBlocks(t *testing.T) {
	server, _, _ := newViewServer(t, sealevel.SysvarEpochSchedule{})
	views := server.BankViews()
	views.PublishProcessed(testView(t, 10, 10))
	views.MarkFinalized(10)
	_, tx, _ := historyResponseFixture(t, solana.MessageVersionLegacy)
	key := solana.PublicKey{0x70}
	tx.Signatures[0][0] = 8
	tx.Message.AccountKeys[0] = key
	legacy, _ := historyResponseRecord(t, tx, tx.Message.AccountKeys)
	v0, _, _ := historyResponseFixture(t, solana.MessageVersionV0)
	ps := NewPubSub(server)
	ps.readBlock = func(_ context.Context, v *bankview.View) *replay.BlockReplay {
		block := &replay.BlockReplay{Slot: v.Slot, Blockhash: v.Blockhash, ParentSlot: v.ParentSlot, Executed: true}
		if v.Slot == 11 {
			block.Records = []transactionhistory.Record{legacy, v0}
			block.Logs = [][]string{{"ran"}, {}}
		}
		return block
	}
	c := startTestSubscriptions(t, ps)
	require.NoError(t, c.conn.WriteJSON(map[string]any{"id": 99, "method": "blockSubscribe", "params": []any{"all", map[string]string{"commitment": "processed"}}}))
	require.EqualValues(t, -32602, c.read().Error.(map[string]any)["code"])
	mention := func(address solana.PublicKey) map[string]string {
		return map[string]string{"mentionsAccountOrProgram": address.String()}
	}
	c.call("blockSubscribe", mention(solana.PublicKey{0x71}))
	id := c.call("blockSubscribe", mention(key))
	c.call("blockSubscribe", mention(solana.PublicKey{0x53}), map[string]string{"transactionDetails": "signatures"})
	c.call("blockSubscribe", mention(solana.PublicKey{0x53}), map[string]any{"transactionDetails": "accounts", "commitment": "confirmed", "maxSupportedTransactionVersion": 0})
	c.call("blockSubscribe", "all")
	c.call("blockSubscribe", "all", map[string]any{"transactionDetails": "none", "showRewards": true})
	views.PublishProcessed(testView(t, 11, 11))
	v := testView(t, 13, 12)
	v.ParentSlot = 11
	views.PublishProcessed(v)
	views.MarkFinalized(13)
	read := func(slot uint64) string {
		t.Helper()
		f := c.read()
		require.Equal(t, "blockNotification", f.Method)
		var result struct{ Context, Value struct{ Slot uint64 } }
		require.NoError(t, json.Unmarshal(f.Params.Result, &result))
		require.Equal(t, slot, result.Context.Slot)
		require.Equal(t, slot, result.Value.Slot)
		return string(f.Params.Result)
	}
	got := read(11)
	require.Contains(t, got, `"base64"`)
	require.Contains(t, got, `"logMessages":["ran"]`)
	require.Contains(t, got, `"rewards":null`)
	require.Contains(t, read(11), fmt.Sprintf(`"signatures":["%s"]`, solana.Signature(v0.FirstSignature)))
	accounts := read(11)
	require.Contains(t, accounts, `"source":"lookupTable"`)
	require.Contains(t, accounts, solana.Signature(v0.FirstSignature).String())
	require.NotContains(t, accounts, solana.Signature(legacy.FirstSignature).String())
	require.NotContains(t, accounts, `"rewards"`)
	require.NotContains(t, accounts, `"message"`)
	require.NotContains(t, accounts, `"logMessages"`)
	failure := read(11)
	require.JSONEq(t, `{"context":{"slot":11},"value":{"slot":11,"block":null,"err":{"UnsupportedTransactionVersion":0}}}`, failure)
	require.Contains(t, read(11), `"rewards":[]`)
	require.JSONEq(t, failure, read(11))
	require.Contains(t, read(13), `"rewards":[]`)
	require.JSONEq(t, "true", string(c.call("blockUnsubscribe", id)))
}

func TestPubSubSlotUpdateOverflow(t *testing.T) {
	server, _, _ := newViewServer(t, sealevel.SysvarEpochSchedule{})
	late := &pubsubClient{conn: startPubSub(t, server).conn, out: make(chan [][]byte, 1), done: make(chan struct{})}
	ps := NewPubSub(server)
	ps.EnableSlotUpdates(new(replay.TransactionResultSession))
	ps.events = make(chan viewEvent, 1)
	other := &pubsubClient{out: make(chan [][]byte, 2), done: make(chan struct{})}
	subscribe := func(c *pubsubClient, method string) {
		require.NoError(t, ps.handle(c, &pubsubRequest{Method: method, ID: json.RawMessage("1")}))
		<-c.out
	}
	subscribe(other, "slotSubscribe")
	server.BankViews().PublishProcessed(testView(t, 11, 11))
	// A newer unrelated listener lies between the queued event's ID
	// cutoff and the affected slot listener. There is no next event.
	subscribe(other, "rootSubscribe")
	subscribe(late, "slotsUpdatesSubscribe")
	ps.publishSlotUpdate(replay.SlotUpdate{Slot: 11, Type: "completed"})
	ps.handleEvent(t.Context(), <-ps.events)
	require.Len(t, other.out, 1)
	select {
	case <-late.done:
	default:
		t.Fatal("no slot overflow gap")
	}
}

func TestPubSubSlotUpdatesAcrossRewind(t *testing.T) {
	server, _, _ := newViewServer(t, sealevel.SysvarEpochSchedule{})
	views := server.BankViews()
	views.PublishProcessed(testView(t, 11, 11))
	views.MarkFinalized(11)
	views.PublishProcessed(testView(t, 12, 12))
	// Drive dispatch manually so the old freeze is still queued when the
	// entire rewind completes. Slot 11 remains finalized throughout.
	old := &pubsubClient{ctx: t.Context(), conn: startPubSub(t, server).conn, out: make(chan [][]byte, 4), done: make(chan struct{})}
	ps := NewPubSub(server)
	ps.EnableSlotUpdates(new(replay.TransactionResultSession))
	subscribe := func(c *pubsubClient) {
		require.NoError(t, ps.handle(c, &pubsubRequest{Method: "slotsUpdatesSubscribe", ID: json.RawMessage("1")}))
		<-c.out
	}
	subscribe(old)
	inFlight := ps.snapshotSubs(true)[0]
	ps.publishSlotUpdate(replay.SlotUpdate{Slot: 12, Type: "frozen", Timestamp: 1})
	server.SetHistoryRecoveryPending(true)
	views.Abandon(12)
	server.SetHistoryRecoveryPending(false)
	fresh := &pubsubClient{ctx: t.Context(), out: make(chan [][]byte, 4), done: make(chan struct{})}
	subscribe(fresh)
	ps.publishSlotUpdate(replay.SlotUpdate{Slot: 12, Type: "frozen", Timestamp: 2})
	for len(ps.events) > 0 {
		ps.handleEvent(t.Context(), <-ps.events)
	}
	require.Empty(t, old.out)
	require.False(t, ps.notifyBatch(inFlight, [][]byte{[]byte("stale")}))
	select {
	case <-old.done:
	default:
		t.Fatal("no rewind gap")
	}
	require.Len(t, fresh.out, 1)
	var f wsFrame
	require.NoError(t, json.Unmarshal((<-fresh.out)[0], &f))
	require.JSONEq(t, `{"type":"frozen","slot":12,"timestamp":2}`, string(f.Params.Result))
}

func TestPubSubSlotUpdates(t *testing.T) {
	server, _, _ := newViewServer(t, sealevel.SysvarEpochSchedule{})
	ps := NewPubSub(server)
	ps.EnableSlotUpdates(new(replay.TransactionResultSession))
	c := startTestSubscriptions(t, ps)
	for _, method := range []string{"slotsUpdatesSubscribe", "slotSubscribe", "rootSubscribe"} {
		require.NoError(t, c.conn.WriteJSON(map[string]any{"jsonrpc": "2.0", "id": 0, "method": method, "params": []any{1}}))
		require.NotNil(t, c.read().Error, method)
	}
	id := c.call("slotsUpdatesSubscribe")
	require.Equal(t, "false", string(c.call("slotUnsubscribe", id)))
	root := c.call("rootSubscribe")
	ps.publishSlotUpdate(replay.SlotUpdate{Slot: 11, Timestamp: 123, Type: "completed"})
	require.JSONEq(t, `{"slot":11,"timestamp":123,"type":"completed"}`, string(c.notification("slotsUpdatesNotification")))
	v11, v13 := testView(t, 11, 11), testView(t, 13, 12)
	v11.Replayable, v13.Replayable, v13.ParentSlot = true, true, 11
	views := server.BankViews()
	views.PublishProcessed(v11)
	views.MarkNotarized(11, v11.BlockID)
	views.PublishProcessed(v13)
	before := time.Now().UnixMilli()
	views.MarkFinalized(13)
	for _, slot := range []uint64{11, 13} {
		for _, kind := range []string{"optimisticConfirmation", "root"} {
			var u replay.SlotUpdate
			require.NoError(t, json.Unmarshal(c.notification("slotsUpdatesNotification"), &u))
			require.GreaterOrEqual(t, u.Timestamp, before)
			require.Equal(t, replay.SlotUpdate{Type: kind, Slot: slot, Timestamp: u.Timestamp}, u)
		}
	}
	require.Equal(t, "13", string(c.notification("rootNotification")))
	require.Equal(t, "true", string(c.call("slotsUpdatesUnsubscribe", id)))
	ps.publishSlotUpdate(replay.SlotUpdate{Slot: 14, Type: "completed"})
	v14 := testView(t, 14, 13)
	v14.Replayable = true
	views.PublishProcessed(v14)
	views.MarkFinalized(14)
	require.Equal(t, "14", string(c.notification("rootNotification")))
	require.Empty(t, c.pending)
	require.Equal(t, "true", string(c.call("rootUnsubscribe", root)))
}

func TestPubSubFirstFinalization(t *testing.T) {
	for _, prune := range []bool{false, true} {
		server, _, _ := newViewServer(t, sealevel.SysvarEpochSchedule{})
		views := server.BankViews()
		views.Logs = new(bankview.LogWindow)
		c := &pubsubClient{ctx: t.Context(), conn: startPubSub(t, server).conn, out: make(chan [][]byte, 4), done: make(chan struct{})}
		ps := NewPubSub(server)
		require.NoError(t, ps.subscribe(c, json.RawMessage("1"), &subscription{kind: "logs", allLogs: true, level: bankview.Finalized}))
		<-c.out
		for slot := uint64(11); slot <= 13; slot++ {
			v := testView(t, slot, slot)
			views.Logs.Attach(v, []bankview.TransactionLog{{Signature: solana.Signature{byte(slot)}, Messages: []string{}}}, 256)
			views.PublishProcessed(v)
		}
		views.MarkFinalized(13)
		if prune {
			views.MarkDurable(13)
			views.PublishProcessed(testView(t, 14, 14))
		}
		for len(ps.events) > 0 {
			ps.handleEvent(t.Context(), <-ps.events)
		}
		if prune {
			require.Empty(t, c.out, "must not send only the last bank")
			select {
			case <-c.done:
			default:
				t.Fatal("client did not see a gap")
			}
		} else {
			require.Len(t, c.out, 3)
		}
	}
}

func TestPubSubQueuedAccount(t *testing.T) {
	server, _, accts := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32})
	key := solana.PublicKey{1}
	accts.durable[key] = lamportsAccount(key, 1)
	views := server.BankViews()
	views.PublishProcessed(testView(t, 10, 10))
	ps := NewPubSub(server)
	c := &pubsubClient{ctx: t.Context(), out: make(chan [][]byte, 4), done: make(chan struct{})}
	params := fmt.Sprintf(`["%s",{"commitment":"processed"}]`, key)
	require.NoError(t, ps.handle(c, &pubsubRequest{Method: "accountSubscribe", Params: json.RawMessage(params)}))
	<-c.out
	// Queue two writes before dispatch. The second restores the initial value.
	for i, balance := range []uint64{2, 1} {
		slot := uint64(11 + i)
		accts.ws.Add(slot, []*accounts.Account{lamportsAccount(key, balance)})
		views.PublishProcessed(testView(t, slot, slot))
	}
	for i, balance := range []uint64{2, 1} {
		ps.handleEvent(t.Context(), <-ps.events)
		require.Len(t, c.out, 1)
		var frame wsFrame
		require.NoError(t, json.Unmarshal((<-c.out)[0], &frame))
		var got GetAccountInfoResp
		require.NoError(t, json.Unmarshal(frame.Params.Result, &got))
		require.EqualValues(t, 11+i, got.Context.Slot)
		require.Equal(t, balance, got.Value.Lamports)
	}
}

func TestPubSubQueuedSlot(t *testing.T) {
	server, _, _ := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32, LeaderScheduleSlotOffset: 32})
	views := server.BankViews()
	views.PublishProcessed(testView(t, 10, 10))
	views.MarkFinalized(10)
	ps := NewPubSub(server)
	c := &pubsubClient{out: make(chan [][]byte, 4), done: make(chan struct{})}
	subscribe := func() {
		require.NoError(t, ps.subscribe(c, json.RawMessage("1"), &subscription{kind: "slot"}))
		<-c.out
	}
	subscribe()
	views.PublishProcessed(testView(t, 11, 11))
	event := <-ps.events
	views.PublishProcessed(testView(t, 12, 12))
	views.MarkFinalized(12)
	subscribe()
	ps.handleEvent(t.Context(), event)
	require.Len(t, c.out, 1)
	var frame wsFrame
	require.NoError(t, json.Unmarshal((<-c.out)[0], &frame))
	require.JSONEq(t, `{"slot":11,"parent":10,"root":10}`, string(frame.Params.Result))
	sub := ps.snapshotSubs(false)[0]
	require.True(t, ps.unsubscribe(c, sub.id, "slot"))
	ps.notify(sub, "slotNotification", nil)
	require.Empty(t, c.out, "a captured notification cannot follow a successful unsubscribe")
}

func TestPubSubClientByteLimit(t *testing.T) {
	server, _, _ := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32, LeaderScheduleSlotOffset: 32})
	c := &pubsubClient{conn: startPubSub(t, server).conn, out: make(chan [][]byte, 2), done: make(chan struct{})}
	c.queuedBytes.Store(pubsubClientBytes - 2)
	c.enqueue([][]byte{{1}, {2}})
	c.send([]byte{1})
	require.Len(t, c.out, 1)
	require.EqualValues(t, pubsubClientBytes, c.queuedBytes.Load())
	select {
	case <-c.done:
	default:
		t.Fatal("client still connected after exceeding byte limit")
	}
	ps := NewPubSub(server)
	ps.EnableSlotUpdates(new(replay.TransactionResultSession))
	require.NoError(t, ps.subscribe(c, json.RawMessage("1"), &subscription{kind: "slotsUpdates"}))
	require.Empty(t, ps.subs, "failed acknowledgement must not leave a listener")
	require.Zero(t, ps.slotListeners)
}

func TestPubSubRejectsUnknownMethods(t *testing.T) {
	server, _, _ := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32, LeaderScheduleSlotOffset: 32})
	ps := NewPubSub(server)
	c := &pubsubClient{out: make(chan [][]byte, 1), done: make(chan struct{})}
	for _, method := range []string{"unknownSubscribe", "blockSubscribe", "blockUnsubscribe", "slotsUpdatesSubscribe", "slotsUpdatesUnsubscribe", "voteSubscribe"} {
		err := ps.handle(c, &pubsubRequest{Method: method})
		require.Error(t, err)
		require.True(t, strings.Contains(err.Error(), "not found"))
	}
}

func TestPubSubLogsAllExcludesVotes(t *testing.T) {
	server, _, _ := newViewServer(t, sealevel.SysvarEpochSchedule{})
	views := server.BankViews()
	views.Logs = new(bankview.LogWindow)
	ps := NewPubSub(server)
	allClient := &pubsubClient{ctx: t.Context(), out: make(chan [][]byte, 4), done: make(chan struct{})}
	withVotesClient := &pubsubClient{ctx: t.Context(), out: make(chan [][]byte, 4), done: make(chan struct{})}
	require.NoError(t, ps.handle(allClient, &pubsubRequest{ID: json.RawMessage("1"), Method: "logsSubscribe", Params: json.RawMessage(`["all",{"commitment":"processed"}]`)}))
	<-allClient.out
	require.NoError(t, ps.handle(withVotesClient, &pubsubRequest{ID: json.RawMessage("2"), Method: "logsSubscribe", Params: json.RawMessage(`["allWithVotes",{"commitment":"processed"}]`)}))
	<-withVotesClient.out

	v := testView(t, 15, 15)
	views.Logs.Attach(v, []bankview.TransactionLog{
		{Signature: solana.Signature{1}, Messages: []string{"vote"}, IsVote: true},
		{Signature: solana.Signature{2}, Messages: []string{"app"}, IsVote: false},
	}, 512)
	views.PublishProcessed(v)
	for len(ps.events) > 0 {
		ps.handleEvent(t.Context(), <-ps.events)
	}
	require.Len(t, allClient.out, 1)
	require.Len(t, <-allClient.out, 1, `"all" must exclude simple vote transactions`)
	require.Len(t, withVotesClient.out, 1)
	require.Len(t, <-withVotesClient.out, 2, `"allWithVotes" must include vote transactions`)
}
