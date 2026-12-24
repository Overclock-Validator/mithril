package rpcserver

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/Overclock-Validator/mithril/pkg/util"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
	"github.com/gorilla/websocket"
)

// Solana subscriptions over WebSocket. Replay never waits on clients:
// the bank-view publisher hands events to a buffered channel, and a slow
// client is disconnected instead of being waited for.

const (
	pubsubEventBuffer  = 4096
	pubsubClientBuffer = 256
	// Limit queued receipt matches independently of bank notifications.
	maxReceiptBacklog = 16
	// Count bytes as well as messages: one base64 account can exceed 13 MiB.
	pubsubClientBytes             = 32 << 20
	maxPubSubTotalBytes           = 256 << 20
	maxPubSubClients              = 256
	pubsubWriteDeadline           = 10 * time.Second
	maxSubscriptionsPer           = 1024
	maxGlobalPubSubSubs           = 8192
	maxGlobalAccountSubs          = 4096
	maxGlobalProgramSubs          = 256
	maxGlobalSignatureSubs        = 4096
	maxGlobalLogSubs              = 1024
	maxGlobalSlotSubs             = 4096
	maxGlobalSlotsUpdatesSubs     = 4096
	maxGlobalRootSubs             = 4096
	maxLogBatchBytes              = 64 << 10
	maxLogPendingBytes            = 4 << 20
	maxAccountBaselineConcurrent  = 4
	maxPubSubClientUnindexedBytes = 16 << 20
	maxPubSubEventUnindexedBytes  = 64 << 20
)

type viewEvent struct {
	update              *replay.SlotUpdate
	receipts            map[solana.Signature]struct{}
	finalizedAt         int64
	previous            uint64
	reset, intermediate bool
	bank                weak.Pointer[bankview.View]
	level               bankview.Level
	slot, parent, root  uint64
	through             uint64
}

type subscription struct {
	id           uint64
	client       *pubsubClient
	kind         string
	filters      []programFilter
	level        bankview.Level
	key          solana.PublicKey
	allLogs      bool
	includeVotes bool
	block        *blockRequest
	sig          solana.Signature
	wantReceipt  bool // protected by PubSub.mu
	conf         *GetAccountInfoConfig
	last         [32]byte // hash of the full account, even for sliced notifications
	baselined    bool
	baselineSlot uint64
	baselineBank weak.Pointer[bankview.View]
	synced       bool
}

type pubsubClient struct {
	ctx              context.Context
	conn             *websocket.Conn
	out              chan [][]byte
	mu               sync.Mutex
	closed           bool
	queuedBytes      atomic.Int64
	totalQueuedBytes *atomic.Int64
	done             chan struct{}
	once             sync.Once
}

func (c *pubsubClient) close() {
	c.once.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
		close(c.done)
		if c.conn != nil {
			_ = c.conn.Close()
		}
	})
}

// drainTotalQueued releases any buffered frames' contribution to the global
// queued-byte budget after writeLoop stops reading c.out.
func (c *pubsubClient) drainTotalQueued() {
	c.close()
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		select {
		case frames := <-c.out:
			var n int64
			for _, msg := range frames {
				n += int64(cap(msg))
			}
			c.queuedBytes.Add(-n)
			if c.totalQueuedBytes != nil {
				c.totalQueuedBytes.Add(-n)
			}
		default:
			return
		}
	}
}

func (c *pubsubClient) send(msg []byte) {
	c.enqueue([][]byte{msg})
}

// Group a burst in the queue only. Each frame still goes on the wire as an
// individual notification, and every byte counts against the client limit.
func (c *pubsubClient) enqueue(frames [][]byte) {
	if !c.tryEnqueue(frames) {
		c.closeSlowClient()
	}
}

// The subscription lock orders replies and notifications. Never log or
// close a socket while holding that lock.
func (c *pubsubClient) tryEnqueue(frames [][]byte) bool {
	var n int64
	for _, frame := range frames {
		n += int64(cap(frame))
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return false
	}
	if c.queuedBytes.Add(n) <= pubsubClientBytes {
		if c.totalQueuedBytes == nil || c.totalQueuedBytes.Add(n) <= maxPubSubTotalBytes {
			select {
			case c.out <- frames:
				c.mu.Unlock()
				return true
			default:
			}
			if c.totalQueuedBytes != nil {
				c.totalQueuedBytes.Add(-n)
			}
		} else {
			c.totalQueuedBytes.Add(-n)
		}
	}
	c.queuedBytes.Add(-n)
	c.mu.Unlock()
	return false
}

func (c *pubsubClient) closeSlowClient() {
	mlog.Log.Warnf("pubsub: disconnecting a client that is not reading")
	c.close()
}

// PubSub serves Solana subscriptions from published bank views.
type PubSub struct {
	server      *RpcServer
	events      chan viewEvent
	blockEvents chan blockEvent
	readBlock   func(context.Context, *bankview.View) *replay.BlockReplay
	upgrader    websocket.Upgrader

	pingInterval, readTimeout time.Duration

	workers          sync.WaitGroup
	stopped          bool
	clients          int
	totalQueuedBytes atomic.Int64

	mu                 sync.Mutex
	slotSession        *replay.TransactionResultSession
	slotListeners      int
	slotSubs           int
	rootSubs           int
	blockSubs          int
	accountSubs        int
	programSubs        int
	sigSubs            int
	logSubs            int
	accountBaselineSem chan struct{}
	receiptListeners   int
	receiptInterest    sync.Map // signature to subscriber count; writes under mu, reads on the receiver
	nextID             atomic.Uint64
	droppedThrough     atomic.Uint64
	droppedSlots       atomic.Uint64
	subs               map[uint64]*subscription
	perCli             map[*pubsubClient]int
	ordered            []*subscription
	orderedSlots       []*subscription
}

// NewPubSub attaches subscriptions to rpcServer's bank views.
func NewPubSub(rpcServer *RpcServer) *PubSub {
	ps := &PubSub{
		server:   rpcServer,
		events:   make(chan viewEvent, pubsubEventBuffer),
		upgrader: websocket.Upgrader{HandshakeTimeout: pubsubWriteDeadline},

		pingInterval: pubsubPingInterval,
		readTimeout:  pubsubReadTimeout,

		subs:               map[uint64]*subscription{},
		perCli:             map[*pubsubClient]int{},
		accountBaselineSem: make(chan struct{}, maxAccountBaselineConcurrent),
	}
	rpcServer.bankViews.SetSelectionListener(func(level bankview.Level, previous, v *bankview.View) {
		ev := viewEvent{level: level, reset: v == nil, through: ps.nextID.Load()}
		if ev.through == 0 {
			return
		}
		if previous != nil {
			ev.previous = previous.Slot
			// Discard even queued observations of an abandoned suffix. The
			// finalized bank can survive a processed-only rewind.
			if ev.reset && level == bankview.Processed {
				markGap(&ps.droppedSlots, ev.through)
			}
		}
		if v != nil {
			ev.bank = weak.Make(v)
			ev.slot, ev.parent = v.Slot, v.ParentSlot
			if level == bankview.Finalized && v.Replayable {
				ev.finalizedAt = time.Now().UnixMilli()
			}
		}
		// Capture the root now. Queued notifications must not pin the bank
		// or report a root that advanced after the slot was published.
		if !ev.reset && level == bankview.Processed {
			if root, _, err := rpcServer.bankViews.Current(bankview.Finalized); err == nil {
				ev.root = root.Slot
			}
		}
		ps.offer(ev, &ps.droppedThrough)
	})
	return ps
}

// EnableSlotUpdates requires native reception and verifying result capture.
// Configure it before Serve, as for block subscriptions.
func (ps *PubSub) EnableSlotUpdates(s *replay.TransactionResultSession) {
	ps.slotSession = s
}

func (ps *PubSub) publishSlotUpdate(u replay.SlotUpdate) {
	ps.offer(viewEvent{update: &u, through: ps.nextID.Load()}, &ps.droppedSlots)
}

// Early receipts are optional. Never let them fill the bank queue, pin
// transactions or delay a block behind a slow subscriber.
func (ps *PubSub) publishReceipts(slot uint64, txs []*solana.Transaction) {
	if len(ps.events) >= maxReceiptBacklog {
		return
	}
	ev := viewEvent{slot: slot, through: ps.nextID.Load()}
	for _, tx := range txs {
		if tx == nil || len(tx.Signatures) == 0 {
			continue
		}
		sig := tx.Signatures[0]
		if _, wanted := ps.receiptInterest.Load(sig); !wanted {
			continue
		}
		if ev.receipts == nil {
			ev.receipts = make(map[solana.Signature]struct{})
		}
		ev.receipts[sig] = struct{}{}
		if len(ev.receipts) == maxSubscriptionsPer {
			break
		}
	}
	if ev.receipts != nil {
		select {
		case ps.events <- ev:
		default:
		}
	}
}

func (ps *PubSub) offer(ev viewEvent, dropped *atomic.Uint64) {
	select {
	case ps.events <- ev:
	default:
		markGap(dropped, ev.through)
		// The dispatcher may have drained the last event before the gap
		// became visible. Wake it without delivering a synthetic slot.
		select {
		case ps.events <- viewEvent{}:
		default:
		}
	}
}

// Reception and replay can report gaps concurrently.
func markGap(cutoff *atomic.Uint64, through uint64) {
	for old := cutoff.Load(); old < through; old = cutoff.Load() {
		if cutoff.CompareAndSwap(old, through) {
			return
		}
	}
}

// Serve runs once. It joins the dispatcher and every upgraded connection
// before returning, including when the listener fails before cancellation.
func (ps *PubSub) Serve(ctx context.Context, listener net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	srv := newRPCHTTPServer(ps)
	srv.BaseContext = func(net.Listener) context.Context { return ctx }
	if ps.readBlock != nil {
		ps.blockEvents = make(chan blockEvent, 16)
		ps.workers.Go(func() { ps.dispatchBlocks(ctx) })
	}
	ps.workers.Go(func() { ps.dispatch(ctx) })
	ps.workers.Go(func() {
		<-ctx.Done()
		_ = srv.Close()
	})
	err := srv.Serve(listener)
	cancel()
	ps.server.bankViews.SetSelectionListener(nil)
	ps.mu.Lock()
	ps.stopped = true
	ps.mu.Unlock()
	ps.workers.Wait()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

func (ps *PubSub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	limitBodyTime(w, r)
	if strings.HasPrefix(r.URL.Path, pinnedPathPrefix) {
		http.Error(w, "a pinned endpoint takes HTTP POST requests only", http.StatusBadRequest)
		return
	}
	// HTTP Close does not own hijacked sockets. Register before upgrading
	// and serialize admission with the shutdown wait.
	ps.mu.Lock()
	if ps.stopped {
		ps.mu.Unlock()
		http.Error(w, "subscriptions stopped", http.StatusServiceUnavailable)
		return
	}
	if ps.clients >= maxPubSubClients {
		ps.mu.Unlock()
		http.Error(w, "too many subscription clients", http.StatusServiceUnavailable)
		return
	}
	ps.clients++
	ps.workers.Add(1)
	ps.mu.Unlock()
	defer func() {
		ps.mu.Lock()
		ps.clients--
		ps.mu.Unlock()
		ps.workers.Done()
	}()
	conn, err := ps.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	c := &pubsubClient{
		ctx:              r.Context(),
		conn:             conn,
		out:              make(chan [][]byte, pubsubClientBuffer),
		totalQueuedBytes: &ps.totalQueuedBytes,
		done:             make(chan struct{}),
	}
	stop := context.AfterFunc(c.ctx, c.close)
	defer stop()
	ps.workers.Go(func() { ps.writeLoop(c) })
	ps.readLoop(c)
}

func (ps *PubSub) writeLoop(c *pubsubClient) {
	defer c.drainTotalQueued()
	ping := time.NewTicker(ps.pingInterval)
	defer ping.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-ping.C:
			if err := c.conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(pubsubWriteDeadline)); err != nil {
				c.close()
				return
			}
		case frames := <-c.out:
			var batchBytes int64
			for _, msg := range frames {
				batchBytes += int64(cap(msg))
			}
			var writtenBytes int64
			for _, msg := range frames {
				_ = c.conn.SetWriteDeadline(time.Now().Add(pubsubWriteDeadline))
				err := c.conn.WriteMessage(websocket.TextMessage, msg)
				n := int64(cap(msg))
				c.queuedBytes.Add(-n)
				if c.totalQueuedBytes != nil {
					c.totalQueuedBytes.Add(-n)
				}
				writtenBytes += n
				if err != nil {
					if rem := batchBytes - writtenBytes; rem > 0 {
						c.queuedBytes.Add(-rem)
						if c.totalQueuedBytes != nil {
							c.totalQueuedBytes.Add(-rem)
						}
					}
					c.close()
					return
				}
			}
		}
	}
}

type pubsubRequest struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

func (ps *PubSub) readLoop(c *pubsubClient) {
	defer func() {
		c.close()
		ps.mu.Lock()
		for id, sub := range ps.subs {
			if sub.client == c {
				ps.removeLocked(id, sub)
			}
		}
		delete(ps.perCli, c)
		ps.mu.Unlock()
	}()
	c.conn.SetReadLimit(64 << 10)
	alive := func(string) error { return c.conn.SetReadDeadline(time.Now().Add(ps.readTimeout)) }
	c.conn.SetPongHandler(alive)
	_ = alive("")
	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		_ = alive("")
		trimmed := bytes.TrimSpace(data)
		if len(trimmed) == 0 {
			c.send(rpcErrorFrame(nil, -32600, "Invalid request"))
			continue
		}
		var req pubsubRequest
		if err := json.Unmarshal(trimmed, &req); err != nil {
			var typeErr *json.UnmarshalTypeError
			if errors.As(err, &typeErr) {
				c.send(rpcErrorFrame(nil, -32600, "Invalid request"))
			} else {
				c.send(rpcErrorFrame(nil, -32700, "Parse error"))
			}
			continue
		}
		if trimmed[0] != '{' || req.Method == "" {
			c.send(rpcErrorFrame(nil, -32600, "Invalid request"))
			continue
		}
		if !validRPCID(req.ID) {
			c.send(rpcErrorFrame(nil, -32600, "Invalid request ID"))
			continue
		}
		rerr := ps.handle(c, &req)
		if rerr != nil {
			if e, ok := rerr.(*InvalidParamsError); ok {
				c.send(rpcErrorFrame(req.ID, -32602, e.Message))
			} else if errors.Is(rerr, errQueryResponseUnavailable) || errors.Is(rerr, context.Canceled) || errors.Is(rerr, context.DeadlineExceeded) {
				c.send(rpcErrorFrame(req.ID, -32005, rerr.Error()))
			} else {
				c.send(rpcErrorFrame(req.ID, -32601, rerr.Error()))
			}
			continue
		}
	}
}

func replyFrame(id json.RawMessage, result any) []byte {
	frame, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "result": result, "id": id})
	return frame
}

func rpcErrorFrame(id json.RawMessage, code int, msg string) []byte {
	frame, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "error": map[string]any{"code": code, "message": msg}, "id": id})
	return frame
}

func (ps *PubSub) handle(c *pubsubClient, req *pubsubRequest) error {
	if (req.Method == "slotsUpdatesSubscribe" || req.Method == "slotsUpdatesUnsubscribe") && ps.slotSession == nil {
		return fmt.Errorf("method '%s' not found", boundedErrorText(req.Method, 64))
	}
	if (req.Method == "blockSubscribe" || req.Method == "blockUnsubscribe") && ps.readBlock == nil {
		return fmt.Errorf("method '%s' not found", boundedErrorText(req.Method, 64))
	}
	if req.Method == "blockSubscribe" {
		return ps.subscribeBlock(c, req)
	}
	if req.Method == "programSubscribe" {
		opts, err := parseProgramRequest(jsonrpc.RawParams(req.Params), req.Method)
		if err != nil {
			return err
		}
		level := accountReadConfig(opts.conf).level
		store, ok := ps.server.bankViews.Accounts().(bankview.StoreAccounts)
		if !ok || store.WorkingSet == nil || level == bankview.Durable {
			return &InvalidParamsError{Message: "programSubscribe requires a live bank with retained writes"}
		}
		return ps.subscribe(c, req.ID, &subscription{kind: "program", level: level, key: opts.key, conf: opts.conf, filters: opts.filters})
	}
	params, err := decodeParams(jsonrpc.RawParams(req.Params))
	if err != nil {
		return err
	}
	if len(params) != 0 && (req.Method == "slotsUpdatesSubscribe" || req.Method == "slotSubscribe" || req.Method == "rootSubscribe") {
		return &InvalidParamsError{Message: req.Method + " takes no parameters"}
	}
	switch req.Method {
	case "slotsUpdatesSubscribe":
		return ps.subscribe(c, req.ID, &subscription{kind: "slotsUpdates", level: bankview.Finalized})
	case "slotSubscribe":
		return ps.subscribe(c, req.ID, &subscription{kind: "slot", level: bankview.Processed})
	case "rootSubscribe":
		return ps.subscribe(c, req.ID, &subscription{kind: "root", level: bankview.Finalized})
	case "logsSubscribe":
		if ps.server.bankViews.Logs == nil {
			return &InvalidParamsError{Message: "logsSubscribe requires rpc.log_subscriptions"}
		}
		if len(params) < 1 || len(params) > 2 {
			return &InvalidParamsError{Message: "logsSubscribe requires a filter and optional config"}
		}
		conf, _, err := parseCommitmentConfig(params, 1)
		if err != nil {
			return err
		}
		if conf.level != bankview.Processed && conf.level != bankview.Finalized {
			return &InvalidParamsError{Message: "invalid log commitment"}
		}
		if conf.minContextSlot != 0 {
			return &InvalidParamsError{Message: "logsSubscribe does not support minContextSlot"}
		}
		sub := &subscription{kind: "logs", level: conf.level}
		if params[0] == "all" || params[0] == "allWithVotes" {
			sub.allLogs = true
			sub.includeVotes = params[0] == "allWithVotes"
		} else {
			filter, _ := params[0].(map[string]any)
			keys, _ := filter["mentions"].([]any)
			key, ok := firstString(keys)
			if len(filter) != 1 || len(keys) != 1 || !ok || len(key) > 44 {
				return &InvalidParamsError{Message: "expected all or mentions with one address"}
			}
			if sub.key, err = solana.PublicKeyFromBase58(key); err != nil {
				return &InvalidParamsError{Message: "invalid mentions address"}
			}
		}
		return ps.subscribe(c, req.ID, sub)
	case "accountSubscribe":
		s, ok := firstString(params)
		if !ok || len(params) > 2 || len(s) > 44 {
			return &InvalidParamsError{Message: "accountSubscribe requires a key and optional config"}
		}
		pk, err := solana.PublicKeyFromBase58(s)
		if err != nil {
			return &InvalidParamsError{Message: "Invalid param: Invalid"}
		}
		conf, err := parseGetAccountInfoConfMap(params)
		if err != nil {
			return &InvalidParamsError{Message: err.Error()}
		}
		if conf.AtSlot != nil {
			return &InvalidParamsError{Message: "accountSubscribe does not support a pinned slot"}
		}
		if accountReadConfig(conf).level == bankview.Durable {
			return &InvalidParamsError{Message: "accountSubscribe does not support durable commitment"}
		}
		ps.mu.Lock()
		clientFull := ps.perCli[c] >= maxSubscriptionsPer
		totalFull := len(ps.subs) >= maxGlobalPubSubSubs
		globalFull := ps.accountSubs >= maxGlobalAccountSubs
		ps.mu.Unlock()
		if clientFull {
			return &InvalidParamsError{Message: "too many subscriptions on this connection"}
		}
		if totalFull {
			return &InvalidParamsError{Message: "subscription limit reached"}
		}
		if globalFull {
			return &InvalidParamsError{Message: "account subscription limit reached"}
		}
		if ps.accountBaselineSem != nil {
			if err := acquireReadPermit(c.ctx, ps.accountBaselineSem, queryResponseWait, errQueryResponseUnavailable); err != nil {
				return err
			}
			defer func() { <-ps.accountBaselineSem }()
		}
		sub := &subscription{kind: "account", level: accountReadConfig(conf).level, key: pk, conf: conf}
		ps.checkAccount(c.ctx, sub, nil) // baseline before admitting notifications
		return ps.subscribe(c, req.ID, sub)
	case "signatureSubscribe":
		s, ok := firstString(params)
		if !ok || len(params) > 2 || len(s) > 88 {
			return &InvalidParamsError{Message: "signatureSubscribe requires a signature and optional config"}
		}
		sig, err := solana.SignatureFromBase58(s)
		if err != nil {
			return &InvalidParamsError{Message: "Invalid param: Invalid"}
		}
		commitment, opts, err := parseCommitmentConfig(params, 1)
		if err != nil {
			return err
		}
		if commitment.minContextSlot != 0 {
			return &InvalidParamsError{Message: "signatureSubscribe does not support minContextSlot"}
		}
		early, ok := opts["enableReceivedNotification"].(bool)
		if !ok && opts["enableReceivedNotification"] != nil {
			return &InvalidParamsError{Message: "enableReceivedNotification must be a boolean"}
		}
		// Wallet history can fill an old hit, but it cannot observe a future
		// signature unrelated to any watched address.
		if !ps.canReadSignatureCache(commitment.level) {
			return &InvalidParamsError{Message: "signature status unavailable for this commitment"}
		}
		return ps.subscribe(c, req.ID, &subscription{kind: "signature", level: commitment.level, sig: sig, wantReceipt: early && ps.slotSession != nil})
	case "slotUnsubscribe", "slotsUpdatesUnsubscribe", "rootUnsubscribe", "accountUnsubscribe", "programUnsubscribe", "signatureUnsubscribe", "logsUnsubscribe", "blockUnsubscribe":
		if len(params) != 1 {
			return &InvalidParamsError{Message: "expected one subscription id"}
		}
		id, err := rpcUint64(params[0], "subscription id")
		if err != nil {
			return err
		}
		c.send(replyFrame(req.ID, ps.unsubscribe(c, id, strings.TrimSuffix(req.Method, "Unsubscribe"))))
		return nil
	}
	return fmt.Errorf("method '%s' not found", boundedErrorText(req.Method, 64))
}

func (ps *PubSub) subscribe(c *pubsubClient, requestID json.RawMessage, sub *subscription) error {
	ps.mu.Lock()
	if ps.perCli[c] >= maxSubscriptionsPer {
		ps.mu.Unlock()
		return &InvalidParamsError{Message: "too many subscriptions on this connection"}
	}
	if len(ps.subs) >= maxGlobalPubSubSubs {
		ps.mu.Unlock()
		return &InvalidParamsError{Message: "subscription limit reached"}
	}
	if sub.block != nil && ps.blockSubs >= 8 {
		ps.mu.Unlock()
		return &InvalidParamsError{Message: "block subscription limit reached"}
	}
	if sub.kind == "account" && ps.accountSubs >= maxGlobalAccountSubs {
		ps.mu.Unlock()
		return &InvalidParamsError{Message: "account subscription limit reached"}
	}
	if sub.kind == "program" && ps.programSubs >= maxGlobalProgramSubs {
		ps.mu.Unlock()
		return &InvalidParamsError{Message: "program subscription limit reached"}
	}
	if sub.kind == "signature" && ps.sigSubs >= maxGlobalSignatureSubs {
		ps.mu.Unlock()
		return &InvalidParamsError{Message: "signature subscription limit reached"}
	}
	if sub.kind == "logs" && ps.logSubs >= maxGlobalLogSubs {
		ps.mu.Unlock()
		return &InvalidParamsError{Message: "logs subscription limit reached"}
	}
	if sub.kind == "slot" && ps.slotSubs >= maxGlobalSlotSubs {
		ps.mu.Unlock()
		return &InvalidParamsError{Message: "slot subscription limit reached"}
	}
	if sub.kind == "slotsUpdates" && ps.slotListeners >= maxGlobalSlotsUpdatesSubs {
		ps.mu.Unlock()
		return &InvalidParamsError{Message: "slotsUpdates subscription limit reached"}
	}
	if sub.kind == "root" && ps.rootSubs >= maxGlobalRootSubs {
		ps.mu.Unlock()
		return &InvalidParamsError{Message: "root subscription limit reached"}
	}
	sub.id, sub.client = ps.nextID.Add(1), c
	switch sub.kind {
	case "account":
		ps.accountSubs++
	case "program":
		ps.programSubs++
	case "signature":
		ps.sigSubs++
	case "logs":
		ps.logSubs++
	case "slot":
		ps.slotSubs++
	case "root":
		ps.rootSubs++
	case "block":
		ps.blockSubs++
	}
	if sub.wantReceipt {
		ps.changeReceiptInterestLocked(sub.sig, 1)
	}
	if sub.kind == "slotsUpdates" {
		ps.orderedSlots = nil
		ps.slotListeners++
		if ps.slotListeners == 1 {
			ps.slotSession.SetSlotUpdateSink(ps.publishSlotUpdate)
		}
	}
	// Queue the ID before the dispatcher can send the first notification.
	ps.subs[sub.id] = sub
	ps.ordered = nil
	ps.perCli[c]++
	if !c.tryEnqueue([][]byte{replyFrame(requestID, sub.id)}) {
		ps.removeLocked(sub.id, sub)
		ps.mu.Unlock()
		c.closeSlowClient()
		return nil
	}
	ps.mu.Unlock()
	if sub.kind == "signature" {
		ps.checkSignature(c.ctx, sub)
	}
	return nil
}

func (ps *PubSub) unsubscribe(c *pubsubClient, id uint64, kind string) bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	sub, ok := ps.subs[id]
	if !ok || sub.client != c || sub.kind != kind {
		return false
	}
	ps.removeLocked(id, sub)
	return true
}

func (ps *PubSub) changeReceiptInterestLocked(sig solana.Signature, delta int) {
	value, _ := ps.receiptInterest.Load(sig)
	n, _ := value.(int)
	if n+delta == 0 {
		ps.receiptInterest.Delete(sig)
	} else {
		ps.receiptInterest.Store(sig, n+delta)
	}
	ps.receiptListeners += delta
	if ps.receiptListeners == 0 {
		ps.slotSession.SetReceiptSink(nil)
	} else if ps.receiptListeners == 1 && delta > 0 {
		ps.slotSession.SetReceiptSink(ps.publishReceipts)
	}
}

func (ps *PubSub) removeLocked(id uint64, sub *subscription) {
	if sub.wantReceipt {
		ps.changeReceiptInterestLocked(sub.sig, -1)
	}
	delete(ps.subs, id)
	ps.ordered = nil
	ps.perCli[sub.client]--
	switch sub.kind {
	case "account":
		ps.accountSubs--
	case "program":
		ps.programSubs--
	case "signature":
		ps.sigSubs--
	case "logs":
		ps.logSubs--
	case "slot":
		ps.slotSubs--
	case "root":
		ps.rootSubs--
	case "block":
		ps.blockSubs--
	}
	if sub.kind == "slotsUpdates" {
		ps.orderedSlots = nil
		ps.slotListeners--
		if ps.slotListeners == 0 {
			ps.slotSession.SetSlotUpdateSink(nil)
		}
	}
}

func premarshaledFrame(method string, resultJSON []byte, subID uint64) []byte {
	frame := make([]byte, 0, len(method)+len(resultJSON)+96)
	frame = append(frame, `{"jsonrpc":"2.0","method":"`...)
	frame = append(frame, method...)
	frame = append(frame, `","params":{"result":`...)
	frame = append(frame, resultJSON...)
	frame = append(frame, `,"subscription":`...)
	frame = strconv.AppendUint(frame, subID, 10)
	frame = append(frame, '}', '}')
	return frame
}

func notificationFrame(sub *subscription, method string, result any) []byte {
	var msg struct {
		JSONRPC string `json:"jsonrpc"`
		Method  string `json:"method"`
		Params  struct {
			Result       any    `json:"result"`
			Subscription uint64 `json:"subscription"`
		} `json:"params"`
	}
	msg.JSONRPC, msg.Method = "2.0", method
	msg.Params.Result, msg.Params.Subscription = result, sub.id
	frame, _ := json.Marshal(msg)
	return frame
}

func (ps *PubSub) notify(sub *subscription, method string, result any) {
	ps.notifyBatch(sub, [][]byte{notificationFrame(sub, method, result)})
}

func (ps *PubSub) notifyBatch(sub *subscription, frames [][]byte) bool {
	return ps.enqueueActive(sub, frames, false)
}

func (ps *PubSub) enqueueActive(sub *subscription, frames [][]byte, receipt bool) bool {
	// Dispatch uses a snapshot. Do not send after a successful unsubscribe,
	// including when a one-shot result races its initial status check.
	ps.mu.Lock()
	if ps.subs[sub.id] != sub || (receipt && !sub.wantReceipt) {
		ps.mu.Unlock()
		return false
	}
	// A gap can open while a notification is being built.
	if sub.id <= ps.droppedThrough.Load() || (sub.kind == "slotsUpdates" && sub.id <= ps.droppedSlots.Load()) {
		ps.mu.Unlock()
		sub.client.close()
		return false
	}
	if receipt {
		sub.wantReceipt = false
		ps.changeReceiptInterestLocked(sub.sig, -1)
		// Leave room for terminal notifications. A skipped receipt must
		// never disconnect an otherwise healthy subscriber.
		if len(sub.client.out)*2 >= cap(sub.client.out) || sub.client.queuedBytes.Load() >= pubsubClientBytes/2 {
			ps.mu.Unlock()
			return false
		}
	} else if sub.kind == "signature" {
		ps.removeLocked(sub.id, sub)
	}
	ok := sub.client.tryEnqueue(frames)
	ps.mu.Unlock()
	if !ok && !receipt {
		sub.client.closeSlowClient()
	}
	return ok
}

func (ps *PubSub) dispatch(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-ps.events:
			ps.handleEvent(ctx, ev)
		}
	}
}

// The dispatcher reads after unlocking. Replace snapshots on membership
// changes; never reuse an array a previous dispatch may still be reading.
func (ps *PubSub) snapshotSubs(slotsOnly bool) []*subscription {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	cache, n := &ps.ordered, len(ps.subs)
	if slotsOnly {
		cache, n = &ps.orderedSlots, ps.slotListeners
	}
	if *cache != nil {
		return *cache
	}
	out := make([]*subscription, 0, n)
	for _, s := range ps.subs {
		if !slotsOnly || s.kind == "slotsUpdates" {
			out = append(out, s)
		}
	}
	// Notify in subscription order, so one event's notifications reach a
	// client in a stable order.
	slices.SortFunc(out, func(a, b *subscription) int { return cmp.Compare(a.id, b.id) })
	*cache = out
	return out
}

func (ps *PubSub) disconnect(sub *subscription) {
	ps.mu.Lock()
	active := ps.subs[sub.id] == sub
	ps.mu.Unlock()
	if active {
		sub.client.close()
	}
}

func (s *subscription) eachBank() bool {
	return s.kind == "account" || s.kind == "program" || s.kind == "logs" || s.kind == "slotsUpdates" || s.block != nil
}

func (ps *PubSub) handleEvent(ctx context.Context, ev viewEvent) {
	// A bank gap affects all subscriptions, even if a slot event wakes us.
	subs := ps.snapshotSubs(ev.update != nil && ps.droppedThrough.Load() == 0)
	// A certificate can finalize several banks at once. Walk the selected
	// parents off the replay thread; skipped slots have no account writes.
	if (ev.level == bankview.Notarized || ev.level == bankview.Finalized) && ev.parent > ev.previous && slices.ContainsFunc(subs, func(s *subscription) bool {
		return s.id <= ev.through && s.level == ev.level && s.eachBank() && (s.kind != "slotsUpdates" || ev.finalizedAt != 0)
	}) {
		var earlier []viewEvent
		err := ps.readEvent(ctx, ev.level, &ev, func(r *bankview.Read) error {
			earlier = earlier[:0]
			// A first promotion starts at the snapshot parent. A missing
			// bank above that parent is a gap, even on the first update.
			for slot := ev.parent; slot > max(ev.previous, r.StartParent); {
				v, _, ok := r.ViewAtSlot(slot)
				if !ok || v.ParentSlot >= slot || slot < r.DurableSlot() {
					return bankview.ErrInconsistent
				}
				earlier = append(earlier, viewEvent{slot: slot, parent: v.ParentSlot, level: ev.level, bank: weak.Make(v), through: ev.through, intermediate: true, finalizedAt: ev.finalizedAt})
				slot = v.ParentSlot
			}
			return nil
		})
		if err != nil {
			ps.dispatchBank(ctx, viewEvent{level: ev.level, through: ev.through, reset: true}, subs)
		} else {
			for i := len(earlier) - 1; i >= 0; i-- {
				ps.dispatchBank(ctx, earlier[i], subs)
			}
		}
	}
	ps.dispatchBank(ctx, ev, subs)
}

func (ps *PubSub) dispatchBank(ctx context.Context, ev viewEvent, subs []*subscription) {
	dropped := ps.droppedThrough.Load()
	droppedSlots := ps.droppedSlots.Load()
	var checkedFinal, validFinal bool
	var recovering bool
	if ev.update != nil || ev.receipts != nil {
		recovering, _ = ps.server.recoveryState()
	}
	type checkedAccount struct {
		acct   *accounts.Account
		digest [32]byte
		slot   uint64
		err    error
	}
	type programBatch struct {
		changes []*accounts.Account
		err     error
	}
	var acctModified map[[32]byte]struct{}
	var acctModifiedKnown, acctModifiedResolved bool
	var acctModifiedErr error
	var acctParentView *bankview.View
	var acctFanout map[solana.PublicKey]int
	var acctChecked map[solana.PublicKey]checkedAccount
	var clientUnindexed map[*pubsubClient]uint64
	var eventUnindexed uint64
	var writes map[solana.PublicKey][]solana.PublicKey
	var writeErr error
	var progFanout map[solana.PublicKey]int
	var progBatches map[solana.PublicKey]programBatch
	var logs []bankview.TransactionLog
	var logsRead, logsOK bool
	var allLogSubs []*subscription
	var mentionLogSubs map[solana.PublicKey][]*subscription
	var sigSubsByLevel map[bankview.Level][]*subscription
	var blockIDs []uint64
	var receiptJSON, updateJSON, optConfJSON, rootUpdateJSON, slotJSON, rootJSON []byte
	for idx, sub := range subs {
		if sub.id <= dropped || (sub.kind == "slotsUpdates" && sub.id <= droppedSlots) {
			ps.disconnect(sub) // signal the gap without blocking replay
			continue
		}
		if sub.id > max(ev.through, droppedSlots) {
			break // snapshotSubs is ordered by subscription ID
		}
		if sub.id > ev.through {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		select {
		case <-sub.client.done:
			continue
		default:
		}
		if ev.receipts != nil {
			if sub.kind != "signature" || recovering {
				continue
			}
			if _, found := ev.receipts[sub.sig]; found {
				if receiptJSON == nil {
					receiptJSON, _ = json.Marshal(map[string]any{
						"context": map[string]uint64{"slot": ev.slot},
						"value":   "receivedSignature",
					})
				}
				ps.enqueueActive(sub, [][]byte{premarshaledFrame("signatureNotification", receiptJSON, sub.id)}, true)
			}
			continue
		}
		if ev.update != nil {
			if sub.kind == "slotsUpdates" {
				if recovering {
					ps.disconnect(sub)
				} else {
					if updateJSON == nil {
						updateJSON, _ = json.Marshal(ev.update)
					}
					ps.notifyBatch(sub, [][]byte{premarshaledFrame("slotsUpdatesNotification", updateJSON, sub.id)})
				}
			}
			continue
		}
		if ev.reset {
			if sub.level == ev.level && sub.eachBank() {
				ps.disconnect(sub)
			}
			continue
		}
		if ev.intermediate && !sub.eachBank() {
			continue
		}
		switch sub.kind {
		case "slotsUpdates":
			if ev.finalizedAt == 0 {
				continue
			}
			if !checkedFinal {
				checkedFinal = true
				validFinal = ps.readEvent(ctx, bankview.Finalized, &ev, func(r *bankview.Read) error {
					if !r.View.Replayable {
						return bankview.ErrInconsistent
					}
					return nil
				}) == nil
			}
			if !validFinal {
				ps.disconnect(sub)
				continue
			}
			// Alpenglow confirms and roots the selected bank together.
			if optConfJSON == nil {
				u := replay.SlotUpdate{Slot: ev.slot, Timestamp: ev.finalizedAt, Type: "optimisticConfirmation"}
				optConfJSON, _ = json.Marshal(u)
				u.Type = "root"
				rootUpdateJSON, _ = json.Marshal(u)
			}
			ps.notifyBatch(sub, [][]byte{
				premarshaledFrame("slotsUpdatesNotification", optConfJSON, sub.id),
				premarshaledFrame("slotsUpdatesNotification", rootUpdateJSON, sub.id),
			})
		case "block":
			if sub.level == ev.level {
				blockIDs = append(blockIDs, sub.id)
			}
		case "slot":
			if ev.level == bankview.Processed {
				if slotJSON == nil {
					slotJSON, _ = json.Marshal(map[string]uint64{"parent": ev.parent, "root": ev.root, "slot": ev.slot})
				}
				ps.notifyBatch(sub, [][]byte{premarshaledFrame("slotNotification", slotJSON, sub.id)})
			}
		case "root":
			if ev.level == bankview.Finalized {
				if rootJSON == nil {
					rootJSON = strconv.AppendUint(nil, ev.slot, 10)
				}
				ps.notifyBatch(sub, [][]byte{premarshaledFrame("rootNotification", rootJSON, sub.id)})
			}
		case "logs":
			if sub.level != ev.level {
				continue
			}
			if !logsRead {
				err := ps.readEvent(ctx, ev.level, &ev, func(r *bankview.Read) error {
					logs, logsOK = r.View.TransactionLogs()
					return nil
				})
				logsRead, logsOK = true, err == nil && logsOK
			}
			if !logsOK {
				ps.disconnect(sub)
				continue
			}
			if sub.allLogs {
				allLogSubs = append(allLogSubs, sub)
			} else {
				if mentionLogSubs == nil {
					mentionLogSubs = make(map[solana.PublicKey][]*subscription)
				}
				mentionLogSubs[sub.key] = append(mentionLogSubs[sub.key], sub)
			}
		case "account":
			if sub.level != ev.level || ev.slot < sub.conf.MinContextSlot {
				continue
			}
			if !acctModifiedResolved {
				acctModifiedResolved = true
				wanted := make(map[[32]byte]struct{})
				acctFanout = make(map[solana.PublicKey]int)
				for _, candidate := range subs[idx:] {
					if candidate.id > ev.through {
						break
					}
					if candidate.id <= dropped || candidate.kind != "account" || candidate.level != ev.level || ev.slot < candidate.conf.MinContextSlot {
						continue
					}
					select {
					case <-candidate.client.done:
						continue
					default:
					}
					wanted[[32]byte(candidate.key)] = struct{}{}
					acctFanout[candidate.key]++
				}
				acctModifiedErr = ps.readEvent(ctx, ev.level, &ev, func(r *bankview.Read) error {
					acctModified, acctModifiedKnown = r.ModifiedAccountKeys(wanted)
					if ev.parent != 0 {
						acctParentView, _, _ = r.ViewAtSlot(ev.parent)
					}
					return nil
				})
			}
			remFanout := acctFanout[sub.key] - 1
			acctFanout[sub.key] = remFanout
			if acctModifiedErr != nil {
				ps.disconnect(sub)
				continue
			}
			_, isModified := acctModified[[32]byte(sub.key)]
			isModified = acctModifiedKnown && isModified
			needCheck := !acctModifiedKnown || !sub.baselined || isModified
			if !needCheck && !sub.synced {
				baseBank := sub.baselineBank.Value()
				if ev.parent == sub.baselineSlot && baseBank != nil && acctParentView == baseBank {
					sub.synced = true
				} else {
					needCheck = true
				}
			}
			if !needCheck {
				if remFanout == 0 {
					delete(acctChecked, sub.key)
				}
				continue
			}
			var res checkedAccount
			var cached bool
			if acctChecked != nil {
				res, cached = acctChecked[sub.key]
				if cached && remFanout == 0 {
					delete(acctChecked, sub.key)
				}
			}
			if !cached {
				var acct *accounts.Account
				var slot uint64
				unindexed := !isModified
				var readErr error
				if unindexed {
					if clientUnindexed == nil {
						clientUnindexed = make(map[*pubsubClient]uint64)
					}
					cliUsed := clientUnindexed[sub.client]
					if cliUsed >= maxPubSubClientUnindexedBytes || eventUnindexed >= maxPubSubEventUnindexedBytes {
						ps.disconnect(sub)
						continue
					}
					limit := min(maxPubSubClientUnindexedBytes-cliUsed, maxPubSubEventUnindexedBytes-eventUnindexed)
					readErr = ps.readEvent(ctx, ev.level, &ev, func(r *bankview.Read) error {
						list, err := r.AccountsWithDataLimit(ctx, []solana.PublicKey{sub.key}, limit)
						if err != nil {
							return err
						}
						acct = list[0]
						slot = r.View.Slot
						return nil
					})
					if errors.Is(readErr, accountsdb.ErrAccountDataLimit) {
						// Never cache per-client budget rejections across clients.
						ps.disconnect(sub)
						continue
					}
					if readErr == nil && acct != nil {
						n := uint64(len(acct.Data))
						clientUnindexed[sub.client] = cliUsed + n
						eventUnindexed += n
					}
				} else {
					readErr = ps.readEvent(ctx, ev.level, &ev, func(r *bankview.Read) error {
						var err error
						acct, err = r.Account(sub.key)
						if err != nil {
							return err
						}
						slot = r.View.Slot
						return nil
					})
				}
				var digest [32]byte
				if readErr == nil && acct != nil {
					digest = [32]byte(util.CalculateAcctHash(*acct))
				}
				res = checkedAccount{acct: acct, digest: digest, slot: slot, err: readErr}
				// Only cache while another subscriber in this event still needs sub.key,
				// preventing single-subscriber payloads from piling up in RAM.
				if remFanout > 0 {
					if acctChecked == nil {
						acctChecked = make(map[solana.PublicKey]checkedAccount)
					}
					acctChecked[sub.key] = res
				}
			}
			if res.err != nil {
				ps.disconnect(sub)
				continue
			}
			sub.baselined = true
			sub.synced = true
			if res.digest == sub.last {
				continue
			}
			val, err := notificationValue(res.acct, sub.conf)
			if err != nil {
				ps.disconnect(sub)
				continue
			}
			sub.last = res.digest
			ps.notify(sub, "accountNotification", GetAccountInfoResp{Context: accountContext(res.slot), Value: val})
		case "program":
			if sub.level != ev.level || ev.slot < sub.conf.MinContextSlot {
				continue
			}
			if writes == nil && writeErr == nil {
				writes, writeErr = ps.programWrites(ctx, &ev, subs)
				progFanout = make(map[solana.PublicKey]int)
				for _, candidate := range subs[idx:] {
					if candidate.id > ev.through {
						break
					}
					if candidate.id <= dropped || candidate.kind != "program" || candidate.level != ev.level || ev.slot < candidate.conf.MinContextSlot {
						continue
					}
					select {
					case <-candidate.client.done:
						continue
					default:
					}
					progFanout[candidate.key]++
				}
			}
			remProg := progFanout[sub.key] - 1
			progFanout[sub.key] = remProg
			if writeErr != nil {
				ps.disconnect(sub)
				continue
			}
			keys := writes[sub.key]
			if len(keys) == 0 {
				if remProg == 0 {
					delete(progBatches, sub.key)
				}
				continue
			}
			var batch programBatch
			var cached bool
			if progBatches != nil {
				batch, cached = progBatches[sub.key]
				if cached && remProg == 0 {
					delete(progBatches, sub.key)
				}
			}
			if !cached {
				var changes []*accounts.Account
				err := ps.readEvent(ctx, ev.level, &ev, func(r *bankview.Read) error {
					var err error
					changes, err = indexedAccounts(ctx, r, keys)
					return err
				})
				batch = programBatch{changes: changes, err: err}
				if remProg > 0 {
					if progBatches == nil {
						progBatches = make(map[solana.PublicKey]programBatch)
					}
					progBatches[sub.key] = batch
				}
			}
			if batch.err != nil || ps.sendProgramChanges(ctx, sub, &ev, batch.changes) != nil {
				ps.disconnect(sub)
			}
		case "signature":
			if ev.level != bankview.Durable && ev.level >= sub.level { // a finalized block is also notarized and processed
				if sigSubsByLevel == nil {
					sigSubsByLevel = make(map[bankview.Level][]*subscription)
				}
				sigSubsByLevel[sub.level] = append(sigSubsByLevel[sub.level], sub)
			}
		}
	}
	if len(allLogSubs) > 0 || len(mentionLogSubs) > 0 {
		ps.dispatchLogs(ctx, ev.slot, logs, allLogSubs, mentionLogSubs)
	}
	for _, level := range []bankview.Level{bankview.Processed, bankview.Notarized, bankview.Finalized} {
		if list := sigSubsByLevel[level]; len(list) > 0 {
			ps.checkSignaturesBatch(ctx, level, list)
		}
	}
	if len(blockIDs) > 0 {
		_, generation := ps.server.recoveryState()
		select {
		case ps.blockEvents <- blockEvent{ev, blockIDs, generation}:
		default:
			for _, sub := range subs {
				if sub.block != nil && sub.id <= ev.through {
					ps.disconnect(sub)
				}
			}
		}
	}
}

func (ps *PubSub) dispatchLogs(ctx context.Context, slot uint64, logs []bankview.TransactionLog, allSubs []*subscription, mentionSubs map[solana.PublicKey][]*subscription) {
	var result struct {
		Context struct {
			Slot uint64 `json:"slot"`
		} `json:"context"`
		Value struct {
			Signature string          `json:"signature"`
			Err       json.RawMessage `json:"err"`
			Logs      []string        `json:"logs"`
		} `json:"value"`
	}
	result.Context.Slot = slot
	buffers := make(map[*subscription][][]byte, len(allSubs))
	bufBytes := make(map[*subscription]int, len(allSubs))
	totalBufBytes := 0
	dead := make(map[*subscription]bool)
	flushSub := func(sub *subscription) {
		frames := buffers[sub]
		if len(frames) == 0 {
			return
		}
		totalBufBytes -= bufBytes[sub]
		delete(buffers, sub)
		delete(bufBytes, sub)
		if !ps.notifyBatch(sub, frames) {
			dead[sub] = true
		}
	}
	flushAll := func() {
		for _, sub := range allSubs {
			flushSub(sub)
		}
		for sub := range buffers {
			flushSub(sub)
		}
	}
	emit := func(sub *subscription, body []byte) {
		if dead[sub] {
			return
		}
		select {
		case <-sub.client.done:
			dead[sub] = true
			totalBufBytes -= bufBytes[sub]
			delete(buffers, sub)
			delete(bufBytes, sub)
			return
		default:
		}
		frame := premarshaledFrame("logsNotification", body, sub.id)
		frames := append(buffers[sub], frame)
		n := cap(frame)
		buffers[sub] = frames
		bufBytes[sub] += n
		totalBufBytes += n
		if len(frames) >= 128 || bufBytes[sub] >= maxLogBatchBytes {
			flushSub(sub)
		}
		if totalBufBytes >= maxLogPendingBytes {
			flushAll()
		}
	}
	var seenKey map[solana.PublicKey]struct{}
	if len(mentionSubs) > 0 {
		seenKey = make(map[solana.PublicKey]struct{})
	}
	for i := range logs {
		if ctx.Err() != nil {
			return
		}
		tx := &logs[i]
		var body []byte
		marshal := func() []byte {
			if body == nil {
				result.Value.Signature, result.Value.Err, result.Value.Logs = tx.Signature.String(), tx.Err, tx.Messages
				body, _ = json.Marshal(&result)
			}
			return body
		}
		for _, sub := range allSubs {
			if !sub.includeVotes && tx.IsVote {
				continue
			}
			emit(sub, marshal())
		}
		if len(mentionSubs) > 0 {
			clear(seenKey)
			for _, k := range tx.Keys {
				if _, dup := seenKey[k]; dup {
					continue
				}
				matched := mentionSubs[k]
				if len(matched) == 0 {
					continue
				}
				seenKey[k] = struct{}{}
				b := marshal()
				for _, sub := range matched {
					emit(sub, b)
				}
			}
		}
	}
	flushAll()
}

// readEvent selects the actual published bank, not a newer view that happens
// to have the same slot. The queue itself retains no bank or account data.
func (ps *PubSub) readEvent(ctx context.Context, level bankview.Level, ev *viewEvent, fn func(*bankview.Read) error) error {
	return ps.server.readView(ctx, commitmentConfig{level: level}, func(r *bankview.Read) error {
		if ev == nil || r.View == ev.bank.Value() {
			return fn(r)
		}
		v, _, ok := r.ViewAtSlot(ev.slot)
		if !ok || v != ev.bank.Value() || ev.slot < r.DurableSlot() {
			return bankview.ErrInconsistent
		}
		at := *r
		at.View = v
		return fn(&at)
	})
}

func notificationValue(acct *accounts.Account, conf *GetAccountInfoConfig) (*GetAccountInfoRespValue, error) {
	val, err := accountInfoValue(acct, conf)
	if acct == nil {
		// A deletion is a notification with an empty, zero-lamport account.
		var data any
		data, err = encodeAcctDataWithConfig(nil, conf)
		val = accountValue(&accounts.Account{}, data)
	}
	if _, tooLarge := err.(*accountEncodingError); tooLarge {
		// Unlike an HTTP read, an active subscription cannot reply with an RPC error.
		const msg = "error: data too large for bs58 encoding"
		val = accountValue(acct, msg)
		if conf.EncodingType != nil && *conf.EncodingType == GetAccountEncodingBase58 {
			val.Data = []string{msg, "base58"}
		}
		err = nil
	}
	return val, err
}

func (ps *PubSub) checkAccount(ctx context.Context, sub *subscription, ev *viewEvent) {
	var result GetAccountInfoResp
	var digest [32]byte
	var slot uint64
	var bank *bankview.View
	var baselined bool
	err := ps.readEvent(ctx, sub.level, ev, func(r *bankview.Read) error {
		if r.View.Slot < sub.conf.MinContextSlot {
			return nil
		}
		acct, err := r.Account(sub.key)
		if err != nil {
			return err
		}
		slot = r.View.Slot
		bank = r.View
		baselined = true
		digest = [32]byte{}
		if acct != nil {
			digest = [32]byte(util.CalculateAcctHash(*acct))
		}
		if ev == nil || digest == sub.last {
			return nil
		}
		val, err := notificationValue(acct, sub.conf)
		if err != nil {
			return err
		}
		result = GetAccountInfoResp{Context: accountContext(r.View.Slot), Value: val}
		return nil
	})
	if err != nil {
		if ev != nil {
			ps.disconnect(sub) // event data no longer available; the client must resync
		}
		return
	}
	if baselined && ev == nil {
		sub.baselined = true
		sub.baselineSlot = slot
		sub.baselineBank = weak.Make(bank)
	}
	if digest == sub.last {
		return
	}
	sub.last = digest
	if ev != nil {
		ps.notify(sub, "accountNotification", result)
	}
}

// Collect one bank's changed keys once for all interested subscriptions.
// No subscription filter, encoding or client I/O runs under the replay lock.
func (ps *PubSub) programWrites(ctx context.Context, ev *viewEvent, subs []*subscription) (map[solana.PublicKey][]solana.PublicKey, error) {
	programs := make(map[solana.PublicKey]bool)
	for _, sub := range subs {
		if sub.id <= ev.through && sub.kind == "program" && sub.level == ev.level && ev.slot >= sub.conf.MinContextSlot {
			programs[sub.key] = true
		}
	}
	var keys map[solana.PublicKey][]solana.PublicKey
	err := ps.readEvent(ctx, ev.level, ev, func(r *bankview.Read) error {
		var err error
		keys, err = r.ModifiedProgramKeys(programs)
		return err
	})
	return keys, err
}

func (ps *PubSub) sendProgramChanges(ctx context.Context, sub *subscription, ev *viewEvent, changes []*accounts.Account) error {
	if len(changes) == 0 {
		return nil
	}
	var mints map[solana.PublicKey]*tokenUI
	dataLimit, _ := ps.server.multipleAccountsLimit()
	mintBudget := newTokenReadBudget(ctx, dataLimit, true)
	for _, a := range changes {
		select {
		case <-sub.client.done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if a == nil || a.Owner != sub.key || !matchesProgramFilters(sub.filters, a) {
			continue
		}
		var value any
		if sub.conf.EncodingType != nil && *sub.conf.EncodingType == GetAccountEncodingJson {
			if mint, owner, amount, program, ok := rpcindex.TokenAccountState(a); ok {
				if mints == nil {
					mints = make(map[solana.PublicKey]*tokenUI)
				}
				retry := false
				err := ps.readEvent(ctx, ev.level, ev, func(r *bankview.Read) error {
					if retry {
						clear(mints) // never reuse values sampled across a fold
						mintBudget = newTokenReadBudget(ctx, dataLimit, true)
					}
					retry = true
					token, err := parsedIndexedTokenAccount(ctx, r, a, mints, mint, owner, amount, program, mintBudget)
					value = nil
					if token != nil {
						value = token
					}
					return err
				})
				if err != nil {
					return err
				}
				if value == nil {
					continue // missing or invalid mint, as in getProgramAccounts
				}
			}
		}
		if value == nil {
			var err error
			value, err = notificationValue(a, sub.conf)
			if err != nil {
				return err
			}
		}
		ps.notify(sub, "programNotification", map[string]any{
			"context": accountContext(ev.slot),
			"value":   KeyedAccount{Pubkey: a.Key.String(), Account: value},
		})
	}
	return nil
}

func (ps *PubSub) canReadSignatureCache(level bankview.Level) bool {
	return ps.server.resultCache != nil && (level == bankview.Processed || level == bankview.Finalized)
}

// checkSignaturesBatch resolves all active signature subscriptions for level
// in <=256-signature result-cache chunks per bank event, without repeating disk
// history misses on every slot or letting unfound signatures suppress found hits.
func (ps *PubSub) checkSignaturesBatch(ctx context.Context, level bankview.Level, subs []*subscription) {
	if len(subs) == 0 {
		return
	}
	seen := make(map[solana.Signature]struct{}, len(subs))
	sigs := make([]solana.Signature, 0, len(subs))
	for _, sub := range subs {
		if _, exists := seen[sub.sig]; !exists {
			seen[sub.sig] = struct{}{}
			sigs = append(sigs, sub.sig)
		}
	}
	type hit struct {
		slot uint64
		err  json.RawMessage
	}
	var hits map[solana.Signature]hit
	cfg := signatureStatusConfig{commitment: level.String(), allowUncertainMisses: true}
	const maxStatusChunk = 256
	for start := 0; start < len(sigs); start += maxStatusChunk {
		if ctx.Err() != nil {
			return
		}
		chunk := sigs[start:min(start+maxStatusChunk, len(sigs))]
		var view txstatus.ResultView
		err := ps.server.outsideRecoveryGate(func() error {
			var err error
			view, err = ps.server.readSelectedStatuses(ctx, chunk, cfg)
			return err
		})
		if err != nil || len(view.Results) != len(chunk) {
			continue
		}
		for i, res := range view.Results {
			if !res.Found {
				continue
			}
			if hits == nil {
				hits = make(map[solana.Signature]hit)
			}
			hits[chunk[i]] = hit{slot: view.Tip.Slot, err: res.Error}
		}
	}
	if len(hits) == 0 {
		return
	}
	for _, sub := range subs {
		h, ok := hits[sub.sig]
		if !ok {
			continue
		}
		ps.notify(sub, "signatureNotification", map[string]any{
			"context": map[string]uint64{"slot": h.slot},
			"value":   map[string]any{"err": h.err},
		})
	}
}

// Send at most one notification, from the same bank selected for the status read.
func (ps *PubSub) checkSignature(ctx context.Context, sub *subscription) {
	var slot uint64
	var txErr json.RawMessage
	var found bool
	err := ps.server.outsideRecoveryGate(func() error {
		view, err := ps.server.readSelectedStatuses(ctx, []solana.Signature{sub.sig}, signatureStatusConfig{commitment: sub.level.String()})
		if err != nil {
			return err
		}
		result := view.Results[0]
		if result.Found {
			slot, txErr, found = view.Tip.Slot, result.Error, true
			return nil
		}
		if ps.server.history == nil {
			return nil
		}
		// Only an older persisted result can supplement a selected cache miss.
		// Pending wallet records may belong to another bank at the same slot.
		rec, stored, err := findRecord(ctx, ps.server, sub.sig, view.Root.Slot)
		if err == nil && stored && rec != nil && rec.Slot <= view.Root.Slot {
			txErr, err = walletTransactionError(rec)
			slot, found = view.Tip.Slot, err == nil
		}
		return err
	})
	if err != nil || !found {
		return
	}
	ps.notify(sub, "signatureNotification", map[string]any{
		"context": map[string]uint64{"slot": slot},
		"value":   map[string]any{"err": txErr},
	})
}

// PubSubPort is the WebSocket port clients derive from an RPC port: the next
// port, as web3.js does.
func PubSubPort(rpcPort uint16) string { return strconv.Itoa(int(rpcPort) + 1) }
