package rpcserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/gorilla/websocket"
)

// InitTransactionResults borrows the cache before Start. Configuration is
// immutable while handlers run; replacing the selected lineage needs replay
// owner mutations on this same cache, not a different pointer.
func (rpcServer *RpcServer) InitTransactionResults(cache *txstatus.ResultCache) error {
	rpcServer.lifecycleMu.Lock()
	defer rpcServer.lifecycleMu.Unlock()
	if rpcServer.lifecycle != nil || rpcServer.lifecycleStopped {
		return errors.New("transaction results must be configured before RPC Start")
	}
	if rpcServer.resultCache != nil && rpcServer.resultCache != cache {
		return errors.New("RPC transaction results are already configured")
	}
	rpcServer.resultCache = cache
	return nil
}

func (rpcServer *RpcServer) requiresHTTPOnly() bool {
	return rpcServer.transactionHistory != nil || rpcServer.transactionReplayer != nil || rpcServer.resultCache != nil || rpcServer.history != nil
}

type rpcServerLifecycle struct {
	server        *http.Server
	serveDone     chan struct{}
	serveErr      error // Read only after serveDone closes.
	refreshDone   <-chan struct{}
	voteDone      chan struct{}
	retries       chan pendingTransaction
	retriesDone   chan struct{}
	cancelWorkers context.CancelFunc
	ctx           context.Context
	sockets       sync.WaitGroup
}

// EnableVoteWarmup starts the normal rooted stake scan in the background at
// startup. Configure it before Start on nodes that serve getVoteAccounts.
func (s *RpcServer) EnableVoteWarmup() { s.warmVoteAccounts = true }

func (s *RpcServer) warmRootedStakes(ctx context.Context) {
	for ctx.Err() == nil {
		bank := s.rootedBank.Load()
		if pending, _ := s.recoveryState(); pending || bank == nil || s.epochSchedule == nil {
			return // The first request will rebuild after recovery.
		}
		_, err := s.rootedActivatedStakes(ctx, bank.Slot, s.epochSchedule.GetEpoch(bank.Slot), nil)
		if err == nil {
			// The stake scan can run before epoch stakes are loaded. Warm
			// the vote records through the same checks as the first request.
			_, err = s.GetVoteAccounts(ctx, nil)
		}
		if err == nil {
			mlog.Log.Infof("RPC vote stake cache ready")
			return
		}
		if !errors.Is(err, errStakeViewChanged) {
			if ctx.Err() == nil {
				mlog.Log.Warnf("RPC vote stake warmup failed; retrying on demand: %v", err)
			}
			return
		}
		if waitForRootedPublication(ctx) != nil {
			return
		}
	}
}

// Start serves the configured listener once. Configuration, including optional
// transaction history and results, must remain unchanged after Start. A running
// server may be started again harmlessly, but a shutdown server cannot restart.
func (rpcServer *RpcServer) Start() error {
	rpcServer.lifecycleMu.Lock()
	defer rpcServer.lifecycleMu.Unlock()
	if rpcServer.lifecycleStopped {
		return errors.New("RPC server has been shut down")
	}
	if rpcServer.lifecycle != nil {
		select {
		case <-rpcServer.lifecycle.serveDone:
			return errors.Join(errors.New("RPC server has stopped"), rpcServer.lifecycle.serveErr)
		default:
			return nil
		}
	}
	if rpcServer.listener == nil {
		return errors.New("RPC server has no listener")
	}
	ctx, cancel := context.WithCancel(context.Background())
	lifecycle := &rpcServerLifecycle{
		server:        newRPCHTTPServer(rpcServer),
		serveDone:     make(chan struct{}),
		cancelWorkers: cancel,
		ctx:           ctx,
	}
	// Let long HTTP reads release their snapshots when shutdown starts.
	lifecycle.server.BaseContext = func(net.Listener) context.Context { return ctx }
	lifecycle.refreshDone = rpcServer.startClusterNodesRefreshLoop(ctx)
	if rpcServer.warmVoteAccounts {
		lifecycle.voteDone = make(chan struct{})
		go func() {
			defer close(lifecycle.voteDone)
			rpcServer.warmRootedStakes(ctx)
		}()
	}
	if rpcServer.resultCache != nil && rpcServer.hasLeaderSource() {
		lifecycle.retries = make(chan pendingTransaction, 128)
		lifecycle.retriesDone = make(chan struct{})
		go func() {
			defer close(lifecycle.retriesDone)
			rpcServer.runTransactionRetries(ctx, lifecycle.retries)
		}()
	}
	rpcServer.lifecycle = lifecycle
	go func() {
		defer close(lifecycle.serveDone)
		if err := lifecycle.server.Serve(rpcServer.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			lifecycle.serveErr = err
			mlog.Log.Errorf("RPC server stopped: %v", err)
		}
		// Stop admission before waiting, including on listener failure.
		rpcServer.lifecycleMu.Lock()
		cancel()
		rpcServer.lifecycleMu.Unlock()
		lifecycle.sockets.Wait()
	}()
	return nil
}

const (
	maxRPCWebSocketClients    = 256
	maxRPCWebSocketReplyBytes = 32 << 20
)

type limitedReplyBuffer struct {
	buf   bytes.Buffer
	limit int
	over  bool
}

func (b *limitedReplyBuffer) Write(p []byte) (int, error) {
	if b.over || b.buf.Len()+len(p) > b.limit {
		b.over = true
		return 0, errors.New("RPC WebSocket response exceeds size limit")
	}
	return b.buf.Write(p)
}

// Keep reading disconnects and cancellation while calls run. The socket owns
// every handler: no call may outlive shutdown and keep reading AccountsDB.
func (s *RpcServer) serveWebSocket(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	s.lifecycleMu.Lock()
	life := s.lifecycle
	if s.lifecycleStopped || life != nil && life.ctx.Err() != nil {
		s.lifecycleMu.Unlock()
		http.Error(w, "RPC stopped", http.StatusServiceUnavailable)
		return
	}
	if s.wsClients >= maxRPCWebSocketClients {
		s.lifecycleMu.Unlock()
		http.Error(w, "too many WebSocket clients", http.StatusServiceUnavailable)
		return
	}
	s.wsClients++
	if life != nil {
		life.sockets.Add(1)
		ctx = life.ctx
	}
	s.lifecycleMu.Unlock()
	defer func() {
		s.lifecycleMu.Lock()
		s.wsClients--
		s.lifecycleMu.Unlock()
		if life != nil {
			life.sockets.Done()
		}
	}()

	upgrader := websocket.Upgrader{HandshakeTimeout: pubsubWriteDeadline}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	type request struct {
		ID     rpcProbeID
		Method string
		Params json.RawMessage
		Meta   json.RawMessage
		cancel context.CancelFunc
	}
	var calls sync.WaitGroup
	var active sync.Map // request ID -> *request
	var write sync.Mutex
	pending := make(chan struct{}, 4)
	ctx, disconnect := context.WithCancel(ctx)
	defer calls.Wait()
	defer disconnect()
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	limit, _ := s.requestLimits()
	conn.SetReadLimit(limit)
	alive := func(string) error { return conn.SetReadDeadline(time.Now().Add(pubsubReadTimeout)) }
	conn.SetPongHandler(alive)
	_ = alive("")
	calls.Go(func() {
		ping := time.NewTicker(pubsubPingInterval)
		defer ping.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ping.C:
				write.Lock()
				err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(pubsubWriteDeadline))
				write.Unlock()
				if err != nil {
					disconnect()
					return
				}
			}
		}
	})
	for ctx.Err() == nil {
		_, data, err := conn.ReadMessage()
		if err != nil {
			return
		}
		_ = alive("")
		data = bytes.TrimSpace(data)
		var req request
		if len(data) == 0 || data[0] != '{' || json.Unmarshal(data, &req) != nil {
			return
		}
		if req.Method == "xrpc.cancel" {
			if params, err := decodeBoundedParams(req.Params, maxNoParamsBytes, 1); err == nil && len(params) == 1 {
				if current, found := active.Load(socketID(params[0])); found {
					current.(*request).cancel()
				}
			}
			continue
		}
		if req.ID.invalid {
			return
		}
		id := socketID(req.ID.raw)
		_, known := supportedRPCMethods[req.Method]
		if len(req.ID.raw) == 0 {
			if !known {
				continue
			}
		} else if id == "" {
			return
		}
		if !known {
			code, msg := -32601, "method '"+boundedErrorText(req.Method, 64)+"' not found"
			if req.Method == "" {
				code, msg = -32600, "Invalid request"
			}
			write.Lock()
			_ = conn.SetWriteDeadline(time.Now().Add(pubsubWriteDeadline))
			writeErr := conn.WriteMessage(websocket.TextMessage, rpcErrorFrame(req.ID.raw, code, msg))
			write.Unlock()
			if writeErr != nil {
				disconnect()
				return
			}
			continue
		}
		select {
		case pending <- struct{}{}:
		default:
			return
		}
		call, cancel := context.WithCancel(context.WithValue(ctx, rpcWebSocketKey{}, true))
		req.cancel = cancel
		if len(req.ID.raw) != 0 {
			if prev, found := active.Swap(id, &req); found {
				prev.(*request).cancel()
			}
		}
		calls.Go(func() {
			defer func() { <-pending }()
			defer cancel()
			reply := limitedReplyBuffer{limit: maxRPCWebSocketReplyBytes}
			var ids []json.RawMessage
			if needsIDAlias(req.ID.raw) || len(req.Meta) > 0 {
				data, ids, err = aliasRPCRequests(data)
				if err != nil {
					disconnect()
					return
				}
			}
			s.rpcService.HandleRequest(call, bytes.NewReader(data), &reply)
			if reply.over {
				disconnect()
				return
			}
			// A queued reply can still be canceled or superseded by the same ID.
			write.Lock()
			defer write.Unlock()
			if len(req.ID.raw) == 0 || !active.CompareAndDelete(id, &req) || call.Err() != nil || reply.buf.Len() == 0 {
				return
			}
			payload := reply.buf.Bytes()
			if len(ids) > 0 {
				var restored bytes.Buffer
				if _, err := writeRPCIDs(&restored, ids, payload); err != nil {
					disconnect()
					return
				}
				payload = restored.Bytes()
			}
			_ = conn.SetWriteDeadline(time.Now().Add(pubsubWriteDeadline))
			if conn.WriteMessage(websocket.TextMessage, payload) != nil {
				disconnect()
			}
		})
	}
}

func socketID(id json.RawMessage) string {
	if len(id) == 0 || !validRPCID(id) {
		return ""
	}
	if id[0] == '"' {
		var s string
		if json.Unmarshal(id, &s) == nil {
			return `"` + s
		}
	}
	if id[0] == '-' || (id[0] >= '0' && id[0] <= '9') || id[0] == 'n' {
		return string(id)
	}
	return ""
}

// Shutdown joins HTTP, WebSocket and background readers before the caller
// closes borrowed stores.
// A false joined result leaves stores live. The caller can retry Shutdown after
// a deadline; it never forces closed sockets to stand in for joined handlers.
// Start and Shutdown own the listener, not external callers of ServeHTTP.
func (rpcServer *RpcServer) Shutdown(ctx context.Context) (joined bool, err error) {
	rpcServer.lifecycleMu.Lock()
	lifecycle := rpcServer.lifecycle
	if rpcServer.listener == nil && !rpcServer.requiresHTTPOnly() {
		rpcServer.lifecycleMu.Unlock()
		return false, errors.New("RPC server has no listener or workers")
	}
	rpcServer.lifecycleStopped = true
	var workers []<-chan struct{}
	if replayer, ok := rpcServer.transactionReplayer.(interface{ StopPrefixBuilder() <-chan struct{} }); ok {
		// Free the replay turn for any handlers still draining.
		if done := replayer.StopPrefixBuilder(); done != nil {
			workers = append(workers, done)
		}
	}
	stopWallet := rpcServer.stopWallet
	if lifecycle == nil && rpcServer.listener != nil {
		err = rpcServer.listener.Close()
		if errors.Is(err, net.ErrClosed) {
			err = nil
		}
	}
	rpcServer.lifecycleMu.Unlock()
	if lifecycle != nil {
		lifecycle.cancelWorkers()
		if err := lifecycle.server.Shutdown(ctx); err != nil {
			return false, err
		}
		workers = append(workers, lifecycle.serveDone, lifecycle.refreshDone)
		if lifecycle.voteDone != nil {
			workers = append(workers, lifecycle.voteDone)
		}
		if lifecycle.retriesDone != nil {
			workers = append(workers, lifecycle.retriesDone)
		}
	}
	for _, done := range workers {
		select {
		case <-done:
			continue
		default:
		}
		select {
		case <-done:
		case <-ctx.Done():
			return false, errors.Join(err, ctx.Err())
		}
	}
	if lifecycle != nil {
		err = lifecycle.serveErr
	}
	if stopWallet != nil {
		joined, closeErr := stopWallet(ctx)
		rpcServer.priorityFees.stop()
		return joined, errors.Join(err, closeErr)
	}
	rpcServer.priorityFees.stop()
	return true, err
}
