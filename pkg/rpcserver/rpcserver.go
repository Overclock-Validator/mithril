package rpcserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/epochrewards"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/snapshotbuild"
	"github.com/filecoin-project/go-jsonrpc"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

// rpcHandler exposes only public RPC methods to go-jsonrpc's reflection-based
// registration. Internal setters and lifecycle hooks remain Go-only.
type rpcHandler struct {
	rpcMethods
}

type rpcMethods interface {
	GetAccountInfo(context.Context, jsonrpc.RawParams) (GetAccountInfoResp, error)
	GetBankHash(context.Context, jsonrpc.RawParams) (string, error)
	GetBlockHeight(context.Context, jsonrpc.RawParams) (uint64, error)
	GetEpochInfo(context.Context, jsonrpc.RawParams) (GetEpochInfoResp, error)
	GetGenesisHash(context.Context, jsonrpc.RawParams) (string, error)
	GetInflationReward(context.Context, jsonrpc.RawParams) ([]*InflationRewardResp, error)
	GetLatestBlockhash(context.Context, jsonrpc.RawParams) (GetLatestBlockhashResp, error)
	SendTransaction(context.Context, jsonrpc.RawParams) (string, error)
	SimulateTransaction(context.Context, jsonrpc.RawParams) (SimulateTransactionResp, error)
}

type RpcServer struct {
	historyRecoveryMu      sync.RWMutex
	historyRecoveryPending bool

	snapshots     *snapshotbuild.Server // nil unless this node serves snapshots
	isReady       bool
	rpcService    *jsonrpc.RPCServer
	serv          *httptest.Server
	listener      net.Listener
	acctsDb       *accountsdb.AccountsDb
	epochSchedule *sealevel.SysvarEpochSchedule
	slotCtx       *sealevel.SlotCtx
	slotCtxMu     sync.RWMutex
	genesisHash   string
	epochRewards  *epochrewards.Store

	// maxRequestMiB and maxBatchCalls are the operator's request limits
	// (see SetRequestLimits).
	maxRequestMiB, maxBatchCalls int

	leaderTPUCacheMu         sync.RWMutex
	leaderTPUByIdentity      map[solana.PublicKey]tpuEndpoint
	leaderTPUCacheUpdatedAt  time.Time
	clusterNodesRefreshEvery time.Duration
	clusterNodesRefreshOnce  sync.Once

	clusterRPCEndpoints []string
	clusterNodesFetcher clusterNodesFetcher
	// gossipTPUs, when set, gives leaders' TPU QUIC sockets for a node with
	// no cluster RPC endpoints (see SetGossipTPUSource).
	gossipTPUs atomic.Pointer[func() map[solana.PublicKey]netip.AddrPort]
	// transactionSender is injectable for tests; production supports QUIC with UDP fallback.
	transactionSender                 transactionSender
	sendTransactionLeaderForwardCount uint64
}

const maxQuietMethodProbeBody = 64 << 10

var supportedRPCMethods = map[string]struct{}{
	"getAccountInfo":      {},
	"getBankHash":         {},
	"getBlockHeight":      {},
	"getEpochInfo":        {},
	"getGenesisHash":      {},
	"getInflationReward":  {},
	"getLatestBlockhash":  {},
	"sendTransaction":     {},
	"simulateTransaction": {},
}

// EnableEpochRewards attaches durable Alpenglow reward history to the RPC server.
func (rpcServer *RpcServer) EnableEpochRewards(dir string, retentionSlots, rootedSlot uint64) error {
	store, err := epochrewards.Open(dir, retentionSlots)
	if err != nil {
		return err
	}
	if err := store.SetRooted(rootedSlot); err != nil {
		return err
	}
	rpcServer.epochRewards = store
	return nil
}

// RecordEpochRewards records rewards from a successfully replayed block.
func (rpcServer *RpcServer) RecordEpochRewards(block *b.Block) error {
	if rpcServer == nil || rpcServer.epochRewards == nil {
		return nil
	}
	return rpcServer.epochRewards.RecordBlock(block)
}

// RecordEpochRewardStatus records coverage from the successfully replayed bank.
func (rpcServer *RpcServer) RecordEpochRewardStatus(block *b.Block, bank *sealevel.BankSysvars, partitioned bool) {
	if rpcServer == nil || rpcServer.epochRewards == nil || rpcServer.epochSchedule == nil || block == nil || block.Epoch == 0 {
		return
	}
	if block.ParentSlot >= block.Slot || rpcServer.epochSchedule.GetEpoch(block.Slot) != block.Epoch {
		return
	}
	boundary := rpcServer.epochSchedule.GetEpoch(block.ParentSlot) < block.Epoch
	complete := false
	if bank != nil && bank.Slot() == block.Slot {
		if partitioned {
			rewards, ok := bank.EpochRewards()
			complete = ok && !rewards.Active
		} else {
			complete = boundary
		}
	}
	rpcServer.epochRewards.RecordCoverage(block.Epoch-1, block.Slot, boundary, complete)
	if partitioned && bank != nil && bank.Slot() == block.Slot && block.BlockHeight != 0 {
		if rewards, ok := bank.EpochRewards(); ok && rewards.Active {
			rpcServer.epochRewards.RecordDistribution(block.Epoch-1, block.Slot, epochrewards.Distribution{
				BlockHeight: block.BlockHeight, StartingBlockHeight: rewards.DistributionStartingBlockHeight,
				NumPartitions: rewards.NumPartitions, ParentBlockhash: rewards.ParentBlockhash,
			})
		}
	}
}

// PrepareEpochRewards stages rewards with the matching durable fold.
func (rpcServer *RpcServer) PrepareEpochRewards(through uint64) error {
	if rpcServer == nil || rpcServer.epochRewards == nil {
		return nil
	}
	rpcServer.historyRecoveryMu.Lock()
	defer rpcServer.historyRecoveryMu.Unlock()
	return rpcServer.epochRewards.Prepare(through)
}

// PublishEpochRewards exposes a prefix that replay has verified as canonical.
// It is independent of the durable account checkpoint and is not an RPC method.
func (rpcServer *RpcServer) PublishEpochRewards(slot uint64) {
	if rpcServer == nil || rpcServer.epochRewards == nil {
		return
	}
	rpcServer.historyRecoveryMu.Lock()
	defer rpcServer.historyRecoveryMu.Unlock()
	if !rpcServer.historyRecoveryPending {
		rpcServer.epochRewards.Publish(slot)
	}
}

// ResetEpochRewardView withdraws process-local publication during replay recovery.
func (rpcServer *RpcServer) ResetEpochRewardView() {
	if rpcServer == nil || rpcServer.epochRewards == nil {
		return
	}
	rpcServer.historyRecoveryMu.Lock()
	defer rpcServer.historyRecoveryMu.Unlock()
	rpcServer.epochRewards.ResetPublished()
}

// SetRootedEpochRewardsSlot sets the durable reward watermark.
func (rpcServer *RpcServer) SetRootedEpochRewardsSlot(slot uint64) error {
	if rpcServer == nil || rpcServer.epochRewards == nil {
		return nil
	}
	rpcServer.historyRecoveryMu.Lock()
	defer rpcServer.historyRecoveryMu.Unlock()
	return rpcServer.epochRewards.SetRooted(slot)
}

// RewindEpochRewards drops speculative rewards from a discarded fork suffix.
func (rpcServer *RpcServer) RewindEpochRewards(fromSlot uint64) error {
	if rpcServer == nil || rpcServer.epochRewards == nil {
		return nil
	}
	rpcServer.historyRecoveryMu.Lock()
	defer rpcServer.historyRecoveryMu.Unlock()
	return rpcServer.epochRewards.Rewind(fromSlot)
}

// SetHistoryRecoveryPending blocks history reads during a durable account rewind.
// Failed recovery leaves the gate closed without deleting retained records.
func (rpcServer *RpcServer) SetHistoryRecoveryPending(pending bool) {
	if rpcServer == nil {
		return
	}
	rpcServer.historyRecoveryMu.Lock()
	defer rpcServer.historyRecoveryMu.Unlock()
	rpcServer.historyRecoveryPending = pending
	if pending && rpcServer.epochRewards != nil {
		rpcServer.epochRewards.ResetPublished()
	}
}

func NewRpcServer(acctsDb *accountsdb.AccountsDb, port uint16, epochSchedule *sealevel.SysvarEpochSchedule, genesisHash solana.Hash) *RpcServer {
	rpcServer, err := NewRpcServerWithBindAddress(acctsDb, "0.0.0.0", port, epochSchedule, genesisHash)
	if err != nil {
		panic(err)
	}
	return rpcServer
}

// NewRpcServerWithBindAddress binds the shared HTTP and WebSocket listener to
// an explicit IP. Reject empty addresses and hostnames rather than resolving a
// private-listener configuration to an unintended interface.
func NewRpcServerWithBindAddress(acctsDb *accountsdb.AccountsDb, bindAddress string, port uint16, epochSchedule *sealevel.SysvarEpochSchedule, genesisHash solana.Hash) (*RpcServer, error) {
	ip := net.ParseIP(bindAddress)
	if ip == nil {
		return nil, fmt.Errorf("RPC bind address must be a literal IP address: %q", bindAddress)
	}
	addrStr := net.JoinHostPort(ip.String(), fmt.Sprint(port))
	listener, err := net.Listen("tcp", addrStr)
	if err != nil {
		return nil, fmt.Errorf("listen for RPC on %s: %w", addrStr, err)
	}
	rpcServer := &RpcServer{genesisHash: genesisHash.String(), listener: listener}

	rpcServer.SetRequestLimits(0, 0)
	rpcServer.acctsDb = acctsDb
	if epochSchedule != nil {
		rpcServer.epochSchedule = epochSchedule
	} else {
		rpcServer.epochSchedule = fetchAndUnmarshalEpochScheduleSysvar(acctsDb)
	}
	rpcServer.leaderTPUByIdentity = make(map[solana.PublicKey]tpuEndpoint)
	rpcServer.clusterNodesRefreshEvery = sendTransactionClusterNodesRefreshEvery
	rpcServer.clusterRPCEndpoints = configuredSendTransactionRPCEndpoints()
	rpcServer.transactionSender = defaultTransactionSender
	rpcServer.sendTransactionLeaderForwardCount = sendTransactionLeaderForwardCount

	return rpcServer, nil
}

func (rpcServer *RpcServer) configureRPCService(maxBytes int64) {
	rpcErrors := rpcErrorRegistry()
	rpcServer.rpcService = jsonrpc.NewServer(
		jsonrpc.WithMaxRequestSize(maxBytes),
		jsonrpc.WithServerMethodNameFormatter(
			func(namespace, method string) string {
				return strings.ToLower(string(method[0])) + method[1:]
			}),
		jsonrpc.WithServerErrors(rpcErrors),
	)

	rpcServer.rpcService.Register("MithrilRpc", rpcHandler{rpcServer})
}

func fetchAndUnmarshalEpochScheduleSysvar(acctsDb *accountsdb.AccountsDb) *sealevel.SysvarEpochSchedule {
	epochScheduleAcct, err := acctsDb.GetAccount(0, sealevel.SysvarEpochScheduleAddr)
	if err != nil {
		panic("unable to get epochschedule when creating RPC server")
	}

	decoder := bin.NewBinDecoder(epochScheduleAcct.Data)
	var epochSchedule sealevel.SysvarEpochSchedule
	epochSchedule.MustUnmarshalWithDecoder(decoder)

	return &epochSchedule
}

func (rpcServer *RpcServer) SetSlotCtx(slotCtx *sealevel.SlotCtx) {
	rpcServer.slotCtxMu.Lock()
	rpcServer.slotCtx = slotCtx
	rpcServer.slotCtxMu.Unlock()
}

func (rpcServer *RpcServer) getSlotCtx() *sealevel.SlotCtx {
	rpcServer.slotCtxMu.RLock()
	defer rpcServer.slotCtxMu.RUnlock()
	return rpcServer.slotCtx
}

// SetSnapshotServer offers snapshot archives on the RPC port. Call it before
// Start.
func (rpcServer *RpcServer) SetSnapshotServer(s *snapshotbuild.Server) { rpcServer.snapshots = s }

func (rpcServer *RpcServer) Start() {
	rpcServer.startClusterNodesRefreshLoop()
	go http.Serve(rpcServer.listener, rpcServer)
}

func (rpcServer *RpcServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// go-jsonrpc uses this header to select its WebSocket transport. Route
	// upgrades before HTTP body inspection: a normal handshake has no body.
	if strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade") {
		if r.Method != http.MethodGet || !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			http.Error(w, "invalid WebSocket upgrade", http.StatusBadRequest)
			return
		}
		// Older clients send an HTTP body with the handshake. Drain it
		// within the configured bound before handing the socket to Gorilla.
		if r.Body != nil && r.Body != http.NoBody {
			body := r.Body
			if limit, _ := rpcServer.requestLimits(); limit > 0 {
				body = http.MaxBytesReader(w, body, limit)
			}
			if _, err := io.Copy(io.Discard, body); err != nil {
				var over *http.MaxBytesError
				if errors.As(err, &over) {
					http.Error(w, "upgrade body too large", http.StatusRequestEntityTooLarge)
				} else {
					http.Error(w, "invalid upgrade body", http.StatusBadRequest)
				}
				return
			}
		}
		rpcServer.rpcService.ServeHTTP(w, r)
		return
	}
	if rpcServer.snapshots != nil && rpcServer.snapshots.Serve(w, r) {
		return
	}
	if quietNonRPCProbe(w, r) || rpcServer.limitRequest(w, r) || writeQuietRPCProbeError(w, r) {
		return
	}
	rpcServer.rpcService.ServeHTTP(w, r)
}

type rpcMethodProbe struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
}

type rpcProbeErrorResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Error   rpcProbeError   `json:"error"`
}

type rpcProbeError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func quietNonRPCProbe(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodPost {
		return false
	}
	http.NotFound(w, r)
	return true
}

func writeQuietRPCProbeError(w http.ResponseWriter, r *http.Request) bool {
	body, ok := readQuietMethodProbeBody(r)
	if !ok && r.ContentLength != 0 {
		return false
	}
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, "Invalid request")
		return true
	}
	if body[0] == '[' {
		return writeQuietBatchProbeError(w, body)
	}

	var req rpcMethodProbe
	if err := json.Unmarshal(body, &req); err != nil {
		writeRPCProbeError(w, nil, http.StatusInternalServerError, -32700, "Parse error")
		return true
	}
	if req.Method == "" {
		writeRPCProbeError(w, req.ID, http.StatusBadRequest, -32600, "Invalid request")
		return true
	}
	if _, ok := supportedRPCMethods[req.Method]; ok {
		return false
	}

	writeRPCProbeError(w, req.ID, http.StatusInternalServerError, -32601, fmt.Sprintf("method '%s' not found", req.Method))
	return true
}

func writeQuietBatchProbeError(w http.ResponseWriter, body []byte) bool {
	var reqs []rpcMethodProbe
	if err := json.Unmarshal(body, &reqs); err != nil {
		writeRPCProbeError(w, nil, http.StatusInternalServerError, -32700, "Parse error")
		return true
	}
	if len(reqs) == 0 {
		writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, "Invalid request")
		return true
	}
	allQuiet := true
	for _, req := range reqs {
		if _, ok := supportedRPCMethods[req.Method]; ok {
			allQuiet = false
			break
		}
	}
	if !allQuiet {
		return false
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusInternalServerError)
	resps := make([]rpcProbeErrorResponse, 0, len(reqs))
	for _, req := range reqs {
		code := -32601
		message := fmt.Sprintf("method '%s' not found", req.Method)
		if req.Method == "" {
			code = -32600
			message = "Invalid request"
		}
		resps = append(resps, rpcProbeErrorResponse{
			JSONRPC: "2.0",
			ID:      normalizedRPCProbeID(req.ID),
			Error: rpcProbeError{
				Code:    code,
				Message: message,
			},
		})
	}
	_ = json.NewEncoder(w).Encode(resps)
	return true
}

func writeRPCProbeError(w http.ResponseWriter, id json.RawMessage, status int, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(rpcProbeErrorResponse{
		JSONRPC: "2.0",
		ID:      normalizedRPCProbeID(id),
		Error: rpcProbeError{
			Code:    code,
			Message: message,
		},
	})
}

func normalizedRPCProbeID(id json.RawMessage) json.RawMessage {
	if len(id) == 0 {
		return json.RawMessage("null")
	}
	return id
}

func readQuietMethodProbeBody(r *http.Request) ([]byte, bool) {
	if r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 || r.ContentLength > maxQuietMethodProbeBody {
		return nil, false
	}
	if r.ContentLength > 0 {
		body, err := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		return body, err == nil
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxQuietMethodProbeBody+1))
	if err != nil {
		r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(body), r.Body))
		return nil, false
	}
	if len(body) > maxQuietMethodProbeBody {
		r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(body), r.Body))
		return nil, false
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	return body, true
}

func (rpcServer *RpcServer) startClusterNodesRefreshLoop() {
	rpcServer.clusterNodesRefreshOnce.Do(func() {
		if rpcServer.clusterNodesFetcher == nil && len(rpcServer.clusterRPCEndpoints) == 0 {
			return
		}

		go func() {
			if err := rpcServer.refreshLeaderTPUCache(context.Background()); err != nil {
				mlog.Log.Warnf("sendTransaction: initial cluster node refresh failed: %v", err)
			}

			ticker := time.NewTicker(rpcServer.clusterNodesRefreshInterval())
			defer ticker.Stop()

			for range ticker.C {
				if err := rpcServer.refreshLeaderTPUCache(context.Background()); err != nil {
					mlog.Log.Warnf("sendTransaction: periodic cluster node refresh failed: %v", err)
				}
			}
		}()
	})
}

func (rpcServer *RpcServer) clusterNodesRefreshInterval() time.Duration {
	if rpcServer.clusterNodesRefreshEvery > 0 {
		return rpcServer.clusterNodesRefreshEvery
	}
	return sendTransactionClusterNodesRefreshEvery
}
