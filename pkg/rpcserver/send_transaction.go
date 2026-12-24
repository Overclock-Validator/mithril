package rpcserver

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/config"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	"github.com/filecoin-project/go-jsonrpc"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
	solanarpc "github.com/gagliardetto/solana-go/rpc"
	"github.com/mr-tron/base58"
)

type clusterNodesFetcher func(context.Context) ([]*solanarpc.GetClusterNodesResult, error)
type transactionSender func(context.Context, []byte, tpuEndpoint) error

type tpuTransport string

const (
	tpuTransportUDP  tpuTransport = "udp"
	tpuTransportQUIC tpuTransport = "quic"
)

type tpuEndpoint struct {
	Addr      netip.AddrPort
	Transport tpuTransport
}

func (endpoint tpuEndpoint) String() string {
	return fmt.Sprintf("%s/%s", endpoint.Addr.String(), endpoint.Transport)
}

type sendTransactionConfig struct {
	encoding            string
	skipPreflight       bool
	preflightCommitment string
	maxRetries          *uint
	minContextSlot      *uint64
}

const (
	maxBase58TxSize                         = 1683
	maxBase64LegacyTxSize                   = 1644
	maxBase64TxSize                         = 5464
	legacyTransactionSize                   = 1232
	packetDataSize                          = legacyTransactionSize // legacy compatibility
	v1TransactionSize                       = solana.MaxTransactionSizeV1
	v1Base64PrefixLowerBound                = "gQ"
	sendTransactionLeaderForwardCount       = 10
	sendTransactionTargetCount              = sendTransactionLeaderForwardCount + 1
	sendTransactionLeaderLookahead          = 64
	sendTransactionClusterNodesRefreshEvery = 10 * time.Minute
	sendTransactionTPUSendTimeout           = 3 * time.Second
	maxSanitizedInstructionCount            = 64
)

var errInvalidSanitizedTransaction = &InvalidParamsError{
	Message: "invalid transaction: Transaction failed to sanitize accounts offsets correctly",
}

func (rpcServer *RpcServer) SendTransaction(ctx context.Context, p jsonrpc.RawParams) (string, error) {
	params, err := decodeBoundedParams(p, maxStandardRPCParamsBytes, maxStandardRPCParamElements)
	if err != nil {
		return "", &InvalidParamsError{Message: fmt.Sprintf("decoding params: %s", boundedErrorText(err.Error(), 128))}
	}
	if len(params) < 1 || len(params) > 2 {
		return "", &InvalidParamsError{Message: "sendTransaction requires a transaction string as first parameter"}
	}

	var txStr *string
	if err := json.Unmarshal(params[0], &txStr); err != nil || txStr == nil {
		return "", &InvalidParamsError{Message: "sendTransaction requires a transaction string as first parameter"}
	}

	conf, err := parseSendTransactionConfig(params)
	if err != nil {
		return "", err
	}

	tx, wire, err := decodeSendTransaction(*txStr, conf.encoding)
	if err != nil {
		return "", err
	}

	if err := validateSendTransactionSanitize(tx, nil); err != nil {
		return "", err
	}
	// Only a preflight executes the transaction. Forwarding without one reads
	// its address tables and takes no execution slot.
	var releaseSim func()
	if !conf.skipPreflight {
		release, err := rpcServer.acquireSimulation(ctx)
		if err != nil {
			return "", err
		}
		releaseSim = sync.OnceFunc(release)
		defer releaseSim()
	}
	// Without preflight, resolve lookup tables and minContextSlot on
	// the processed bank. Still validate the supplied configuration.
	if conf.skipPreflight {
		conf.preflightCommitment = "processed"
	}
	pending, recovery := rpcServer.recoveryState()
	if pending {
		return "", errHistoryRecovering
	}
	slotCtx, resolved, view, _, lookupErr, err := rpcServer.prepareSimulation(ctx, tx, conf.preflightCommitment, conf.minContextSlot, nil, !conf.skipPreflight, !conf.skipPreflight, nil)
	if err != nil {
		return "", simulationViewError(err)
	}
	if lookupErr != nil {
		return "", &InvalidParamsError{Message: fmt.Sprintf("invalid transaction: %s", sendTransactionErrorMessage(lookupErr))}
	}
	tx = resolved
	if err := validateSendTransactionSanitize(tx, slotCtx.Features); err != nil {
		return "", err
	}

	if !conf.skipPreflight {
		if err := rpcServer.preflightSendTransaction(ctx, tx, slotCtx, view); err != nil {
			if view.err != nil {
				return "", simulationViewError(view.err)
			}
			return "", err
		}
	}
	if view.err != nil {
		return "", simulationViewError(view.err)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	signature, err := firstSignature(tx)
	if err != nil {
		return "", simulationViewError(err)
	}

	// Preflight execution is complete; release the simulation slot before
	// leader cluster-node refreshes or TPU network I/O.
	if releaseSim != nil {
		releaseSim()
	}

	if err := rpcServer.forwardTransactionToUpcomingLeaders(ctx, wire, recovery); err != nil {
		return "", err
	}
	rpcServer.queueTransactionRetry(tx, wire, conf, view.bank, recovery)
	return signature.String(), nil
}

func parseSendTransactionConfig(params []json.RawMessage) (sendTransactionConfig, error) {
	conf := sendTransactionConfig{
		encoding: "base58",
	}
	if len(params) < 2 {
		return conf, nil
	}

	var options struct {
		Encoding            *string `json:"encoding"`
		SkipPreflight       *bool   `json:"skipPreflight"`
		PreflightCommitment *string `json:"preflightCommitment"`
		MaxRetries          *uint   `json:"maxRetries"`
		MinContextSlot      *uint64 `json:"minContextSlot"`
	}
	if err := json.Unmarshal(params[1], &options); err != nil {
		return conf, &InvalidParamsError{Message: fmt.Sprintf("invalid sendTransaction config: %s", boundedErrorText(err.Error(), 128))}
	}

	if options.Encoding != nil {
		conf.encoding = *options.Encoding
	}
	if options.SkipPreflight != nil {
		conf.skipPreflight = *options.SkipPreflight
	}
	if options.PreflightCommitment != nil {
		if err := validateTransactionCommitment(*options.PreflightCommitment); err != nil {
			return conf, err
		}
		conf.preflightCommitment = *options.PreflightCommitment
	}
	conf.maxRetries = options.MaxRetries
	conf.minContextSlot = options.MinContextSlot
	return conf, nil
}

func decodeSendTransaction(txStr string, encoding string) (*solana.Transaction, []byte, error) {
	if encoding != "base58" && encoding != "base64" {
		return nil, nil, &InvalidParamsError{
			Message: fmt.Sprintf("unsupported encoding: %s. Supported encodings: base58, base64", boundedErrorText(encoding, 64)),
		}
	}

	maxEncodedSize := maxBase58TxSize
	maxRawSize := legacyTransactionSize
	if encoding == "base64" {
		maxEncodedSize, maxRawSize = base64TransactionSizeLimits(txStr)
	}

	if len(txStr) > maxEncodedSize {
		encodingName := encoding
		return nil, nil, &InvalidParamsError{
			Message: fmt.Sprintf("%s encoded solana_transaction too large: %d bytes (max: encoded/raw %d/%d)", encodingName, len(txStr), maxEncodedSize, maxRawSize),
		}
	}

	var (
		wire []byte
		err  error
	)
	switch encoding {
	case "base58":
		wire, err = base58.Decode(txStr)
		if err != nil {
			return nil, nil, &InvalidParamsError{Message: fmt.Sprintf("invalid base58 encoding: %v", err)}
		}
	default:
		wire, err = base64.StdEncoding.DecodeString(txStr)
		if err != nil {
			return nil, nil, &InvalidParamsError{Message: fmt.Sprintf("invalid base64 encoding: %v", err)}
		}
	}

	if len(wire) > maxRawSize {
		return nil, nil, &InvalidParamsError{
			Message: fmt.Sprintf("decoded solana_transaction too large: %d bytes (max: %d bytes)", len(wire), maxRawSize),
		}
	}
	tx, err := decodeTransactionExact(wire)
	if err != nil {
		return nil, nil, &InvalidParamsError{Message: fmt.Sprintf("failed to deserialize solana_transaction: %v", err)}
	}

	return tx, wire, nil
}

// decodeTransactionExact keeps parsing separate from semantic sanitization,
// but unlike the legacy/v0 SDK convenience decoder it requires EOF. This
// prevents RPC forwarding from signing off on a valid prefix while preserving
// parse-then-sanitize error ordering.
func decodeTransactionExact(wire []byte) (*solana.Transaction, error) {
	decoder := bin.NewBinDecoder(wire)
	tx, err := solana.TransactionFromDecoder(decoder)
	if err != nil {
		return nil, err
	}
	if decoder.HasRemaining() {
		return nil, fmt.Errorf("trailing bytes after transaction: %d", decoder.Remaining())
	}
	return tx, nil
}

// base64TransactionSizeLimits applies a pre-decode size discriminator. V1+
// starts at 0x81, whose first two base64 characters are lexicographically at
// least "gQ". Base58 remains deprecated and capped at the legacy packet size.
func base64TransactionSizeLimits(encoded string) (maxEncoded int, maxRaw int) {
	if len(encoded) >= 2 && encoded[:2] >= v1Base64PrefixLowerBound {
		return maxBase64TxSize, v1TransactionSize
	}
	return maxBase64LegacyTxSize, legacyTransactionSize
}

func validateSendTransactionSanitize(tx *solana.Transaction, feats *features.Features) error {
	if err := txverify.SanitizeTransaction(tx); err != nil {
		return errInvalidSanitizedTransaction
	}

	if feats != nil &&
		feats.IsActive(features.StaticInstructionLimit) &&
		len(tx.Message.Instructions) > maxSanitizedInstructionCount {
		return errInvalidSanitizedTransaction
	}

	return nil
}

func firstSignature(tx *solana.Transaction) (solana.Signature, error) {
	if len(tx.Signatures) == 0 {
		return solana.Signature{}, errInvalidSanitizedTransaction
	}
	return tx.Signatures[0], nil
}

// preflightSendTransaction runs the transaction on slotCtx. The signatures were
// checked when view was captured, before the transaction's accounts were read.
func (rpcServer *RpcServer) preflightSendTransaction(ctx context.Context, tx *solana.Transaction, slotCtx *sealevel.SlotCtx, view *simulationAccounts) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := validateSendTransactionSanitize(tx, slotCtx.Features); err != nil {
		return err
	}

	if view.signatureFailed {
		return signaturePreflightFailure()
	}

	output := replay.LoadAndExecuteTransaction(replay.LoadAndExecuteTransactionInput{
		SlotCtx:                 slotCtx,
		Transaction:             tx,
		TxMeta:                  nil,
		IsSimulation:            true,
		RecordInnerInstructions: false,
	})
	if err := ctx.Err(); err != nil {
		return err
	}

	if output.ProcessingResult.TransactionError == nil {
		return nil
	}
	if output.ProcessingResult.TransactionError.ErrorType == replay.TransactionErrorSanitizeFailure {
		return errInvalidSanitizedTransaction
	}

	txErr := output.ProcessingResult.TransactionError
	return &SendTransactionPreflightFailureError{
		Message: fmt.Sprintf("Transaction simulation failed: %s", sendTransactionErrorMessage(txErr)),
		Result:  sendTransactionFailureResultFromOutput(output),
	}
}

func signaturePreflightFailure() *SendTransactionPreflightFailureError {
	return &SendTransactionPreflightFailureError{
		Message: "Transaction simulation failed: Transaction did not pass signature verification",
		Result: sendTransactionFailureResult(
			"SignatureFailure",
			[]string{},
			0,
			0,
			nil,
		),
	}
}

func sendTransactionFailureResultFromOutput(output replay.LoadAndExecuteTransactionOutput) SimulateTransactionRespValue {
	logs := []string{}
	if output.ExecCtx != nil {
		if logRecorder, ok := output.ExecCtx.Log.(*sealevel.LogRecorder); ok && logRecorder != nil && logRecorder.Logs != nil {
			logs = clampLogs(logRecorder.Logs)
		}
	}

	var (
		unitsConsumed uint64
		dataSize      uint32
		returnData    *ReturnDataPayload
	)

	if processedTx := output.ProcessingResult.ProcessedTransaction; processedTx != nil && processedTx.Executed != nil {
		executed := processedTx.Executed
		unitsConsumed = executed.ExecutionDetails.ExecutedUnits
		dataSize = executed.LoadedTransaction.LoadedAccountsDataSize
		if executed.ExecutionDetails.ReturnData != nil {
			rd := executed.ExecutionDetails.ReturnData
			clamped := clampReturnData(rd.Data)
			returnData = &ReturnDataPayload{
				ProgramId: rd.ProgramId.String(),
				Data:      []string{base64.StdEncoding.EncodeToString(clamped), "base64"},
			}
		}
	} else {
		if output.ExecCtx != nil {
			unitsConsumed = output.ExecCtx.ComputeMeter.Used()
		}
		dataSize = failureLoadedAccountsDataSize(output)
	}

	result := sendTransactionFailureResult(
		output.ProcessingResult.TransactionError,
		logs,
		unitsConsumed,
		dataSize,
		returnData,
	)
	return result.withFee(output)
}

func sendTransactionFailureResult(errValue interface{}, logs []string, unitsConsumed uint64, dataSize uint32, returnData *ReturnDataPayload) SimulateTransactionRespValue {
	return SimulateTransactionRespValue{
		Err:                    errValue,
		Logs:                   ptrSlice(logs),
		UnitsConsumed:          &unitsConsumed,
		ReturnData:             returnData,
		InnerInstructions:      nil,
		LoadedAccountsDataSize: &dataSize,
		Fee:                    nil,
		PreBalances:            nil,
		PostBalances:           nil,
		PreTokenBalances:       nil,
		PostTokenBalances:      nil,
		LoadedAddresses:        nil,
	}
}

func (v SimulateTransactionRespValue) withFee(output replay.LoadAndExecuteTransactionOutput) SimulateTransactionRespValue {
	if processingOutputChargesFee(output) {
		fee := output.FeeInfo.TotalFee
		v.Fee = &fee
	}
	return v
}

func sendTransactionErrorMessage(txErr *replay.TransactionError) string {
	if txErr == nil {
		return "unknown error"
	}

	switch txErr.ErrorType {
	case replay.TransactionErrorBlockhashNotFound:
		return "Blockhash not found"
	case replay.TransactionErrorSignatureFailure:
		return "Transaction did not pass signature verification"
	case replay.TransactionErrorSanitizeFailure:
		return "Transaction failed to sanitize accounts offsets correctly"
	case replay.TransactionErrorInstructionError:
		if txErr.InstructionError != nil {
			return normalizeSendTransactionErrorName(txErr.InstructionError.Error())
		}
	}

	return normalizeSendTransactionErrorName(txErr.ErrorType.String())
}

func normalizeSendTransactionErrorName(name string) string {
	switch {
	case strings.HasPrefix(name, "InstrErr"):
		return strings.TrimPrefix(name, "InstrErr")
	case strings.HasPrefix(name, "TxErr"):
		return strings.TrimPrefix(name, "TxErr")
	default:
		return name
	}
}

func (rpcServer *RpcServer) forwardTransactionToUpcomingLeaders(ctx context.Context, wire []byte, recovery uint64) error {
	if !rpcServer.hasLeaderSource() {
		return errors.New("no leader source configured for transaction forwarding")
	}
	targets, err := rpcServer.currentLeaderTargets(ctx)
	if err != nil {
		if _, after := rpcServer.recoveryState(); after != recovery {
			return errHistoryRecovering
		}
		return err
	}
	return rpcServer.sendToLeaders(ctx, wire, targets, recovery)
}

func (rpcServer *RpcServer) currentLeaderTargets(ctx context.Context) ([]tpuEndpoint, error) {
	targetCount := int(rpcServer.sendTransactionLeaderForwardCount) + 1
	if targetCount <= 1 {
		targetCount = sendTransactionTargetCount
	}

	return rpcServer.resolveUpcomingLeaderTPUEndpoints(ctx, targetCount)
}

func (rpcServer *RpcServer) sendToLeaders(ctx context.Context, wire []byte, targets []tpuEndpoint, recovery uint64) error {
	// Recheck after route resolution, before any irreversible network send.
	if pending, after := rpcServer.recoveryState(); pending || after != recovery {
		return errHistoryRecovering
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	send := rpcServer.transactionSender
	if send == nil {
		send = defaultTransactionSender
	}

	var sendErrs []error
	sentCount := 0
	var sendMu sync.Mutex
	var sendWg sync.WaitGroup
	for _, target := range targets {
		target := target
		if target.Transport == tpuTransportUDP && len(wire) > legacyTransactionSize {
			sendMu.Lock()
			sendErrs = append(sendErrs, fmt.Errorf("%s: transaction is %d bytes; UDP TPU supports at most %d bytes", target.String(), len(wire), legacyTransactionSize))
			sendMu.Unlock()
			continue
		}
		sendWg.Add(1)
		go func() {
			defer sendWg.Done()
			sendCtx, cancel := context.WithTimeout(ctx, sendTransactionTPUSendTimeout)
			defer cancel()

			err := sendCtx.Err()
			if pending, after := rpcServer.recoveryState(); pending || after != recovery {
				err = errHistoryRecovering
			}
			if err == nil {
				err = send(sendCtx, wire, target)
			}
			sendMu.Lock()
			defer sendMu.Unlock()
			if err != nil {
				sendErrs = append(sendErrs, fmt.Errorf("%s: %w", target.String(), err))
				return
			}
			sentCount++
		}()
	}
	sendWg.Wait()

	if sentCount == 0 {
		return fmt.Errorf("failed to forward transaction to any leader TPU: %w", errors.Join(sendErrs...))
	}
	if len(sendErrs) > 0 {
		mlog.Log.Warnf("sendTransaction: forwarded to %d/%d leader TPUs; partial failures: %v", sentCount, len(targets), errors.Join(sendErrs...))
	}
	return nil
}

func (rpcServer *RpcServer) resolveUpcomingLeaderTPUEndpoints(ctx context.Context, want int) ([]tpuEndpoint, error) {
	if want <= 0 {
		want = 1
	}

	targets, updatedAt, missing := rpcServer.collectUpcomingLeaderTPUEndpointsFromCache(want)
	cacheStale := updatedAt.IsZero() || time.Since(updatedAt) >= rpcServer.clusterNodesRefreshInterval()
	// The schedule may have fewer distinct destinations than the fanout cap.
	if cacheStale || len(targets) == 0 || (missing && len(targets) < want) {
		if err := rpcServer.refreshLeaderTPUCache(ctx); err != nil {
			if len(targets) == 0 {
				return nil, err
			}
			mlog.Log.Warnf("sendTransaction: using partial cached TPU target set after refresh failure: %v", err)
			return targets, nil
		}
		targets, _, _ = rpcServer.collectUpcomingLeaderTPUEndpointsFromCache(want)
	}

	if len(targets) == 0 {
		return nil, fmt.Errorf("unable to resolve TPU addresses for upcoming leaders from current leader schedule")
	}
	return targets, nil
}

// SetTransactionRPCEndpoints supplies the node's resolved endpoints before
// Start. An empty list disables leader refresh and forwarding for offline replay.
func (rpcServer *RpcServer) SetTransactionRPCEndpoints(endpoints []string) {
	rpcServer.clusterRPCEndpoints = slices.Clone(endpoints)
}

func (rpcServer *RpcServer) hasLeaderSource() bool {
	return len(rpcServer.clusterRPCEndpoints) != 0 || rpcServer.clusterNodesFetcher != nil
}

func (rpcServer *RpcServer) fetchClusterNodes(ctx context.Context) ([]*solanarpc.GetClusterNodesResult, error) {
	endpoints := rpcServer.clusterRPCEndpoints
	if rpcServer.clusterNodesFetcher != nil {
		if nodes, err := rpcServer.clusterNodesFetcher(ctx); err == nil {
			return nodes, nil
		}
	} else if len(endpoints) == 0 {
		return nil, fmt.Errorf("no cluster RPC endpoints configured for sendTransaction leader resolution")
	} else {
		for _, endpoint := range endpoints {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			client := solanarpc.NewWithTimeout(endpoint, sendTransactionTPUSendTimeout)
			nodes, err := client.GetClusterNodes(ctx)
			_ = client.Close()
			if err == nil {
				return nodes, nil
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Transport errors may contain the provider URL, including credentials.
	return nil, errors.New("unable to fetch cluster nodes")
}

func (rpcServer *RpcServer) refreshLeaderTPUCache(ctx context.Context) error {
	rpcServer.leaderTPURefreshMu.Lock()
	defer rpcServer.leaderTPURefreshMu.Unlock()

	refreshEvery := rpcServer.clusterNodesRefreshInterval()
	cooldown := min(15*time.Second, refreshEvery)
	rpcServer.leaderTPUCacheMu.RLock()
	updatedAt := rpcServer.leaderTPUCacheUpdatedAt
	haveCache := len(rpcServer.leaderTPUByIdentity) > 0
	rpcServer.leaderTPUCacheMu.RUnlock()

	// Deduplicate concurrent callers and suppress tight refresh loops when a
	// fresh cache has fewer distinct leaders than requested or after a recent
	// upstream failure.
	if haveCache && !updatedAt.IsZero() && time.Since(updatedAt) < cooldown {
		return nil
	}
	if !rpcServer.leaderTPUFailedAt.IsZero() && time.Since(rpcServer.leaderTPUFailedAt) < cooldown {
		if haveCache && !updatedAt.IsZero() && time.Since(updatedAt) < refreshEvery {
			return nil
		}
		return errors.New("cluster nodes refresh cooling down")
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	nodes, err := rpcServer.fetchClusterNodes(ctx)
	if err != nil {
		if ctx.Err() == nil {
			rpcServer.leaderTPUFailedAt = time.Now()
		}
		return err
	}

	leaderTPUs := make(map[solana.PublicKey]tpuEndpoint, len(nodes))
	for _, node := range nodes {
		if node == nil {
			continue
		}

		endpoint, ok := leaderTPUEndpointFromClusterNode(node)
		if !ok {
			continue
		}
		leaderTPUs[node.Pubkey] = endpoint
	}

	if len(leaderTPUs) == 0 {
		rpcServer.leaderTPUFailedAt = time.Now()
		return fmt.Errorf("cluster did not advertise any TPU endpoints")
	}

	rpcServer.leaderTPUFailedAt = time.Time{}
	rpcServer.leaderTPUCacheMu.Lock()
	rpcServer.leaderTPUByIdentity = leaderTPUs
	rpcServer.leaderTPUCacheUpdatedAt = time.Now()
	rpcServer.leaderTPUCacheMu.Unlock()
	return nil
}

func leaderTPUEndpointFromClusterNode(node *solanarpc.GetClusterNodesResult) (tpuEndpoint, bool) {
	if endpoint, ok := parseLeaderTPUEndpoint(node.TPUQUIC, tpuTransportQUIC); ok {
		return endpoint, true
	}
	return parseLeaderTPUEndpoint(node.TPU, tpuTransportUDP)
}

func parseLeaderTPUEndpoint(raw *string, transport tpuTransport) (tpuEndpoint, bool) {
	if raw == nil || *raw == "" {
		return tpuEndpoint{}, false
	}
	addr, err := netip.ParseAddrPort(*raw)
	if err != nil || addr.Port() == 0 || (!addr.Addr().IsGlobalUnicast() && !addr.Addr().IsLoopback()) {
		return tpuEndpoint{}, false
	}
	return tpuEndpoint{Addr: addr, Transport: transport}, true
}

func (rpcServer *RpcServer) collectUpcomingLeaderTPUEndpointsFromCache(want int) ([]tpuEndpoint, time.Time, bool) {
	rpcServer.leaderTPUCacheMu.RLock()
	// Refresh replaces the whole map. Published maps are never mutated.
	nodeTPUs := rpcServer.leaderTPUByIdentity
	updatedAt := rpcServer.leaderTPUCacheUpdatedAt
	rpcServer.leaderTPUCacheMu.RUnlock()

	currentSlot := global.Slot()
	targets := make([]tpuEndpoint, 0, want)
	missing := false

	for offset := uint64(0); offset < sendTransactionLeaderLookahead && len(targets) < want; offset++ {
		leader, ok := global.LeaderForSlot(currentSlot + offset)
		if !ok {
			continue
		}
		target, ok := nodeTPUs[leader]
		if !ok {
			missing = true
			continue
		}
		if slices.Contains(targets, target) {
			continue
		}
		targets = append(targets, target)
	}

	return targets, updatedAt, missing
}

func configuredSendTransactionRPCEndpoints() []string {
	endpoints := config.GetStringSlice("network.rpc")
	if len(endpoints) == 0 {
		endpoints = config.GetStringSlice("rpc.rpc")
	}
	return endpoints
}

func defaultTransactionSender(ctx context.Context, payload []byte, target tpuEndpoint) error {
	switch target.Transport {
	case tpuTransportQUIC:
		return defaultTPUQUICSender.Send(ctx, payload, target.Addr)
	case tpuTransportUDP:
		if len(payload) > legacyTransactionSize {
			return fmt.Errorf("transaction is %d bytes; UDP TPU supports at most %d bytes", len(payload), legacyTransactionSize)
		}
		return defaultUDPPacketSender(ctx, payload, target.Addr)
	default:
		return fmt.Errorf("unsupported TPU transport %q", target.Transport)
	}
}

func defaultUDPPacketSender(ctx context.Context, payload []byte, target netip.AddrPort) error {
	conn, err := net.ListenUDP("udp", nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetWriteDeadline(deadline); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	written, err := conn.WriteToUDPAddrPort(payload, target)
	if err != nil {
		return err
	}
	if written != len(payload) {
		return fmt.Errorf("short write: wrote %d of %d bytes", written, len(payload))
	}
	return nil
}
