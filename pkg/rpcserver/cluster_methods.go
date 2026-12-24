package rpcserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/blockhistory"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

// Methods answered from data the node already holds: the epoch schedule,
// published banks, the leader schedule, retained block summaries, the
// inflation settings replay uses and the shreds turbine has seen.

// GetEpochScheduleResp describes the configured epoch boundaries.
type GetEpochScheduleResp struct {
	SlotsPerEpoch            uint64 `json:"slotsPerEpoch"`
	LeaderScheduleSlotOffset uint64 `json:"leaderScheduleSlotOffset"`
	Warmup                   bool   `json:"warmup"`
	FirstNormalEpoch         uint64 `json:"firstNormalEpoch"`
	FirstNormalSlot          uint64 `json:"firstNormalSlot"`
}

func (rpcServer *RpcServer) GetEpochSchedule(ctx context.Context, p jsonrpc.RawParams) (GetEpochScheduleResp, error) {
	if err := noParams("getEpochSchedule", p); err != nil {
		return GetEpochScheduleResp{}, err
	}
	s := rpcServer.epochSchedule
	if s == nil {
		return GetEpochScheduleResp{}, errors.New("node has no epoch schedule available")
	}
	return GetEpochScheduleResp{SlotsPerEpoch: s.SlotsPerEpoch, LeaderScheduleSlotOffset: s.LeaderScheduleSlotOffset,
		Warmup: s.Warmup, FirstNormalEpoch: s.FirstNormalEpoch, FirstNormalSlot: s.FirstNormalSlot}, nil
}

func (rpcServer *RpcServer) GetTransactionCount(ctx context.Context, p jsonrpc.RawParams) (uint64, error) {
	conf, err := scalarConfig(ctx, "getTransactionCount", p)
	if err != nil {
		return 0, err
	}
	view, err := rpcServer.currentView(ctx, conf)
	if err != nil {
		return 0, err
	}
	return view.TransactionCount, nil
}

func (rpcServer *RpcServer) GetSlotLeader(ctx context.Context, p jsonrpc.RawParams) (string, error) {
	conf, err := scalarConfig(ctx, "getSlotLeader", p)
	if err != nil {
		return "", err
	}
	view, err := rpcServer.currentView(ctx, conf)
	if err != nil {
		return "", err
	}
	leader, ok := global.LeaderForSlot(view.Slot)
	if !ok {
		return "", fmt.Errorf("no leader schedule for slot %d", view.Slot)
	}
	return leader.String(), nil
}

const maxSlotLeaders = 5000

func (rpcServer *RpcServer) GetSlotLeaders(ctx context.Context, p jsonrpc.RawParams) ([]string, error) {
	params, err := decodeBoundedParams(p, maxStandardRPCParamsBytes, maxStandardRPCParamElements)
	if err != nil || len(params) != 2 {
		return nil, &InvalidParamsError{Message: "getSlotLeaders requires a start slot and a limit"}
	}
	var start, limit uint64
	if !decodeUint64Param(params[0], &start) || !decodeUint64Param(params[1], &limit) {
		return nil, &InvalidParamsError{Message: "invalid start slot or limit"}
	}
	if limit == 0 || limit > maxSlotLeaders {
		return nil, &InvalidParamsError{Message: fmt.Sprintf("Invalid limit; max %d", maxSlotLeaders)}
	}
	if start+limit-1 < start {
		return nil, &InvalidParamsError{Message: "slot range overflows"}
	}
	if err := acquireTransportQueryResponse(ctx); err != nil {
		return nil, err
	}
	out := make([]string, 0, limit)
	for i := uint64(0); i < limit; i++ {
		leader, ok := global.LeaderForSlot(start + i)
		if !ok {
			return nil, &InvalidParamsError{Message: fmt.Sprintf("Invalid slot range: leader schedule for slot %d is unavailable", start+i)}
		}
		out = append(out, leader.String())
	}
	return out, nil
}

// GetBlockTime returns the retained block's time, as getBlock reports it.
func (rpcServer *RpcServer) GetBlockTime(ctx context.Context, p jsonrpc.RawParams) (*int64, error) {
	params, err := decodeBoundedParams(p, maxStandardRPCParamsBytes, maxStandardRPCParamElements)
	if err != nil || len(params) != 1 {
		return nil, &InvalidParamsError{Message: "getBlockTime requires a slot"}
	}
	var slot uint64
	if !decodeUint64Param(params[0], &slot) {
		return nil, &InvalidParamsError{Message: "invalid slot"}
	}
	if rpcServer.blockHistory == nil {
		if rpcServer.transactionReplayer != nil {
			return rpcServer.replayedBlockTime(ctx, slot)
		}
		if pending, _ := rpcServer.recoveryState(); pending {
			return nil, errHistoryRecovering
		}
		return nil, &BlockNotAvailableError{Slot: slot}
	}
	header, err := rpcServer.storedBlockHeader(ctx, slot, false)
	return header.BlockTime, err
}

var errHistoryRecovering = errors.New("RPC history is unavailable during account recovery")

func (rpcServer *RpcServer) recoveryState() (pending bool, begun uint64) {
	rpcServer.historyRecoveryMu.RLock()
	defer rpcServer.historyRecoveryMu.RUnlock()
	return rpcServer.historyRecoveryPending, rpcServer.historyRecoveries
}

// outsideRecoveryGate runs a history read that can take long without holding
// the recovery gate, which replay takes to publish each finalized prefix. The
// answer is refused when a recovery was under way or began meanwhile.
func (rpcServer *RpcServer) outsideRecoveryGate(read func() error) error {
	pending, before := rpcServer.recoveryState()
	if pending {
		return errHistoryRecovering
	}
	// A skipped slot or missing transaction also describes the selected fork.
	// Reject that answer too if recovery invalidated the read.
	err := read()
	if _, after := rpcServer.recoveryState(); after != before {
		return errHistoryRecovering
	}
	return err
}

// replayedBlockTime uses a finalized bank or, on replay-only nodes, a folded clock.
func (rpcServer *RpcServer) replayedBlockTime(ctx context.Context, slot uint64) (at *int64, err error) {
	err = rpcServer.outsideRecoveryGate(func() error {
		// A finalized block not folded yet is still held by the bank views.
		block, err := rpcServer.unfoldedBlockHeader(ctx, slot)
		if err != nil {
			return replayedBlockRPCError(ctx, slot, err)
		}
		if block == nil {
			// The folded block's clock, read from account history.
			if block, err = rpcServer.transactionReplayer.BlockHeaderOnly(ctx, slot); err != nil {
				return replayedBlockRPCError(ctx, slot, err)
			}
		}
		at = block.BlockTime
		return nil
	})
	if err != nil {
		return nil, err
	}
	return at, nil
}

// GetBlocksWithLimit returns up to limit retained rooted blocks from start.
func (server *RpcServer) GetBlocksWithLimit(ctx context.Context, p jsonrpc.RawParams) ([]uint64, error) {
	params, err := decodeBoundedParams(p, maxStandardRPCParamsBytes, maxStandardRPCParamElements)
	if err != nil || len(params) < 2 || len(params) > 3 {
		return nil, &InvalidParamsError{Message: "getBlocksWithLimit requires a start slot, a limit and optional config"}
	}
	var start, limit uint64
	if !decodeUint64Param(params[0], &start) || !decodeUint64Param(params[1], &limit) {
		return nil, &InvalidParamsError{Message: "invalid start slot or limit"}
	}
	if limit > blockhistory.MaxBlocksRange {
		return nil, &InvalidParamsError{Message: fmt.Sprintf("limit too large; max %d", blockhistory.MaxBlocksRange)}
	}
	var config blocksConfig
	if len(params) == 3 {
		var c *blocksConfig
		if json.Unmarshal(params[2], &c) != nil {
			return nil, &InvalidParamsError{Message: "invalid getBlocksWithLimit config"}
		}
		if c != nil {
			config = *c
		}
	}
	if config.Commitment != nil && *config.Commitment != "confirmed" && *config.Commitment != "finalized" {
		return nil, &InvalidParamsError{Message: "getBlocksWithLimit requires confirmed or finalized commitment"}
	}
	config.hasLimit = true
	config.limit = limit
	return server.listBlocks(ctx, start, nil, config)
}

func (rpcServer *RpcServer) GetStakeMinimumDelegation(ctx context.Context, p jsonrpc.RawParams) (GetBalanceResp, error) {
	conf, err := scalarConfig(ctx, "getStakeMinimumDelegation", p)
	if err != nil {
		return GetBalanceResp{}, err
	}
	view, err := rpcServer.currentView(ctx, conf)
	if err != nil {
		return GetBalanceResp{}, err
	}
	// The current stake program requires one SOL, independent of the legacy native gate.
	return GetBalanceResp{Context: accountContext(view.Slot), Value: solana.LAMPORTS_PER_SOL}, nil
}

// inflationState is the inflation configuration replay uses.
type inflationState struct {
	inflation    rewards.Inflation
	slotsPerYear float64
}

// SetInflation records the inflation settings and slots per year replay uses.
func (rpcServer *RpcServer) SetInflation(inflation rewards.Inflation, slotsPerYear float64) {
	if cur := rpcServer.inflation.Load(); cur != nil && cur.inflation == inflation && cur.slotsPerYear == slotsPerYear {
		return
	}
	rpcServer.inflation.Store(&inflationState{inflation: inflation, slotsPerYear: slotsPerYear})
}

type GetInflationGovernorResp struct {
	Initial        float64 `json:"initial"`
	Terminal       float64 `json:"terminal"`
	Taper          float64 `json:"taper"`
	Foundation     float64 `json:"foundation"`
	FoundationTerm float64 `json:"foundationTerm"`
}

func (rpcServer *RpcServer) GetInflationGovernor(ctx context.Context, p jsonrpc.RawParams) (GetInflationGovernorResp, error) {
	conf, err := scalarConfig(ctx, "getInflationGovernor", p)
	if err != nil {
		return GetInflationGovernorResp{}, err
	}
	if conf.minContextSlot != 0 {
		if _, err := rpcServer.currentView(ctx, conf); err != nil {
			return GetInflationGovernorResp{}, err
		}
	}
	st := rpcServer.inflation.Load()
	if st == nil {
		return GetInflationGovernorResp{}, errors.New("node has no inflation settings yet")
	}
	i := st.inflation
	return GetInflationGovernorResp{Initial: i.Initial, Terminal: i.Terminal, Taper: i.Taper, Foundation: i.FoundationVal, FoundationTerm: i.FoundationTerm}, nil
}

type GetInflationRateResp struct {
	Total      float64 `json:"total"`
	Validator  float64 `json:"validator"`
	Foundation float64 `json:"foundation"`
	Epoch      uint64  `json:"epoch"`
}

// GetInflationRate returns rates for the current epoch, at the year the
// rewards calculation uses.
func (rpcServer *RpcServer) GetInflationRate(ctx context.Context, p jsonrpc.RawParams) (GetInflationRateResp, error) {
	if err := noParams("getInflationRate", p); err != nil {
		return GetInflationRateResp{}, err
	}
	st := rpcServer.inflation.Load()
	if st == nil || st.slotsPerYear == 0 {
		return GetInflationRateResp{}, errors.New("node has no inflation settings yet")
	}
	if rpcServer.epochSchedule == nil {
		return GetInflationRateResp{}, errors.New("node has no epoch schedule available")
	}
	view, err := rpcServer.currentView(ctx, commitmentConfig{level: bankview.Finalized})
	if err != nil {
		return GetInflationRateResp{}, err
	}
	if view.Features == nil {
		return GetInflationRateResp{}, errors.New("node has no feature set for the bank")
	}
	epoch := rpcServer.epochSchedule.GetEpoch(view.Slot)
	year := rewards.SlotInYearForInflation(rpcServer.epochSchedule, st.slotsPerYear, epoch, view.Features)
	i := st.inflation
	return GetInflationRateResp{Total: i.Total(year), Validator: i.Validator(year), Foundation: i.Foundation(year), Epoch: epoch}, nil
}

type GetBlockCommitmentResp struct {
	Commitment *[32]uint64 `json:"commitment"`
	TotalStake uint64      `json:"totalStake"`
}

// GetBlockCommitment has no lockout data to report under Alpenglow.
func (rpcServer *RpcServer) GetBlockCommitment(ctx context.Context, p jsonrpc.RawParams) (GetBlockCommitmentResp, error) {
	params, err := decodeBoundedParams(p, maxStandardRPCParamsBytes, maxStandardRPCParamElements)
	if err != nil || len(params) != 1 {
		return GetBlockCommitmentResp{}, &InvalidParamsError{Message: "getBlockCommitment requires a slot"}
	}
	var slot uint64
	if !decodeUint64Param(params[0], &slot) {
		return GetBlockCommitmentResp{}, &InvalidParamsError{Message: "invalid slot"}
	}
	return GetBlockCommitmentResp{}, nil
}

func (rpcServer *RpcServer) GetMaxShredInsertSlot(ctx context.Context, p jsonrpc.RawParams) (uint64, error) {
	if err := noParams("getMaxShredInsertSlot", p); err != nil {
		return 0, err
	}
	return turbine.MaxShredInsertSlot(), nil
}

func (rpcServer *RpcServer) GetMaxRetransmitSlot(ctx context.Context, p jsonrpc.RawParams) (uint64, error) {
	if err := noParams("getMaxRetransmitSlot", p); err != nil {
		return 0, err
	}
	return turbine.MaxRetransmitSlot(), nil
}

// NoSnapshotError reports -32008 when this node serves no snapshots.
type NoSnapshotError struct{}

func (e *NoSnapshotError) Error() string { return "No snapshot" }

func (e *NoSnapshotError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{Code: -32008, Message: e.Error()}, nil
}

func (e *NoSnapshotError) FromJSONRPCError(jerr jsonrpc.JSONRPCError) error {
	if jerr.Code != -32008 {
		return fmt.Errorf("unexpected code %d for NoSnapshotError", jerr.Code)
	}
	return nil
}

type GetHighestSnapshotSlotResp struct {
	Full        uint64  `json:"full"`
	Incremental *uint64 `json:"incremental"`
}

// SetSnapshotSource registers the local archive lookup before serving requests.
func (rpcServer *RpcServer) SetSnapshotSource(source func() *GetHighestSnapshotSlotResp) {
	rpcServer.snapshotSource = source
}

func (rpcServer *RpcServer) GetHighestSnapshotSlot(ctx context.Context, p jsonrpc.RawParams) (*GetHighestSnapshotSlotResp, error) {
	if err := noParams("getHighestSnapshotSlot", p); err != nil {
		return nil, err
	}
	if rpcServer.snapshotSource != nil {
		if slots := rpcServer.snapshotSource(); slots != nil {
			return slots, nil
		}
	}
	return nil, &NoSnapshotError{}
}

// Performance samples: one per minute of rooted banks.
const (
	perfSamplePeriod = 60 * time.Second
	maxPerfSamples   = 720
)

type PerfSample struct {
	Slot                   uint64  `json:"slot"`
	NumTransactions        uint64  `json:"numTransactions"`
	NumNonVoteTransactions *uint64 `json:"numNonVoteTransactions"`
	NumSlots               uint64  `json:"numSlots"`
	SamplePeriodSecs       uint16  `json:"samplePeriodSecs"`
}

type perfSampler struct {
	mu        sync.Mutex
	started   bool
	at        time.Time
	slot, txs uint64
	samples   []PerfSample // newest last
}

func (s *perfSampler) observe(now time.Time, slot, txs uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started || slot < s.slot || txs < s.txs {
		s.started, s.at, s.slot, s.txs = true, now, slot, txs
		return
	}
	if now.Sub(s.at) < perfSamplePeriod {
		return
	}
	period := now.Sub(s.at).Round(time.Second)
	s.samples = append(s.samples, PerfSample{Slot: slot, NumTransactions: txs - s.txs, NumSlots: slot - s.slot, SamplePeriodSecs: uint16(min(period/time.Second, 65535))})
	if len(s.samples) > maxPerfSamples {
		s.samples = s.samples[len(s.samples)-maxPerfSamples:]
	}
	s.at, s.slot, s.txs = now, slot, txs
}

func (s *perfSampler) newest(limit int) []PerfSample {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]PerfSample, 0, min(limit, len(s.samples)))
	for i := len(s.samples) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, s.samples[i])
	}
	return out
}

func (rpcServer *RpcServer) GetRecentPerformanceSamples(ctx context.Context, p jsonrpc.RawParams) ([]PerfSample, error) {
	params, err := decodeOptionalParams(p)
	if err != nil || len(params) > 1 {
		return nil, &InvalidParamsError{Message: "getRecentPerformanceSamples accepts an optional limit"}
	}
	limit := uint64(maxPerfSamples)
	if len(params) == 1 && params[0] != nil {
		if limit, err = rpcUint64(params[0], "limit"); err != nil {
			return nil, err
		}
		if limit > maxPerfSamples {
			return nil, &InvalidParamsError{Message: fmt.Sprintf("Invalid limit; max %d", maxPerfSamples)}
		}
	}
	return rpcServer.perfSamples.newest(int(limit)), nil
}

// noParams accepts an absent or empty parameter list.
func noParams(method string, p jsonrpc.RawParams) error {
	params, err := decodeBoundedParams(p, maxNoParamsBytes, 0)
	if err != nil || len(params) != 0 {
		return &InvalidParamsError{Message: method + " takes no parameters"}
	}
	return nil
}

// decodeUint64Param decodes a required unsigned integer parameter. JSON null
// decodes into an integer as zero without an error, which would turn a
// missing slot into slot 0: it is refused.
func decodeUint64Param(raw json.RawMessage, into *uint64) bool {
	var value *uint64
	if json.Unmarshal(raw, &value) != nil || value == nil {
		return false
	}
	*into = *value
	return true
}
