package rpcserver

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strconv"
	"sync/atomic"

	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/filecoin-project/go-jsonrpc"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

type GetBlockProductionResp struct {
	Context GetBalanceRespContext  `json:"context"`
	Value   BlockProductionResults `json:"value"`
}

type BlockProductionResults struct {
	ByIdentity map[string][2]uint64 `json:"byIdentity"`
	Range      BlockProductionRange `json:"range"`
}

type BlockProductionRange struct {
	FirstSlot uint64 `json:"firstSlot"`
	LastSlot  uint64 `json:"lastSlot"`
}

type getBlockProductionConfig struct {
	identity  *solana.PublicKey
	firstSlot *uint64
	lastSlot  *uint64
}

type publishedSlotHistory struct {
	bank       *rootedBankState
	version    uint64
	schedules  global.LeaderScheduleSnapshot
	history    sealevel.SysvarSlotHistory
	production atomic.Pointer[BlockProductionResults]
}

func (s *RpcServer) readPublishedSlotHistory(ctx context.Context, schedules global.LeaderScheduleSnapshot) (rootedBankState, *publishedSlotHistory, error) {
	s.historyRecoveryMu.RLock()
	bank := s.rootedBank.Load()
	cached := s.slotHistory.Load()
	pending := s.historyRecoveryPending
	if !pending && cached != nil && cached.bank == bank && cached.schedules.Current() && s.acctsDb.CanServePinnedAccountVersion(cached.version, bank.Slot) {
		s.historyRecoveryMu.RUnlock()
		return *bank, cached, nil
	}
	s.historyRecoveryMu.RUnlock()
	if pending {
		return rootedBankState{}, nil, fmt.Errorf("rooted history recovery pending")
	}
	var version uint64
	var stable bool
	if s.acctsDb != nil {
		version, stable = s.acctsDb.CommittedAccountVersion()
	}
	rooted, account, err := s.readRootedAccount(ctx, sealevel.SysvarSlotHistoryAddr)
	if err != nil {
		return rooted, nil, err
	}
	view := &publishedSlotHistory{bank: bank, version: version, schedules: schedules}
	if err := view.history.UnmarshalWithDecoder(bin.NewBinDecoder(account.Data)); err != nil {
		return rooted, nil, fmt.Errorf("decode slot history: %w", err)
	}
	s.historyRecoveryMu.RLock()
	defer s.historyRecoveryMu.RUnlock()
	if s.historyRecoveryPending {
		return rooted, nil, fmt.Errorf("rooted history recovery pending")
	}
	if latest, ok := s.acctsDb.CommittedAccountVersion(); stable && ok && version == latest && bank != nil && s.rootedBank.Load() == bank && schedules.Current() {
		// A full SlotHistory contains at most 1,048,576 bits.
		if _, _, err := slotHistoryBounds(&view.history); err == nil && len(view.history.Bits.Bits.Blocks) <= (1<<20)/64 {
			s.slotHistory.Store(view)
		}
	}
	return rooted, view, nil
}

func (rpcServer *RpcServer) GetBlockProduction(ctx context.Context, p jsonrpc.RawParams) (GetBlockProductionResp, error) {
	if err := ctx.Err(); err != nil {
		return GetBlockProductionResp{}, err
	}
	params, err := decodeOptionalParams(p)
	if err != nil {
		return GetBlockProductionResp{}, &InvalidParamsError{Message: fmt.Sprintf("decoding params: %s", boundedErrorText(err.Error(), 128))}
	}
	config, err := parseBlockProductionConfig(params)
	if err != nil {
		return GetBlockProductionResp{}, err
	}
	if rpcServer.epochSchedule == nil || rpcServer.epochSchedule.SlotsPerEpoch == 0 {
		return GetBlockProductionResp{}, fmt.Errorf("node has no epoch schedule available")
	}
	if err := acquireTransportQueryResponse(ctx); err != nil {
		return GetBlockProductionResp{}, err
	}
	var response GetBlockProductionResp
	err = rpcServer.outsideRecoveryGate(func() error {
		var err error
		response, err = rpcServer.blockProduction(ctx, config)
		return err
	})
	if err != nil {
		return GetBlockProductionResp{}, err
	}
	return response, nil
}

func (rpcServer *RpcServer) blockProduction(ctx context.Context, config getBlockProductionConfig) (GetBlockProductionResp, error) {
	schedules := global.CaptureLeaderSchedules()
	rooted, view, err := rpcServer.readPublishedSlotHistory(ctx, schedules)
	if err != nil {
		if ctx.Err() != nil {
			return GetBlockProductionResp{}, ctx.Err()
		}
		mlog.Log.FileOnlyf("rpc: getBlockProduction read slot history at rooted slot %d: %v", rooted.Slot, err)
		return GetBlockProductionResp{}, fmt.Errorf("slot history unavailable at rooted slot %d", rooted.Slot)
	}
	if !schedules.Current() {
		return GetBlockProductionResp{}, fmt.Errorf("leader schedule changed while reading rooted slot history")
	}

	firstSlot := rpcServer.epochSchedule.FirstSlotInEpoch(rpcServer.epochSchedule.GetEpoch(rooted.Slot))
	if config.firstSlot != nil {
		firstSlot = *config.firstSlot
	}
	lastSlot := rooted.Slot
	if config.lastSlot != nil {
		lastSlot = *config.lastSlot
	}
	if lastSlot < firstSlot {
		return GetBlockProductionResp{}, &InvalidParamsError{Message: fmt.Sprintf("lastSlot, %d, cannot be less than firstSlot, %d", lastSlot, firstSlot)}
	}

	history := &view.history
	oldest, newest, err := slotHistoryBounds(history)
	if err != nil {
		return GetBlockProductionResp{}, err
	}
	if firstSlot < oldest {
		return GetBlockProductionResp{}, &InvalidParamsError{Message: fmt.Sprintf("firstSlot, %d, is too small; min %d", firstSlot, oldest)}
	}
	if lastSlot > newest {
		return GetBlockProductionResp{}, &InvalidParamsError{Message: fmt.Sprintf("lastSlot, %d, is too large; max %d", lastSlot, newest)}
	}

	window := BlockProductionRange{FirstSlot: firstSlot, LastSlot: lastSlot}
	response := GetBlockProductionResp{Context: GetBalanceRespContext{APIVersion: apiVersion(), Slot: rooted.Slot}}
	if config.identity == nil {
		if cached := view.production.Load(); cached != nil && cached.Range == window {
			response.Value = BlockProductionResults{ByIdentity: maps.Clone(cached.ByIdentity), Range: window}
			return response, nil
		}
	}

	counts := make(map[solana.PublicKey][2]uint64)
	// Consecutive slots often share a leader. Update the map once per run.
	var current solana.PublicKey
	var run [2]uint64
	for slot := firstSlot; ; slot++ {
		if err := ctx.Err(); err != nil {
			return GetBlockProductionResp{}, err
		}
		leaders := schedules.ForEpoch(rpcServer.epochSchedule.GetEpoch(slot))
		if leaders == nil {
			return GetBlockProductionResp{}, fmt.Errorf("leader schedule unavailable for slot %d", slot)
		}
		leader, ok := leaders.LeaderForSlot(slot)
		if !ok {
			return GetBlockProductionResp{}, fmt.Errorf("leader schedule unavailable for slot %d", slot)
		}
		if config.identity == nil || leader == *config.identity {
			if run[0] == 0 || leader != current {
				if run[0] != 0 {
					counts[current] = run
				}
				current, run = leader, counts[leader]
			}
			run[0]++
			if slotHistoryContains(history, slot) {
				run[1]++
			}
		}
		if slot == lastSlot {
			break
		}
	}

	if run[0] != 0 {
		counts[current] = run
	}

	byIdentity := make(map[string][2]uint64, len(counts))
	for leader, totals := range counts {
		byIdentity[leader.String()] = totals
	}
	// Retain one bounded, unfiltered range on this exact bank and schedule.
	// Callers own their response maps and may mutate them.
	if config.identity == nil && len(byIdentity) <= 4096 {
		view.production.Store(&BlockProductionResults{ByIdentity: maps.Clone(byIdentity), Range: window})
	}
	response.Value = BlockProductionResults{ByIdentity: byIdentity, Range: window}
	return response, nil
}

func parseBlockProductionConfig(params []interface{}) (getBlockProductionConfig, error) {
	var config getBlockProductionConfig
	if len(params) > 1 {
		return config, &InvalidParamsError{Message: "getBlockProduction accepts at most one config object"}
	}
	if len(params) == 0 || params[0] == nil {
		return config, nil
	}
	values, ok := params[0].(map[string]interface{})
	if !ok {
		return config, &InvalidParamsError{Message: "invalid getBlockProduction config"}
	}
	if err := validateRootedCommitment(values["commitment"]); err != nil {
		return config, err
	}
	if raw, exists := values["identity"]; exists && raw != nil {
		value, ok := raw.(string)
		if !ok {
			return config, &InvalidParamsError{Message: "invalid identity"}
		}
		identity, err := parseRPCPubkey(value)
		if err != nil {
			return config, &InvalidParamsError{Message: "invalid identity"}
		}
		config.identity = &identity
	}
	if raw, exists := values["range"]; exists && raw != nil {
		rangeValues, ok := raw.(map[string]interface{})
		if !ok {
			return config, &InvalidParamsError{Message: "invalid range"}
		}
		first, exists := rangeValues["firstSlot"]
		if !exists {
			return config, &InvalidParamsError{Message: "range requires firstSlot"}
		}
		firstSlot, err := rpcUint64(first, "firstSlot")
		if err != nil {
			return config, err
		}
		config.firstSlot = &firstSlot
		if last, exists := rangeValues["lastSlot"]; exists && last != nil {
			lastSlot, err := rpcUint64(last, "lastSlot")
			if err != nil {
				return config, err
			}
			config.lastSlot = &lastSlot
		}
	}
	return config, nil
}

func rpcUint64(raw interface{}, name string) (uint64, error) {
	value, ok := raw.(json.Number)
	if !ok {
		return 0, &InvalidParamsError{Message: fmt.Sprintf("invalid %s", name)}
	}
	parsed, err := strconv.ParseUint(string(value), 10, 64)
	if err != nil {
		return 0, &InvalidParamsError{Message: fmt.Sprintf("invalid %s", name)}
	}
	return parsed, nil
}

func slotHistoryBounds(history *sealevel.SysvarSlotHistory) (uint64, uint64, error) {
	if history == nil || history.Bits.Len == 0 || history.Bits.Bits.BlocksLen == 0 || len(history.Bits.Bits.Blocks) < int(history.Bits.Bits.BlocksLen) || history.NextSlot == 0 {
		return 0, 0, fmt.Errorf("node has no usable slot history")
	}
	return history.NextSlot - min(history.NextSlot, history.Bits.Len), history.NextSlot - 1, nil
}

func slotHistoryContains(history *sealevel.SysvarSlotHistory, slot uint64) bool {
	block := (slot / 64) % history.Bits.Bits.BlocksLen
	return history.Bits.Bits.Blocks[block]&(uint64(1)<<(slot%64)) != 0
}
