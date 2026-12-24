package rpcserver

import (
	"encoding/json"
	"fmt"

	"github.com/filecoin-project/go-jsonrpc"
)

// JSON-RPC error codes defined by the Solana JSON-RPC specification.
const (
	// -32602 is the JSON-RPC standard "Invalid params" code.
	rpcCodeInvalidParams jsonrpc.ErrorCode = -32602
	// -32002 is the Solana RPC SendTransactionPreflightFailure code.
	rpcCodeSendTransactionPreflightFailure jsonrpc.ErrorCode = -32002
	// -32004 identifies a block that is not available.
	rpcCodeBlockNotAvailable jsonrpc.ErrorCode = -32004
	// -32005 is the Solana RPC NodeUnhealthy error code.
	rpcCodeNodeUnhealthy jsonrpc.ErrorCode = -32005
	// -32016 is the Solana RPC MinContextSlotNotReached code.
	rpcCodeMinContextSlotNotReached       jsonrpc.ErrorCode = -32016
	rpcCodeBlockCleanedUp                 jsonrpc.ErrorCode = -32001
	rpcCodeEpochRewardsPeriodActive       jsonrpc.ErrorCode = -32017
	rpcCodeSlotSkipped                    jsonrpc.ErrorCode = -32007
	rpcCodeLeaderScheduleIdentityNotFound jsonrpc.ErrorCode = -32022
)

type leaderScheduleIdentityNotFound string

func (id leaderScheduleIdentityNotFound) Error() string {
	return "Node " + string(id) + " was not in the leader schedule for specified epoch"
}

// EpochRewardHistoryPrunedError identifies requests outside retained history.
type EpochRewardHistoryPrunedError struct {
	Message string
}

func (e *EpochRewardHistoryPrunedError) Error() string {
	return e.Message
}

func (e *EpochRewardHistoryPrunedError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{Code: rpcCodeBlockCleanedUp, Message: e.Error()}, nil
}

func (e *EpochRewardHistoryPrunedError) FromJSONRPCError(rpcErr jsonrpc.JSONRPCError) error {
	if rpcErr.Code != rpcCodeBlockCleanedUp {
		return fmt.Errorf("unexpected code %d for EpochRewardHistoryPrunedError", rpcErr.Code)
	}
	e.Message = rpcErr.Message
	return nil
}

// EpochRewardsPeriodActiveError reports the verified reward-distribution progress.
type EpochRewardsPeriodActiveError struct {
	Slot                       uint64 `json:"slot"`
	CurrentBlockHeight         uint64 `json:"currentBlockHeight"`
	RewardsCompleteBlockHeight uint64 `json:"rewardsCompleteBlockHeight"`
}

func (e *EpochRewardsPeriodActiveError) Error() string {
	return fmt.Sprintf("Epoch rewards period still active at slot %d", e.Slot)
}

func (e *EpochRewardsPeriodActiveError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{Code: rpcCodeEpochRewardsPeriodActive, Message: e.Error(), Data: e}, nil
}

func (e *EpochRewardsPeriodActiveError) FromJSONRPCError(rpcErr jsonrpc.JSONRPCError) error {
	if rpcErr.Code != rpcCodeEpochRewardsPeriodActive {
		return fmt.Errorf("unexpected code %d for EpochRewardsPeriodActiveError", rpcErr.Code)
	}
	raw, err := json.Marshal(rpcErr.Data)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, e)
}

var (
	_ jsonrpc.RPCErrorCodec = (*EpochRewardHistoryPrunedError)(nil)
	_ jsonrpc.RPCErrorCodec = (*EpochRewardsPeriodActiveError)(nil)
)

// EpochRewardHistoryUnavailableError distinguishes unknown history from no reward.
type EpochRewardHistoryUnavailableError struct {
	Epoch       uint64 `json:"epoch"`
	ContextSlot uint64 `json:"contextSlot"`
}

func (e *EpochRewardHistoryUnavailableError) Error() string {
	return fmt.Sprintf("Epoch reward history is unavailable for epoch %d", e.Epoch)
}

func (e *EpochRewardHistoryUnavailableError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{Code: rpcCodeBlockNotAvailable, Message: e.Error(), Data: e}, nil
}

func (e *EpochRewardHistoryUnavailableError) FromJSONRPCError(rpcErr jsonrpc.JSONRPCError) error {
	if rpcErr.Code != rpcCodeBlockNotAvailable {
		return fmt.Errorf("unexpected code %d for EpochRewardHistoryUnavailableError", rpcErr.Code)
	}
	raw, err := json.Marshal(rpcErr.Data)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, e)
}

type NodeUnhealthyError struct {
	NumSlotsBehind *uint64
}

func (e *NodeUnhealthyError) Error() string {
	if e.NumSlotsBehind != nil {
		return fmt.Sprintf("Node is behind by %d slots", *e.NumSlotsBehind)
	}
	return "Node is unhealthy"
}

func (e *NodeUnhealthyError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{
		Code:    rpcCodeNodeUnhealthy,
		Message: e.Error(),
		Data: struct {
			NumSlotsBehind *uint64 `json:"numSlotsBehind"`
		}{NumSlotsBehind: e.NumSlotsBehind},
	}, nil
}

func (e *NodeUnhealthyError) FromJSONRPCError(rpcErr jsonrpc.JSONRPCError) error {
	if rpcErr.Code != rpcCodeNodeUnhealthy {
		return fmt.Errorf("unexpected code %d for NodeUnhealthyError", rpcErr.Code)
	}
	if rpcErr.Data == nil {
		e.NumSlotsBehind = nil
		return nil
	}
	raw, err := json.Marshal(rpcErr.Data)
	if err != nil {
		return fmt.Errorf("re-encoding NodeUnhealthyError data: %w", err)
	}
	var payload struct {
		NumSlotsBehind *uint64 `json:"numSlotsBehind"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return fmt.Errorf("decoding NodeUnhealthyError data: %w", err)
	}
	e.NumSlotsBehind = payload.NumSlotsBehind
	return nil
}

type MinContextSlotNotReachedError struct {
	ContextSlot uint64
}

func (e *MinContextSlotNotReachedError) Error() string {
	return "Minimum context slot has not been reached"
}

func (e *MinContextSlotNotReachedError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{
		Code:    rpcCodeMinContextSlotNotReached,
		Message: e.Error(),
		Data:    map[string]uint64{"contextSlot": e.ContextSlot},
	}, nil
}

func (e *MinContextSlotNotReachedError) FromJSONRPCError(rpcErr jsonrpc.JSONRPCError) error {
	if rpcErr.Code != rpcCodeMinContextSlotNotReached {
		return fmt.Errorf("unexpected code %d for MinContextSlotNotReachedError", rpcErr.Code)
	}
	if rpcErr.Data == nil {
		return nil
	}
	// `Data` is interface{}; round-trip through JSON to read camelCase.
	raw, err := json.Marshal(rpcErr.Data)
	if err != nil {
		return fmt.Errorf("re-encoding MinContextSlotNotReachedError data: %w", err)
	}
	var payload struct {
		ContextSlot uint64 `json:"contextSlot"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return fmt.Errorf("decoding MinContextSlotNotReachedError data: %w", err)
	}
	e.ContextSlot = payload.ContextSlot
	return nil
}

type InvalidParamsError struct {
	Message string
}

type SlotSkippedError struct {
	Slot uint64
}

type BlockNotAvailableError struct {
	Slot uint64
}

func (e *BlockNotAvailableError) Error() string {
	return fmt.Sprintf("Block not available for slot %d", e.Slot)
}

func (e *BlockNotAvailableError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{Code: rpcCodeBlockNotAvailable, Message: e.Error()}, nil
}

func (e *BlockNotAvailableError) FromJSONRPCError(rpcErr jsonrpc.JSONRPCError) error {
	if rpcErr.Code != rpcCodeBlockNotAvailable {
		return fmt.Errorf("unexpected code %d for BlockNotAvailableError", rpcErr.Code)
	}
	return nil
}

func (e *SlotSkippedError) Error() string {
	return fmt.Sprintf("Slot %d was skipped", e.Slot)
}

func (e *SlotSkippedError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{Code: rpcCodeSlotSkipped, Message: e.Error()}, nil
}

func (e *SlotSkippedError) FromJSONRPCError(rpcErr jsonrpc.JSONRPCError) error {
	if rpcErr.Code != rpcCodeSlotSkipped {
		return fmt.Errorf("unexpected code %d for SlotSkippedError", rpcErr.Code)
	}
	return nil
}

func (e *InvalidParamsError) Error() string { return e.Message }

func (e *InvalidParamsError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{
		Code:    rpcCodeInvalidParams,
		Message: e.Message,
	}, nil
}

func (e *InvalidParamsError) FromJSONRPCError(rpcErr jsonrpc.JSONRPCError) error {
	if rpcErr.Code != rpcCodeInvalidParams {
		return fmt.Errorf("unexpected code %d for InvalidParamsError", rpcErr.Code)
	}
	e.Message = rpcErr.Message
	return nil
}

type SendTransactionPreflightFailureError struct {
	Message string
	Result  SimulateTransactionRespValue
}

func (e *SendTransactionPreflightFailureError) Error() string { return e.Message }

func (e *SendTransactionPreflightFailureError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{
		Code:    rpcCodeSendTransactionPreflightFailure,
		Message: e.Message,
		Data:    e.Result,
	}, nil
}

func (e *SendTransactionPreflightFailureError) FromJSONRPCError(rpcErr jsonrpc.JSONRPCError) error {
	if rpcErr.Code != rpcCodeSendTransactionPreflightFailure {
		return fmt.Errorf("unexpected code %d for SendTransactionPreflightFailureError", rpcErr.Code)
	}
	e.Message = rpcErr.Message
	if rpcErr.Data == nil {
		e.Result = SimulateTransactionRespValue{}
		return nil
	}
	raw, err := json.Marshal(rpcErr.Data)
	if err != nil {
		return fmt.Errorf("re-encoding SendTransactionPreflightFailureError data: %w", err)
	}
	if err := json.Unmarshal(raw, &e.Result); err != nil {
		return fmt.Errorf("decoding SendTransactionPreflightFailureError data: %w", err)
	}
	return nil
}

func rpcErrorRegistry() jsonrpc.Errors {
	errs := jsonrpc.NewErrors()
	errs.Register(rpcCodeInvalidParams, new(*InvalidParamsError))
	errs.Register(rpcCodeSendTransactionPreflightFailure, new(*SendTransactionPreflightFailureError))
	errs.Register(rpcCodeBlockNotAvailable, new(*BlockNotAvailableError))
	errs.Register(rpcCodeNodeUnhealthy, new(*NodeUnhealthyError))
	errs.Register(rpcCodeMinContextSlotNotReached, new(*MinContextSlotNotReachedError))
	errs.Register(rpcCodeLeaderScheduleIdentityNotFound, new(leaderScheduleIdentityNotFound))
	errs.Register(rpcCodeSlotSkipped, new(*SlotSkippedError))
	return errs
}

// methodNotServedError is a method this node's rpc.serve level leaves off.
type methodNotServedError struct{ method, level string }

func (e *methodNotServedError) Error() string {
	return e.method + " is not served by this node; it requires rpc.serve " + e.level + " or above"
}

func (e *methodNotServedError) ToJSONRPCError() (jsonrpc.JSONRPCError, error) {
	return jsonrpc.JSONRPCError{Code: -32601, Message: e.Error()}, nil
}

func (e *methodNotServedError) FromJSONRPCError(jerr jsonrpc.JSONRPCError) error {
	if jerr.Code != -32601 {
		return fmt.Errorf("unexpected code %d for methodNotServedError", jerr.Code)
	}
	return nil
}

var _ jsonrpc.RPCErrorCodec = (*methodNotServedError)(nil)
