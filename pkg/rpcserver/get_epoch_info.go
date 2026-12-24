package rpcserver

import (
	"context"
	"fmt"

	"github.com/filecoin-project/go-jsonrpc"
)

type GetEpochInfoResp struct {
	AbsoluteSlot uint64 `json:"absoluteSlot"`
	BlockHeight  uint64 `json:"blockHeight"`
	Epoch        uint64 `json:"epoch"`
	SlotIndex    uint64 `json:"slotIndex"`
	SlotsInEpoch uint64 `json:"slotsInEpoch"`
	// TransactionCount is null as of a past slot, where it is not recorded.
	TransactionCount *uint64 `json:"transactionCount"`
}

func (rpcServer *RpcServer) GetEpochInfo(ctx context.Context, p jsonrpc.RawParams) (GetEpochInfoResp, error) {
	conf, err := scalarConfig(ctx, "getEpochInfo", p)
	if err != nil {
		return GetEpochInfoResp{}, err
	}
	if rpcServer.epochSchedule == nil {
		return GetEpochInfoResp{}, fmt.Errorf("node has no epoch schedule available")
	}
	if bank, err := rpcServer.pinnedBank(ctx, conf); err != nil {
		return GetEpochInfoResp{}, err
	} else if bank != nil {
		return rpcServer.epochInfoAt(bank.Slot, bank.BlockHeight, nil), nil
	}
	// One view carries slot, block height and transaction count of the same
	// completed bank; replay updates the process globals at different points.
	view, err := rpcServer.currentView(ctx, conf)
	if err != nil {
		return GetEpochInfoResp{}, err
	}
	count := view.TransactionCount
	return rpcServer.epochInfoAt(view.Slot, view.BlockHeight, &count), nil
}

func (rpcServer *RpcServer) epochInfoAt(slot, blockHeight uint64, transactionCount *uint64) GetEpochInfoResp {
	epoch, slotIndex := rpcServer.epochSchedule.GetEpochAndSlotIndex(slot)
	return GetEpochInfoResp{
		AbsoluteSlot:     slot,
		BlockHeight:      blockHeight,
		Epoch:            epoch,
		SlotIndex:        slotIndex,
		SlotsInEpoch:     rpcServer.epochSchedule.SlotsInEpoch(epoch),
		TransactionCount: transactionCount,
	}
}
