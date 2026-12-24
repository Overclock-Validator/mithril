package rpcserver

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/safemath"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

const maxInflationRewardAddresses = 32

type inflationRewardConfig struct {
	Commitment     string  `json:"commitment"`
	Epoch          *uint64 `json:"epoch"`
	MinContextSlot *uint64 `json:"minContextSlot"`
}

// InflationRewardResp is one getInflationReward result entry.
type InflationRewardResp struct {
	Epoch             uint64  `json:"epoch"`
	EffectiveSlot     uint64  `json:"effectiveSlot"`
	Amount            uint64  `json:"amount"`
	BlockRewardAmount *uint64 `json:"blockRewardAmount"`
	PostBalance       uint64  `json:"postBalance"`
	Commission        *uint8  `json:"commission"`
}

// GetInflationReward reads verified canonical rewards. On Alpenglow, confirmed
// and finalized share this view, which may precede the durable checkpoint.
// The recovery lock pins its slot, epoch, coverage and records for this request.
func (rpcServer *RpcServer) GetInflationReward(ctx context.Context, p jsonrpc.RawParams) ([]*InflationRewardResp, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	params, err := decodeBoundedParams(p, maxStandardRPCParamsBytes, maxStandardRPCParamElements)
	if err != nil || len(params) < 1 || len(params) > 2 {
		return nil, &InvalidParamsError{Message: "getInflationReward requires addresses and optional config"}
	}
	addresses, over, err := decodeBoundedStringArray(params[0], maxInflationRewardAddresses)
	if over {
		return nil, &InvalidParamsError{Message: fmt.Sprintf("Too many inputs provided; max %d", maxInflationRewardAddresses)}
	}
	if err != nil || addresses == nil {
		return nil, &InvalidParamsError{Message: "invalid getInflationReward addresses"}
	}
	pubkeys := make([]solana.PublicKey, len(addresses))
	for i, address := range addresses {
		pk, err := parseRPCPubkey(address)
		if err != nil {
			return nil, &InvalidParamsError{Message: "invalid address"}
		}
		pubkeys[i] = pk
	}

	config := inflationRewardConfig{Commitment: "finalized"}
	if len(params) == 2 && string(params[1]) != "null" {
		if err := json.Unmarshal(params[1], &config); err != nil {
			return nil, &InvalidParamsError{Message: "invalid getInflationReward config"}
		}
		if config.Commitment == "" {
			config.Commitment = "finalized"
		}
	}
	if config.Commitment != "confirmed" && config.Commitment != "finalized" {
		return nil, &InvalidParamsError{Message: "getInflationReward requires confirmed or finalized commitment"}
	}

	rpcServer.historyRecoveryMu.RLock()
	defer rpcServer.historyRecoveryMu.RUnlock()
	if rpcServer.historyRecoveryPending {
		return nil, fmt.Errorf("RPC history is unavailable during account recovery")
	}
	if rpcServer.epochRewards == nil {
		return nil, fmt.Errorf("node has no retained epoch reward history")
	}
	if rpcServer.epochSchedule == nil {
		return nil, fmt.Errorf("node has no epoch schedule available")
	}

	contextSlot := rpcServer.epochRewards.PublishedSlot()
	// A snapshot supplies the bank context before the first fold, but no
	// reward history. Never advance the store's watermark from the bank.
	if contextSlot == 0 {
		if bank, ok := rpcServer.getRootedBankState(); ok {
			contextSlot = bank.Slot
		}
	}
	if config.MinContextSlot != nil && contextSlot < *config.MinContextSlot {
		return nil, &MinContextSlotNotReachedError{ContextSlot: contextSlot}
	}
	epoch := rpcServer.epochSchedule.GetEpoch(contextSlot)
	if config.Epoch != nil {
		epoch = *config.Epoch
	} else if epoch > 0 {
		epoch--
	}

	result := make([]*InflationRewardResp, len(addresses))
	available := rpcServer.epochRewards.EpochPublished(epoch)
	distribution, distributing := rpcServer.epochRewards.PublishedDistribution(epoch)
	var unavailable error = &EpochRewardHistoryUnavailableError{Epoch: epoch, ContextSlot: contextSlot}
	boundary := rpcServer.epochSchedule.FirstSlotInEpoch(safemath.SaturatingAddU64(epoch, 1))
	if boundary < rpcServer.epochRewards.FirstRetainedSlot() {
		unavailable = &EpochRewardHistoryPrunedError{Message: fmt.Sprintf("Reward history for slot %d has been cleaned up", boundary)}
	}
	if len(addresses) == 0 && !available && !distributing {
		return nil, unavailable
	}
	for index, address := range addresses {
		record, ok := rpcServer.epochRewards.GetPublished(epoch, address)
		if !ok {
			if !available {
				if !distributing {
					return nil, unavailable
				}
				partition := rewards.CalculateRewardPartitionForPubkey(pubkeys[index], distribution.ParentBlockhash, distribution.NumPartitions)
				partitionHeight := safemath.SaturatingAddU64(distribution.StartingBlockHeight, partition)
				if distribution.BlockHeight < partitionHeight {
					return nil, &EpochRewardsPeriodActiveError{
						Slot: contextSlot, CurrentBlockHeight: distribution.BlockHeight,
						RewardsCompleteBlockHeight: safemath.SaturatingAddU64(distribution.StartingBlockHeight, distribution.NumPartitions),
					}
				}
			}
			continue
		}
		result[index] = &InflationRewardResp{
			Epoch: record.Epoch, EffectiveSlot: record.EffectiveSlot,
			Amount: record.Amount, PostBalance: record.PostBalance, Commission: record.Commission,
		}
	}
	return result, nil
}
