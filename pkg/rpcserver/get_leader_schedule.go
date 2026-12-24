package rpcserver

import (
	"context"
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

type getLeaderScheduleConfig struct {
	identity         *solana.PublicKey
	keyByVoteAccount bool
}

func (rpcServer *RpcServer) GetLeaderSchedule(ctx context.Context, p jsonrpc.RawParams) (map[string][]uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	params, err := decodeOptionalParams(p)
	if err != nil {
		return nil, &InvalidParamsError{Message: fmt.Sprintf("decoding params: %s", boundedErrorText(err.Error(), 128))}
	}
	if len(params) > 2 {
		return nil, &InvalidParamsError{Message: "getLeaderSchedule accepts an optional slot and config"}
	}
	schedules := global.CaptureLeaderSchedules()
	rooted, ok := rpcServer.getRootedBankState()
	if !ok {
		return nil, fmt.Errorf("node has no rooted bank available")
	}
	if !schedules.Current() {
		return nil, fmt.Errorf("leader schedule changed while selecting the rooted bank")
	}
	if rpcServer.epochSchedule == nil {
		return nil, fmt.Errorf("node has no epoch schedule available")
	}

	slot := rooted.Slot
	var rawConfig interface{}
	if len(params) > 0 && params[0] != nil {
		if _, ok := params[0].(map[string]interface{}); ok {
			if len(params) != 1 {
				return nil, &InvalidParamsError{Message: "leader schedule config cannot be provided twice"}
			}
			rawConfig = params[0]
		} else {
			value, err := rpcUint64(params[0], "slot")
			if err != nil {
				return nil, err
			}
			slot = value
		}
	}
	if len(params) == 2 {
		rawConfig = params[1]
	}
	config, err := parseLeaderScheduleConfig(rawConfig)
	if err != nil {
		return nil, err
	}
	if err := acquireTransportQueryResponse(ctx); err != nil {
		return nil, err
	}

	epoch := rpcServer.epochSchedule.GetEpoch(slot)
	leaders := schedules.ForEpoch(epoch)
	if leaders == nil {
		return nil, nil
	}
	firstSlot := rpcServer.epochSchedule.FirstSlotInEpoch(epoch)
	slotsInEpoch := rpcServer.epochSchedule.SlotsInEpoch(epoch)
	slotsByKey := make(map[solana.PublicKey][]uint64)
	for index := uint64(0); index < slotsInEpoch; index++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		scheduledSlot := firstSlot + index
		var leader, key solana.PublicKey
		var ok bool
		if config.keyByVoteAccount {
			leader, key, ok = leaders.LeaderForSlotWithVoteAccount(scheduledSlot)
			if !ok {
				if _, exists := leaders.LeaderForSlot(scheduledSlot); exists {
					return nil, fmt.Errorf("vote-account leader schedule unavailable for slot %d", scheduledSlot)
				}
				return nil, nil
			}
		} else {
			leader, ok = leaders.LeaderForSlot(scheduledSlot)
			if !ok {
				return nil, nil
			}
			key = leader
		}
		if config.identity != nil && leader != *config.identity {
			continue
		}
		slotsByKey[key] = append(slotsByKey[key], index)
	}
	if config.identity != nil && len(slotsByKey) == 0 {
		return nil, leaderScheduleIdentityNotFound(config.identity.String())
	}
	schedule := make(map[string][]uint64, len(slotsByKey))
	for key, slots := range slotsByKey {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		schedule[key.String()] = slots
	}
	return schedule, nil
}

func parseLeaderScheduleConfig(raw interface{}) (getLeaderScheduleConfig, error) {
	var config getLeaderScheduleConfig
	if raw == nil {
		return config, nil
	}
	values, ok := raw.(map[string]interface{})
	if !ok {
		return config, &InvalidParamsError{Message: "invalid getLeaderSchedule config"}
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
	if raw, exists := values["keyByVoteAccount"]; exists && raw != nil {
		value, ok := raw.(bool)
		if !ok {
			return config, &InvalidParamsError{Message: "invalid keyByVoteAccount"}
		}
		config.keyByVoteAccount = value
	}
	return config, nil
}
