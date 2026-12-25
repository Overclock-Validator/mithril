package node

import (
	"context"
	"errors"
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	solrpc "github.com/gagliardetto/solana-go/rpc"
	"github.com/gagliardetto/solana-go/rpc/jsonrpc"
)

const rpcMethodNotFound = -32601

// networkSlot asks an RPC endpoint for its slot. The peers of an independent
// network are Mithril nodes, whose RPC has no getSlot. Their getEpochInfo gives
// the slot in replay, which is never behind the confirmed one, so a voting
// cutoff derived from it is never too early.
func networkSlot(ctx context.Context, endpoint string, commitment solrpc.CommitmentType) (uint64, error) {
	client := solrpc.New(endpoint)
	slot, err := client.GetSlot(ctx, commitment)
	var refused *jsonrpc.RPCError
	if !errors.As(err, &refused) || refused.Code != rpcMethodNotFound {
		return slot, err
	}
	info, err := client.GetEpochInfo(ctx, commitment)
	if err != nil {
		return 0, err
	}
	if info.AbsoluteSlot == 0 {
		return 0, fmt.Errorf("%s has not replayed a block yet", endpoint)
	}
	return info.AbsoluteSlot, nil
}

// beyondKnownLeaders explains why a node whose state is too old would wait
// forever. It knows the leaders of its own epoch and the next one, and ignores
// every block it cannot check against a leader. Empty if the state is recent
// enough.
func beyondKnownLeaders(schedule *sealevel.SysvarEpochSchedule, stateSlot, networkSlot uint64) string {
	last := schedule.FirstSlotInEpoch(schedule.LeaderScheduleEpoch(stateSlot)+1) - 1
	if networkSlot <= last {
		return ""
	}
	return fmt.Sprintf("this node's state is at slot %d (epoch %d) and the network is at slot %d (epoch %d). It knows the leaders only to slot %d, so it cannot follow. "+
		"Start again from a snapshot of epoch %d or later, in an empty accounts directory",
		stateSlot, schedule.GetEpoch(stateSlot), networkSlot, schedule.GetEpoch(networkSlot), last, schedule.GetEpoch(networkSlot)-1)
}
