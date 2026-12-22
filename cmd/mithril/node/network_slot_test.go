package node

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/stretchr/testify/require"
)

func TestNetworkSlotFromAMithrilPeer(t *testing.T) {
	serve := func(answers map[string]string) string {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct {
				ID     any
				Method string
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			id, _ := json.Marshal(req.ID)
			answer, ok := answers[req.Method]
			if !ok {
				answer = `"error":{"code":-32601,"message":"method not found"}`
			}
			fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,%s}`, id, answer)
		}))
		t.Cleanup(s.Close)
		return s.URL
	}
	agave := serve(map[string]string{"getSlot": `"result":70`, "getEpochInfo": `"result":{"absoluteSlot":99}`})
	mithril := serve(map[string]string{"getEpochInfo": `"result":{"absoluteSlot":80}`})
	starting := serve(map[string]string{"getEpochInfo": `"result":{"absoluteSlot":0}`})
	unhealthy := serve(map[string]string{"getSlot": `"error":{"code":-32005,"message":"node is behind"}`, "getEpochInfo": `"result":{"absoluteSlot":99}`})

	slot, err := queryWallClockSeedSlot(context.Background(), []string{agave})
	require.NoError(t, err)
	require.Equal(t, uint64(70), slot, "getSlot is used where it exists")
	slot, err = queryWallClockSeedSlot(context.Background(), []string{starting, agave, mithril})
	require.NoError(t, err)
	require.Equal(t, uint64(80), slot)
	slot, err = queryCurrentSlot(context.Background(), []string{mithril})
	require.NoError(t, err)
	require.Equal(t, uint64(80), slot)
	for _, endpoint := range []string{starting, unhealthy} {
		_, err = queryWallClockSeedSlot(context.Background(), []string{endpoint})
		require.Error(t, err, "no other failure is papered over")
	}
}

func TestBeyondKnownLeaders(t *testing.T) {
	schedule := &sealevel.SysvarEpochSchedule{SlotsPerEpoch: 128, LeaderScheduleSlotOffset: 128}
	require.Empty(t, beyondKnownLeaders(schedule, 237, 383), "epoch 1 knows the leaders of epoch 2")
	require.Contains(t, beyondKnownLeaders(schedule, 237, 384), "only to slot 383")
	require.Contains(t, beyondKnownLeaders(schedule, 237, 426), "snapshot of epoch 2 or later")
	require.Empty(t, beyondKnownLeaders(schedule, 256, 426))
}
