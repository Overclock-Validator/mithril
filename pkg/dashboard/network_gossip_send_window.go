package dashboard

import (
	"encoding/json"
	"math"
	"time"
)

const networkGossipSendWindowHeader = "Mithril-Network-Gossip-Send-Window"
const networkGossipSendRemainingHeader = "Mithril-Network-Gossip-Send-Remaining-Milliseconds"

type gossipSendObservation struct {
	generation  uint64
	startedAt   time.Time
	sampledAt   time.Time
	counts      [3]uint64 // Pull requests, Push, Pull responses.
	freshUntil  time.Time
	conflicting bool
}

type gossipSendPublication struct {
	observation gossipSendObservation
	member      string
	freshUntil  time.Time
}

type gossipSendWindow struct {
	SchemaVersion       int       `json:"schema_version"`
	Scope               string    `json:"scope"`
	ClientGeneration    uint64    `json:"client_generation,string"`
	ClientStartedAt     time.Time `json:"client_started_at"`
	StartedAt           time.Time `json:"started_at"`
	SampledAt           time.Time `json:"sampled_at"`
	DurationNanoseconds uint64    `json:"duration_nanoseconds,string"`
	PullRequests        *uint64   `json:"tx_pull_requests,string,omitempty"`
	Push                *uint64   `json:"tx_push_messages,string,omitempty"`
	PullResponses       *uint64   `json:"tx_pull_responses,string,omitempty"`
}

// Only the existing collector builds this interval. The receiver and socket
// owners are irrelevant to cumulative counters scoped to the Gossip client.
func prepareGossipSendPublication(previous *nodeNetworkPublicFamily, d NodeNetworkDetail, now, until time.Time) gossipSendPublication {
	g := d.Gossip
	if g == nil || g.Scope != "gossip_client_totals" || g.ClientGeneration == 0 ||
		g.StartedAt.Before(d.Binding.NodeStartedAt) || g.SampledAt.Before(g.StartedAt) {
		return gossipSendPublication{}
	}
	until = minTime(until, g.SampledAt.Add(NetworkDetailFreshFor))
	if !until.After(now) || g.SampledAt.After(now.Add(time.Second)) {
		return gossipSendPublication{}
	}
	current := gossipSendObservation{
		generation: g.ClientGeneration, startedAt: g.StartedAt, sampledAt: g.SampledAt,
		counts: [3]uint64{math.MaxUint64, g.TxPushMessages, g.TxPullResponses}, freshUntil: until,
	}
	if g.TxPullRequests != nil {
		current.counts[0] = *g.TxPullRequests
	}
	next := gossipSendPublication{observation: current}
	if previous == nil || !sameNodeNetworkBinding(previous.binding, d.Binding) {
		return next
	}
	old := previous.gossipSend
	prior := old.observation
	if current.generation > prior.generation {
		return next
	}
	if current.generation < prior.generation || !current.startedAt.Equal(prior.startedAt) || current.sampledAt.Before(prior.sampledAt) ||
		current.sampledAt.Equal(prior.sampledAt) && current.counts != prior.counts {
		prior.conflicting = true
		return gossipSendPublication{observation: prior}
	}
	if current.sampledAt.Equal(prior.sampledAt) {
		old.observation.freshUntil = minTime(prior.freshUntil, until)
		old.freshUntil = minTime(old.freshUntil, until)
		return old
	}
	duration := current.sampledAt.Sub(prior.sampledAt)
	freshUntil := minTime(prior.freshUntil, until)
	if prior.conflicting || duration > NetworkDetailFreshFor || !freshUntil.After(now) {
		return next
	}
	var deltas [3]*uint64
	for i, total := range current.counts {
		if total != math.MaxUint64 && total >= prior.counts[i] {
			delta := total - prior.counts[i]
			deltas[i] = &delta
		}
	}
	if deltas == [3]*uint64{} {
		return next
	}
	encoded, err := json.Marshal(gossipSendWindow{
		SchemaVersion: 1, Scope: "gossip_client_local_sends", ClientGeneration: current.generation,
		ClientStartedAt: current.startedAt, StartedAt: prior.sampledAt, SampledAt: current.sampledAt, DurationNanoseconds: uint64(duration),
		PullRequests: deltas[0], Push: deltas[1], PullResponses: deltas[2],
	})
	if err == nil {
		next.member = `,"gossip_send_window":` + string(encoded)
		next.freshUntil = freshUntil
	}
	return next
}
