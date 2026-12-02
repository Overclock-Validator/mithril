package replay

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/blockstream"
	"github.com/Overclock-Validator/mithril/pkg/gossip"
)

func TestProgressGossipObserverFencesAbandonedSources(t *testing.T) {
	var disabled *Progress
	disabled.SetGossipObserver(nil)
	disabled.observeSourceGossip(nil, nil)
	p := &Progress{}
	var attached []*gossip.Client
	p.SetGossipObserver(func(client *gossip.Client) { attached = append(attached, client) })
	first := blockstream.NewBlockSource(&blockstream.BlockSourceOpts{DisableRPCBlockFetch: true})
	second := blockstream.NewBlockSource(&blockstream.BlockSourceOpts{DisableRPCBlockFetch: true})
	t.Cleanup(first.Stop)
	t.Cleanup(second.Stop)
	client, replacement := &gossip.Client{}, &gossip.Client{}
	p.begin(1, nil)
	p.sourceStarted(first)
	p.observeSourceGossip(first, client)
	if len(attached) != 1 || attached[0] != client {
		t.Fatal("current source client was not attached")
	}
	p.begin(2, nil)
	p.observeSourceGossip(first, client)
	p.observeSourceGossip(first, replacement)
	if len(attached) != 1 {
		t.Fatal("a reset source attached after its attempt ended")
	}
	p.attachSource(first)
	if len(attached) != 2 || attached[1] != replacement {
		t.Fatal("reattachment did not publish the retained source's latest client")
	}
	p.attachSource(nil)
	p.observeSourceGossip(first, client)
	p.sourceStarted(second)
	p.observeSourceGossip(first, client)
	p.observeSourceGossip(second, replacement)
	p.sourceStarted(nil)
	p.observeSourceGossip(second, replacement)
	if len(attached) != 3 || attached[2] != replacement {
		t.Fatal("source replacement lost the observer or detached a newer client")
	}
}

func TestProgressGossipObserverOrdersReplacement(t *testing.T) {
	p := &Progress{}
	first := blockstream.NewBlockSource(&blockstream.BlockSourceOpts{DisableRPCBlockFetch: true})
	second := blockstream.NewBlockSource(&blockstream.BlockSourceOpts{DisableRPCBlockFetch: true})
	t.Cleanup(first.Stop)
	t.Cleanup(second.Stop)
	client, replacement := &gossip.Client{}, &gossip.Client{}
	entered, release, attached := make(chan struct{}), make(chan struct{}), make(chan *gossip.Client, 2)
	p.SetGossipObserver(func(current *gossip.Client) {
		if p.gossipMu.TryLock() {
			p.gossipMu.Unlock()
			t.Error("attachment is not ordered against source replacement")
		}
		if current == client {
			close(entered)
			<-release
		}
		attached <- current
	})
	p.sourceStarted(first)
	oldDone := make(chan struct{})
	go func() { defer close(oldDone); p.observeSourceGossip(first, client) }()
	<-entered
	replaced := make(chan struct{})
	go func() { defer close(replaced); p.sourceStarted(second) }()
	close(release)
	<-oldDone
	<-replaced
	p.observeSourceGossip(first, client)
	p.observeSourceGossip(second, replacement)
	if len(attached) != 2 || <-attached != client || <-attached != replacement {
		t.Fatal("an abandoned source replaced the current client")
	}
}

func TestNetworkDetailsStartupOptionSurvivesSourceReplacement(t *testing.T) {
	var absent *Progress
	absent.EnableNetworkDetails()
	var p Progress
	if p.networkDetails {
		t.Fatal("network details defaulted on")
	}
	p.EnableNetworkDetails()
	for range 2 {
		p.begin(1, nil)
		p.rewound()
		if !p.networkDetails {
			t.Fatal("attempt/rewind reset startup option")
		}
		s := &blockstream.BlockSource{}
		p.sourceStarted(s)
		if !p.networkDetails || p.source.Load() != s {
			t.Fatal("source replacement lost startup option")
		}
		p.sourceStarted(nil)
		if !p.networkDetails || p.source.Load() != nil {
			t.Fatal("source detach reset startup option")
		}
	}
}
