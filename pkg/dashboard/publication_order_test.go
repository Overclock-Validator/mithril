package dashboard

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/time/rate"
)

// cacheReadOrder checks the handler's initial selection; nested admission
// callbacks recheck that selection rather than replacing its two reads.
func cacheReadOrder(t *testing.T, file, receiver, method string) []string {
	t.Helper()
	parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var reads []string
	found := false
	for _, declaration := range parsed.Decls {
		fn, ok := declaration.(*ast.FuncDecl)
		if !ok || fn.Name.Name != method || fn.Recv == nil {
			continue
		}
		pointer, ok := fn.Recv.List[0].Type.(*ast.StarExpr)
		if !ok {
			continue
		}
		name, ok := pointer.X.(*ast.Ident)
		if !ok || name.Name != receiver {
			continue
		}
		found = true
		ast.Inspect(fn.Body, func(node ast.Node) bool {
			if _, ok := node.(*ast.FuncLit); ok {
				return false
			}
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			method, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			owner, ok := method.X.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if method.Sel.Name == "Load" && (owner.Sel.Name == "latest" || owner.Sel.Name == "failure") {
				reads = append(reads, owner.Sel.Name)
			}
			if method.Sel.Name == "lookup" && owner.Sel.Name == "cache" {
				reads = append(reads, "latest")
			}
			return true
		})
	}
	if !found {
		t.Fatalf("missing %s.%s in %s", receiver, method, file)
	}
	return reads
}

// retiredPublicationAllowed forces a successful replacement exactly between
// the two reads. Old data is failed before replacement and retired afterwards;
// there is no instant at which it is available during this request.
func retiredPublicationAllowed(order []string) bool {
	type publication struct{ generation int }
	old, next := &publication{generation: 1}, &publication{generation: 2}
	var latest atomic.Pointer[publication]
	var failure atomic.Pointer[struct{}]
	latest.Store(old)
	failure.Store(&struct{}{})
	firstRead, replaced, done := make(chan struct{}), make(chan struct{}), make(chan bool)
	go func() {
		var p *publication
		var f *struct{}
		for i, field := range order {
			if field == "latest" {
				p = latest.Load()
			} else {
				f = failure.Load()
			}
			if i == 0 {
				close(firstRead)
				<-replaced
			}
		}
		done <- p == old && f == nil
	}()
	<-firstRead
	latest.Store(next)
	failure.Store(nil)
	close(replaced)
	return <-done
}

func TestPublicationReadersCannotMixRetiredDataWithClearedFailure(t *testing.T) {
	if !retiredPublicationAllowed([]string{"latest", "failure"}) {
		t.Fatal("negative control did not reproduce the invalid interleaving")
	}
	for _, test := range []struct{ file, receiver, method string }{
		{"held_schedule_source.go", "heldScheduleSource", "serveHTTP"},
		{"held_schedule_reader.go", "heldScheduleReader", "serveHTTP"},
		{"rooted_history_reader.go", "rootedHistoryReader", "serveHTTP"},
		{"cache_detail_reader.go", "cacheDetailReader", "lookup"},
		{"storage_detail_reader.go", "storageDetailReader", "lookup"},
		{"network_detail_reader.go", "networkDetailReader", "lookup"},
		{"replay_detail_source.go", "replayDetailSource", "serveHTTP"},
	} {
		t.Run(test.receiver, func(t *testing.T) {
			order := cacheReadOrder(t, test.file, test.receiver, test.method)
			if !reflect.DeepEqual(order, []string{"failure", "latest"}) {
				t.Fatalf("publication/failure read order %v can mix publication lifetimes", order)
			}
			if retiredPublicationAllowed(order) {
				t.Fatal("a retired publication became available")
			}
		})
	}
	if order := cacheReadOrder(t, "network_node_reader.go", "networkDetailReader", "lookupNode"); len(order) != 0 {
		t.Fatalf("node projection must use its caller's failure/publication snapshot, not reload %v", order)
	}
}

// The reception lock pauses the real poll after the detail gates change and
// before the corresponding status frame is visible to HTTP admission.
func checkGateBeforeStatus[G any](t *testing.T, c *collector, family statusFamily, gate func() *G,
	stamp func(*G) statusStamp, publish func(*G), request func() *httptest.ResponseRecorder) {
	t.Helper()
	previous := c.latest.Load()
	previousStamp := previous.statusStamp(family)
	c.receptionGate.mu.Lock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.poll(context.Background(), time.Now().UTC())
	}()
	unlock := sync.OnceFunc(c.receptionGate.mu.Unlock)
	defer func() {
		unlock()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("paused status poll did not exit")
		}
	}()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	var next *G
	for next == nil || stamp(next) == previousStamp {
		select {
		case <-done:
			t.Fatal("poll exited before the paused publication")
		case <-deadline.C:
			t.Fatal("new detail gate was not published")
		case <-tick.C:
			next = gate()
		}
	}
	nextStamp := stamp(next)
	if !nextStamp.valid() || c.latest.Load() != previous {
		t.Fatal("test did not reach the gate-before-frame interval")
	}
	publish(next)
	if response := request(); response.Code != http.StatusServiceUnavailable || response.Header().Get(statusRemainingHeader) != "" {
		t.Fatalf("response crossed unmatched status publication: status=%d", response.Code)
	}
	unlock()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("status poll did not complete after release")
	}
	if frame := c.latest.Load(); frame == nil || frame == previous || frame.statusStamp(family) != nextStamp {
		t.Fatal("new status frame did not match the detail gate")
	}
	if response := request(); response.Code != http.StatusOK || response.Header().Get(statusRemainingHeader) == "" {
		t.Fatalf("matching response unavailable after publication: status=%d", response.Code)
	}
}

func TestCacheDetailPollPublishesGateBeforeStatus(t *testing.T) {
	path, body := fixtureFeed(t)
	c := newCollector(path)
	c.public, c.publicOptions = true, PublicOptions{Resources: true, CacheDetails: true, ReceptionHistory: true}
	t.Cleanup(c.client.CloseIdleConnections)

	snapshot, capture := cacheDetailFixture(time.Now())
	identityA, identityB := "identity-a", "identity-b"
	snapshot.IdentityKey = &identityA
	setFixture(t, body, snapshot)
	c.poll(context.Background(), time.Now().UTC())
	frameA, gateA := c.latest.Load(), c.cacheGate.Load()
	if frameA == nil || gateA == nil || !gateA.stamp.valid() || frameA.statusStamp(statusCache) != gateA.stamp {
		t.Fatal("initial status and cache gate were not published together")
	}
	now := time.Now()
	family, err := preparePublicCacheDetail(capture.Detail, now, now.Add(CacheDetailFreshFor))
	if err != nil {
		t.Fatal(err)
	}
	family.stamp = gateA.stamp
	r := &cacheDetailReader{gate: &c.cacheGate, limit: rate.NewLimiter(100, 100)}
	r.latest.Store(family)
	request := func() *httptest.ResponseRecorder {
		t.Helper()
		response := httptest.NewRecorder()
		r.serveHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/details/cache", nil),
			func(reply cacheDetailReply) (time.Duration, bool) { return c.admitCacheDetail(r, reply) })
		return response
	}
	if response := request(); response.Code != http.StatusOK {
		t.Fatalf("initial cache response: got %d, want 200", response.Code)
	}

	snapshot.IdentityKey = &identityB
	snapshot.SampledAt = time.Now().UTC()
	if !snapshot.SampledAt.After(capture.Detail.CapturedAt) {
		snapshot.SampledAt = capture.Detail.CapturedAt.Add(time.Nanosecond)
	}
	setFixture(t, body, snapshot)
	checkGateBeforeStatus(t, c, statusCache, c.cacheGate.Load,
		func(gate *cacheDetailGate) statusStamp { return gate.stamp },
		func(gateB *cacheDetailGate) {
			familyB := *family
			familyB.stamp = gateB.stamp
			r.latest.Store(&familyB)
			if reply := r.lookup(time.Now()); reply.status != http.StatusOK {
				t.Fatalf("new-gate cache selection: got %d, want 200", reply.status)
			}
		}, request)
}

func TestNetworkDetailPollPublishesGateBeforeStatus(t *testing.T) {
	path, body := fixtureFeed(t)
	c := newCollector(path)
	c.public, c.publicOptions = true, PublicOptions{Resources: true, NetworkDetails: true, ReceptionHistory: true}
	t.Cleanup(c.client.CloseIdleConnections)
	snapshot, capture := networkDetailFixture(time.Now())
	identityA, identityB := "identity-a", "identity-b"
	snapshot.IdentityKey = &identityA
	setFixture(t, body, snapshot)
	c.poll(context.Background(), time.Now().UTC())
	frameA, gateA := c.latest.Load(), c.networkGate.Load()
	if frameA == nil || gateA == nil || !gateA.stamp.valid() || frameA.statusStamp(statusNetwork) != gateA.stamp {
		t.Fatal("initial status and receiver gate were not published together")
	}
	now := time.Now()
	family, err := preparePublicNetworkDetail(capture.Detail, now, now.Add(NetworkDetailFreshFor))
	if err != nil {
		t.Fatal(err)
	}
	family.stamp, family.nodeStamp = gateA.stamp, gateA.nodeStamp
	r := &networkDetailReader{gate: &c.networkGate, limit: rate.NewLimiter(100, 100)}
	r.latest.Store(family)
	r.admit = func(reply networkDetailReply) (time.Duration, bool) {
		return c.admitNetworkDetail(r, reply, statusNetworkNode)
	}
	request := func() *httptest.ResponseRecorder {
		t.Helper()
		response := httptest.NewRecorder()
		r.serveHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v1/details/network", nil))
		return response
	}
	if response := request(); response.Code != http.StatusOK {
		t.Fatalf("initial network response: got %d, want 200", response.Code)
	}
	snapshot.IdentityKey, snapshot.SampledAt = &identityB, time.Now().UTC()
	if !snapshot.SampledAt.After(capture.Detail.UpdatedAt) {
		snapshot.SampledAt = capture.Detail.UpdatedAt.Add(time.Nanosecond)
	}
	setFixture(t, body, snapshot)
	checkGateBeforeStatus(t, c, statusNetwork, c.networkGate.Load,
		func(gate *networkDetailGate) statusStamp { return gate.stamp },
		func(gateB *networkDetailGate) {
			familyB := *family
			familyB.stamp, familyB.nodeStamp = gateB.stamp, gateB.nodeStamp
			r.latest.Store(&familyB)
			if reply := r.lookup(time.Now()); reply.status != http.StatusOK {
				t.Fatalf("new-gate network selection: got %d, want 200", reply.status)
			}
		}, request)
}

func TestLocalPeerPollPublishesGateBeforeStatus(t *testing.T) {
	path, body := fixtureFeed(t)
	c := newCollector(path)
	c.public, c.publicOptions = true, PublicOptions{LocalPeers: true, ReceptionHistory: true}
	t.Cleanup(c.client.CloseIdleConnections)
	now := time.Now()
	snapshot := testSnapshot(now.UTC())
	identityA, identityB := "identity-a", "identity-b"
	snapshot.IdentityKey = &identityA
	detail := localPeerTestDetail(1)
	snapshot.GenesisHash = detail.Binding.GenesisHash
	detail.Binding = NodeNetworkBinding{RunID: snapshot.RunID, NodeStartedAt: snapshot.StartedAt, GenesisHash: snapshot.GenesisHash}
	detail.ClientStartedAt, detail.RunStartedAt = snapshot.StartedAt, snapshot.StartedAt
	detail.CapturedAt, detail.SampledAt, detail.Rows[0].ObservedAt = now.UTC(), now.UTC(), now.UTC()
	prepared, err := PrepareLocalPeers(detail)
	if err != nil {
		t.Fatal(err)
	}
	setFixture(t, body, snapshot)
	c.poll(context.Background(), time.Now().UTC())
	frameA, gateA := c.latest.Load(), c.localPeerGate.Load()
	if frameA == nil || gateA == nil || frameA.statusStamp(statusPeers) != (statusStamp{gateA.nodeEpoch, gateA.revision}) {
		t.Fatal("initial status and peer gate were not published together")
	}
	r := &localPeerReader{gate: &c.localPeerGate, limit: rate.NewLimiter(100, 100), active: make(chan struct{}, 2)}
	publication := &localPeerPublication{body: prepared.Body(), binding: gateA.binding, nodeEpoch: gateA.nodeEpoch,
		revision: gateA.revision, freshUntil: time.Now().Add(30 * time.Second)}
	r.latest.Store(publication)
	r.admit = func(reply localPeerReply) (time.Duration, bool) { return c.admitLocalPeers(r, reply) }
	request := func() *httptest.ResponseRecorder {
		t.Helper()
		response := httptest.NewRecorder()
		r.serveHTTP(response, httptest.NewRequest(http.MethodGet, localPeerPublicPath, nil))
		return response
	}
	if response := request(); response.Code != http.StatusOK {
		t.Fatalf("initial peer response: got %d, want 200", response.Code)
	}
	snapshot.IdentityKey, snapshot.SampledAt = &identityB, time.Now().UTC()
	if !snapshot.SampledAt.After(now.UTC()) {
		snapshot.SampledAt = now.UTC().Add(time.Nanosecond)
	}
	setFixture(t, body, snapshot)
	checkGateBeforeStatus(t, c, statusPeers, c.localPeerGate.Load,
		func(gate *localPeerGate) statusStamp { return statusStamp{gate.nodeEpoch, gate.revision} },
		func(gateB *localPeerGate) {
			publicationB := *publication
			publicationB.nodeEpoch, publicationB.revision = gateB.nodeEpoch, gateB.revision
			r.latest.Store(&publicationB)
		}, request)
}
