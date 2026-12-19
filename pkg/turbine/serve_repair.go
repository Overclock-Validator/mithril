package turbine

import (
	"container/list"
	"context"
	"crypto/ed25519"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/gossip"
	"github.com/Overclock-Validator/mithril/pkg/identity"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	repairproto "github.com/Overclock-Validator/mithril/pkg/repair"
	"github.com/Overclock-Validator/mithril/pkg/sigverify"
	"github.com/gagliardetto/solana-go"
)

const (
	// One catching-up node may ask for about this many shreds a second. The
	// byte budget below bounds all sources together.
	serveRepairMaxRequestsPerSecond = 2000
	// Pings are answered with a signature, so they have limits of their own.
	serveRepairMaxPingsPerSecond    = 10
	serveRepairMaxAllPingsPerSecond = 1000
	// DefaultServeRepairBytesPerSecond matches Agave's outbound repair budget.
	DefaultServeRepairBytesPerSecond = 12_000_000
	// serveRepairMaxOrphanResponses is the slot count of an orphan answer.
	serveRepairMaxOrphanResponses = 11
	serveRepairRateLimitWindow    = time.Second
	serveRepairTimestampTolerance = 10 * time.Minute
	serveRepairRateLimitCleanup   = time.Minute
	serveRepairRateLimitIdle      = 30 * time.Second
	serveRepairMaxTrackedPeers    = 64 << 10
	serveRepairQueueDepth         = 4096
	serveRepairMaxWorkers         = 4
	serveRepairErrorLogInterval   = 10 * time.Second
)

// ServeRepairStats is the cumulative Solana serve-repair service picture.
type ServeRepairStats struct {
	Requests           uint64
	WindowIndex        uint64
	HighestWindowIndex uint64
	Orphan             uint64
	BlockID            uint64 // the three requests that name a block ID
	Served             uint64 // packets sent in answer, pings excluded
	Pings              uint64
	Pongs              uint64
	RateLimited        uint64
	OverBudget         uint64
	QueueDrops         uint64
	DropMalformed      uint64
	DropHeaderInvalid  uint64
	DropSignature      uint64
	DropUnverifiedPeer uint64
	DropNotFound       uint64
	DropStoreError     uint64
	DropOversized      uint64
	SendErrors         uint64
}

func (s ServeRepairStats) Dropped() uint64 {
	return s.QueueDrops + s.OverBudget + s.DropMalformed + s.DropHeaderInvalid + s.DropSignature +
		s.DropNotFound + s.DropStoreError + s.DropOversized + s.DropUnverifiedPeer
}

type serveRepairCounters struct {
	requests           atomic.Uint64
	windowIndex        atomic.Uint64
	highestWindowIndex atomic.Uint64
	orphan             atomic.Uint64
	blockID            atomic.Uint64
	served             atomic.Uint64
	pings              atomic.Uint64
	pongs              atomic.Uint64
	rateLimited        atomic.Uint64
	overBudget         atomic.Uint64
	queueDrops         atomic.Uint64
	dropMalformed      atomic.Uint64
	dropHeaderInvalid  atomic.Uint64
	dropSignature      atomic.Uint64
	dropUnverifiedPeer atomic.Uint64
	dropNotFound       atomic.Uint64
	dropStoreError     atomic.Uint64
	dropOversized      atomic.Uint64
	sendErrors         atomic.Uint64
}

type serveRepairPeerLimit struct {
	count       uint32
	windowStart time.Time
	lastSeen    time.Time
}

func (l *serveRepairPeerLimit) allow(now time.Time, limit uint32) bool {
	if l.windowStart.IsZero() || now.Sub(l.windowStart) >= serveRepairRateLimitWindow || now.Before(l.windowStart) {
		l.count = 0
		l.windowStart = now
	}
	l.lastSeen = now
	if l.count >= limit {
		return false
	}
	l.count++
	return true
}

type serveRepairRateLimitEntry struct {
	addr  netip.AddrPort
	limit serveRepairPeerLimit
}

// serveRepairRateLimits is an LRU-bounded per-peer limiter. A full table
// replaces its least-recently-used entry instead of rejecting every new peer;
// otherwise a spray of one packet per source address can turn the memory bound
// into a persistent admission lockout.
type serveRepairRateLimits struct {
	maxPeers    int
	perSecond   uint32
	peers       map[netip.AddrPort]*list.Element
	order       list.List
	lastCleanup time.Time
}

func newServeRepairRateLimits(maxPeers int, perSecond uint32, now time.Time) *serveRepairRateLimits {
	if maxPeers < 1 {
		maxPeers = 1
	}
	return &serveRepairRateLimits{
		maxPeers:    maxPeers,
		perSecond:   perSecond,
		peers:       make(map[netip.AddrPort]*list.Element, maxPeers),
		lastCleanup: now,
	}
}

func (r *serveRepairRateLimits) allow(addr netip.AddrPort, now time.Time) bool {
	r.cleanup(now)
	if element := r.peers[addr]; element != nil {
		entry := element.Value.(*serveRepairRateLimitEntry)
		allowed := entry.limit.allow(now, r.perSecond)
		r.order.MoveToBack(element)
		return allowed
	}

	if len(r.peers) >= r.maxPeers {
		// Reuse the oldest entry and list node. Once the table is warm, source
		// churn therefore cannot turn the bounded live set into allocation churn.
		element := r.order.Front()
		entry := element.Value.(*serveRepairRateLimitEntry)
		delete(r.peers, entry.addr)
		entry.addr = addr
		entry.limit = serveRepairPeerLimit{}
		allowed := entry.limit.allow(now, r.perSecond)
		r.peers[addr] = element
		r.order.MoveToBack(element)
		return allowed
	}
	entry := &serveRepairRateLimitEntry{addr: addr}
	allowed := entry.limit.allow(now, r.perSecond)
	r.peers[addr] = r.order.PushBack(entry)
	return allowed
}

func (r *serveRepairRateLimits) cleanup(now time.Time) {
	if now.Sub(r.lastCleanup) < serveRepairRateLimitCleanup && !now.Before(r.lastCleanup) {
		return
	}
	for element := r.order.Front(); element != nil; element = r.order.Front() {
		entry := element.Value.(*serveRepairRateLimitEntry)
		if !now.Before(entry.limit.lastSeen) && now.Sub(entry.limit.lastSeen) < serveRepairRateLimitIdle {
			break
		}
		r.remove(element)
	}
	r.lastCleanup = now
}

func (r *serveRepairRateLimits) remove(element *list.Element) {
	if element == nil {
		return
	}
	entry := element.Value.(*serveRepairRateLimitEntry)
	delete(r.peers, entry.addr)
	r.order.Remove(element)
}

// byteBudget is a token bucket holding at most one second of tokens.
type byteBudget struct {
	mu        sync.Mutex
	perSecond float64
	tokens    float64
	last      time.Time
}

func (b *byteBudget) take(n int, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if elapsed := now.Sub(b.last); elapsed > 0 {
		b.tokens = min(b.perSecond, b.tokens+elapsed.Seconds()*b.perSecond)
		b.last = now
	}
	if b.tokens < float64(n) {
		return false
	}
	b.tokens -= float64(n)
	return true
}

type serveRepairWork struct {
	signable  [repairproto.MaxRequestSignableSize]byte
	signature [ed25519.SignatureSize]byte
	signed    int // bytes of signable in use
	request   repairproto.Request
	addr      netip.AddrPort
}

// ServeRepairConfig describes the repair service.
type ServeRepairConfig struct {
	Addr string
	// Identity signs pings and pongs, and names the recipient requests must
	// address. It is read per packet, so an identity swap applies at once.
	Identity *identity.Holder
	// Store is replay's spool of verified shreds.
	Store *ShredSpool
	// History, if set, extends Store with older slots and produced blocks.
	History *RepairHistory
	// MaxBytesPerSecond bounds all answers together. Zero means
	// DefaultServeRepairBytesPerSecond.
	MaxBytesPerSecond int
}

// ServeRepairServer answers signed Solana repair requests from Mithril's
// verified shreds.
type ServeRepairServer struct {
	conn     *net.UDPConn
	identity *identity.Holder
	store    repairStore

	limits   *serveRepairRateLimits
	pings    *serveRepairRateLimits
	allPings serveRepairPeerLimit
	budget   byteBudget
	peers    *serveRepairPeers
	now      func() time.Time
	counters serveRepairCounters

	closeOnce         sync.Once
	nextStoreErrorLog atomic.Int64
}

func NewServeRepairServer(cfg ServeRepairConfig) (*ServeRepairServer, error) {
	if cfg.Addr == "" {
		return nil, errors.New("serve repair bind address is required")
	}
	if cfg.Identity == nil {
		return nil, errors.New("serve repair identity is required")
	}
	if cfg.Store == nil {
		return nil, errors.New("serve repair shred store is required")
	}
	addr, err := net.ResolveUDPAddr("udp", cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("resolve serve repair bind %q: %w", cfg.Addr, err)
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen serve repair udp %q: %w", cfg.Addr, err)
	}
	_ = conn.SetReadBuffer(gossip.GossipUDPReceiveBufferBytes)
	_ = conn.SetWriteBuffer(gossip.TurbineUDPTransmitBufferBytes)

	perSecond := cfg.MaxBytesPerSecond
	if perSecond <= 0 {
		perSecond = DefaultServeRepairBytesPerSecond
	}
	now := time.Now()
	return &ServeRepairServer{
		conn:     conn,
		identity: cfg.Identity,
		store:    repairStore{spool: cfg.Store, history: cfg.History},
		limits:   newServeRepairRateLimits(serveRepairMaxTrackedPeers, serveRepairMaxRequestsPerSecond, now),
		pings:    newServeRepairRateLimits(serveRepairMaxTrackedPeers, serveRepairMaxPingsPerSecond, now),
		budget:   byteBudget{perSecond: float64(perSecond), tokens: float64(perSecond), last: now},
		peers:    newServeRepairPeers(serveRepairMaxTrackedPeers),
		now:      time.Now,
	}, nil
}

func (s *ServeRepairServer) Addr() *net.UDPAddr {
	if s == nil || s.conn == nil {
		return nil
	}
	addr, _ := s.conn.LocalAddr().(*net.UDPAddr)
	if addr == nil {
		return nil
	}
	return &net.UDPAddr{IP: append(net.IP(nil), addr.IP...), Port: addr.Port, Zone: addr.Zone}
}

func (s *ServeRepairServer) Close() error {
	if s == nil || s.conn == nil {
		return nil
	}
	var err error
	s.closeOnce.Do(func() { err = s.conn.Close() })
	return err
}

func (s *ServeRepairServer) Run(ctx context.Context) error {
	if s == nil || s.conn == nil {
		return errors.New("serve repair server is not initialized")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	stopClose := context.AfterFunc(ctx, func() { _ = s.Close() })
	defer stopClose()

	workers := runtime.GOMAXPROCS(0) / 4
	if workers < 1 {
		workers = 1
	}
	if workers > serveRepairMaxWorkers {
		workers = serveRepairMaxWorkers
	}
	work := make(chan serveRepairWork, serveRepairQueueDepth)
	var workerWG sync.WaitGroup
	workerWG.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer workerWG.Done()
			s.runWorker(ctx, work, workers)
		}()
	}
	defer func() {
		close(work)
		workerWG.Wait()
	}()

	buf := make([]byte, packetDataSize)
	for {
		n, addr, err := s.conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return fmt.Errorf("read serve repair udp: %w", err)
		}
		s.handlePacket(buf[:n], addr, work)
	}
}

func (s *ServeRepairServer) handlePacket(packet []byte, addr netip.AddrPort, work chan<- serveRepairWork) {
	now := s.now()
	// A ping checks that this server is alive at its advertised address. It
	// has its own limits, so a busy requester can still be checked and a flood
	// of pings cannot keep this goroutine signing.
	if repairproto.IsPing(packet) {
		s.answerPing(packet, addr, now)
		return
	}
	if claim, ok := repairproto.PongClaim(packet); ok {
		// Only a pong that answers an outstanding ping is worth verifying.
		if !s.peers.outstanding(claim, addr, now) {
			s.counters.dropUnverifiedPeer.Add(1)
			return
		}
		pong, ok := repairproto.DecodePong(packet)
		if !ok {
			s.counters.dropSignature.Add(1)
			return
		}
		if s.peers.accept(pong, addr, now) {
			s.counters.pongs.Add(1)
		}
		return
	}

	request, ok := repairproto.DecodeRequest(packet)
	if !ok {
		s.counters.dropMalformed.Add(1)
		return
	}
	if !s.validHeader(request, now) {
		s.countRequest(request)
		s.counters.dropHeaderInvalid.Add(1)
		return
	}
	if !s.limits.allow(addr, now) {
		s.counters.rateLimited.Add(1)
		return
	}
	s.countRequest(request)

	var item serveRepairWork
	signature, _ := repairproto.RequestSignature(packet)
	copy(item.signature[:], signature)
	item.signed = repairproto.CopyRequestSignable(item.signable[:], packet)
	item.request = request
	item.addr = addr
	select {
	case work <- item:
	default:
		s.counters.queueDrops.Add(1)
	}
}

func (s *ServeRepairServer) answerPing(packet []byte, addr netip.AddrPort, now time.Time) {
	if !s.pings.allow(addr, now) || !s.allPings.allow(now, serveRepairMaxAllPingsPerSecond) {
		s.counters.rateLimited.Add(1)
		return
	}
	ping, ok := repairproto.DecodePing(packet)
	if !ok {
		s.counters.dropSignature.Add(1)
		return
	}
	s.counters.pings.Add(1)
	pong, err := repairproto.BuildPong(s.identity.Current().PrivateKey(), ping)
	if err == nil {
		_, err = s.conn.WriteToUDPAddrPort(pong, addr)
	}
	if err != nil {
		s.counters.sendErrors.Add(1)
		return
	}
	s.counters.pongs.Add(1)
}

func (s *ServeRepairServer) countRequest(request repairproto.Request) {
	s.counters.requests.Add(1)
	switch request.Kind {
	case repairproto.RequestWindowIndex:
		s.counters.windowIndex.Add(1)
	case repairproto.RequestHighestWindowIndex:
		s.counters.highestWindowIndex.Add(1)
	case repairproto.RequestOrphan:
		s.counters.orphan.Add(1)
	default:
		s.counters.blockID.Add(1)
	}
}

func (s *ServeRepairServer) validHeader(request repairproto.Request, now time.Time) bool {
	self := gossip.Pubkey(s.identity.PublicKey())
	if request.Sender == self || request.Recipient != self {
		return false
	}
	nowMillis := now.UnixMilli()
	if nowMillis < 0 {
		return false
	}
	current := uint64(nowMillis)
	if request.Timestamp > current {
		return request.Timestamp-current <= uint64(serveRepairTimestampTolerance/time.Millisecond)
	}
	return current-request.Timestamp <= uint64(serveRepairTimestampTolerance/time.Millisecond)
}

func (s *ServeRepairServer) runWorker(ctx context.Context, work <-chan serveRepairWork, workers int) {
	var (
		group    []serveRepairWork
		verifier sigverify.Batch
		response [packetDataSize]byte
	)
	for first := range work {
		if ctx.Err() != nil {
			return
		}
		group = sigverify.Drain(group, first, work,
			sigverify.FairShare(len(work), workers, sigverify.MaxDrain))
		verifier.Reset()
		for i := range group {
			item := &group[i]
			verifier.Add((*[32]byte)(&item.request.Sender), item.signable[:item.signed], item.signature[:])
		}
		verifier.Verify()
		for i := range group {
			if !verifier.OK(i) {
				s.counters.dropSignature.Add(1)
				continue
			}
			s.serve(&group[i], response[:])
		}
		clear(group)
	}
}

func (s *ServeRepairServer) serve(work *serveRepairWork, response []byte) {
	request := &work.request
	peer := serveRepairPeerKey{identity: request.Sender, addr: work.addr}
	verified, ping, err := s.peers.check(peer, s.identity.Current().PrivateKey(), s.now())
	if err != nil {
		s.counters.sendErrors.Add(1)
		return
	}
	if !verified {
		s.counters.dropUnverifiedPeer.Add(1)
		if len(ping) == 0 {
			return
		}
		if request.Kind.BlockIDResponse() {
			repairproto.MarkBlockIDPing(ping)
		}
		if _, err := s.conn.WriteToUDPAddrPort(ping, work.addr); err != nil {
			s.counters.sendErrors.Add(1)
		} else {
			s.counters.pings.Add(1)
		}
		return
	}

	var (
		answer []byte
		ok     bool
	)
	switch request.Kind {
	case repairproto.RequestWindowIndex:
		answer, ok, err = s.store.dataShred(request.Slot, request.ShredIndex)
	case repairproto.RequestHighestWindowIndex:
		answer, ok, err = s.store.highestDataShred(request.Slot, request.ShredIndex)
	case repairproto.RequestOrphan:
		s.serveOrphan(work, response)
		return
	default:
		answer, ok, err = s.blockIDAnswer(request)
	}
	if err != nil {
		s.counters.dropStoreError.Add(1)
		s.sampleStoreError(err)
		return
	}
	if !ok {
		s.counters.dropNotFound.Add(1)
		return
	}
	s.send(answer, work, response)
}

// serveOrphan sends the highest shred of the slot and of each ancestor held,
// newest first, so a node that only knows the slot can walk back to its own
// chain.
func (s *ServeRepairServer) serveOrphan(work *serveRepairWork, response []byte) {
	slot := work.request.Slot
	for sent := 0; sent < serveRepairMaxOrphanResponses; sent++ {
		packet, ok, err := s.store.highestDataShred(slot, 0)
		if err != nil {
			s.counters.dropStoreError.Add(1)
			s.sampleStoreError(err)
			return
		}
		if !ok {
			if sent == 0 {
				s.counters.dropNotFound.Add(1)
			}
			return
		}
		if !s.send(packet, work, response) {
			return
		}
		if slot, ok = dataShredParentSlot(slot, packet); !ok {
			return
		}
	}
}

func (s *ServeRepairServer) blockIDAnswer(request *repairproto.Request) ([]byte, bool, error) {
	block := s.store.history.block(request.Slot, solana.Hash(request.BlockID))
	if block == nil {
		return nil, false, nil
	}
	sets := len(block.fecSetRoots)
	switch request.Kind {
	case repairproto.RequestWindowIndexForBlockID:
		packet, ok, err := s.store.dataShred(request.Slot, request.ShredIndex)
		if err != nil || !ok {
			return nil, false, err
		}
		// The slot's file may hold a shred of another block for the slot.
		shred, err := ParseShred(packet)
		if err != nil {
			return nil, false, err
		}
		root, err := shred.MerkleRoot()
		if err != nil {
			return nil, false, err
		}
		set := int(shred.FECSetIndex / dataShredsPerFECBlock)
		return packet, set < sets && block.fecSetRoots[set] == root, nil
	case repairproto.RequestParentAndFECSetCount:
		return repairproto.AppendParentFECSetCountResponse(nil, uint32(sets), block.parentSlot,
			gossip.Hash(block.parentBlockID), block.proof(sets)), true, nil
	case repairproto.RequestFECSetRoot:
		set := request.ShredIndex / dataShredsPerFECBlock
		if request.ShredIndex%dataShredsPerFECBlock != 0 || set >= uint64(sets) {
			return nil, false, nil
		}
		return repairproto.AppendFECSetRootResponse(nil, gossip.Hash(block.fecSetRoots[set]), block.proof(int(set))), true, nil
	default:
		return nil, false, nil
	}
}

// send writes one answer followed by the request's nonce.
func (s *ServeRepairServer) send(answer []byte, work *serveRepairWork, response []byte) bool {
	if len(answer)+4 > len(response) {
		s.counters.dropOversized.Add(1)
		return false
	}
	if !s.budget.take(len(answer)+4, s.now()) {
		s.counters.overBudget.Add(1)
		return false
	}
	n := copy(response, answer)
	binary.LittleEndian.PutUint32(response[n:n+4], work.request.Nonce)
	if written, err := s.conn.WriteToUDPAddrPort(response[:n+4], work.addr); err != nil || written != n+4 {
		s.counters.sendErrors.Add(1)
		return false
	}
	s.counters.served.Add(1)
	return true
}

func (s *ServeRepairServer) sampleStoreError(err error) {
	now := time.Now().UnixNano()
	deadline := s.nextStoreErrorLog.Load()
	if now < deadline || !s.nextStoreErrorLog.CompareAndSwap(deadline, now+serveRepairErrorLogInterval.Nanoseconds()) {
		return
	}
	mlog.Log.FileOnlyf("serve repair shred-store lookup failed: %v", err)
}

func (s *ServeRepairServer) Stats() ServeRepairStats {
	if s == nil {
		return ServeRepairStats{}
	}
	return ServeRepairStats{
		Requests:           s.counters.requests.Load(),
		WindowIndex:        s.counters.windowIndex.Load(),
		HighestWindowIndex: s.counters.highestWindowIndex.Load(),
		Orphan:             s.counters.orphan.Load(),
		BlockID:            s.counters.blockID.Load(),
		Served:             s.counters.served.Load(),
		Pings:              s.counters.pings.Load(),
		Pongs:              s.counters.pongs.Load(),
		RateLimited:        s.counters.rateLimited.Load(),
		OverBudget:         s.counters.overBudget.Load(),
		QueueDrops:         s.counters.queueDrops.Load(),
		DropMalformed:      s.counters.dropMalformed.Load(),
		DropHeaderInvalid:  s.counters.dropHeaderInvalid.Load(),
		DropSignature:      s.counters.dropSignature.Load(),
		DropUnverifiedPeer: s.counters.dropUnverifiedPeer.Load(),
		DropNotFound:       s.counters.dropNotFound.Load(),
		DropStoreError:     s.counters.dropStoreError.Load(),
		DropOversized:      s.counters.dropOversized.Load(),
		SendErrors:         s.counters.sendErrors.Load(),
	}
}
