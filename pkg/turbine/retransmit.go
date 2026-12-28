package turbine

import (
	"context"
	"errors"
	"fmt"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/gossip"
	"github.com/Overclock-Validator/mithril/pkg/identity"
	"github.com/gagliardetto/solana-go"
	"golang.org/x/net/ipv4"
)

const (
	defaultRetransmitQueueDepth = 8192
	maxRetransmitWorkers        = 8
	retransmitNodesCacheTTL     = 5 * time.Second
	retransmitNodesCacheCap     = 5
	retransmitDedupResetCycle   = 5 * time.Minute
	retransmitDedupCapacity     = 1 << 18
	maxDuplicateShreds          = 2
	commonShredHeaderSize       = shredFECSetIndexOffset + 4
	maxRetransmitSendAttempts   = 3
	retransmitDiagnosticPeriod  = 10 * time.Second
)

// RetransmitConfig supplies the live gossip and epoch-stake view needed to
// derive this validator's position in Agave's deterministic Turbine tree.
type RetransmitConfig struct {
	// Identity places this node in the Turbine tree; it is read per shred so a
	// set-identity swap takes effect at once.
	Identity     *identity.Holder
	Peers        TVUPeerSource
	Stakes       func(slot uint64) map[solana.PublicKey]uint64
	EpochForSlot func(slot uint64) uint64
	RootSlot     func() uint64
	UseChaCha8   bool
	DedupAddrs   bool
	Workers      int
	QueueDepth   int
	// ShredReceivers get a copy of every shred this node relays, in addition
	// to its Turbine children, such as a block builder on the same host.
	ShredReceivers []*net.UDPAddr
}

type retransmitWork struct {
	packet []byte
	// storage is exclusively owned by this work until send (including retries)
	// completes. Nil denotes the unpooled oversized compatibility path.
	storage *retransmitPacket
	shred   ShredID
	leader  solana.PublicKey
}

// Canonical shreds fit in one Solana packet. Keep the pool fixed-size rather
// than retaining arbitrary caller-provided capacities.
type retransmitPacket [packetDataSize]byte

type cachedRetransmitNodes struct {
	asof  time.Time
	self  solana.PublicKey
	nodes *ClusterNodes
}

type retransmitHeader [commonShredHeaderSize]byte

type retransmitDeduper struct {
	mu      sync.Mutex
	resetAt time.Time
	headers map[retransmitHeader]struct{}
	counts  map[ShredID]uint8
}

type packetBatchSender interface {
	// Send borrows packet and peers only until it returns, including on errors
	// or partial sends. Implementations must copy anything they retain.
	Send(packet []byte, peers []*net.UDPAddr) (int, error)
	Close() error
}

type udpBatchSender struct {
	conn     *net.UDPConn
	batch    *ipv4.PacketConn
	messages []ipv4.Message
	buffers  [][]byte
}

type retransmitSendIssue struct {
	attempt     int
	requested   int
	sent        int
	firstUnsent string
	err         error
}

// Retransmitter asynchronously fans leader-verified shreds out to this node's
// downstream Turbine peers.
type Retransmitter struct {
	cfg  RetransmitConfig
	self solana.PublicKey
	// Minimum effective SO_SNDBUF across the worker sockets. It is fixed at
	// construction and exposed in periodic telemetry so a capped host is
	// immediately visible alongside short-send counters.
	sendBufferBytes int

	queue      chan retransmitWork
	senders    []packetBatchSender
	packetPool sync.Pool
	// Only guards queue admission versus shutdown; never held during crypto,
	// peer selection or socket writes. A stopped queue cannot retain late work.
	submitMu sync.RWMutex
	stopped  bool

	cacheMu      sync.Mutex
	cache        map[uint64]cachedRetransmitNodes
	deduper      retransmitDeduper
	diagnosticMu sync.Mutex
	lastSendDiag string
	nextSendDiag atomic.Int64

	submitted             atomic.Uint64
	sentShreds            atomic.Uint64
	sentPackets           atomic.Uint64
	targetPackets         atomic.Uint64
	packetAttempts        atomic.Uint64
	unsentPackets         atomic.Uint64
	duplicateShreds       atomic.Uint64
	repairShreds          atomic.Uint64
	oldShreds             atomic.Uint64
	queueDrops            atomic.Uint64
	loopbacks             atomic.Uint64
	noPeers               atomic.Uint64
	sendErrors            atomic.Uint64
	peerSelectionErrors   atomic.Uint64
	sendSyscallErrors     atomic.Uint64
	shortSendBatches      atomic.Uint64
	retryBatches          atomic.Uint64
	retryPackets          atomic.Uint64
	retrySentPackets      atomic.Uint64
	exhaustedSendBatches  atomic.Uint64
	sendDiagnosticSamples atomic.Uint64
	shredReceiverSent     atomic.Uint64
	shredReceiverFailed   atomic.Uint64
	rootDistance          [maxTurbineHops]atomic.Uint64
}

type RetransmitStats struct {
	Submitted             uint64
	SentShreds            uint64
	SentPackets           uint64 // datagrams accepted by the local kernel
	TargetPackets         uint64 // original downstream destinations
	PacketAttempts        uint64 // target packets plus retry attempts
	UnsentPackets         uint64 // destinations left after bounded retries
	DuplicateShreds       uint64
	RepairShreds          uint64
	OldShreds             uint64
	QueueDrops            uint64
	Loopbacks             uint64
	NoPeers               uint64
	SendErrors            uint64 // shreds with any peer-selection/send issue
	PeerSelectionErrors   uint64
	SendSyscallErrors     uint64 // WriteBatch calls returning a non-nil error
	ShortSendBatches      uint64 // WriteBatch calls accepting fewer than requested
	RetryBatches          uint64
	RetryPackets          uint64
	RetrySentPackets      uint64
	ExhaustedSendBatches  uint64
	SendDiagnosticSamples uint64
	SendBufferBytes       int
	// ShredReceiverSent and ShredReceiverFailed count copies to the
	// configured shred receivers.
	ShredReceiverSent   uint64
	ShredReceiverFailed uint64
	LastSendDiagnostic  string
	RootDistance        [maxTurbineHops]uint64
}

func NewRetransmitter(cfg RetransmitConfig) (*Retransmitter, error) {
	workers := cfg.Workers
	if workers <= 0 {
		workers = min(max(runtime.GOMAXPROCS(0)/2, 2), maxRetransmitWorkers)
	}
	senders := make([]packetBatchSender, 0, workers)
	minSendBufferBytes := 0
	for worker := range workers {
		conn, err := net.ListenUDP("udp4", nil)
		if err != nil {
			for _, sender := range senders {
				_ = sender.Close()
			}
			return nil, fmt.Errorf("open turbine retransmit socket: %w", err)
		}
		got := gossip.BoostUDPTransmitBuffer(conn, gossip.TurbineUDPTransmitBufferBytes,
			fmt.Sprintf("turbine retransmit socket %d/%d", worker+1, workers))
		if got > 0 && (minSendBufferBytes == 0 || got < minSendBufferBytes) {
			minSendBufferBytes = got
		}
		senders = append(senders, &udpBatchSender{conn: conn, batch: ipv4.NewPacketConn(conn)})
	}
	retransmitter, err := newRetransmitterWithSenders(cfg, senders)
	if err != nil {
		for _, sender := range senders {
			_ = sender.Close()
		}
		return nil, err
	}
	retransmitter.sendBufferBytes = minSendBufferBytes
	return retransmitter, nil
}

func newRetransmitterWithSenders(cfg RetransmitConfig, senders []packetBatchSender) (*Retransmitter, error) {
	if cfg.Identity == nil {
		return nil, errors.New("turbine retransmit requires an identity")
	}
	if cfg.Peers == nil {
		return nil, errors.New("turbine retransmit peer source is required")
	}
	if cfg.Stakes == nil {
		return nil, errors.New("turbine retransmit stake source is required")
	}
	if len(senders) == 0 {
		return nil, errors.New("turbine retransmit needs at least one sender")
	}
	queueDepth := cfg.QueueDepth
	if queueDepth <= 0 {
		queueDepth = defaultRetransmitQueueDepth
	}
	return &Retransmitter{
		cfg:     cfg,
		queue:   make(chan retransmitWork, queueDepth),
		senders: senders,
		cache:   make(map[uint64]cachedRetransmitNodes),
		deduper: retransmitDeduper{
			resetAt: time.Now().Add(retransmitDedupResetCycle),
			headers: make(map[retransmitHeader]struct{}),
			counts:  make(map[ShredID]uint8),
		},
	}, nil
}

// Run drains submitted shreds until ctx is canceled. Submit is deliberately
// non-blocking so retransmit congestion cannot starve the receive/repair path.
func (r *Retransmitter) Run(ctx context.Context) {
	var workers sync.WaitGroup
	workers.Add(len(r.senders))
	for _, sender := range r.senders {
		sender := sender
		go func() {
			defer workers.Done()
			var peers [dataPlaneFanout]*net.UDPAddr
			for {
				select {
				case <-ctx.Done():
					return
				case work := <-r.queue:
					r.send(work, sender, peers[:0])
				}
			}
		}()
	}
	<-ctx.Done()
	r.submitMu.Lock()
	r.stopped = true
	r.submitMu.Unlock()
	workers.Wait()
	// Admission is closed and senders have returned their leases. Drain the
	// remaining queue without closing a channel still visible to submitters.
	for {
		select {
		case work := <-r.queue:
			r.releasePacket(work.storage)
		default:
			for _, sender := range r.senders {
				_ = sender.Close()
			}
			return
		}
	}
}

func (r *Retransmitter) copyPacket(packet []byte) ([]byte, *retransmitPacket) {
	if len(packet) > len(retransmitPacket{}) {
		return append([]byte(nil), packet...), nil
	}
	storage, _ := r.packetPool.Get().(*retransmitPacket)
	if storage == nil {
		storage = new(retransmitPacket)
	}
	out := storage[:len(packet)]
	copy(out, packet)
	return out, storage
}

func (r *Retransmitter) releasePacket(storage *retransmitPacket) {
	if storage != nil {
		r.packetPool.Put(storage)
	}
}

// Submit queues one broadcast shred whose leader signature the caller has
// verified. It returns an error only when the packet must be discarded;
// duplicates, loopbacks, old shreds, and local queue pressure merely suppress
// forwarding.
//
// Resigned Merkle shreds also carry a signature by the previous Turbine hop.
// It is not checked: Agave never activated verify_retransmitter_signature, and
// current Agave and Firedancer relay the field as zeros. It is forwarded as
// zeros here too, so this node does not pass on bytes nobody has verified.
func (r *Retransmitter) Submit(packet []byte, shred *Shred, leader solana.PublicKey, fromRepair bool) error {
	if r == nil || shred == nil {
		return nil
	}
	if fromRepair {
		r.repairShreds.Add(1)
		return nil
	}
	if r.cfg.RootSlot != nil && shred.Slot < r.cfg.RootSlot() {
		r.oldShreds.Add(1)
		return nil
	}
	if leader == r.cfg.Identity.PublicKey() {
		r.loopbacks.Add(1)
		return nil
	}

	id := ShredID{Slot: shred.Slot, Index: shred.Index, Type: shred.Type}
	if !r.deduper.accept(packet, id, time.Now()) {
		r.duplicateShreds.Add(1)
		return nil
	}

	packetSize := len(shred.Payload)
	if packetSize == 0 || packetSize > len(packet) {
		return fmt.Errorf("turbine retransmit: invalid canonical packet size %d/%d", packetSize, len(packet))
	}
	// Validate the cleared range before borrowing storage, so all error exits
	// either precede ownership or release it through send/the queue-drop path.
	hopSignature := -1
	if _, _, resigned, _ := merkleVariantInfo(shred.Variant); resigned {
		offset, err := shred.retransmitterSignatureOffset()
		if err != nil {
			return fmt.Errorf("turbine retransmit: locate retransmitter signature: %w", err)
		}
		if offset+shredSignatureSize > packetSize {
			return fmt.Errorf("turbine retransmit: retransmitter signature slice %d:%d exceeds packet size %d", offset, offset+shredSignatureSize, packetSize)
		}
		hopSignature = offset
	}
	out, storage := r.copyPacket(packet[:packetSize])
	if hopSignature >= 0 {
		clear(out[hopSignature : hopSignature+shredSignatureSize])
	}

	r.submitted.Add(1)
	r.submitMu.RLock()
	defer r.submitMu.RUnlock()
	if r.stopped {
		r.releasePacket(storage)
		return nil
	}
	select {
	case r.queue <- retransmitWork{packet: out, storage: storage, shred: id, leader: leader}:
	default:
		r.queueDrops.Add(1)
		r.releasePacket(storage)
	}
	return nil
}

func (r *Retransmitter) send(work retransmitWork, sender packetBatchSender, scratch []*net.UDPAddr) {
	defer r.releasePacket(work.storage)
	// Clear even the unused tail after selection: worker scratch must not pin
	// old snapshot addresses after a topology refresh or a no-peer/error path.
	defer clear(scratch[:cap(scratch)])
	nodes := r.clusterNodesForSlot(work.shred.Slot)
	distance, peers, err := nodes.retransmitPeersInto(work.leader, work.shred, dataPlaneFanout, scratch)
	if errors.Is(err, ErrRetransmitLoopback) {
		r.loopbacks.Add(1)
		return
	}
	if err != nil {
		r.peerSelectionErrors.Add(1)
		r.sendErrors.Add(1)
		return
	}
	if int(distance) < len(r.rootDistance) {
		r.rootDistance[distance].Add(1)
	}
	if len(peers) == 0 {
		r.noPeers.Add(1)
	} else {
		r.sendToPeers(work.packet, peers, sender)
	}
	// After the fanout, so receivers never delay it. A leaf forwards too.
	r.sendToShredReceivers(work.packet, sender)
}

func (r *Retransmitter) sendToShredReceivers(packet []byte, sender packetBatchSender) {
	receivers := r.cfg.ShredReceivers
	if len(receivers) == 0 {
		return
	}
	sent, _ := sender.Send(packet, receivers)
	sent = min(max(sent, 0), len(receivers))
	r.shredReceiverSent.Add(uint64(sent))
	r.shredReceiverFailed.Add(uint64(len(receivers) - sent))
}

func (r *Retransmitter) sendToPeers(packet []byte, peers []*net.UDPAddr, sender packetBatchSender) {
	if len(peers) == 0 {
		return
	}
	r.targetPackets.Add(uint64(len(peers)))
	remaining := peers
	totalSent := 0
	hadIssue := false
	var diagnostic *retransmitSendIssue
	for attempt := 1; attempt <= maxRetransmitSendAttempts && len(remaining) > 0; attempt++ {
		requested := len(remaining)
		r.packetAttempts.Add(uint64(requested))
		if attempt > 1 {
			r.retryBatches.Add(1)
			r.retryPackets.Add(uint64(requested))
		}
		sent, err := sender.Send(packet, remaining)
		if sent < 0 || sent > requested {
			err = fmt.Errorf("invalid batch sender result: sent %d of %d: %w", sent, requested, err)
			sent = min(max(sent, 0), requested)
		}
		if sent > 0 {
			totalSent += sent
			r.sentPackets.Add(uint64(sent))
			if attempt > 1 {
				r.retrySentPackets.Add(uint64(sent))
			}
		}
		short := sent != requested
		if err != nil {
			r.sendSyscallErrors.Add(1)
		}
		if short {
			r.shortSendBatches.Add(1)
		}
		if err != nil || short {
			hadIssue = true
			firstUnsent := "none"
			if sent < len(remaining) && remaining[sent] != nil {
				firstUnsent = remaining[sent].String()
			}
			// A short send can initially hide the errno for the first unsent
			// destination. Prefer a later retry which surfaces the syscall error.
			if diagnostic == nil || (diagnostic.err == nil && err != nil) {
				diagnostic = &retransmitSendIssue{
					attempt: attempt, requested: requested, sent: sent,
					firstUnsent: firstUnsent, err: err,
				}
			}
		}
		remaining = remaining[sent:]
		if !short || (err == nil && len(remaining) == 0) {
			break
		}
	}
	if hadIssue {
		r.sendErrors.Add(1)
		r.sampleSendDiagnostic(diagnostic)
	}
	if len(remaining) > 0 {
		r.unsentPackets.Add(uint64(len(remaining)))
		r.exhaustedSendBatches.Add(1)
	}
	if totalSent > 0 {
		r.sentShreds.Add(1)
	}
}

func (r *Retransmitter) clusterNodesForSlot(slot uint64) *ClusterNodes {
	key := slot
	if r.cfg.EpochForSlot != nil {
		key = r.cfg.EpochForSlot(slot)
	}
	now := time.Now()
	self := r.cfg.Identity.PublicKey()
	r.cacheMu.Lock()
	defer r.cacheMu.Unlock()
	if entry, ok := r.cache[key]; ok && entry.self == self && now.Sub(entry.asof) < retransmitNodesCacheTTL {
		return entry.nodes
	}
	stakes := r.cfg.Stakes(slot)
	nodes := NewRetransmitClusterNodes(ClusterNodesConfig{
		Self:         self,
		SelfTVU:      r.cfg.Peers.SelfTVUAddr(),
		TVUPeers:     r.cfg.Peers.TVUPeers(),
		Stakes:       stakes,
		DedupTVUAddr: r.cfg.DedupAddrs,
		UseChaCha8:   r.cfg.UseChaCha8,
	})
	if len(r.cache) >= retransmitNodesCacheCap {
		var oldestKey uint64
		var oldest time.Time
		for cacheKey, entry := range r.cache {
			if oldest.IsZero() || entry.asof.Before(oldest) {
				oldestKey, oldest = cacheKey, entry.asof
			}
		}
		delete(r.cache, oldestKey)
	}
	r.cache[key] = cachedRetransmitNodes{asof: now, self: self, nodes: nodes}
	return nodes
}

func (r *Retransmitter) sampleSendDiagnostic(issue *retransmitSendIssue) {
	if issue == nil {
		return
	}
	if !claimDiagnosticSample(&r.nextSendDiag, time.Now()) {
		return
	}
	errno := "none"
	if issue.err != nil {
		var sysErr syscall.Errno
		if errors.As(issue.err, &sysErr) {
			errno = fmt.Sprintf("%s(%d)", sysErr.Error(), int(sysErr))
		} else {
			errno = "unclassified"
		}
	}
	diagnostic := fmt.Sprintf("attempt=%d/%d requested=%d sent=%d unsent=%d first_unsent=%s errno=%s error=%q",
		issue.attempt, maxRetransmitSendAttempts, issue.requested, issue.sent, issue.requested-issue.sent,
		issue.firstUnsent, errno, errorString(issue.err))
	r.diagnosticMu.Lock()
	r.lastSendDiag = diagnostic
	r.diagnosticMu.Unlock()
	r.sendDiagnosticSamples.Add(1)
}

func claimDiagnosticSample(next *atomic.Int64, now time.Time) bool {
	deadline := next.Load()
	if now.UnixNano() < deadline {
		return false
	}
	return next.CompareAndSwap(deadline, now.Add(retransmitDiagnosticPeriod).UnixNano())
}

func errorString(err error) string {
	if err == nil {
		return "none"
	}
	return err.Error()
}

func (r *Retransmitter) Stats() RetransmitStats {
	if r == nil {
		return RetransmitStats{}
	}
	stats := RetransmitStats{
		Submitted:             r.submitted.Load(),
		SentShreds:            r.sentShreds.Load(),
		SentPackets:           r.sentPackets.Load(),
		TargetPackets:         r.targetPackets.Load(),
		PacketAttempts:        r.packetAttempts.Load(),
		UnsentPackets:         r.unsentPackets.Load(),
		DuplicateShreds:       r.duplicateShreds.Load(),
		RepairShreds:          r.repairShreds.Load(),
		OldShreds:             r.oldShreds.Load(),
		QueueDrops:            r.queueDrops.Load(),
		Loopbacks:             r.loopbacks.Load(),
		NoPeers:               r.noPeers.Load(),
		SendErrors:            r.sendErrors.Load(),
		PeerSelectionErrors:   r.peerSelectionErrors.Load(),
		SendSyscallErrors:     r.sendSyscallErrors.Load(),
		ShortSendBatches:      r.shortSendBatches.Load(),
		RetryBatches:          r.retryBatches.Load(),
		RetryPackets:          r.retryPackets.Load(),
		RetrySentPackets:      r.retrySentPackets.Load(),
		ExhaustedSendBatches:  r.exhaustedSendBatches.Load(),
		SendDiagnosticSamples: r.sendDiagnosticSamples.Load(),
		SendBufferBytes:       r.sendBufferBytes,
		ShredReceiverSent:     r.shredReceiverSent.Load(),
		ShredReceiverFailed:   r.shredReceiverFailed.Load(),
	}
	r.diagnosticMu.Lock()
	stats.LastSendDiagnostic = r.lastSendDiag
	r.diagnosticMu.Unlock()
	for i := range stats.RootDistance {
		stats.RootDistance[i] = r.rootDistance[i].Load()
	}
	return stats
}

func (d *retransmitDeduper) accept(packet []byte, id ShredID, now time.Time) bool {
	if len(packet) < commonShredHeaderSize {
		return false
	}
	var header retransmitHeader
	copy(header[:], packet[:commonShredHeaderSize])
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.headers == nil {
		d.headers = make(map[retransmitHeader]struct{})
		d.counts = make(map[ShredID]uint8)
		d.resetAt = now.Add(retransmitDedupResetCycle)
	}
	if now.After(d.resetAt) || len(d.headers) >= retransmitDedupCapacity {
		clear(d.headers)
		clear(d.counts)
		d.resetAt = now.Add(retransmitDedupResetCycle)
	}
	if _, duplicate := d.headers[header]; duplicate {
		return false
	}
	if d.counts[id] >= maxDuplicateShreds {
		return false
	}
	d.headers[header] = struct{}{}
	d.counts[id]++
	return true
}

func (s *udpBatchSender) Send(packet []byte, peers []*net.UDPAddr) (int, error) {
	if cap(s.messages) < len(peers) {
		s.messages = make([]ipv4.Message, len(peers))
		s.buffers = make([][]byte, len(peers))
	} else {
		s.messages = s.messages[:len(peers)]
		s.buffers = s.buffers[:len(peers)]
	}
	for i, peer := range peers {
		s.buffers[i] = packet
		s.messages[i] = ipv4.Message{Buffers: s.buffers[i : i+1], Addr: peer}
	}
	sent, err := s.batch.WriteBatch(s.messages, 0)
	for i := range peers {
		s.messages[i] = ipv4.Message{}
		s.buffers[i] = nil
	}
	return sent, err
}

func (s *udpBatchSender) Close() error {
	return s.conn.Close()
}

// Compile-time check that gossip.Client remains a complete retransmit source.
var _ TVUPeerSource = (*gossip.Client)(nil)
