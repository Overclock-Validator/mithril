package jito

import (
	"context"
	"crypto/ed25519"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	authpb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/auth"
	blockenginepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/blockengine"
	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	packetpb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/packet"
	"github.com/Overclock-Validator/mithril/pkg/identity"
	tpupacket "github.com/Overclock-Validator/mithril/pkg/tpu/packet"
	"github.com/gagliardetto/solana-go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// mockBlockEngine is a Jito Block Engine on an in-memory listener. It refuses
// every call but the auth handshake without the access token.
type mockBlockEngine struct {
	authpb.UnimplementedAuthServiceServer
	blockenginepb.UnimplementedBlockEngineValidatorServer

	bundles    chan *blockenginepb.SubscribeBundlesResponse
	packets    chan *blockenginepb.SubscribePacketsResponse
	endBundles chan error
	bundleSubs atomic.Int32
	packetSubs atomic.Int32
	tokens     atomic.Int32
	// onChallenge, if set, runs during each auth handshake.
	onChallenge func()

	mu      sync.Mutex
	client  solana.PublicKey // the last to authenticate
	fee     *blockenginepb.BlockBuilderFeeInfoResponse
	feeErr  error
	feeCall int
}

func newMockBlockEngine(t *testing.T) (*mockBlockEngine, func(ctx context.Context, addr string) (net.Conn, error)) {
	t.Helper()
	m := &mockBlockEngine{
		bundles:    make(chan *blockenginepb.SubscribeBundlesResponse, 16),
		packets:    make(chan *blockenginepb.SubscribePacketsResponse, 16),
		endBundles: make(chan error, 1),
		fee:        &blockenginepb.BlockBuilderFeeInfoResponse{Pubkey: solana.PublicKey{5}.String(), Commission: 5},
	}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	authpb.RegisterAuthServiceServer(srv, m)
	blockenginepb.RegisterBlockEngineValidatorServer(srv, m)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return m, func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }
}

const mockChallenge = "challenge"

func (m *mockBlockEngine) GenerateAuthChallenge(_ context.Context, req *authpb.GenerateAuthChallengeRequest) (*authpb.GenerateAuthChallengeResponse, error) {
	if req.GetRole() != authpb.Role_VALIDATOR || len(req.GetPubkey()) != ed25519.PublicKeySize {
		return nil, status.Error(codes.InvalidArgument, "bad challenge request")
	}
	if m.onChallenge != nil {
		m.onChallenge()
	}
	return &authpb.GenerateAuthChallengeResponse{Challenge: mockChallenge}, nil
}

func (m *mockBlockEngine) GenerateAuthTokens(_ context.Context, req *authpb.GenerateAuthTokensRequest) (*authpb.GenerateAuthTokensResponse, error) {
	want := solana.PublicKeyFromBytes(req.GetClientPubkey()).String() + "-" + mockChallenge
	if req.GetChallenge() != want || !ed25519.Verify(req.GetClientPubkey(), []byte(req.GetChallenge()), req.GetSignedChallenge()) {
		return nil, status.Error(codes.Unauthenticated, "bad signature")
	}
	m.tokens.Add(1)
	m.mu.Lock()
	m.client = solana.PublicKeyFromBytes(req.GetClientPubkey())
	m.mu.Unlock()
	expires := timestamppb.New(time.Now().Add(time.Hour))
	return &authpb.GenerateAuthTokensResponse{
		AccessToken:  &authpb.Token{Value: "access-" + solana.PublicKeyFromBytes(req.GetClientPubkey()).String(), ExpiresAtUtc: expires},
		RefreshToken: &authpb.Token{Value: "refresh", ExpiresAtUtc: expires},
	}, nil
}

func (m *mockBlockEngine) authenticated() solana.PublicKey {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.client
}

// authorized takes only the last client's access token.
func (m *mockBlockEngine) authorized(ctx context.Context) error {
	md, _ := metadata.FromIncomingContext(ctx)
	if got := md.Get("authorization"); len(got) != 1 || got[0] != "Bearer access-"+m.authenticated().String() {
		return status.Error(codes.Unauthenticated, "no access token")
	}
	return nil
}

func (m *mockBlockEngine) GetBlockBuilderFeeInfo(ctx context.Context, _ *blockenginepb.BlockBuilderFeeInfoRequest) (*blockenginepb.BlockBuilderFeeInfoResponse, error) {
	if err := m.authorized(ctx); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.feeCall++
	return m.fee, m.feeErr
}

func (m *mockBlockEngine) setFee(fee *blockenginepb.BlockBuilderFeeInfoResponse, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fee, m.feeErr = fee, err
}

func (m *mockBlockEngine) feeCalls() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.feeCall
}

func (m *mockBlockEngine) SubscribeBundles(_ *blockenginepb.SubscribeBundlesRequest, stream grpc.ServerStreamingServer[blockenginepb.SubscribeBundlesResponse]) error {
	if err := m.authorized(stream.Context()); err != nil {
		return err
	}
	m.bundleSubs.Add(1)
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case err := <-m.endBundles:
			return err
		case msg := <-m.bundles:
			if err := stream.Send(msg); err != nil {
				return err
			}
		}
	}
}

func (m *mockBlockEngine) SubscribePackets(_ *blockenginepb.SubscribePacketsRequest, stream grpc.ServerStreamingServer[blockenginepb.SubscribePacketsResponse]) error {
	if err := m.authorized(stream.Context()); err != nil {
		return err
	}
	m.packetSubs.Add(1)
	if err := stream.SendHeader(metadata.MD{}); err != nil {
		return err
	}
	for {
		select {
		case <-stream.Context().Done():
			return nil
		case msg := <-m.packets:
			if err := stream.Send(msg); err != nil {
				return err
			}
		}
	}
}

// recordingSink is the TPU, taking packets while open.
type recordingSink struct {
	mu      sync.Mutex
	packets [][]byte
}

func (r *recordingSink) Submit(wire []byte, src tpupacket.Source) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if src != tpupacket.SourceBlockEngine {
		return false
	}
	r.packets = append(r.packets, wire)
	return true
}

func (r *recordingSink) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.packets)
}

func testHolder(t *testing.T) *identity.Holder {
	t.Helper()
	_, key, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	holder, err := identity.NewHolder(key)
	require.NoError(t, err)
	return holder
}

// metric reads a counter, a gauge or a histogram's sample count, summed over
// the series whose first label is label, or over all of them without one. A
// series not yet created reads as zero.
func metric(t *testing.T, name, label string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	total := 0.0
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, m := range family.GetMetric() {
			if label == "" || m.GetLabel()[0].GetValue() == label {
				total += m.GetCounter().GetValue() + m.GetGauge().GetValue() + float64(m.GetHistogram().GetSampleCount())
			}
		}
	}
	return total
}

type session struct {
	be      *BlockEngine
	sink    *recordingSink
	mu      sync.Mutex
	bundles []*bundlepb.BundleUuid
}

func connected(t *testing.T) func() bool {
	return func() bool { return metric(t, "jito_block_engine_connected", "") == 1 }
}

func (s *session) received() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.bundles)
}

// startSession runs a Block Engine session against the mock until the test
// ends.
func startSession(t *testing.T, dial func(context.Context, string) (net.Conn, error), feeEvery time.Duration, opts ...func(*BlockEngineConfig)) *session {
	t.Helper()
	s := &session{sink: &recordingSink{}}
	cfg := BlockEngineConfig{
		Endpoint: harmonic.Endpoint{Target: "bufnet"},
		Identity: testHolder(t),
		Packets:  s.sink,
		Bundles: func(b []*bundlepb.BundleUuid) {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.bundles = append(s.bundles, b...)
		},
		FeeInfoInterval: feeEvery,
		MaxBackoff:      20 * time.Millisecond,
		Dialer:          dial,
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	s.be = NewBlockEngine(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.be.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return s
}

func TestBlockEngineSession(t *testing.T) {
	mock, dial := newMockBlockEngine(t)
	s := startSession(t, dial, time.Hour)
	require.Eventually(t, connected(t), 3*time.Second, time.Millisecond)
	fee, ok := s.be.FeeInfo()
	require.True(t, ok)
	assert.Equal(t, harmonic.FeeInfo{Pubkey: solana.PublicKey{5}, Commission: 5}, fee)

	mock.bundles <- &blockenginepb.SubscribeBundlesResponse{Bundles: []*bundlepb.BundleUuid{{Uuid: "a"}, {Uuid: "b"}}}
	require.Eventually(t, func() bool { return s.received() == 2 }, time.Second, time.Millisecond)

	const dropped = "jito_block_engine_packets_dropped_total"
	before := metric(t, dropped, "size")
	mock.packets <- &blockenginepb.SubscribePacketsResponse{Batch: &packetpb.PacketBatch{Packets: []*packetpb.Packet{
		{Data: []byte{1, 2, 3}}, {Data: nil}, {Data: make([]byte, tpupacket.DataSize+1)},
	}}}
	require.Eventually(t, func() bool { return metric(t, dropped, "size") == before+2 }, time.Second, time.Millisecond)
	assert.Equal(t, 1, s.sink.count())
}

func TestBlockEngineFeeInfoRefreshKeepsTheLastGoodValue(t *testing.T) {
	mock, dial := newMockBlockEngine(t)
	s := startSession(t, dial, 10*time.Millisecond)
	require.Eventually(t, connected(t), 3*time.Second, time.Millisecond)

	mock.setFee(&blockenginepb.BlockBuilderFeeInfoResponse{Pubkey: solana.PublicKey{6}.String(), Commission: 7}, nil)
	require.Eventually(t, func() bool {
		fee, _ := s.be.FeeInfo()
		return fee.Pubkey == solana.PublicKey{6}
	}, time.Second, time.Millisecond)

	// A bad answer, or a failed call, keeps the session and the value.
	calls := mock.feeCalls()
	mock.setFee(&blockenginepb.BlockBuilderFeeInfoResponse{Pubkey: "not a key"}, nil)
	require.Eventually(t, func() bool { return mock.feeCalls() > calls+2 }, time.Second, time.Millisecond)
	mock.setFee(nil, status.Error(codes.Unavailable, "down"))
	calls = mock.feeCalls()
	require.Eventually(t, func() bool { return mock.feeCalls() > calls+2 }, time.Second, time.Millisecond)
	fee, ok := s.be.FeeInfo()
	assert.True(t, ok)
	assert.Equal(t, harmonic.FeeInfo{Pubkey: solana.PublicKey{6}, Commission: 7}, fee)
	assert.Equal(t, int32(1), mock.bundleSubs.Load(), "the session went on")
}

// A session whose stream ends is redone after a backoff; the fee info stays.
func TestBlockEngineReconnects(t *testing.T) {
	mock, dial := newMockBlockEngine(t)
	s := startSession(t, dial, time.Hour)
	require.Eventually(t, connected(t), 3*time.Second, time.Millisecond)
	mock.setFee(nil, status.Error(codes.Unavailable, "down"))
	mock.endBundles <- status.Error(codes.Unavailable, "restart")
	require.Eventually(t, func() bool { return mock.bundleSubs.Load() == 2 }, 3*time.Second, time.Millisecond)
	require.Eventually(t, connected(t), time.Second, time.Millisecond)
	assert.Equal(t, int32(2), mock.tokens.Load(), "authenticated again")
	_, ok := s.be.FeeInfo()
	assert.True(t, ok, "the last fee info outlives the session")
}

// Without a block builder yet, a failed fee info call redoes the session
// after the backoff instead of waiting for the 10-minute refresh.
func TestBlockEngineRetriesTheFirstFeeInfo(t *testing.T) {
	mock, dial := newMockBlockEngine(t)
	mock.setFee(nil, status.Error(codes.Unavailable, "warming up"))
	s := startSession(t, dial, time.Hour)
	require.Eventually(t, func() bool { return mock.feeCalls() >= 1 }, 3*time.Second, time.Millisecond)
	mock.setFee(&blockenginepb.BlockBuilderFeeInfoResponse{Pubkey: solana.PublicKey{6}.String(), Commission: 7}, nil)
	require.Eventually(t, func() bool {
		_, ok := s.be.FeeInfo()
		return ok
	}, 2*time.Second, time.Millisecond)
}

// Streams stay bound to the identity that opened them, so a switch opens both
// again as the new one, without waiting for the backoff.
func TestBlockEngineReconnectsAsTheNewIdentity(t *testing.T) {
	next := testHolder(t).Current()
	holder := testHolder(t)
	config := func(cfg *BlockEngineConfig) { cfg.Identity, cfg.MaxBackoff = holder, time.Hour }
	swap := func() {
		_, err := holder.Swap(next.PrivateKey())
		assert.NoError(t, err)
	}
	t.Run("while live", func(t *testing.T) {
		mock, dial := newMockBlockEngine(t)
		startSession(t, dial, time.Hour, config)
		require.Eventually(t, func() bool { return mock.packetSubs.Load() == 1 }, 3*time.Second, time.Millisecond)
		require.Equal(t, holder.PublicKey(), mock.authenticated())
		swap()
		require.Eventually(t, func() bool { return mock.bundleSubs.Load() == 2 && mock.packetSubs.Load() == 2 }, 3*time.Second, time.Millisecond)
		assert.Equal(t, next.PublicKey(), mock.authenticated())
	})
	holder = testHolder(t)
	t.Run("during the handshake", func(t *testing.T) {
		mock, dial := newMockBlockEngine(t)
		mock.onChallenge = swap
		startSession(t, dial, time.Hour, config)
		require.Eventually(t, func() bool { return mock.packetSubs.Load() == 1 }, 3*time.Second, time.Millisecond)
		assert.Equal(t, next.PublicKey(), mock.authenticated())
	})
}
