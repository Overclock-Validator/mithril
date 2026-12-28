package jito

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/harmonic"
	authpb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/auth"
	blockenginepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/blockengine"
	bundlepb "github.com/Overclock-Validator/mithril/pkg/harmonic/proto/bundle"
	"github.com/Overclock-Validator/mithril/pkg/identity"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/statsd"
	tpupacket "github.com/Overclock-Validator/mithril/pkg/tpu/packet"
	"google.golang.org/grpc"
)

const (
	defaultFeeInfoInterval = 10 * time.Minute
	defaultMaxBackoff      = 5 * time.Second
	feeInfoTimeout         = 10 * time.Second
)

var errIdentityChanged = errors.New("identity changed")

// BlockEngineConfig configures a BlockEngine session.
type BlockEngineConfig struct {
	Endpoint           harmonic.Endpoint
	InsecureSkipVerify bool
	// Identity authenticates the session; a switch reconnects it as the new one.
	Identity *identity.Holder
	// Packets takes the Block Engine's packets, as the TPU does.
	Packets harmonic.PacketSink
	// Bundles takes each message's bundles, on the bundle stream's goroutine.
	Bundles func([]*bundlepb.BundleUuid)
	// Zero values use the defaults: 10m, 5s.
	FeeInfoInterval time.Duration
	MaxBackoff      time.Duration
	// Dialer replaces the TCP dialer, for tests.
	Dialer func(ctx context.Context, addr string) (net.Conn, error)
}

// BlockEngine keeps an authenticated session with a Jito Block Engine:
// SubscribeBundles into the bundle stage, SubscribePackets into the TPU, and
// GetBlockBuilderFeeInfo on connect and every FeeInfoInterval.
type BlockEngine struct {
	cfg BlockEngineConfig
	// fee is the last valid fee info; it outlives sessions.
	fee atomic.Pointer[harmonic.FeeInfo]
}

func NewBlockEngine(cfg BlockEngineConfig) *BlockEngine {
	if cfg.FeeInfoInterval <= 0 {
		cfg.FeeInfoInterval = defaultFeeInfoInterval
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = defaultMaxBackoff
	}
	return &BlockEngine{cfg: cfg}
}

// FeeInfo returns the block builder the Block Engine last reported.
func (b *BlockEngine) FeeInfo() (harmonic.FeeInfo, bool) {
	fee := b.fee.Load()
	if fee == nil {
		return harmonic.FeeInfo{}, false
	}
	return *fee, true
}

// Run keeps a session open until ctx ends, reconnecting after a jittered
// backoff whenever it fails, or at once after an identity switch.
func (b *BlockEngine) Run(ctx context.Context) {
	for ctx.Err() == nil {
		err := b.runSession(ctx)
		_ = statsd.Gauge(statsd.JitoBlockEngineConnected, 0, nil)
		if ctx.Err() != nil {
			return
		}
		count(statsd.JitoBlockEngineResets, 1)
		mlog.Log.Warnf("Jito Block Engine %s session reset: %v", b.cfg.Endpoint.Target, err)
		if errors.Is(err, errIdentityChanged) {
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(harmonic.JitteredBackoff(b.cfg.MaxBackoff)):
		}
	}
}

func (b *BlockEngine) runSession(ctx context.Context) (err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer func() {
		if cause := context.Cause(ctx); cause != nil {
			err = cause
		}
	}()
	// Open streams stay bound to the identity that opened them, so a switch
	// ends the session. Listening starts before the handshake reads the
	// identity, so no switch is missed.
	defer b.cfg.Identity.OnSwap(func(_, _ *identity.Keypair) { cancel(errIdentityChanged) })()
	conn, err := harmonic.Dial(ctx, harmonic.DialConfig{
		Endpoint:           b.cfg.Endpoint,
		InsecureSkipVerify: b.cfg.InsecureSkipVerify,
		Dialer:             b.cfg.Dialer,
	})
	if err != nil {
		return err
	}
	defer conn.Close()
	tokens := harmonic.NewTokenSource(authpb.NewAuthServiceClient(conn), b.cfg.Identity)
	if err := tokens.Authenticate(ctx); err != nil {
		return err
	}
	// Every Block Engine call carries the access token; the auth calls do not.
	auth := grpc.PerRPCCredentials(tokens.Bearer())
	count(statsd.JitoBlockEngineSessions, 1)
	errs := make(chan error, 3)
	go func() { errs <- tokens.Run(ctx) }()

	client := blockenginepb.NewBlockEngineValidatorClient(conn)
	if err := b.refreshFeeInfo(ctx, client, auth); err != nil {
		return err
	}
	bundles, err := client.SubscribeBundles(ctx, &blockenginepb.SubscribeBundlesRequest{}, auth)
	if err == nil {
		err = harmonic.AwaitHeaders(bundles)
	}
	if err != nil {
		return fmt.Errorf("subscribe bundles: %w", err)
	}
	go func() { errs <- b.readBundles(bundles) }()
	packets, err := client.SubscribePackets(ctx, &blockenginepb.SubscribePacketsRequest{}, auth)
	if err == nil {
		err = harmonic.AwaitHeaders(packets)
	}
	if err != nil {
		return fmt.Errorf("subscribe packets: %w", err)
	}
	go func() { errs <- b.readPackets(packets) }()
	_ = statsd.Gauge(statsd.JitoBlockEngineConnected, 1, nil)
	mlog.Log.Infof("Jito Block Engine %s: session live", b.cfg.Endpoint.Target)

	feeInfo := time.NewTicker(b.cfg.FeeInfoInterval)
	defer feeInfo.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-errs:
			return err
		case <-feeInfo.C:
			if err := b.refreshFeeInfo(ctx, client, auth); err != nil {
				return err
			}
		}
	}
}

// refreshFeeInfo fetches the fee info. With a value already, an invalid
// answer or a failed call keeps it; an auth error, or any failure before the
// first value, fails the session, so it is redone after the backoff rather
// than at the next refresh.
func (b *BlockEngine) refreshFeeInfo(ctx context.Context, client blockenginepb.BlockEngineValidatorClient, auth grpc.CallOption) error {
	ctx, cancel := context.WithTimeout(ctx, feeInfoTimeout)
	defer cancel()
	resp, err := client.GetBlockBuilderFeeInfo(ctx, &blockenginepb.BlockBuilderFeeInfoRequest{}, auth)
	var fee harmonic.FeeInfo
	if err == nil {
		fee, err = harmonic.ParseFeeInfo(resp)
	}
	if err != nil {
		count(statsd.JitoBlockEngineFeeInfo, 1, "failed")
		if b.fee.Load() == nil || harmonic.IsAuthError(err) {
			return fmt.Errorf("get block builder fee info: %w", err)
		}
		mlog.Log.Warnf("Jito Block Engine %s: fee info: %v; keeping the previous value", b.cfg.Endpoint.Target, err)
		return nil
	}
	count(statsd.JitoBlockEngineFeeInfo, 1, "ok")
	if old := b.fee.Swap(&fee); old == nil || *old != fee {
		mlog.Log.Infof("Jito Block Engine %s: block builder %s, commission %d%%", b.cfg.Endpoint.Target, fee.Pubkey, fee.Commission)
	}
	return nil
}

func (b *BlockEngine) readBundles(stream grpc.ServerStreamingClient[blockenginepb.SubscribeBundlesResponse]) error {
	for {
		msg, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("bundle stream: %w", err)
		}
		count(statsd.JitoBlockEngineBundles, len(msg.GetBundles()))
		b.cfg.Bundles(msg.GetBundles())
	}
}

func (b *BlockEngine) readPackets(stream grpc.ServerStreamingClient[blockenginepb.SubscribePacketsResponse]) error {
	for {
		msg, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("packet stream: %w", err)
		}
		for _, pkt := range msg.GetBatch().GetPackets() {
			data := pkt.GetData()
			if len(data) == 0 || len(data) > tpupacket.DataSize {
				count(statsd.JitoBlockEnginePacketsDropped, 1, "size")
				continue
			}
			count(statsd.JitoBlockEnginePackets, 1)
			if !b.cfg.Packets.Submit(data, tpupacket.SourceBlockEngine) {
				count(statsd.JitoBlockEnginePacketsDropped, 1, "full")
			}
		}
	}
}

func count(m statsd.Metric, n int, labels ...string) {
	_ = statsd.Count(m, int64(n), labels)
}
