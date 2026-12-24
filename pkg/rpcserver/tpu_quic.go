package rpcserver

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"maps"
	"math/big"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
)

const (
	tpuQUICALPN             = "solana-tpu"
	tpuQUICMaxIdleTimeout   = 30 * time.Second
	tpuQUICMaxConnections   = 128
	tpuQUICHandshakeTimeout = 3 * time.Second
)

var defaultTPUQUICSender = newTPUQUICSender()

type tpuQUICSender struct {
	mu       sync.Mutex
	conns    map[netip.AddrPort]*quic.Conn
	dialing  int
	tlsConf  *tls.Config
	quicConf *quic.Config
}

func newTPUQUICSender() *tpuQUICSender {
	cert, err := newTPUQUICClientCertificate()
	if err != nil {
		panic(fmt.Sprintf("create TPU QUIC client certificate: %v", err))
	}

	return &tpuQUICSender{
		conns: make(map[netip.AddrPort]*quic.Conn),
		tlsConf: &tls.Config{
			Certificates:       []tls.Certificate{cert},
			InsecureSkipVerify: true,
			MinVersion:         tls.VersionTLS13,
			NextProtos:         []string{tpuQUICALPN},
			ClientSessionCache: tls.NewLRUClientSessionCache(128),
		},
		quicConf: &quic.Config{
			HandshakeIdleTimeout: tpuQUICHandshakeTimeout,
			MaxIdleTimeout:       tpuQUICMaxIdleTimeout,
			TokenStore:           quic.NewLRUTokenStore(128, 4),
		},
	}
}

func (sender *tpuQUICSender) Send(ctx context.Context, payload []byte, addr netip.AddrPort) error {
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		conn, err := sender.connection(ctx, addr)
		if err != nil {
			lastErr = err
			continue
		}

		if err := sender.sendOnConnection(ctx, conn, payload); err != nil {
			// A caller's deadline does not invalidate other callers' streams.
			if ctx.Err() != nil {
				return ctx.Err()
			}
			lastErr = err
			sender.dropConnection(addr, conn)
			continue
		}
		return nil
	}
	return lastErr
}

func (sender *tpuQUICSender) connection(ctx context.Context, addr netip.AddrPort) (*quic.Conn, error) {
	sender.mu.Lock()
	if conn := sender.conns[addr]; conn != nil {
		if conn.Context().Err() == nil {
			sender.mu.Unlock()
			return conn, nil
		}
		delete(sender.conns, addr)
	}
	// Let old leaders time out instead of keeping every past connection
	// alive. Reserve a slot before dialing, including concurrent requests.
	if len(sender.conns)+sender.dialing >= tpuQUICMaxConnections {
		maps.DeleteFunc(sender.conns, func(_ netip.AddrPort, c *quic.Conn) bool {
			return c.Context().Err() != nil
		})
		if len(sender.conns)+sender.dialing >= tpuQUICMaxConnections {
			sender.mu.Unlock()
			return nil, fmt.Errorf("TPU connection limit reached")
		}
	}
	sender.dialing++
	sender.mu.Unlock()

	conn, err := quic.DialAddr(ctx, addr.String(), sender.tlsConfigFor(addr), sender.quicConf)
	sender.mu.Lock()
	defer sender.mu.Unlock()
	sender.dialing--
	if err != nil {
		return nil, err
	}

	if existing := sender.conns[addr]; existing != nil && existing.Context().Err() == nil {
		_ = conn.CloseWithError(0, "superseded")
		return existing, nil
	}
	sender.conns[addr] = conn
	return conn, nil
}

func (sender *tpuQUICSender) tlsConfigFor(addr netip.AddrPort) *tls.Config {
	conf := sender.tlsConf.Clone()
	conf.ServerName = tpuQUICServerName(addr)
	return conf
}

func (sender *tpuQUICSender) sendOnConnection(ctx context.Context, conn *quic.Conn, payload []byte) error {
	stream, err := conn.OpenUniStreamSync(ctx)
	if err != nil {
		return err
	}

	if deadline, ok := ctx.Deadline(); ok {
		_ = stream.SetWriteDeadline(deadline)
	}

	remaining := payload
	for len(remaining) > 0 {
		if err := ctx.Err(); err != nil {
			stream.CancelWrite(0)
			return err
		}
		written, err := stream.Write(remaining)
		if err != nil {
			stream.CancelWrite(0)
			return err
		}
		if written == 0 {
			stream.CancelWrite(0)
			return fmt.Errorf("short QUIC stream write: wrote 0 of %d bytes", len(remaining))
		}
		remaining = remaining[written:]
	}

	if err := stream.Close(); err != nil {
		return err
	}
	return nil
}

func (sender *tpuQUICSender) dropConnection(addr netip.AddrPort, conn *quic.Conn) {
	sender.mu.Lock()
	if sender.conns[addr] == conn {
		delete(sender.conns, addr)
	}
	sender.mu.Unlock()
	_ = conn.CloseWithError(0, "dropped")
}

func tpuQUICServerName(addr netip.AddrPort) string {
	host := addr.Addr().String()
	if addr.Addr().Is6() {
		host = strings.ReplaceAll(host, ":", "-")
	}
	return host + "." + strconv.Itoa(int(addr.Port())) + ".sol"
}

func newTPUQUICClientCertificate() (tls.Certificate, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}

	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			CommonName: "Solana node",
		},
		NotBefore:             time.Unix(0, 0),
		NotAfter:              time.Date(4096, 1, 1, 0, 0, 0, 0, time.UTC),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		DNSNames:              []string{"localhost"},
		BasicConstraintsValid: true,
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, template, pub, priv)
	if err != nil {
		return tls.Certificate{}, err
	}
	cert, err := x509.ParseCertificate(certDER)
	if err != nil {
		return tls.Certificate{}, err
	}

	return tls.Certificate{
		Certificate: [][]byte{certDER},
		PrivateKey:  priv,
		Leaf:        cert,
	}, nil
}
