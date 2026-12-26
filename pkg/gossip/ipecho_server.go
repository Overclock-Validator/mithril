package gossip

import (
	"context"
	"io"
	"net"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
)

const (
	ipEchoRequestLength  = ipEchoHeaderLength + 16 + 1
	ipEchoMaxConnections = 64
)

// serveIPEcho answers QueryEntrypoint on the TCP port beside the gossip socket,
// so that a joining node can use this one as its entrypoint: it learns its
// public address and the cluster's shred version. It does not test whether the
// caller's ports are reachable, which Agave's server does on request.
func (c *Client) serveIPEcho(ctx context.Context, addr *net.UDPAddr) {
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: addr.IP, Port: addr.Port, Zone: addr.Zone})
	if err != nil {
		mlog.Log.Warnf("gossip: new nodes cannot use this one as their entrypoint: %v", err)
		return
	}
	stop := context.AfterFunc(ctx, func() { listener.Close() })
	defer stop()
	slots := make(chan struct{}, ipEchoMaxConnections)
	for {
		conn, err := listener.AcceptTCP()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			time.Sleep(100 * time.Millisecond) // out of file descriptors, most likely
			continue
		}
		select {
		case slots <- struct{}{}:
			go func() {
				defer func() { conn.Close(); <-slots }()
				c.answerIPEcho(conn)
			}()
		default:
			conn.Close()
		}
	}
}

func (c *Client) answerIPEcho(conn *net.TCPConn) {
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	var request [ipEchoRequestLength]byte
	if _, err := io.ReadFull(conn, request[:]); err != nil {
		return
	}
	if [ipEchoHeaderLength]byte(request[:ipEchoHeaderLength]) != [ipEchoHeaderLength]byte{} {
		return
	}
	var e encoder
	e.fixed(make([]byte, ipEchoHeaderLength))
	if err := encodeIP(&e, conn.RemoteAddr().(*net.TCPAddr).IP); err != nil {
		return
	}
	e.bool(true)
	e.u16(c.ShredVersion())
	_, _ = conn.Write(e.bytes())
}
