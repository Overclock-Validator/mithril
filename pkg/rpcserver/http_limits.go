package rpcserver

import (
	"io"
	"net/http"
	"time"
)

// Limits on how long a connection may hold the RPC listener without progress.
// None of them bounds how long a method may run: a client that has sent its
// whole request waits for its answer.
var (
	rpcHeaderTimeout = 10 * time.Second  // to send a request's headers
	rpcBodyTimeout   = 60 * time.Second  // to send its body
	rpcIdleTimeout   = 120 * time.Second // between requests on one connection
)

const (
	rpcMaxHeaderBytes = 64 << 10

	// A subscriber that answers no ping for pubsubReadTimeout is gone.
	pubsubPingInterval = 30 * time.Second
	pubsubReadTimeout  = 90 * time.Second
)

func newRPCHTTPServer(handler http.Handler) *http.Server {
	return &http.Server{Handler: handler, ReadHeaderTimeout: rpcHeaderTimeout, IdleTimeout: rpcIdleTimeout, MaxHeaderBytes: rpcMaxHeaderBytes}
}

// limitBodyTime bounds how long r's body may take to arrive. The server's own
// ReadTimeout is no substitute: it also cancels a request whose method is
// still running when it expires.
func limitBodyTime(w http.ResponseWriter, r *http.Request) {
	if r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 {
		return
	}
	controller := http.NewResponseController(w)
	if controller.SetReadDeadline(time.Now().Add(rpcBodyTimeout)) != nil {
		return // not a connection of this server's
	}
	r.Body = &timedBody{ReadCloser: r.Body, controller: controller}
}

// timedBody lifts the deadline when the body has been read.
type timedBody struct {
	io.ReadCloser
	controller *http.ResponseController
}

func (b *timedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err == io.EOF {
		_ = b.controller.SetReadDeadline(time.Time{})
	}
	return n, err
}
