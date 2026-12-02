package rpcserver

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
)

// Defaults for the size of one HTTP request and the calls of one batch. The
// JSON-RPC library alone would take 100 MiB and any number of calls. Agave
// takes 50 KiB; this node's default leaves room for large requests an
// operator sends to their own node.
const (
	defaultMaxRequestMiB = 16
	defaultMaxBatchCalls = 100
)

// SetRequestLimits sets the largest HTTP request body, in MiB, and the most
// calls one batch may hold (rpc.max_request_mb, rpc.max_batch_calls). Zero
// keeps the default of each; a negative value removes that limit, for a node
// only its operator calls. Set before the HTTP server starts.
func (server *RpcServer) SetRequestLimits(requestMiB, batchCalls int) {
	server.maxRequestMiB, server.maxBatchCalls = requestMiB, batchCalls
}

func (server *RpcServer) requestLimits() (bytes int64, calls int) {
	bytes, calls = defaultMaxRequestMiB<<20, defaultMaxBatchCalls
	switch {
	case server.maxRequestMiB > 0:
		bytes = int64(server.maxRequestMiB) << 20
	case server.maxRequestMiB < 0:
		bytes = 0
	}
	switch {
	case server.maxBatchCalls > 0:
		calls = server.maxBatchCalls
	case server.maxBatchCalls < 0:
		calls = 0
	}
	return bytes, calls
}

// limitRequest refuses a request whose body is over the size limit or whose
// batch holds too many calls, and reports whether it did. Otherwise the body
// it read is put back for the JSON-RPC server.
func (server *RpcServer) limitRequest(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPost || r.Body == nil || r.Body == http.NoBody || strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade") {
		return false
	}
	maxBytes, maxCalls := server.requestLimits()
	if maxBytes == 0 && maxCalls == 0 {
		return false
	}
	tooLarge := func() bool {
		writeRPCProbeError(w, nil, http.StatusRequestEntityTooLarge, -32600, fmt.Sprintf("request is larger than %d MiB, the most this node accepts (rpc.max_request_mb)", maxBytes>>20))
		return true
	}
	if maxBytes > 0 && r.ContentLength > maxBytes {
		return tooLarge()
	}
	source := io.Reader(r.Body)
	if maxBytes > 0 {
		source = http.MaxBytesReader(w, r.Body, maxBytes)
	}
	body, err := io.ReadAll(source)
	if err != nil {
		var over *http.MaxBytesError
		if errors.As(err, &over) {
			return tooLarge()
		}
		writeRPCProbeError(w, nil, http.StatusBadRequest, -32700, "Parse error")
		return true
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	if trimmed := bytes.TrimSpace(body); maxCalls > 0 && len(trimmed) > 0 && trimmed[0] == '[' {
		switch n, ok := countBatchCalls(trimmed, maxCalls); {
		case !ok:
			// The JSON-RPC server's decoder would act on a leading batch and
			// ignore what follows, so a body that is not exactly one JSON
			// value never reaches it.
			writeRPCProbeError(w, nil, http.StatusBadRequest, -32700, "Parse error")
			return true
		case n > maxCalls:
			writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, fmt.Sprintf("batch of more than %d calls is over the limit (rpc.max_batch_calls)", maxCalls))
			return true
		}
	}
	return false
}

// countBatchCalls counts the calls of the JSON array in body, stopping after
// maxCalls+1. ok is false when body is not one well-formed JSON array with
// nothing after it.
func countBatchCalls(body []byte, maxCalls int) (n int, ok bool) {
	dec := json.NewDecoder(bytes.NewReader(body))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('[') {
		return 0, false
	}
	for dec.More() {
		var call json.RawMessage
		if dec.Decode(&call) != nil {
			return n, false
		}
		if n++; n > maxCalls {
			return n, true
		}
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim(']') {
		return n, false
	}
	if _, err := dec.Token(); err != io.EOF {
		return n, false
	}
	return n, true
}
