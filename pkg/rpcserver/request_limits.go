package rpcserver

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/gagliardetto/solana-go"
)

// Leave room for account overrides and simulations of multiple transactions.
const (
	defaultMaxRequestMiB        = 16
	defaultMaxBatchCalls        = 100
	maxBase58PubkeyLen          = 44
	maxBase58SignatureLen       = 88
	maxRPCIDBytes               = 256
	maxNoParamsBytes            = 1 << 10
	maxStandardRPCParamsBytes   = 16 << 10
	maxStandardRPCParamElements = 16
)

// decodeBoundedParams streams a top-level JSON-RPC params array while bounding
// both total raw byte size (when maxBytes > 0) and element count (when
// maxElems >= 0) before allocating slice entries, preventing heap amplification
// from multi-million-element parameter arrays.
func decodeBoundedParams(p []byte, maxBytes, maxElems int) ([]json.RawMessage, error) {
	if len(p) == 0 {
		return nil, nil
	}
	if maxBytes > 0 && len(p) > maxBytes {
		return nil, fmt.Errorf("parameters exceed %d bytes", maxBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(p))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if tok == nil {
		if _, err := dec.Token(); err != io.EOF {
			return nil, fmt.Errorf("parameters must contain one JSON value")
		}
		return nil, nil
	}
	if tok != json.Delim('[') {
		return nil, fmt.Errorf("parameters must be a JSON array")
	}
	out := []json.RawMessage{}
	for dec.More() {
		if maxElems >= 0 && len(out) >= maxElems {
			return nil, fmt.Errorf("too many parameters (max %d)", maxElems)
		}
		var elem json.RawMessage
		if err := dec.Decode(&elem); err != nil {
			return nil, err
		}
		out = append(out, elem)
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim(']') {
		return nil, fmt.Errorf("invalid parameter array")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("parameters must contain one JSON value")
	}
	return out, nil
}

// decodeBoundedStringArray streams a JSON array of strings, stopping as soon as
// more than maxElems entries appear so oversized arrays fail in O(1) memory.
func decodeBoundedStringArray(raw json.RawMessage, maxElems int) (out []string, overLimit bool, err error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, false, err
	}
	if tok == nil {
		if _, err := dec.Token(); err != io.EOF {
			return nil, false, fmt.Errorf("expected single JSON value")
		}
		return nil, false, nil
	}
	if tok != json.Delim('[') {
		return nil, false, fmt.Errorf("expected JSON array")
	}
	out = []string{}
	for dec.More() {
		if maxElems >= 0 && len(out) >= maxElems {
			return nil, true, fmt.Errorf("too many items (max %d)", maxElems)
		}
		var s string
		if err := dec.Decode(&s); err != nil {
			return out, false, err
		}
		out = append(out, s)
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim(']') {
		return out, false, fmt.Errorf("invalid JSON array")
	}
	if _, err := dec.Token(); err != io.EOF {
		return out, false, fmt.Errorf("expected single JSON value")
	}
	return out, false, nil
}

// validRPCID checks that a JSON-RPC request ID is omitted or a bounded string,
// number, or null. Bounding raw ID bytes prevents multi-MiB echo amplification.
func validRPCID(id json.RawMessage) bool {
	if len(id) == 0 {
		return true
	}
	if len(id) > maxRPCIDBytes {
		return false
	}
	c := id[0]
	return c == '"' || c == 'n' || c == '-' || (c >= '0' && c <= '9')
}

// parseRPCPubkey rejects oversized strings before calling PublicKeyFromBase58,
// which falls back to an O(N^2) decoder when the input exceeds 44 bytes.
func parseRPCPubkey(s string) (solana.PublicKey, error) {
	if len(s) == 0 || len(s) > maxBase58PubkeyLen {
		return solana.PublicKey{}, errors.New("invalid base58 public key length")
	}
	return solana.PublicKeyFromBase58(s)
}

func parseRPCHash(s string) (solana.Hash, error) {
	if len(s) == 0 || len(s) > maxBase58PubkeyLen {
		return solana.Hash{}, errors.New("invalid base58 hash length")
	}
	return solana.HashFromBase58(s)
}

func parseRPCSignature(s string) (solana.Signature, error) {
	if len(s) == 0 || len(s) > maxBase58SignatureLen {
		return solana.Signature{}, errors.New("invalid base58 signature length")
	}
	return solana.SignatureFromBase58(s)
}

// boundedErrorText limits user-supplied text interpolated into RPC error
// messages so a large or control-byte-heavy request cannot amplify replies.
func boundedErrorText(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(min(len(s), maxBytes+3))
	truncated := false
	for _, r := range s {
		if r < 0x20 || r == 0x7f || !utf8.ValidRune(r) {
			r = '?'
		}
		n := utf8.RuneLen(r)
		if b.Len()+n > maxBytes {
			truncated = true
			break
		}
		b.WriteRune(r)
	}
	if truncated {
		b.WriteString("...")
	}
	return b.String()
}

// aliasRequestHeadroom accommodates small envelope growth from ID aliasing on
// valid max-size batches; raw wire size is already enforced at limitRequest
// (HTTP) and conn.SetReadLimit (WebSocket).
const aliasRequestHeadroom = 64 << 10

// SetRequestLimits sets the largest HTTP body or WebSocket message, in MiB, and
// the most calls one batch may hold (rpc.max_request_mb, rpc.max_batch_calls).
// Zero keeps the default of each; a negative value disables that limit. Call
// before the HTTP server starts.
func (server *RpcServer) SetRequestLimits(requestMiB, batchCalls int) {
	server.maxRequestMiB, server.maxBatchCalls = requestMiB, batchCalls
	maxBytes, _ := server.requestLimits()
	if maxBytes == 0 {
		// go-jsonrpc reads limit+1 bytes to distinguish an oversized body.
		maxBytes = math.MaxInt64 - 1
	} else if maxBytes <= math.MaxInt64-1-aliasRequestHeadroom {
		maxBytes += aliasRequestHeadroom
	}
	server.configureRPCService(maxBytes)
}

func (server *RpcServer) requestLimits() (bytes int64, calls int) {
	bytes, calls = defaultMaxRequestMiB<<20, defaultMaxBatchCalls
	switch {
	case int64(server.maxRequestMiB) > math.MaxInt64>>20:
		bytes = math.MaxInt64 - 1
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

// limitRequest reads one complete body for the method probe and restores it
// for the JSON-RPC server. A true second result means the request was refused.
func (server *RpcServer) limitRequest(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	if r.Method != http.MethodPost || r.Body == nil || r.Body == http.NoBody {
		return nil, false
	}
	maxBytes, maxCalls := server.requestLimits()
	tooLarge := func() ([]byte, bool) {
		writeRPCProbeError(w, nil, http.StatusRequestEntityTooLarge, -32600, fmt.Sprintf("request is larger than %d MiB, the most this node accepts (rpc.max_request_mb)", maxBytes>>20))
		return nil, true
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
		return nil, true
	}
	// The dispatcher decodes only the first value. The method probe unmarshals
	// small requests; validate larger ones here even if limits are disabled.
	if trimmed := bytes.TrimLeft(body, " \t\r\n"); maxCalls > 0 && len(trimmed) > 0 && trimmed[0] == '[' {
		switch n, ok := countBatchCalls(trimmed, maxCalls); {
		case !ok:
			writeRPCProbeError(w, nil, http.StatusBadRequest, -32700, "Parse error")
			return nil, true
		case n > maxCalls:
			writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, fmt.Sprintf("batch of more than %d calls is over the limit (rpc.max_batch_calls)", maxCalls))
			return nil, true
		}
	} else if len(body) > maxQuietMethodProbeBody && !json.Valid(body) {
		writeRPCProbeError(w, nil, http.StatusInternalServerError, -32700, "Parse error")
		return nil, true
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	return body, false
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
			return n, json.Valid(body)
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
