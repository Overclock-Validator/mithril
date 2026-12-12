package snapshotdl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/solana-snapshot-finder-go/pkg/rpc"
	"github.com/gagliardetto/solana-go"
)

const (
	snapshotHTTPUserAgent = "mithril/snapshot-dl"
	maxRPCResponseBytes   = 64 << 20 // 64 MiB covers Mainnet getClusterNodes (~3k+ nodes)
)

var snapshotRPCHTTPClient = &http.Client{
	CheckRedirect: SafeRedirectPolicy,
	Transport: &http.Transport{
		DialContext: SafeSnapshotDialContext(&net.Dialer{
			Timeout:   8 * time.Second,
			KeepAlive: 30 * time.Second,
		}),
		TLSHandshakeTimeout:   8 * time.Second,
		ResponseHeaderTimeout: 12 * time.Second,
		MaxIdleConns:          32,
		MaxIdleConnsPerHost:   4,
		IdleConnTimeout:       30 * time.Second,
	},
}

type jsonRPCResponse struct {
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

type clusterNodeJSON struct {
	Pubkey  string  `json:"pubkey"`
	RPC     *string `json:"rpc"`
	Version *string `json:"version"`
}

func uniqueRPCEndpoints(endpoints ...string) []string {
	out := make([]string, 0, len(endpoints))
	seen := make(map[string]struct{}, len(endpoints))
	for _, ep := range endpoints {
		ep = strings.TrimSpace(ep)
		if ep == "" {
			continue
		}
		if _, ok := seen[ep]; ok {
			continue
		}
		seen[ep] = struct{}{}
		out = append(out, ep)
	}
	return out
}

func callSolanaJSONRPC(ctx context.Context, endpoint, method string, out any) error {
	payload, err := json.Marshal(struct {
		JSONRPC string `json:"jsonrpc"`
		ID      int    `json:"id"`
		Method  string `json:"method"`
	}{
		JSONRPC: "2.0",
		ID:      1,
		Method:  method,
	})
	if err != nil {
		return err
	}

	ctx = ContextForSnapshotURL(ctx, endpoint)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build %s request for %s: %s", method, RedactURL(endpoint), SanitizeURLError(err))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", snapshotHTTPUserAgent)

	resp, err := snapshotRPCHTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("call %s on %s: %s", method, RedactURL(endpoint), SanitizeURLError(err))
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxRPCResponseBytes+1))
	if err != nil {
		return fmt.Errorf("read %s response from %s: %s", method, RedactURL(endpoint), SanitizeURLError(err))
	}
	if len(body) > maxRPCResponseBytes {
		return fmt.Errorf("%s response from %s exceeded %d bytes", method, RedactURL(endpoint), maxRPCResponseBytes)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d from %s (%s)", resp.StatusCode, RedactURL(endpoint), method)
	}

	var envelope jsonRPCResponse
	if err := json.Unmarshal(body, &envelope); err != nil {
		return fmt.Errorf("decode %s envelope from %s: %v", method, RedactURL(endpoint), err)
	}
	if envelope.Error != nil {
		return fmt.Errorf("RPC error %d from %s (%s): %s", envelope.Error.Code, RedactURL(endpoint), method, envelope.Error.Message)
	}
	if err := json.Unmarshal(envelope.Result, out); err != nil {
		return fmt.Errorf("decode %s result from %s: %v", method, RedactURL(endpoint), err)
	}
	return nil
}

// fetchClusterReferenceSlot queries configured RPC endpoints in parallel
// and returns the upper-median slot across >= 3 RPCs (or highest valid
// slot for 1-2 RPCs), preferring the lowest-RTT endpoint at that slot.
func fetchClusterReferenceSlot(ctx context.Context, endpoints []string) (int, string, error) {
	eps := uniqueRPCEndpoints(endpoints...)
	if len(eps) == 0 {
		return 0, "", fmt.Errorf("no RPC endpoints configured")
	}
	ctx = WithAllowedPrivateHosts(ctx, eps...)

	type slotOutcome struct {
		idx      int
		endpoint string
		slot     int
		rtt      time.Duration
		err      error
	}

	ch := make(chan slotOutcome, len(eps))
	qCtx, qCancel := context.WithCancel(ctx)
	defer qCancel()

	var wg sync.WaitGroup
	for i, ep := range eps {
		wg.Add(1)
		go func(idx int, endpoint string) {
			defer wg.Done()
			reqCtx, cancel := context.WithTimeout(qCtx, 8*time.Second)
			defer cancel()
			start := time.Now()
			var slotPtr *uint64
			err := callSolanaJSONRPC(reqCtx, endpoint, "getSlot", &slotPtr)
			if err == nil && slotPtr == nil {
				err = fmt.Errorf("RPC %s returned null getSlot result", RedactURL(endpoint))
			}
			var slot uint64
			if slotPtr != nil {
				slot = *slotPtr
			}
			if err == nil && slot > math.MaxInt64 {
				err = fmt.Errorf("RPC %s returned slot overflow %d", RedactURL(endpoint), slot)
			}
			ch <- slotOutcome{
				idx:      idx,
				endpoint: endpoint,
				slot:     int(slot),
				rtt:      time.Since(start),
				err:      err,
			}
		}(i, ep)
	}
	go func() {
		wg.Wait()
		close(ch)
	}()

	var valid []slotOutcome
	var errs []error
	var hedgeTimer *time.Timer
	var hedgeCh <-chan time.Time
	defer func() {
		if hedgeTimer != nil {
			hedgeTimer.Stop()
		}
	}()

loop:
	for {
		select {
		case res, ok := <-ch:
			if !ok {
				break loop
			}
			if res.err != nil {
				errs = append(errs, res.err)
				continue
			}
			valid = append(valid, res)
			if hedgeTimer == nil && len(eps) > 1 {
				hedgeTimer = time.NewTimer(400 * time.Millisecond)
				hedgeCh = hedgeTimer.C
			}
		case <-hedgeCh:
			qCancel()
			hedgeCh = nil
		}
	}
	if len(valid) == 0 {
		return 0, "", fmt.Errorf("all %d RPC endpoint(s) failed getSlot: %w", len(eps), errors.Join(errs...))
	}

	sort.Slice(valid, func(i, j int) bool {
		if valid[i].slot != valid[j].slot {
			return valid[i].slot < valid[j].slot
		}
		return valid[i].rtt < valid[j].rtt
	})

	// Upper median across >= 3 RPCs (highest valid slot for 1-2 RPCs), then
	// select the lowest-RTT endpoint matching that slot.
	targetIdx := len(valid) - 1
	if len(valid) >= 3 {
		targetIdx = len(valid) / 2
	}
	targetSlot := valid[targetIdx].slot
	chosen := valid[targetIdx]
	for _, cand := range valid {
		if cand.slot == targetSlot {
			chosen = cand // sorted by rtt ascending within each slot
			break
		}
	}
	if len(errs) > 0 {
		mlog.Log.Infof("getSlot succeeded via %s (slot=%d); %d other RPC(s) failed: %v", RedactURL(chosen.endpoint), chosen.slot, len(errs), errors.Join(errs...))
	}
	return chosen.slot, chosen.endpoint, nil
}

// fetchClusterSnapshotNodes queries all endpoints in parallel for getClusterNodes
// and forms the deduplicated union of advertised validator RPC addresses.
func fetchClusterSnapshotNodes(
	ctx context.Context,
	endpoints []string,
	known map[solana.PublicKey]struct{},
	onlyKnown bool,
) ([]rpc.RPCNode, error) {
	eps := uniqueRPCEndpoints(endpoints...)
	if len(eps) == 0 {
		return nil, fmt.Errorf("no RPC endpoints configured")
	}
	ctx = WithAllowedPrivateHosts(ctx, eps...)

	type nodesOutcome struct {
		endpoint string
		nodes    []clusterNodeJSON
		err      error
	}

	ch := make(chan nodesOutcome, len(eps))
	qCtx, qCancel := context.WithCancel(ctx)
	defer qCancel()

	var wg sync.WaitGroup
	for _, ep := range eps {
		wg.Add(1)
		go func(endpoint string) {
			defer wg.Done()
			reqCtx, cancel := context.WithTimeout(qCtx, 15*time.Second)
			defer cancel()
			var raw []clusterNodeJSON
			err := callSolanaJSONRPC(reqCtx, endpoint, "getClusterNodes", &raw)
			ch <- nodesOutcome{endpoint: endpoint, nodes: raw, err: err}
		}(ep)
	}
	go func() {
		wg.Wait()
		close(ch)
	}()

	seenAddr := make(map[string]int)
	var union []rpc.RPCNode
	var errs []error
	succeeded := 0
	var hedgeTimer *time.Timer
	var hedgeCh <-chan time.Time
	defer func() {
		if hedgeTimer != nil {
			hedgeTimer.Stop()
		}
	}()

nodesLoop:
	for {
		select {
		case res, ok := <-ch:
			if !ok {
				break nodesLoop
			}
			if res.err != nil {
				errs = append(errs, res.err)
				continue
			}
			succeeded++
			if hedgeTimer == nil && len(eps) > 1 {
				hedgeTimer = time.NewTimer(800 * time.Millisecond)
				hedgeCh = hedgeTimer.C
			}
			for _, cn := range res.nodes {
				if cn.RPC == nil {
					continue
				}
				addr := strings.TrimSpace(*cn.RPC)
				if addr == "" {
					continue
				}
				if onlyKnown {
					pk, err := solana.PublicKeyFromBase58(strings.TrimSpace(cn.Pubkey))
					if err != nil {
						continue
					}
					if _, allowed := known[pk]; !allowed {
						continue
					}
				}
				version := ""
				if cn.Version != nil {
					version = strings.TrimSpace(*cn.Version)
				}
				if idx, dup := seenAddr[addr]; dup {
					if union[idx].Version == "" && version != "" {
						union[idx].Version = version
					}
					continue
				}
				seenAddr[addr] = len(union)
				union = append(union, rpc.RPCNode{
					Address:  addr,
					Version:  version,
					IsStatic: false,
				})
			}
		case <-hedgeCh:
			qCancel()
			hedgeCh = nil
		}
	}

	if succeeded == 0 {
		return nil, fmt.Errorf("getClusterNodes failed on all %d RPC endpoint(s): %w", len(eps), errors.Join(errs...))
	}
	if len(errs) > 0 && len(eps) > 1 {
		mlog.Log.Infof("getClusterNodes united %d node(s) from %d/%d RPC(s); failed endpoints: %v",
			len(union), succeeded, len(eps), errors.Join(errs...))
	} else if len(eps) > 1 {
		mlog.Log.Infof("getClusterNodes united %d unique node(s) across %d RPC endpoint(s)", len(union), succeeded)
	}
	return union, nil
}
