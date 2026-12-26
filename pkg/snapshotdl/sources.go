package snapshotdl

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/solana-snapshot-finder-go/pkg/config"
	"github.com/Overclock-Validator/solana-snapshot-finder-go/pkg/rpc"
	"github.com/gagliardetto/solana-go"
)

// ValidateKnownValidators rejects an unusable source restriction before bootstrap.
func (sc SnapshotConfig) ValidateKnownValidators() error {
	_, err := sc.knownValidatorSet()
	return err
}

func (sc SnapshotConfig) knownValidatorSet() (map[solana.PublicKey]struct{}, error) {
	if sc.OnlyKnownRPC && len(sc.KnownValidators) == 0 {
		return nil, fmt.Errorf("snapshot.only_known_rpc requires nonempty snapshot.known_validators")
	}
	known := make(map[solana.PublicKey]struct{}, len(sc.KnownValidators))
	for _, identity := range sc.KnownValidators {
		pubkey, err := solana.PublicKeyFromBase58(strings.TrimSpace(identity))
		if err != nil {
			return nil, fmt.Errorf("invalid snapshot.known_validators identity %q: %w", identity, err)
		}
		known[pubkey] = struct{}{}
	}
	return known, nil
}

// discoverSnapshotRPCNodes is shared by all full and incremental selection paths.
// Restricted discovery retains identities from getClusterNodes, which the upstream
// finder otherwise discards. If cluster discovery is unavailable, a configured RPC
// can qualify through getIdentity, but is never implicitly trusted as a snapshot
// source. These RPC responses are trusted; this does not verify signed gossip
// records or change the downloader's handling of HTTP redirects.
func discoverSnapshotRPCNodes(ctx context.Context, sc SnapshotConfig, cfg config.Config, preferredRPC string) ([]rpc.RPCNode, error) {
	known, err := sc.knownValidatorSet()
	if err != nil {
		return nil, err
	}
	endpoints := uniqueRPCEndpoints(append([]string{preferredRPC}, cfg.RPCAddresses...)...)
	ctx = WithAllowedPrivateHosts(ctx, endpoints...)
	if !sc.OnlyKnownRPC {
		nodes, err := fetchClusterSnapshotNodes(ctx, endpoints, nil, false)
		if err != nil {
			mlog.Log.Warnf("Snapshot cluster discovery failed (%v); falling back to configured RPC endpoints", err)
		}
		nodes, added := addConfiguredSnapshotRPCNodes(nodes, preferredRPC, cfg.RPCAddresses)
		if added > 0 {
			mlog.Log.Infof("Added %d configured RPC endpoint(s) to snapshot probe candidates", added)
		}
		if len(nodes) == 0 {
			if err != nil {
				return nil, fmt.Errorf("no rpc nodes available from cluster: %w", err)
			}
			return nil, fmt.Errorf("no rpc nodes available from cluster")
		}
		return nodes, nil
	}

	nodes, lastErr := fetchClusterSnapshotNodes(ctx, endpoints, known, true)
	seenKeys := make(map[string]struct{}, len(nodes)*2)
	for _, n := range nodes {
		for _, k := range snapshotEndpointKeys(n.Address) {
			seenKeys[k] = struct{}{}
		}
	}
	for _, endpoint := range endpoints {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		epKeys := snapshotEndpointKeys(endpoint)
		alreadySeen := false
		for _, k := range epKeys {
			if _, exists := seenKeys[k]; exists {
				alreadySeen = true
				break
			}
		}
		if alreadySeen {
			continue
		}
		for _, k := range epKeys {
			seenKeys[k] = struct{}{}
		}
		node, err := configuredKnownValidatorRPCNode(ctx, endpoint, known)
		if err != nil {
			if lastErr == nil {
				lastErr = err
			}
			continue
		}
		nodes = append(nodes, node)
	}
	if len(nodes) > 0 {
		mlog.Log.Infof("Restricted snapshot discovery to %d known-validator RPC node(s)", len(nodes))
		return nodes, nil
	}
	if lastErr != nil {
		return nil, fmt.Errorf("no known-validator snapshot RPC nodes available: %w", lastErr)
	}
	return nil, fmt.Errorf("no known-validator snapshot RPC nodes available (snapshot.only_known_rpc is enabled)")
}

func configuredKnownValidatorRPCNode(ctx context.Context, endpoint string, known map[solana.PublicKey]struct{}) (rpc.RPCNode, error) {
	ctx = WithAllowedPrivateHosts(ctx, endpoint)
	requestCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	var identity struct {
		Identity string `json:"identity"`
	}
	if err := callSolanaJSONRPC(requestCtx, endpoint, "getIdentity", &identity); err != nil {
		return rpc.RPCNode{}, fmt.Errorf("verify configured snapshot RPC identity: %w", err)
	}
	idStr := strings.TrimSpace(identity.Identity)
	if idStr == "" {
		return rpc.RPCNode{}, fmt.Errorf("configured snapshot RPC returned no identity")
	}
	idPubkey, err := solana.PublicKeyFromBase58(idStr)
	if err != nil {
		return rpc.RPCNode{}, fmt.Errorf("invalid configured snapshot RPC identity %q: %w", idStr, err)
	}
	if _, allowed := known[idPubkey]; !allowed {
		return rpc.RPCNode{}, fmt.Errorf("configured snapshot RPC identity %s is not a known validator", idPubkey)
	}
	var version struct {
		SolanaCore string `json:"solana-core"`
	}
	if err := callSolanaJSONRPC(requestCtx, endpoint, "getVersion", &version); err != nil {
		return rpc.RPCNode{}, fmt.Errorf("get known-validator snapshot RPC version: %w", err)
	}
	if strings.TrimSpace(version.SolanaCore) == "" {
		return rpc.RPCNode{}, fmt.Errorf("known-validator snapshot RPC returned no version")
	}
	return rpc.RPCNode{Address: endpoint, Version: strings.TrimSpace(version.SolanaCore)}, nil
}
