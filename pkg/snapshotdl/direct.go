package snapshotdl

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
)

// ErrNoIncremental means that the full snapshot is the newest state on offer.
var ErrNoIncremental = errors.New("no incremental snapshot builds on this full snapshot")

// directOffer is what one configured endpoint serves.
type directOffer struct {
	peer             string
	fullURL, incrURL string
	full, end        int // end is the slot the node reaches with both
	rtt              time.Duration
}

// directOffers asks the configured endpoints themselves for snapshots. A small
// private network has no RPC node that lists the cluster, which the public
// discovery starts from, and a Mithril node answers for the snapshots it built.
func directOffers(ctx context.Context, cfg SnapshotConfig) []directOffer {
	if cfg.OnlyKnownRPC { // needs identities, which only discovery knows
		return nil
	}
	found := make([]*directOffer, len(cfg.DirectPeers))
	var wg sync.WaitGroup
	for i, peer := range cfg.DirectPeers {
		wg.Go(func() {
			peer = strings.TrimSuffix(peer, "/")
			start := time.Now()
			url, err := resolveArchive(ctx, peer+"/snapshot.tar.zst")
			if err != nil {
				mlog.Log.FileOnlyf("snapshot source %s: %v", peer, err)
				return
			}
			o := &directOffer{peer: peer, fullURL: url, rtt: time.Since(start)}
			slots, ok := archiveSlots(url, "snapshot-", 1)
			if !ok {
				mlog.Log.FileOnlyf("snapshot source %s: %q is not a snapshot name", peer, path.Base(url))
				return
			}
			o.full = slots[0]
			o.end = o.full
			if url, end := directIncremental(ctx, peer, o.full); url != "" {
				o.incrURL, o.end = url, end
			}
			found[i] = o
		})
	}
	wg.Wait()
	var offers []directOffer
	for _, o := range found {
		if o != nil {
			offers = append(offers, *o)
		}
	}
	return offers
}

// newestOffer prefers the newest state, then the endpoint listed first.
func newestOffer(offers []directOffer) *directOffer {
	var best *directOffer
	for i := range offers {
		if best == nil || offers[i].end > best.end {
			best = &offers[i]
		}
	}
	return best
}

func directIncremental(ctx context.Context, peer string, base int) (url string, end int) {
	url, err := resolveArchive(ctx, fmt.Sprintf("%s/incremental-snapshot.tar.zst?base=%d", peer, base))
	if err != nil {
		return "", 0
	}
	// An Agave node ignores ?base and answers with its newest one.
	if slots, ok := archiveSlots(url, "incremental-snapshot-", 2); ok && slots[0] == base && slots[1] > base {
		return url, slots[1]
	}
	return "", 0
}

// archiveSlots reads the count slots that follow prefix in an archive's name.
// The name comes from another node, so anything unexpected is just refused.
func archiveSlots(url, prefix string, count int) ([]int, bool) {
	rest, ok := strings.CutPrefix(path.Base(url), prefix)
	parts := strings.Split(rest, "-")
	if !ok || len(parts) != count+1 || !strings.HasSuffix(rest, ".tar.zst") {
		return nil, false
	}
	slots := make([]int, count)
	for i := range slots {
		n, err := strconv.ParseUint(parts[i], 10, 62)
		if err != nil {
			return nil, false
		}
		slots[i] = int(n)
	}
	return slots, true
}

// newestDirectIncremental returns the newest incremental snapshot on top of
// base that any configured endpoint has.
func newestDirectIncremental(ctx context.Context, cfg SnapshotConfig, base int) (url string, end int) {
	for _, peer := range cfg.DirectPeers {
		if u, e := directIncremental(ctx, strings.TrimSuffix(peer, "/"), base); e > end {
			url, end = u, e
		}
	}
	return url, end
}

var directClient = &http.Client{Timeout: 10 * time.Second}

// resolveArchive follows the redirect to the archive's own name.
func resolveArchive(ctx context.Context, url string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := directClient.Do(req)
	if err != nil {
		return "", err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("%s: %s", url, resp.Status)
	}
	return resp.Request.URL.String(), nil
}
