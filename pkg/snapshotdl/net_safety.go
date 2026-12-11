package snapshotdl

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"
)

type publicDialOnlyCtxKey struct{}

// WithPublicDialOnly marks ctx so snapshot transports refuse dialing any
// loopback, private, link-local, or unresolvable address (blocking DNS rebinding).
func WithPublicDialOnly(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if IsPublicDialOnly(ctx) {
		return ctx
	}
	return context.WithValue(ctx, publicDialOnlyCtxKey{}, true)
}

// IsPublicDialOnly reports whether ctx requires dialing only public IP addresses.
func IsPublicDialOnly(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(publicDialOnlyCtxKey{}).(bool)
	return v
}

const maxTrackedPublicRedirectHosts = 4096

var publicRedirectHosts struct {
	mu    sync.Mutex
	hosts map[string]struct{}
	order []string
}

func markPublicRedirectTarget(host string) {
	h := normalizeSnapshotHost(host)
	if h == "" {
		return
	}
	publicRedirectHosts.mu.Lock()
	defer publicRedirectHosts.mu.Unlock()
	if publicRedirectHosts.hosts == nil {
		publicRedirectHosts.hosts = make(map[string]struct{})
	}
	if _, exists := publicRedirectHosts.hosts[h]; exists {
		return
	}
	if len(publicRedirectHosts.order) >= maxTrackedPublicRedirectHosts {
		evict := publicRedirectHosts.order[0]
		publicRedirectHosts.order = publicRedirectHosts.order[1:]
		delete(publicRedirectHosts.hosts, evict)
	}
	publicRedirectHosts.hosts[h] = struct{}{}
	publicRedirectHosts.order = append(publicRedirectHosts.order, h)
}

func isPublicRedirectTarget(host string) bool {
	h := normalizeSnapshotHost(host)
	if h == "" {
		return false
	}
	publicRedirectHosts.mu.Lock()
	_, ok := publicRedirectHosts.hosts[h]
	publicRedirectHosts.mu.Unlock()
	return ok
}

func normalizeSnapshotHost(host string) string {
	return strings.ToLower(strings.TrimSpace(strings.Trim(host, "[]")))
}

// ContextForSnapshotURL binds public-only dial enforcement to ctx whenever the
// initial snapshot URL targets a public peer or a previously redirected host.
func ContextForSnapshotURL(ctx context.Context, rawURL string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return ctx
	}
	host := u.Hostname()
	if isPublicRedirectTarget(host) || !hostDefinitelyNonPublic(ctx, host) {
		return WithPublicDialOnly(ctx)
	}
	return ctx
}

func isNonPublicAddr(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	addr = addr.Unmap()
	return !addr.IsGlobalUnicast() ||
		addr.IsLoopback() ||
		addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsUnspecified()
}

func lookupHostIPs(ctx context.Context, host string) ([]netip.Addr, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	return net.DefaultResolver.LookupNetIP(rCtx, "ip", host)
}

// hostDefinitelyNonPublic returns true only when host is known locally or all
// resolved IPs are non-public. DNS lookup errors return false so ambiguous
// origins fail closed against cross-host redirects.
func hostDefinitelyNonPublic(ctx context.Context, host string) bool {
	h := normalizeSnapshotHost(host)
	if h == "" || isPublicRedirectTarget(h) {
		return false
	}
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	if ip, err := netip.ParseAddr(h); err == nil {
		return isNonPublicAddr(ip)
	}
	ips, err := lookupHostIPs(ctx, h)
	if err != nil || len(ips) == 0 {
		return false
	}
	for _, ip := range ips {
		if !isNonPublicAddr(ip) {
			return false
		}
	}
	return true
}

// hostBlockedAsNonPublic fails closed: returns true when host is localhost,
// resolves to any non-public IP, or fails DNS resolution.
func hostBlockedAsNonPublic(ctx context.Context, host string) bool {
	h := normalizeSnapshotHost(host)
	if h == "" || h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	if ip, err := netip.ParseAddr(h); err == nil {
		return isNonPublicAddr(ip)
	}
	ips, err := lookupHostIPs(ctx, h)
	if err != nil || len(ips) == 0 {
		return true
	}
	for _, ip := range ips {
		if isNonPublicAddr(ip) {
			return true
		}
	}
	return false
}

// SafeSnapshotDialContext wraps base.DialContext to enforce public-only IP resolution
// and pin the validated IP at dial time whenever IsPublicDialOnly(ctx) is set
// or the target host arrived via a public cross-host redirect.
func SafeSnapshotDialContext(base *net.Dialer) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if base == nil {
		base = &net.Dialer{Timeout: 10 * time.Second}
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("invalid dial address %q: %w", addr, err)
		}
		if !IsPublicDialOnly(ctx) && !isPublicRedirectTarget(host) {
			return base.DialContext(ctx, network, addr)
		}
		h := normalizeSnapshotHost(host)
		if h == "" || h == "localhost" || strings.HasSuffix(h, ".localhost") {
			return nil, fmt.Errorf("blocked dial to non-public host %q", host)
		}
		if ip, perr := netip.ParseAddr(h); perr == nil {
			if isNonPublicAddr(ip) {
				return nil, fmt.Errorf("blocked dial to non-public address %s", ip.String())
			}
			return base.DialContext(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
		}
		ips, lerr := lookupHostIPs(ctx, h)
		if lerr != nil {
			return nil, fmt.Errorf("blocked dial to %q: DNS resolution failed: %w", host, lerr)
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("blocked dial to %q: no addresses returned", host)
		}
		for _, ip := range ips {
			if isNonPublicAddr(ip) {
				return nil, fmt.Errorf("blocked dial to %q resolved to non-public address %s", host, ip.String())
			}
		}
		var lastErr error
		for _, ip := range ips {
			conn, derr := base.DialContext(ctx, network, net.JoinHostPort(ip.Unmap().String(), port))
			if derr == nil {
				return conn, nil
			}
			lastErr = derr
		}
		return nil, lastErr
	}
}

// ValidateSnapshotURLTransition validates an HTTP redirect from origin to target:
// restricts schemes to http/https, blocks redirects from public origins to
// loopback/link-local/private or unresolvable hosts, and remembers public
// cross-host redirect targets against subsequent DNS rebinding.
func ValidateSnapshotURLTransition(ctx context.Context, origin, target *url.URL) error {
	if target == nil {
		return fmt.Errorf("nil target URL")
	}
	scheme := strings.ToLower(target.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("blocked disallowed redirect scheme %q", target.Scheme)
	}
	if target.Hostname() == "" {
		return fmt.Errorf("redirect URL missing host: %s", target.String())
	}
	sameHost := origin != nil && strings.EqualFold(normalizeSnapshotHost(origin.Hostname()), normalizeSnapshotHost(target.Hostname()))
	if sameHost {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	originNonPublic := origin != nil && hostDefinitelyNonPublic(ctx, origin.Hostname())
	if !originNonPublic || IsPublicDialOnly(ctx) || !hostDefinitelyNonPublic(ctx, target.Hostname()) {
		if hostBlockedAsNonPublic(ctx, target.Hostname()) {
			return fmt.Errorf("blocked unsafe cross-host redirect to non-public or unresolvable address %q", target.Hostname())
		}
		markPublicRedirectTarget(target.Hostname())
	}
	return nil
}

// SafeRedirectPolicy enforces redirect hops <= 10 and blocks unsafe cross-host
// redirects across every hop in the chain (preventing private->public->private).
func SafeRedirectPolicy(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return fmt.Errorf("stopped after %d redirects", len(via))
	}
	if len(via) == 0 {
		return ValidateSnapshotURLTransition(req.Context(), nil, req.URL)
	}
	prev := via[len(via)-1]
	var prevURL *url.URL
	if prev != nil {
		prevURL = prev.URL
	}
	if err := ValidateSnapshotURLTransition(req.Context(), prevURL, req.URL); err != nil {
		return err
	}
	for _, hop := range via {
		if hop == nil || hop.URL == nil {
			continue
		}
		if !hostDefinitelyNonPublic(req.Context(), hop.URL.Hostname()) || IsPublicDialOnly(hop.Context()) {
			if err := ValidateSnapshotURLTransition(WithPublicDialOnly(req.Context()), hop.URL, req.URL); err != nil {
				return err
			}
			*req = *req.WithContext(WithPublicDialOnly(req.Context()))
			return nil
		}
	}
	if !hostDefinitelyNonPublic(req.Context(), req.URL.Hostname()) {
		markPublicRedirectTarget(req.URL.Hostname())
		*req = *req.WithContext(WithPublicDialOnly(req.Context()))
	}
	return nil
}
