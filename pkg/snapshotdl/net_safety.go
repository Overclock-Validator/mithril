package snapshotdl

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type publicDialOnlyCtxKey struct{}
type allowedPrivatePolicyCtxKey struct{}
type redirectValidatorCtxKey struct{}

type allowedPrivatePolicy struct {
	hostPorts map[string]struct{} // "host:port"
	hosts     map[string]struct{} // "host" when endpoint omitted explicit port
}

// WithPublicDialOnly marks ctx so snapshot transports refuse dialing any
// loopback, private, link-local, special-use, or unresolvable address.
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

// WithAllowedPrivateHosts attaches an explicit private-host allowlist policy to ctx.
// Once set, ContextForSnapshotURL allows non-public dialing ONLY for endpoints
// explicitly listed here; all other peers (including cluster-discovered peers)
// are forced to public-only dial.
func WithAllowedPrivateHosts(ctx context.Context, endpoints ...string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	pol := allowedPrivatePolicy{
		hostPorts: make(map[string]struct{}),
		hosts:     make(map[string]struct{}),
	}
	if existing, ok := ctx.Value(allowedPrivatePolicyCtxKey{}).(allowedPrivatePolicy); ok {
		for k := range existing.hostPorts {
			pol.hostPorts[k] = struct{}{}
		}
		for k := range existing.hosts {
			pol.hosts[k] = struct{}{}
		}
	}
	for _, ep := range endpoints {
		ep = strings.TrimSpace(ep)
		if ep == "" {
			continue
		}
		raw := ep
		if !strings.Contains(raw, "://") {
			raw = "http://" + raw
		}
		u, err := url.Parse(raw)
		if err != nil || u.Hostname() == "" {
			continue
		}
		h := normalizeSnapshotHost(u.Hostname())
		if p := effectiveURLPort(u); p != "" {
			pol.hostPorts[net.JoinHostPort(h, p)] = struct{}{}
		} else {
			pol.hosts[h] = struct{}{}
		}
	}
	return context.WithValue(ctx, allowedPrivatePolicyCtxKey{}, pol)
}

// WithRedirectValidator registers a per-hop validator checked by SafeRedirectPolicy
// (used to enforce OnlyKnownRPC and NodeBlacklist across HTTP redirects).
func WithRedirectValidator(ctx context.Context, fn func(origin, target *url.URL) error) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, redirectValidatorCtxKey{}, fn)
}

func normalizeSnapshotPort(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if v, err := strconv.ParseUint(p, 10, 16); err == nil {
		return strconv.FormatUint(v, 10)
	}
	return p
}

func effectiveURLPort(u *url.URL) string {
	if u == nil {
		return ""
	}
	if p := u.Port(); p != "" {
		return normalizeSnapshotPort(p)
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		return "443"
	case "http":
		return "80"
	default:
		return ""
	}
}

func endpointAllowedByPolicy(pol allowedPrivatePolicy, u *url.URL) bool {
	if u == nil || u.Hostname() == "" {
		return false
	}
	h := normalizeSnapshotHost(u.Hostname())
	if _, ok := pol.hosts[h]; ok {
		return true
	}
	if p := effectiveURLPort(u); p != "" {
		if _, ok := pol.hostPorts[net.JoinHostPort(h, p)]; ok {
			return true
		}
	}
	return false
}

func normalizeSnapshotHost(host string) string {
	h := strings.TrimRight(strings.ToLower(strings.TrimSpace(strings.Trim(host, "[]"))), ".")
	if ip, err := netip.ParseAddr(h); err == nil && ip.Zone() == "" {
		return ip.Unmap().String()
	}
	return h
}

// DisplaySource preserves local filenames but strips private remote URL components.
func DisplaySource(source string) string {
	if strings.Contains(source, "://") {
		return RedactURL(source)
	}
	return source
}

// RedactURL strips credentials, paths, query parameters, and fragments for logs.
func RedactURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "<redacted-url>"
	}
	return strings.ToLower(u.Scheme) + "://" + u.Host
}

var urlTokenRegexp = regexp.MustCompile(`https?://[^\s"'<>]+`)

// SanitizeURLError formats err while redacting any embedded URL credentials/query tokens.
func SanitizeURLError(err error) string {
	if err == nil {
		return ""
	}
	var ue *url.Error
	if errors.As(err, &ue) && ue != nil && ue.URL != "" {
		msg := strings.ReplaceAll(err.Error(), ue.URL, RedactURL(ue.URL))
		return urlTokenRegexp.ReplaceAllStringFunc(msg, RedactURL)
	}
	return urlTokenRegexp.ReplaceAllStringFunc(err.Error(), RedactURL)
}

// ContextForSnapshotURL enforces public-only dialing by default unless an explicit
// allowed-private policy permits the operator-configured target (or no policy was
// attached for an explicitly passed non-public direct URL).
func ContextForSnapshotURL(ctx context.Context, rawURL string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if IsPublicDialOnly(ctx) {
		return ctx
	}
	u, err := url.Parse(rawURL)
	if err != nil || u.Hostname() == "" {
		return WithPublicDialOnly(ctx)
	}
	if pol, hasPolicy := ctx.Value(allowedPrivatePolicyCtxKey{}).(allowedPrivatePolicy); hasPolicy {
		if endpointAllowedByPolicy(pol, u) {
			return ctx
		}
		return WithPublicDialOnly(ctx)
	}
	if !hostDefinitelyNonPublic(ctx, u.Hostname()) {
		return WithPublicDialOnly(ctx)
	}
	return ctx
}

var (
	globalUnicastV6Prefix = netip.MustParsePrefix("2000::/3")
	nonPublicPrefixes     = []netip.Prefix{
		netip.MustParsePrefix("0.0.0.0/8"),
		netip.MustParsePrefix("100.64.0.0/10"),
		netip.MustParsePrefix("192.0.0.0/24"),
		netip.MustParsePrefix("192.0.2.0/24"),
		netip.MustParsePrefix("192.88.99.0/24"),
		netip.MustParsePrefix("198.18.0.0/15"),
		netip.MustParsePrefix("198.51.100.0/24"),
		netip.MustParsePrefix("203.0.113.0/24"),
		netip.MustParsePrefix("224.0.0.0/4"),
		netip.MustParsePrefix("240.0.0.0/4"),
		netip.MustParsePrefix("::/96"),
		netip.MustParsePrefix("100::/64"),
		netip.MustParsePrefix("2001::/23"), // RFC 6890 IETF protocol assignments (includes Teredo 2001::/32, benchmarking, ORCHID, Drone RID)
		netip.MustParsePrefix("2001:db8::/32"),
		netip.MustParsePrefix("2002::/16"),
		netip.MustParsePrefix("3fff::/20"), // RFC 9637 IPv6 documentation prefix
		netip.MustParsePrefix("64:ff9b::/96"),
		netip.MustParsePrefix("64:ff9b:1::/48"),
		netip.MustParsePrefix("fec0::/10"),
	}
)

func isNonPublicAddr(addr netip.Addr) bool {
	if !addr.IsValid() || addr.Zone() != "" {
		return true
	}
	addr = addr.Unmap()
	if !addr.IsGlobalUnicast() ||
		addr.IsLoopback() ||
		addr.IsPrivate() ||
		addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() ||
		addr.IsMulticast() ||
		addr.IsUnspecified() {
		return true
	}
	if addr.Is6() && !globalUnicastV6Prefix.Contains(addr) {
		return true
	}
	for _, pfx := range nonPublicPrefixes {
		if pfx.Contains(addr) {
			return true
		}
	}
	return false
}

func lookupHostIPs(ctx context.Context, host string) ([]netip.Addr, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	return net.DefaultResolver.LookupNetIP(rCtx, "ip", host)
}

func hostDefinitelyNonPublic(ctx context.Context, host string) bool {
	h := normalizeSnapshotHost(host)
	if h == "" {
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
// and pin the validated IP at dial time whenever IsPublicDialOnly(ctx) is set.
func SafeSnapshotDialContext(base *net.Dialer) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if base == nil {
		base = &net.Dialer{Timeout: 10 * time.Second}
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("invalid dial address %q: %w", addr, err)
		}
		if !IsPublicDialOnly(ctx) {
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

func sameOriginHostPort(a, b *url.URL) bool {
	if a == nil || b == nil {
		return false
	}
	if !strings.EqualFold(normalizeSnapshotHost(a.Hostname()), normalizeSnapshotHost(b.Hostname())) {
		return false
	}
	return effectiveURLPort(a) == effectiveURLPort(b)
}

// ValidateSnapshotURLTransition validates an HTTP redirect from origin to target:
// restricts schemes to http/https, blocks https->http downgrades, blocks cross-host
// or cross-port redirects to non-public/unresolvable targets, and enforces
// optional per-request redirect validators.
func ValidateSnapshotURLTransition(ctx context.Context, origin, target *url.URL) error {
	if target == nil {
		return fmt.Errorf("nil target URL")
	}
	scheme := strings.ToLower(target.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("blocked disallowed redirect scheme %q", target.Scheme)
	}
	if origin != nil && strings.EqualFold(origin.Scheme, "https") && scheme == "http" {
		return fmt.Errorf("blocked HTTPS to HTTP redirect downgrade to %q", RedactURL(target.String()))
	}
	if target.Hostname() == "" {
		return fmt.Errorf("redirect URL missing host")
	}
	if ctx != nil {
		if fn, ok := ctx.Value(redirectValidatorCtxKey{}).(func(origin, target *url.URL) error); ok && fn != nil {
			if err := fn(origin, target); err != nil {
				return err
			}
		}
	}
	if origin != nil && sameOriginHostPort(origin, target) {
		if IsPublicDialOnly(ctx) && hostBlockedAsNonPublic(ctx, target.Hostname()) {
			return fmt.Errorf("blocked non-public host %q under public-only dial policy", target.Hostname())
		}
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if hostBlockedAsNonPublic(ctx, target.Hostname()) {
		return fmt.Errorf("blocked unsafe cross-host redirect to non-public or unresolvable address %q", target.Hostname())
	}
	return nil
}

// SafeRedirectPolicy enforces redirect hops <= 10, validates every hop across
// the chain, and pins WithPublicDialOnly onto the request context whenever any
// cross-host public hop occurs (preventing DNS rebinding on follow-up fetches).
func SafeRedirectPolicy(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return fmt.Errorf("stopped after %d redirects", len(via))
	}
	ctx := req.Context()
	if len(via) == 0 {
		return ValidateSnapshotURLTransition(ctx, nil, req.URL)
	}
	prev := via[len(via)-1]
	var prevURL *url.URL
	if prev != nil {
		prevURL = prev.URL
	}
	if err := ValidateSnapshotURLTransition(ctx, prevURL, req.URL); err != nil {
		return err
	}
	for _, hop := range via {
		if hop == nil || hop.URL == nil {
			continue
		}
		if !sameOriginHostPort(hop.URL, req.URL) {
			if err := ValidateSnapshotURLTransition(WithPublicDialOnly(ctx), hop.URL, req.URL); err != nil {
				return err
			}
			*req = *req.WithContext(WithPublicDialOnly(ctx))
			return nil
		}
		if IsPublicDialOnly(hop.Context()) {
			*req = *req.WithContext(WithPublicDialOnly(ctx))
		}
	}
	if !hostDefinitelyNonPublic(ctx, req.URL.Hostname()) {
		*req = *req.WithContext(WithPublicDialOnly(ctx))
	}
	return nil
}
