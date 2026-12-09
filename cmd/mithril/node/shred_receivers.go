package node

import (
	"fmt"
	"net"
	"net/netip"
	"strings"
)

// parseShredReceivers resolves host:port addresses that get copies of shreds,
// such as a block builder's shred listener.
func parseShredReceivers(key string, addrs []string) ([]*net.UDPAddr, error) {
	var out []*net.UDPAddr
	for _, raw := range addrs {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		addr, err := net.ResolveUDPAddr("udp4", raw)
		if err != nil {
			return nil, fmt.Errorf("%s: %q: %w", key, raw, err)
		}
		if addr.Port == 0 || addr.IP == nil || addr.IP.IsUnspecified() {
			return nil, fmt.Errorf("%s: %q needs a host and a port", key, raw)
		}
		out = append(out, addr)
	}
	return out, nil
}

// parseTrustedShredSources reads forwarders as an IP (any port) or IP:port.
// Sources are matched by the packet's source address, so names are not
// resolved.
func parseTrustedShredSources(key string, addrs []string) ([]netip.AddrPort, error) {
	var out []netip.AddrPort
	for _, raw := range addrs {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if ip, err := netip.ParseAddr(raw); err == nil {
			if ip.IsUnspecified() {
				return nil, fmt.Errorf("%s: %q is not a specific address", key, raw)
			}
			out = append(out, netip.AddrPortFrom(ip.Unmap(), 0))
			continue
		}
		source, err := netip.ParseAddrPort(raw)
		if err != nil {
			return nil, fmt.Errorf("%s: %q is not an IP or IP:port", key, raw)
		}
		if source.Addr().IsUnspecified() || source.Port() == 0 {
			return nil, fmt.Errorf("%s: %q needs a specific address and a nonzero port", key, raw)
		}
		out = append(out, netip.AddrPortFrom(source.Addr().Unmap(), source.Port()))
	}
	return out, nil
}
