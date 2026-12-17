package turbine

import (
	"net"
	"net/netip"
)

// trustedShredSources matches packet sources against configured forwarders.
// A nil set matches nothing. It is read-only after construction.
type trustedShredSources map[netip.Addr]map[uint16]struct{}

func newTrustedShredSources(sources []netip.AddrPort) trustedShredSources {
	if len(sources) == 0 {
		return nil
	}
	set := make(trustedShredSources, len(sources))
	for _, source := range sources {
		ip := source.Addr().Unmap()
		ports, ok := set[ip]
		if !ok {
			ports = make(map[uint16]struct{})
			set[ip] = ports
		}
		ports[source.Port()] = struct{}{}
	}
	return set
}

func (t trustedShredSources) match(addr *net.UDPAddr) bool {
	if len(t) == 0 || addr == nil {
		return false
	}
	source := addr.AddrPort()
	ports, ok := t[source.Addr().Unmap()]
	if !ok {
		return false
	}
	if _, any := ports[0]; any {
		return true
	}
	_, ok = ports[source.Port()]
	return ok
}
