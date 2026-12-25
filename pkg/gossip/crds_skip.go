package gossip

import "errors"

// CRDS values Mithril has no use for. Values have no length prefix, so reading
// past one takes its layout. Agave mixes these with contacts in one packet.
const (
	crdsDataVote           = 1
	crdsDataLowestSlot     = 2
	crdsDataEpochSlots     = 5
	crdsDataDuplicateShred = 9
	crdsDataSnapshotHashes = 10
)

// errSkippedCRDSValue marks a value that was read past. The decoder stands at
// the next one.
var errSkippedCRDSValue = errors.New("skipped CRDS value")

// skipCrdsData reads past the value after its variant. It returns
// errSkippedCRDSValue, errUnsupportedCRDSValue for a layout it does not know, or
// the decoding error.
func skipCrdsData(d *decoder, variant uint32) error {
	s := skipper{d: d}
	switch variant {
	case crdsDataVote:
		s.bytes(1 + 32) // index, from
		s.bytes(64 * s.shortLen())
		s.bytes(3)                 // message header
		s.bytes(32 * s.shortLen()) // account keys
		s.bytes(32)                // blockhash
		for n := s.shortLen(); n > 0 && s.err == nil; n-- {
			s.bytes(1)
			s.bytes(s.shortLen())
			s.bytes(s.shortLen())
		}
		s.bytes(8) // wallclock
	case crdsDataLowestSlot:
		s.bytes(1 + 32 + 8 + 8)
		s.bytes(8 * s.len())
		if s.len() != 0 { // the deprecated stash is always empty
			return errUnsupportedCRDSValue
		}
		s.bytes(8)
	case crdsDataEpochSlots:
		s.bytes(1 + 32)
		for n := s.len(); n > 0 && s.err == nil; n-- {
			kind := s.u32()
			s.bytes(8 + 8) // first slot, slot count
			switch kind {
			case 0: // compressed bytes
				s.bytes(s.len())
			case 1: // BitVec<u8>
				if s.bool() {
					s.bytes(s.len())
				}
				s.bytes(8)
			default:
				return errUnsupportedCRDSValue
			}
		}
		s.bytes(8)
	case crdsDataDuplicateShred:
		s.bytes(2 + 32 + 8 + 8 + 4 + 1 + 1 + 1)
		s.bytes(s.len())
	case crdsDataSnapshotHashes:
		s.bytes(32 + 8 + 32)
		s.bytes(40 * s.len())
		s.bytes(8)
	default:
		return errUnsupportedCRDSValue
	}
	if s.err != nil {
		return s.err
	}
	return errSkippedCRDSValue
}

// skipper keeps the first error, after which every read returns zero.
type skipper struct {
	d   *decoder
	err error
}

func (s *skipper) bytes(n int) {
	if s.err == nil {
		_, s.err = s.d.read(n)
	}
}

func (s *skipper) shortLen() (n int) {
	if s.err == nil {
		n, s.err = s.d.shortLen()
	}
	return n
}

// len reads a u64 length. A length past the packet's end is an error, which
// also keeps the callers' products small.
func (s *skipper) len() int {
	if s.err != nil {
		return 0
	}
	n, err := s.d.u64()
	if err == nil && n > uint64(s.d.remaining()) {
		err = errUnsupportedCRDSValue
	}
	if err != nil {
		s.err = err
		return 0
	}
	return int(n)
}

func (s *skipper) u32() (v uint32) {
	if s.err == nil {
		v, s.err = s.d.u32()
	}
	return v
}

func (s *skipper) bool() (v bool) {
	if s.err == nil {
		v, s.err = s.d.bool()
	}
	return v
}
