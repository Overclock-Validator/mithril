package solana

import (
	"crypto/sha256"
	"errors"
	"sync"
)

const MaxSeeds = 16
const MaxSeedLen = 32
const PublicKeyLength = 32
const PdaMarker = "ProgramDerivedAddress"

var pdaMarkerBytes = []byte(PdaMarker)

var (
	ErrSeedLength          = errors.New("Max seeds (16) exceeded")
	ErrAddressLength       = errors.New("Wrong key length; addresses are 32 bytes long")
	ErrOnCurveInvalidSeeds = errors.New("Invalid seeds - generated address must be off-curve")
)

// CreateProgramAddress32 derives a program address into a stack-allocated
// [32]byte without heap allocations.
func CreateProgramAddress32(seeds [][]byte, programID []byte) ([32]byte, error) {
	if len(seeds) > MaxSeeds {
		return [32]byte{}, ErrSeedLength
	}
	if len(programID) != PublicKeyLength {
		return [32]byte{}, ErrAddressLength
	}

	var buf [MaxSeeds*MaxSeedLen + PublicKeyLength + len(PdaMarker)]byte
	n := 0
	for _, seed := range seeds {
		if len(seed) > MaxSeedLen {
			return [32]byte{}, ErrSeedLength
		}
		n += copy(buf[n:], seed)
	}
	n += copy(buf[n:], programID)
	n += copy(buf[n:], pdaMarkerBytes)

	hash := sha256.Sum256(buf[:n])
	if IsOnCurve32(hash) {
		return [32]byte{}, ErrOnCurveInvalidSeeds
	}
	return hash, nil
}

// FindProgramAddress32 searches bump seeds from 255 down to 1 (matching
// SyscallTryFindProgramAddressImpl) using a single stack buffer and zero heap
// allocations. onMiss is invoked after each failed bump attempt (e.g. to charge
// compute units) and aborts the search if it returns a non-nil error.
func FindProgramAddress32(seeds [][]byte, programID []byte, onMiss func() error) ([32]byte, uint8, bool, error) {
	if len(seeds)+1 > MaxSeeds {
		// Still match CreateProgramAddressBytes error behavior on each step.
		for bumpSeed := uint8(255); bumpSeed > 0; bumpSeed-- {
			if err := onMiss(); err != nil {
				return [32]byte{}, 0, false, err
			}
		}
		return [32]byte{}, 0, false, nil
	}
	if len(programID) != PublicKeyLength {
		for bumpSeed := uint8(255); bumpSeed > 0; bumpSeed-- {
			if err := onMiss(); err != nil {
				return [32]byte{}, 0, false, err
			}
		}
		return [32]byte{}, 0, false, nil
	}

	var buf [MaxSeeds*MaxSeedLen + PublicKeyLength + len(PdaMarker)]byte
	prefixLen := 0
	for _, seed := range seeds {
		if len(seed) > MaxSeedLen {
			for bumpSeed := uint8(255); bumpSeed > 0; bumpSeed-- {
				if err := onMiss(); err != nil {
					return [32]byte{}, 0, false, err
				}
			}
			return [32]byte{}, 0, false, nil
		}
		prefixLen += copy(buf[prefixLen:], seed)
	}
	// Layout: [seeds...][bump (1 byte)][programID (32 bytes)][PdaMarker]
	bumpOff := prefixLen
	n := bumpOff + 1
	n += copy(buf[n:], programID)
	n += copy(buf[n:], pdaMarkerBytes)
	msg := buf[:n]

	for bumpSeed := uint8(255); bumpSeed > 0; bumpSeed-- {
		msg[bumpOff] = bumpSeed
		hash := sha256.Sum256(msg)
		if !IsOnCurve32(hash) {
			return hash, bumpSeed, true, nil
		}
		if err := onMiss(); err != nil {
			return [32]byte{}, 0, false, err
		}
	}
	return [32]byte{}, 0, false, nil
}

func CreateProgramAddressBytes(seeds [][]byte, programID []byte) ([]byte, error) {
	hash, err := CreateProgramAddress32(seeds, programID)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 32)
	copy(out, hash[:])
	return out, nil
}

// IsOnCurve checks if 'b' is on the ed25519 curve
// The on-curve check is most of a PDA derivation's cost,
// and programs derive the same addresses over and over. It is a pure function of
// the 32 bytes, so recent answers are remembered, in shards that are simply
// emptied when full to bound memory.
const (
	onCurveMemoShards     = 64
	onCurveMemoShardLimit = 4096
)

var onCurveMemo [onCurveMemoShards]struct {
	mu sync.RWMutex
	m  map[[32]byte]bool
	_  [32]byte // pad to avoid false sharing across shards
}

func IsOnCurve32(key [32]byte) bool {
	shard := &onCurveMemo[key[0]%onCurveMemoShards]
	shard.mu.RLock()
	onCurve, ok := shard.m[key]
	shard.mu.RUnlock()
	if ok {
		return onCurve
	}
	onCurve = isOnCurve(key[:])
	shard.mu.Lock()
	if shard.m == nil || len(shard.m) >= onCurveMemoShardLimit {
		shard.m = make(map[[32]byte]bool, onCurveMemoShardLimit)
	}
	shard.m[key] = onCurve
	shard.mu.Unlock()
	return onCurve
}

func IsOnCurve(b []byte) bool {
	if len(b) != 32 {
		return isOnCurve(b)
	}
	return IsOnCurve32([32]byte(b))
}
