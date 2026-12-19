package repair

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/gossip"
	narya "github.com/Overclock-Validator/narya-ed25519/ed25519"
)

const (
	repairProtocolPingResponse = uint32(0)
	repairProtocolPong         = uint32(7)

	repairProtocolWindowIndex        = uint32(8)
	repairProtocolHighestWindowIndex = uint32(9)
	repairProtocolOrphan             = uint32(10)
	// Variant 11 is AncestorHashes. It serves Tower BFT duplicate-block
	// resolution and Agave no longer answers it.
	repairProtocolParentAndFECSetCount  = uint32(12)
	repairProtocolFECSetRoot            = uint32(13)
	repairProtocolWindowIndexForBlockID = uint32(14)

	// BlockIdRepairResponse variants, a separate enum from shred responses.
	blockIDResponseParentFECSetCount = uint32(0)
	blockIDResponseFECSetRoot        = uint32(1)
	blockIDResponsePing              = uint32(2)

	repairSignatureOffset = 4
	repairSignatureSize   = 64
	repairPingSize        = 4 + 32 + 32 + 64
	// Every request starts with the variant, signature, sender, recipient,
	// timestamp, nonce and slot.
	repairRequestBaseSize = 4 + repairSignatureSize + 32 + 32 + 8 + 4 + 8
	repairRequestSize     = repairRequestBaseSize + 8
)

// MerkleProofEntrySize is the size of one truncated hash in a block ID proof.
const MerkleProofEntrySize = 20

const (
	// RequestPacketSize is the wire size of a signed WindowIndex or
	// HighestWindowIndex request.
	RequestPacketSize = repairRequestSize
	// MaxRequestPacketSize is the size of the longest supported request.
	MaxRequestPacketSize = repairRequestBaseSize + 32 + 4
	// MaxRequestSignableSize excludes the signature from MaxRequestPacketSize.
	MaxRequestSignableSize = MaxRequestPacketSize - repairSignatureSize
)

// RequestKind identifies the signed Solana repair requests Mithril can answer.
// DecodeRequest rejects legacy unsigned and ancestor-hash requests.
type RequestKind uint8

const (
	RequestWindowIndex RequestKind = iota
	RequestHighestWindowIndex
	// RequestOrphan asks for the highest shred of a slot and of its ancestors.
	RequestOrphan
	// RequestParentAndFECSetCount asks for the parent and FEC set count that a
	// block ID commits to, with a Merkle proof.
	RequestParentAndFECSetCount
	// RequestFECSetRoot asks for one FEC set root that a block ID commits to,
	// with a Merkle proof.
	RequestFECSetRoot
	// RequestWindowIndexForBlockID asks for a data shred of one exact block.
	RequestWindowIndexForBlockID
)

// BlockIDResponse reports whether a request of this kind is answered with a
// block ID response rather than a shred.
func (k RequestKind) BlockIDResponse() bool {
	return k == RequestParentAndFECSetCount || k == RequestFECSetRoot
}

// Request is the pointer-free portion of a modern signed repair request. The
// signature is verified against the original packet with VerifySignedRequest;
// keeping it out of this value avoids accidentally authenticating a
// re-encoded representation instead of the exact wire bytes.
type Request struct {
	Kind      RequestKind
	Sender    gossip.Pubkey
	Recipient gossip.Pubkey
	Timestamp uint64
	Nonce     uint32
	Slot      uint64
	// ShredIndex is the FEC set index for RequestFECSetRoot. Orphan and
	// parent requests do not carry one.
	ShredIndex uint64
	// BlockID is set for the requests that name one exact block.
	BlockID gossip.Hash
}

type Ping struct {
	From      gossip.Pubkey
	Token     [32]byte
	Signature gossip.Signature
}

type Pong struct {
	From gossip.Pubkey
	Hash gossip.Hash
}

// BuildPing returns the standard repair response challenge and the hash a
// signed Pong must contain. Tokens come from the operating system RNG.
func BuildPing(identity ed25519.PrivateKey) ([]byte, gossip.Hash, error) {
	sender, err := senderPubkey(identity)
	if err != nil {
		return nil, gossip.Hash{}, err
	}
	var token [32]byte
	if _, err := rand.Read(token[:]); err != nil {
		return nil, gossip.Hash{}, err
	}
	packet := binary.LittleEndian.AppendUint32(nil, repairProtocolPingResponse)
	packet = append(packet, sender[:]...)
	packet = append(packet, token[:]...)
	packet = append(packet, ed25519.Sign(identity, token[:])...)
	return packet, hashPingToken(token), nil
}

// DecodePong verifies the original wire bytes with strict Ed25519 verification.
// A valid signature still needs to match an outstanding source-address challenge.
func DecodePong(packet []byte) (Pong, bool) {
	pong, ok := PongClaim(packet)
	if !ok {
		return Pong{}, false
	}
	if !narya.VerifyStrict(pong.From[:], pong.Hash[:], packet[68:132]) {
		return Pong{}, false
	}
	return pong, true
}

// PongClaim returns the sender and hash a pong claims, before its signature is
// checked. Use it to drop unsolicited pongs without the cost of verifying them.
func PongClaim(packet []byte) (Pong, bool) {
	if !IsPong(packet) {
		return Pong{}, false
	}
	var pong Pong
	copy(pong.From[:], packet[4:36])
	copy(pong.Hash[:], packet[36:68])
	return pong, true
}

func NewWindowIndexRequest(identity ed25519.PrivateKey, recipient gossip.Pubkey, slot uint64, shredIndex uint64) ([]byte, uint32, error) {
	nonce, err := randomNonce()
	if err != nil {
		return nil, 0, err
	}
	packet, err := BuildWindowIndexRequest(identity, recipient, slot, shredIndex, nonce)
	return packet, nonce, err
}

func BuildWindowIndexRequest(identity ed25519.PrivateKey, recipient gossip.Pubkey, slot uint64, shredIndex uint64, nonce uint32) ([]byte, error) {
	return buildRequest(identity, recipient, repairProtocolWindowIndex, slot, shredIndex, nonce, uint64(time.Now().UnixMilli()))
}

func NewHighestWindowIndexRequest(identity ed25519.PrivateKey, recipient gossip.Pubkey, slot uint64, shredIndex uint64) ([]byte, uint32, error) {
	nonce, err := randomNonce()
	if err != nil {
		return nil, 0, err
	}
	packet, err := BuildHighestWindowIndexRequest(identity, recipient, slot, shredIndex, nonce)
	return packet, nonce, err
}

func BuildHighestWindowIndexRequest(identity ed25519.PrivateKey, recipient gossip.Pubkey, slot uint64, shredIndex uint64, nonce uint32) ([]byte, error) {
	return buildRequest(identity, recipient, repairProtocolHighestWindowIndex, slot, shredIndex, nonce, uint64(time.Now().UnixMilli()))
}

// DecodeRequest decodes exactly one signed repair request. It rejects trailing
// bytes, as Solana's decoder does. Call VerifySignedRequest before trusting the
// decoded sender or serving data.
func DecodeRequest(packet []byte) (Request, bool) {
	if len(packet) < repairRequestBaseSize || len(packet) > MaxRequestPacketSize {
		return Request{}, false
	}
	var request Request
	body := packet[repairRequestBaseSize:]
	want := 8
	switch binary.LittleEndian.Uint32(packet[:4]) {
	case repairProtocolWindowIndex:
		request.Kind = RequestWindowIndex
	case repairProtocolHighestWindowIndex:
		request.Kind = RequestHighestWindowIndex
	case repairProtocolOrphan:
		request.Kind, want = RequestOrphan, 0
	case repairProtocolParentAndFECSetCount:
		request.Kind, want = RequestParentAndFECSetCount, 32
	case repairProtocolFECSetRoot:
		request.Kind, want = RequestFECSetRoot, 32+4
	case repairProtocolWindowIndexForBlockID:
		request.Kind, want = RequestWindowIndexForBlockID, 4+32
	default:
		return Request{}, false
	}
	if len(body) != want {
		return Request{}, false
	}
	copy(request.Sender[:], packet[68:100])
	copy(request.Recipient[:], packet[100:132])
	request.Timestamp = binary.LittleEndian.Uint64(packet[132:140])
	request.Nonce = binary.LittleEndian.Uint32(packet[140:144])
	request.Slot = binary.LittleEndian.Uint64(packet[144:152])
	switch request.Kind {
	case RequestWindowIndex, RequestHighestWindowIndex:
		request.ShredIndex = binary.LittleEndian.Uint64(body)
	case RequestParentAndFECSetCount:
		copy(request.BlockID[:], body)
	case RequestFECSetRoot:
		copy(request.BlockID[:], body)
		request.ShredIndex = uint64(binary.LittleEndian.Uint32(body[32:]))
	case RequestWindowIndexForBlockID:
		request.ShredIndex = uint64(binary.LittleEndian.Uint32(body))
		copy(request.BlockID[:], body[4:])
	}
	return request, true
}

// CopyRequestSignable copies the exact bytes authenticated by a repair request
// into dst and returns their count, or zero if the sizes do not fit. A
// fixed-size destination lets the packet loop batch signature checks without
// allocating a re-encoded request.
func CopyRequestSignable(dst []byte, packet []byte) int {
	if len(packet) < repairRequestBaseSize || len(dst) < len(packet)-repairSignatureSize {
		return 0
	}
	n := copy(dst, packet[:repairSignatureOffset])
	return n + copy(dst[n:], packet[repairSignatureOffset+repairSignatureSize:])
}

// RequestSignature returns the signature bytes of a request.
func RequestSignature(packet []byte) ([]byte, bool) {
	if len(packet) < repairRequestBaseSize {
		return nil, false
	}
	return packet[repairSignatureOffset : repairSignatureOffset+repairSignatureSize], true
}

// BuildOrphanRequest builds a signed request for the highest shreds of slot and
// its ancestors.
func BuildOrphanRequest(identity ed25519.PrivateKey, recipient gossip.Pubkey, slot uint64, nonce uint32) ([]byte, error) {
	return buildSignedRequest(identity, recipient, repairProtocolOrphan, slot, nil, nonce)
}

// BuildParentAndFECSetCountRequest builds a signed request for the parent and
// FEC set count behind blockID.
func BuildParentAndFECSetCountRequest(identity ed25519.PrivateKey, recipient gossip.Pubkey, slot uint64, blockID gossip.Hash, nonce uint32) ([]byte, error) {
	return buildSignedRequest(identity, recipient, repairProtocolParentAndFECSetCount, slot, blockID[:], nonce)
}

// BuildFECSetRootRequest builds a signed request for the root of the FEC set
// starting at data shred fecSetIndex of blockID.
func BuildFECSetRootRequest(identity ed25519.PrivateKey, recipient gossip.Pubkey, slot uint64, blockID gossip.Hash, fecSetIndex, nonce uint32) ([]byte, error) {
	body := binary.LittleEndian.AppendUint32(append([]byte(nil), blockID[:]...), fecSetIndex)
	return buildSignedRequest(identity, recipient, repairProtocolFECSetRoot, slot, body, nonce)
}

// BuildWindowIndexForBlockIDRequest builds a signed request for one data shred
// of blockID.
func BuildWindowIndexForBlockIDRequest(identity ed25519.PrivateKey, recipient gossip.Pubkey, slot uint64, shredIndex uint32, blockID gossip.Hash, nonce uint32) ([]byte, error) {
	body := append(binary.LittleEndian.AppendUint32(nil, shredIndex), blockID[:]...)
	return buildSignedRequest(identity, recipient, repairProtocolWindowIndexForBlockID, slot, body, nonce)
}

// AppendParentFECSetCountResponse encodes the answer to
// RequestParentAndFECSetCount, without the trailing nonce.
func AppendParentFECSetCountResponse(dst []byte, fecSetCount uint32, parentSlot uint64, parentBlockID gossip.Hash, proof []byte) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, blockIDResponseParentFECSetCount)
	dst = binary.LittleEndian.AppendUint32(dst, fecSetCount)
	dst = binary.LittleEndian.AppendUint64(dst, parentSlot)
	dst = append(dst, parentBlockID[:]...)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(len(proof)))
	return append(dst, proof...)
}

// AppendFECSetRootResponse encodes the answer to RequestFECSetRoot, without the
// trailing nonce. The root is truncated to a proof entry on the wire.
func AppendFECSetRootResponse(dst []byte, root gossip.Hash, proof []byte) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, blockIDResponseFECSetRoot)
	dst = append(dst, root[:MerkleProofEntrySize]...)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(len(proof)))
	return append(dst, proof...)
}

// MarkBlockIDPing turns a ping built by BuildPing into the form a requester of
// a block ID response expects. The signature covers only the token.
func MarkBlockIDPing(ping []byte) {
	binary.LittleEndian.PutUint32(ping[:4], blockIDResponsePing)
}

// IsPing reports whether packet has the shape of a repair ping. DecodePing also
// verifies its signature.
func IsPing(packet []byte) bool {
	return len(packet) == repairPingSize && binary.LittleEndian.Uint32(packet[:4]) == repairProtocolPingResponse
}

// IsPong reports whether packet has the canonical Solana repair Pong shape.
func IsPong(packet []byte) bool {
	return len(packet) == repairPingSize && binary.LittleEndian.Uint32(packet[:4]) == repairProtocolPong
}

func ResponseNonce(packet []byte) (uint32, bool) {
	if len(packet) < 4 {
		return 0, false
	}
	return binary.LittleEndian.Uint32(packet[len(packet)-4:]), true
}

func DecodePing(packet []byte) (Ping, bool) {
	var ping Ping
	if len(packet) != repairPingSize {
		return ping, false
	}
	if binary.LittleEndian.Uint32(packet[0:4]) != repairProtocolPingResponse {
		return ping, false
	}
	copy(ping.From[:], packet[4:36])
	copy(ping.Token[:], packet[36:68])
	copy(ping.Signature[:], packet[68:132])
	if !narya.VerifyStrict(ping.From[:], ping.Token[:], ping.Signature[:]) {
		return Ping{}, false
	}
	return ping, true
}

func BuildPong(identity ed25519.PrivateKey, ping Ping) ([]byte, error) {
	sender, err := senderPubkey(identity)
	if err != nil {
		return nil, err
	}
	hash := hashPingToken(ping.Token)
	signature := ed25519.Sign(identity, hash[:])

	var packet []byte
	packet = binary.LittleEndian.AppendUint32(packet, repairProtocolPong)
	packet = append(packet, sender[:]...)
	packet = append(packet, hash[:]...)
	packet = append(packet, signature...)
	return packet, nil
}

func buildRequest(identity ed25519.PrivateKey, recipient gossip.Pubkey, variant uint32, slot uint64, shredIndex uint64, nonce uint32, timestamp uint64) ([]byte, error) {
	return buildSignedRequestAt(identity, recipient, variant, slot, binary.LittleEndian.AppendUint64(nil, shredIndex), nonce, timestamp)
}

func buildSignedRequest(identity ed25519.PrivateKey, recipient gossip.Pubkey, variant uint32, slot uint64, body []byte, nonce uint32) ([]byte, error) {
	return buildSignedRequestAt(identity, recipient, variant, slot, body, nonce, uint64(time.Now().UnixMilli()))
}

func buildSignedRequestAt(identity ed25519.PrivateKey, recipient gossip.Pubkey, variant uint32, slot uint64, body []byte, nonce uint32, timestamp uint64) ([]byte, error) {
	sender, err := senderPubkey(identity)
	if err != nil {
		return nil, err
	}

	packet := make([]byte, 0, MaxRequestPacketSize)
	packet = binary.LittleEndian.AppendUint32(packet, variant)
	packet = append(packet, make([]byte, repairSignatureSize)...)
	packet = append(packet, sender[:]...)
	packet = append(packet, recipient[:]...)
	packet = binary.LittleEndian.AppendUint64(packet, timestamp)
	packet = binary.LittleEndian.AppendUint32(packet, nonce)
	packet = binary.LittleEndian.AppendUint64(packet, slot)
	packet = append(packet, body...)

	signRepairPacket(identity, packet)
	return packet, nil
}

func senderPubkey(identity ed25519.PrivateKey) (gossip.Pubkey, error) {
	var out gossip.Pubkey
	if len(identity) != ed25519.PrivateKeySize {
		return out, fmt.Errorf("invalid repair identity size %d", len(identity))
	}
	pub, ok := identity.Public().(ed25519.PublicKey)
	if !ok || len(pub) != ed25519.PublicKeySize {
		return out, fmt.Errorf("invalid repair identity public key")
	}
	copy(out[:], pub)
	return out, nil
}

func signRepairPacket(identity ed25519.PrivateKey, packet []byte) {
	signable := make([]byte, 0, len(packet)-repairSignatureSize)
	signable = append(signable, packet[:repairSignatureOffset]...)
	signable = append(signable, packet[repairSignatureOffset+repairSignatureSize:]...)
	signature := ed25519.Sign(identity, signable)
	copy(packet[repairSignatureOffset:repairSignatureOffset+repairSignatureSize], signature)
}

// VerifySignedRequest authenticates an inbound repair request with Solana's
// strict Ed25519 predicate. The serve-repair packet loop uses the batched
// sigverify path; this single-request helper remains useful to callers and
// protocol tests.
func VerifySignedRequest(packet []byte, sender gossip.Pubkey) bool {
	var signable [MaxRequestSignableSize]byte
	n := CopyRequestSignable(signable[:], packet)
	if n == 0 {
		return false
	}
	signature, _ := RequestSignature(packet)
	return narya.VerifyStrict(sender[:], signable[:n], signature)
}

func hashPingToken(token [32]byte) gossip.Hash {
	h := sha256.New()
	_, _ = h.Write([]byte("SOLANA_PING_PONG"))
	_, _ = h.Write(token[:])
	var out gossip.Hash
	copy(out[:], h.Sum(nil))
	return out
}

func randomNonce() (uint32, error) {
	var raw [4]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(raw[:]), nil
}
