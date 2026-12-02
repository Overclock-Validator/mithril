package merkletree

import (
	"crypto/sha256"
	"encoding/binary"

	"github.com/gagliardetto/solana-go"
)

// ParentInfoLeaf hashes the parent slot, parent block ID and FEC count.
func ParentInfoLeaf(parentSlot uint64, parentBlockID solana.Hash, fecSetCount uint32) solana.Hash {
	var input [44]byte
	binary.LittleEndian.PutUint64(input[:8], parentSlot)
	copy(input[8:40], parentBlockID[:])
	binary.LittleEndian.PutUint32(input[40:], fecSetCount)
	return sha256.Sum256(input[:])
}

// DoubleMerkleBlockID commits ordered FEC roots and the parent binding in the
// Alpenglow tree. Its leaves are already hashed and its inner nodes use the
// shred domain with 20-byte child digests.
func DoubleMerkleBlockID(parentSlot uint64, parentBlockID solana.Hash, fecSetRoots []solana.Hash) solana.Hash {
	if len(fecSetRoots) == 0 {
		return solana.Hash{}
	}
	nodes := make([]solana.Hash, len(fecSetRoots)+1)
	copy(nodes, fecSetRoots)
	nodes[len(fecSetRoots)] = ParentInfoLeaf(parentSlot, parentBlockID, uint32(len(fecSetRoots)))
	const domain = "\x01SOLANA_MERKLE_SHREDS_NODE"
	var input [len(domain) + 40]byte
	copy(input[:], domain)
	for len(nodes) > 1 {
		for i := 0; i < len(nodes); i += 2 {
			right := min(i+1, len(nodes)-1)
			copy(input[len(domain):len(domain)+20], nodes[i][:20])
			copy(input[len(domain)+20:], nodes[right][:20])
			nodes[i/2] = sha256.Sum256(input[:])
		}
		nodes = nodes[:(len(nodes)+1)/2]
	}
	return nodes[0]
}
