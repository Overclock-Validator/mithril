package turbine

import (
	"github.com/Overclock-Validator/mithril/pkg/merkletree"
	"github.com/gagliardetto/solana-go"
)

// ParentInfoLeaf is the double-merkle parent binding leaf for one FEC slice.
func ParentInfoLeaf(parentSlot uint64, parentBlockID solana.Hash, fecSetCount uint32) solana.Hash {
	return merkletree.ParentInfoLeaf(parentSlot, parentBlockID, fecSetCount)
}

// DoubleMerkleBlockID computes the Alpenglow block ID from ordered FEC roots.
func DoubleMerkleBlockID(parentSlot uint64, parentBlockID solana.Hash, fecSetRoots []solana.Hash) solana.Hash {
	return merkletree.DoubleMerkleBlockID(parentSlot, parentBlockID, fecSetRoots)
}
