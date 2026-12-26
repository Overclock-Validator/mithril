package turbine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
	repairproto "github.com/Overclock-Validator/mithril/pkg/repair"
	"github.com/gagliardetto/solana-go"
)

// RepairHistory keeps shreds that only repair serving needs. Replay's spool
// holds the last SpoolTipKeepSlots slots, too few for a node that joins from a
// snapshot, and it never holds the blocks this node produces. The history takes
// the slot files the spool retires and the shreds this node broadcasts as
// leader. Nothing here feeds back into replay.
//
// One history lives as long as the process. Receivers, and the spools they own,
// come and go around it.
type RepairHistory struct {
	// store reuses the spool's file format and index. It has no byte cap of
	// its own: a spool at its cap rejects new slots, while the history drops
	// its oldest.
	store    *ShredSpool
	maxBytes int64

	// produced queues this node's own shreds, so that writing them never holds
	// up their broadcast.
	produced chan [][]byte
	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}

	mu     sync.Mutex
	blocks map[uint64]*servedBlock
}

// producedQueue is how many shred batches may wait to be written.
const producedQueue = 1024

// maxServedBlocks bounds the block IDs kept for proofs, about 2 KB each.
const maxServedBlocks = 8192

// servedBlock is what a block ID commits to: the FEC set roots, then a leaf for
// the parent and the set count.
type servedBlock struct {
	blockID       solana.Hash
	parentSlot    uint64
	parentBlockID solana.Hash
	fecSetRoots   []solana.Hash
}

// OpenRepairHistory opens dir, adopting the slots an earlier run left there.
func OpenRepairHistory(dir string, maxBytes int64) (*RepairHistory, error) {
	if maxBytes <= 0 {
		return nil, errors.New("repair history needs a positive byte cap")
	}
	store, err := OpenShredSpool(dir, 0)
	if err != nil {
		return nil, fmt.Errorf("open repair history: %w", err)
	}
	h := &RepairHistory{
		store:    store,
		maxBytes: maxBytes,
		produced: make(chan [][]byte, producedQueue),
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
		blocks:   make(map[uint64]*servedBlock),
	}
	store.mu.Lock()
	// The journal records complete slots for replay, which never reads these.
	if store.journal != nil {
		store.journal.close()
		store.journal = nil
	}
	h.pruneLocked()
	store.mu.Unlock()
	go h.storeProduced()
	return h, nil
}

// RepairHistoryDir is the history's directory inside a spool directory, on the
// same filesystem so retiring a slot is a rename.
func RepairHistoryDir(spoolDir string) string { return filepath.Join(spoolDir, "repair-history") }

// Close writes out the queued shreds and closes the files. They stay on disk
// for the next run.
func (h *RepairHistory) Close() {
	if h == nil {
		return
	}
	h.stopOnce.Do(func() { close(h.stop) })
	<-h.done
	h.store.Close()
}

// retire takes over a slot file the spool is dropping. With keep set the file
// is linked rather than moved, because the spool archives it as well. Without a
// takeover the file stays where it is, for the spool to delete.
func (h *RepairHistory) retire(slot uint64, path string, keep bool) {
	s := h.store
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || slot < s.floor || s.sizes[slot] > 0 {
		return
	}
	info, err := os.Stat(path)
	if err != nil || info.Size() <= int64(len(spoolFileMagic)) {
		return
	}
	move := os.Rename
	if keep {
		move = os.Link
	}
	if err := move(path, s.pathFor(slot)); err != nil {
		mlog.Log.FileOnlyf("repair history: slot %d not kept: %v", slot, err)
		return
	}
	s.sizes[slot] = info.Size()
	s.bytes += info.Size()
	if !s.haveHighest || slot > s.highestSlot {
		s.highestSlot, s.haveHighest = slot, true
	}
	h.pruneLocked()
}

// AddProduced queues shreds of a block this node is producing. It never blocks;
// the packets must not change afterwards.
func (h *RepairHistory) AddProduced(packets [][]byte) {
	if h == nil {
		return
	}
	select {
	case h.produced <- packets:
	default:
	}
}

func (h *RepairHistory) storeProduced() {
	defer close(h.done)
	for {
		select {
		case packets := <-h.produced:
			h.writeProduced(packets)
		case <-h.stop:
			for {
				select {
				case packets := <-h.produced:
					h.writeProduced(packets)
				default:
					return
				}
			}
		}
	}
}

// writeProduced stores the data shreds only: repair never serves coding shreds.
func (h *RepairHistory) writeProduced(packets [][]byte) {
	s := h.store
	s.mu.Lock()
	defer s.mu.Unlock()
	var written uint64 // a batch holds one slot
	for _, packet := range packets {
		id, err := ShredIDFromPacket(packet)
		if err != nil {
			continue
		}
		index, ok := spoolDataShredIndex(id.Slot, packet)
		if !ok {
			continue
		}
		if offset, ok := s.appendLocked(id.Slot, packet); ok {
			s.indexAppendLocked(id.Slot, index, offset)
			written = id.Slot
		}
	}
	// The producer may be the only holder of its newest blocks, so a killed
	// process must not take buffered shreds with it.
	if sf := s.open[written]; sf != nil {
		_ = sf.w.Flush()
	}
	h.pruneLocked()
}

// pruneLocked drops the oldest slots once the cap is passed. It frees a little
// more than needed so the sort is not repeated for every slot.
func (h *RepairHistory) pruneLocked() {
	s := h.store
	if s.bytes <= h.maxBytes {
		return
	}
	slots := make([]uint64, 0, len(s.sizes))
	for slot := range s.sizes {
		slots = append(slots, slot)
	}
	slices.Sort(slots)
	target := h.maxBytes - h.maxBytes/50
	for _, slot := range slots {
		if s.bytes <= target {
			return
		}
		if !s.dropSlotLocked(slot) {
			return
		}
		s.floor = slot + 1
	}
}

// recordBlock keeps what is needed to prove a block's parent and FEC set roots.
// A later block for the same slot replaces the earlier one.
func (h *RepairHistory) recordBlock(slot uint64, block *servedBlock) {
	if h == nil || block.blockID == (solana.Hash{}) || len(block.fecSetRoots) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.blocks[slot] = block
	if len(h.blocks) <= maxServedBlocks {
		return
	}
	slots := make([]uint64, 0, len(h.blocks))
	for slot := range h.blocks {
		slots = append(slots, slot)
	}
	slices.Sort(slots)
	for _, slot := range slots[:len(slots)-maxServedBlocks*7/8] {
		delete(h.blocks, slot)
	}
}

func (h *RepairHistory) block(slot uint64, blockID solana.Hash) *servedBlock {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if block := h.blocks[slot]; block != nil && block.blockID == blockID {
		return block
	}
	return nil
}

// proof returns the Merkle proof of one leaf of the block ID. The parent leaf
// follows the FEC set roots.
func (b *servedBlock) proof(leaf int) []byte {
	leaves := len(b.fecSetRoots) + 1
	nodes := make([]solana.Hash, 0, merkleTreeSize(leaves))
	nodes = append(nodes, b.fecSetRoots...)
	nodes = append(nodes, ParentInfoLeaf(b.parentSlot, b.parentBlockID, uint32(len(b.fecSetRoots))))
	for start, width := 0, leaves; width > 1; {
		for i := 0; i < width; i += 2 {
			nodes = append(nodes, joinDoubleMerkle(nodes[start+i], nodes[start+min(i+1, width-1)]))
		}
		start, width = start+width, (width+1)/2
	}
	var proof [32 * repairproto.MerkleProofEntrySize]byte
	n := writeMerkleProof(proof[:], nodes, leaf, leaves)
	return proof[:n*repairproto.MerkleProofEntrySize]
}

// repairStore is what the server reads: replay's spool, then the history.
type repairStore struct {
	spool   *ShredSpool
	history *RepairHistory
}

func (s repairStore) each(read func(*ShredSpool) ([]byte, bool, error)) ([]byte, bool, error) {
	packet, ok, err := read(s.spool)
	if ok || s.history == nil {
		return packet, ok, err
	}
	// A slot moves from the spool to the history, never back, so a lookup that
	// misses it in the spool finds it here.
	packet, ok, historyErr := read(s.history.store)
	if ok {
		return packet, true, nil
	}
	return nil, false, errors.Join(err, historyErr)
}

func (s repairStore) dataShred(slot, index uint64) ([]byte, bool, error) {
	return s.each(func(spool *ShredSpool) ([]byte, bool, error) { return spool.GetDataShred(slot, index) })
}

func (s repairStore) highestDataShred(slot, minIndex uint64) ([]byte, bool, error) {
	packet, ok, err := s.each(func(spool *ShredSpool) ([]byte, bool, error) {
		return spool.GetHighestDataShredFrom(slot, 0)
	})
	if !ok {
		return nil, false, err
	}
	// Below minIndex only the slot's last shred answers the question: it tells
	// the requester the slot ends sooner than it thought.
	index, _ := spoolDataShredIndex(slot, packet)
	if uint64(index) < minIndex && packet[dataFlagsOffset]&shredFlagLastShredInSlot != shredFlagLastShredInSlot {
		return nil, false, nil
	}
	return packet, true, nil
}

// parentSlot reads the parent from a data shred's header. ok is false for a
// malformed offset and for genesis, which has no parent.
func dataShredParentSlot(slot uint64, packet []byte) (uint64, bool) {
	offset := uint64(packet[dataParentOffsetOffset]) | uint64(packet[dataParentOffsetOffset+1])<<8
	if offset == 0 || offset > slot {
		return 0, false
	}
	return slot - offset, true
}
