package replay

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/turbine"
)

// spooledDecodeAhead is how many decoded blocks may wait for the replay.
// Decoding a block is several times cheaper than replaying it, so one decoder
// a few blocks ahead keeps the replay from ever waiting.
const spooledDecodeAhead = 4

// SpooledBlock is one decoded block, or the reason it could not be decoded.
type SpooledBlock struct {
	Block *b.Block
	Err   error
}

// DecodeSpooledBlocksAhead decodes the given slots' blocks from this node's
// spooled shred files in dir, in order, while the caller replays earlier
// ones: at most ahead decoded blocks wait unread. The channel yields one
// entry per slot and is closed after the last, after the first error, or when
// ctx is cancelled. The blocks come from the node's own spool, so shred and
// transaction signatures are not checked again.
//
// A slot whose file is not in dir is read from the first of more that has
// it: the node's kept blocks (storage.block_retention_slots).
func DecodeSpooledBlocksAhead(ctx context.Context, dir string, slots []uint64, ahead int, more ...string) <-chan SpooledBlock {
	out := make(chan SpooledBlock, max(1, ahead))
	go func() {
		defer close(out)
		for _, slot := range slots {
			if ctx.Err() != nil {
				return
			}
			var next SpooledBlock
			packets, err := ReadSpooledSlot(slot, dir, more...)
			if err == nil {
				next.Block, err = turbine.BlockFromSpooledPackets(slot, packets)
			}
			if err != nil {
				next = SpooledBlock{Err: fmt.Errorf("decode spooled slot %d: %w", slot, err)}
			}
			if ctx.Err() != nil {
				return
			}
			select {
			case out <- next:
			case <-ctx.Done():
				return
			}
			if next.Err != nil {
				return
			}
		}
	}()
	return out
}

// ReadSpooledSlot reads slot's shred packets from dir, or failing that from
// the first of more that holds the slot's file. A slot the node's replay has
// just passed moves from its spool to its kept blocks, so the spool is read
// first and a file missing there is looked for in the others. The error for a
// slot none of them holds is the first directory's.
//
// The node may be appending to the file, so a partly written last record is
// left out. Decoding needs a whole block, so it refuses one that mattered.
func ReadSpooledSlot(slot uint64, dir string, more ...string) ([][]byte, error) {
	packets, _, err := turbine.ReadSpoolFileIntact(filepath.Join(dir, turbine.SpoolFileName(slot)))
	if err == nil || !errors.Is(err, fs.ErrNotExist) {
		return packets, err
	}
	for _, other := range more {
		if other == "" {
			continue
		}
		kept, _, kerr := turbine.ReadSpoolFileIntact(filepath.Join(other, turbine.SpoolFileName(slot)))
		if kerr == nil || !errors.Is(kerr, fs.ErrNotExist) {
			return kept, kerr
		}
		// Or its compact form: data shreds only (turbine.BlockCompactor).
		kept, kerr = turbine.ReadCompactSlotFile(filepath.Join(other, turbine.CompactFileName(slot)))
		if kerr == nil || !errors.Is(kerr, fs.ErrNotExist) {
			return kept, kerr
		}
	}
	return nil, err
}
