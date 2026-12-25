package blockstream

import (
	"testing"

	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func startSource(start uint64, anchored bool) *BlockSource {
	return NewBlockSource(&BlockSourceOpts{
		SourceType: BlockSourceTurbine, TurbineBindAddr: "127.0.0.1:0", StartSlot: start, EndSlot: start + 100,
		TurbineAlpenglowBlockIDHints: true, HasInitialAlpenglowBlockID: anchored,
	})
}

// Skips move the executed frontier but not the block the next one builds on.
func TestHandoffFromGenesisAfterSkippedSlots(t *testing.T) {
	bs := startSource(1, true)
	bs.repairCatchupFrom.Store(1)
	bs.lastExecutedSlot.Store(3)
	bs.nextSlotToSend = 4
	bs.bufferLiveStreamBlock(&b.Block{Slot: 4, FromLiveStream: true})
	bs.maybePrepareLiveHandoff()
	require.Equal(t, uint64(4), bs.liveHandoffSlot.Load())
	require.Len(t, bs.resultQueue, 1)
}

func TestHandoffFrontierWithoutBlockID(t *testing.T) {
	bs := startSource(30, false)
	_, anchor := bs.handoffFrontier()
	require.Equal(t, uint64(29), anchor)
	bs.lastExecutedSlot.Store(31)
	_, anchor = bs.handoffFrontier()
	require.Equal(t, uint64(31), anchor)
}

func TestStagedHeadArmsWithoutAnotherBlock(t *testing.T) {
	bs := NewBlockSource(&BlockSourceOpts{
		SourceType: BlockSourceTurbine, TurbineBindAddr: "127.0.0.1:0", StartSlot: 30, EndSlot: 100, TurbineAlpenglowBlockIDHints: true,
		HasInitialAlpenglowBlockID: true, InitialAlpenglowBlockID: solana.Hash{29},
	})
	// Staged before catchup is active: nothing may arm yet.
	bs.bufferLiveStreamBlock(&b.Block{Slot: 30, SourceParentSlot: 29, FromLiveStream: true})
	bs.maybePrepareLiveHandoff()
	require.Zero(t, bs.liveHandoffSlot.Load())
	bs.repairCatchupFrom.Store(30)
	bs.armHandoffForStagedHead(31)
	require.Zero(t, bs.liveHandoffSlot.Load(), "only the waiting slot arms the handoff")
	bs.armHandoffForStagedHead(30)
	require.Equal(t, uint64(30), bs.liveHandoffSlot.Load())
}

func TestCatchupStartsAfterSkippedResumeSlots(t *testing.T) {
	bs := startSource(1, true)
	require.Equal(t, uint64(1), bs.repairCatchupStart(true))
	bs.nextSlotToSend = 4 // slots 1 to 3 were skipped before catchup armed
	require.Equal(t, uint64(4), bs.repairCatchupStart(true))
	require.Equal(t, uint64(4), bs.repairCatchupStart(false))
	require.Zero(t, startSource(0, false).repairCatchupStart(true))
}
