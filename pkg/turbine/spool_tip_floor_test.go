package turbine

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// At tip the receiver keeps the spool to the slots just behind replay, so it
// never fills and stops taking new slots.
func TestAdvanceSpoolBehindReplay(t *testing.T) {
	spool, err := OpenShredSpool(t.TempDir(), 1<<20)
	require.NoError(t, err)
	defer spool.Close()
	receiver := NewUDPReceiver("127.0.0.1:0")
	receiver.SetShredSpool(spool)
	const first = uint64(10_000)
	for slot := first; slot < first+600; slot++ {
		spool.Append(slot, []byte{1})
	}
	receiver.SetDurableSpoolRoot(first + 1)
	receiver.AdvanceSpoolBehindReplay(first + 599)
	receiver.SetHydrationWindow(first+599, first+650)
	require.True(t, spool.HasSlot(first+1))
	receiver.SetDurableSpoolRoot(first + 599)
	receiver.AdvanceSpoolBehindReplay(first + 599)
	floor := first + 599 - SpoolTipKeepSlots
	require.False(t, spool.HasSlot(floor-1))
	require.True(t, spool.HasSlot(floor))
	require.True(t, spool.HasSlot(first+599))

	// No receiver, no spool, or a slot too early to have a floor: no-ops.
	var none *UDPReceiver
	none.AdvanceSpoolBehindReplay(first)
	(&UDPReceiver{}).AdvanceSpoolBehindReplay(first)
	receiver.AdvanceSpoolBehindReplay(100)
	require.True(t, spool.HasSlot(floor))
}
