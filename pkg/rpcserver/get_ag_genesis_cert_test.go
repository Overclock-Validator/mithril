package rpcserver

import (
	"encoding/binary"
	"encoding/json"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/stretchr/testify/require"
)

func TestGetAgGenesisCert(t *testing.T) {
	server, client, accts := newViewServer(t, sealevel.SysvarEpochSchedule{SlotsPerEpoch: 32})
	require.NoError(t, agGenesisCertAddrErr)
	require.Equal(t, "42Ym56TQ7AKFThRv5nyoSABq5ZPgE2TLKo8BALZEtoU1", agGenesisCertAddr.String())
	views := server.BankViews()
	views.PublishProcessed(testView(t, 40, 1))
	_, err := server.GetAgGenesisCert(t.Context(), nil)
	require.ErrorAs(t, err, new(*NodeUnhealthyError))
	views.MarkFinalized(40)
	_, err = server.GetAgGenesisCert(t.Context(), []byte("[{}]"))
	require.ErrorAs(t, err, new(*InvalidParamsError))

	putSysvar(accts, agGenesisCertAddr, nil) // prefunded before migration
	data := make([]byte, 242)
	binary.LittleEndian.PutUint64(data, 40)
	data[8], data[231], data[232], data[240], data[241] = 3, 4, 2, 128, 255
	accts.ws.Add(41, []*accounts.Account{{Key: agGenesisCertAddr, Lamports: 1, Data: data}})
	views.PublishProcessed(testView(t, 41, 2))
	var before json.RawMessage
	require.NoError(t, client.RPCCallForInto(t.Context(), &before, "getAgGenesisCert", nil))
	require.JSONEq(t, "null", string(before))
	putSysvar(accts, replay.NanosecondClockAccountAddr(), make([]byte, 8))
	_, err = server.GetAgGenesisCert(t.Context(), nil)
	require.ErrorAs(t, err, new(*NodeUnhealthyError))

	views.MarkFinalized(41)
	var result struct {
		Block struct {
			Slot    uint64
			BlockID []int
		}
		Signature struct{ Signature, Bitmap []int }
	}
	require.NoError(t, client.RPCCallForInto(t.Context(), &result, "getAgGenesisCert", []any{}))
	require.EqualValues(t, 40, result.Block.Slot)
	require.Len(t, result.Block.BlockID, 32)
	require.Equal(t, 3, result.Block.BlockID[0])
	require.Len(t, result.Signature.Signature, 192)
	require.Equal(t, 4, result.Signature.Signature[191])
	require.Equal(t, []int{128, 255}, result.Signature.Bitmap)

	accts.ws.Add(42, []*accounts.Account{{Key: agGenesisCertAddr, Lamports: 1, Data: data[:241]}})
	views.PublishProcessed(testView(t, 42, 3))
	views.MarkFinalized(42)
	_, err = server.GetAgGenesisCert(t.Context(), nil)
	require.ErrorAs(t, err, new(*NodeUnhealthyError))
}
