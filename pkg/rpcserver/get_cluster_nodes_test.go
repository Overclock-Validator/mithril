package rpcserver

import (
	"encoding/json"
	"net/netip"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/gossip"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/stretchr/testify/require"
)

func TestGetClusterNodesHTTP(t *testing.T) {
	server, url := newViewServerURL(t)
	check := func(params string, code jsonrpc.ErrorCode) {
		t.Helper()
		var reply struct {
			Result json.RawMessage
			Error  *jsonrpc.JSONRPCError
		}
		callJSONRPC(t, url, `{"jsonrpc":"2.0","id":1,"method":"getClusterNodes","params":`+params+`}`, &reply)
		if code != 0 {
			require.NotNil(t, reply.Error)
			require.Equal(t, code, reply.Error.Code)
			return
		}
		require.Nil(t, reply.Error)
		require.JSONEq(t, "[]", string(reply.Result))
	}
	check("[1]", rpcCodeInvalidParams)
	check("[]", rpcCodeNodeUnhealthy)
	old := server.SetClusterContacts(new(gossip.PublicContacts))
	current := server.SetClusterContacts(new(gossip.PublicContacts))
	old()
	check("[]", 0)
	current()
	check("[]", rpcCodeNodeUnhealthy)
}

func TestClusterNodeWire(t *testing.T) {
	c := gossip.PublicContact{
		Gossip:       netip.MustParseAddrPort("1.1.1.1:8000"),
		TPUVote:      netip.MustParseAddrPort("[2606:4700:4700::1111]:8001"),
		TPUQuic:      netip.MustParseAddrPort("1.1.1.1:8002"),
		Version:      gossip.Version{Major: 4, Minor: 1<<14 | 2, Patch: 3, FeatureSet: 123, Client: 321},
		ShredVersion: 4321,
	}
	data, err := json.Marshal(clusterNode(&c))
	require.NoError(t, err)
	require.JSONEq(t, `{
        "pubkey":"11111111111111111111111111111111","gossip":"1.1.1.1:8000","tvu":null,
        "tpu":null,"tpuQuic":"1.1.1.1:8002","tpuForwards":null,"tpuForwardsQuic":null,
        "tpuVote":"[2606:4700:4700::1111]:8001","serveRepair":null,"rpc":null,"pubsub":null,
        "shredVersion":4321,"featureSet":123,"version":"4.2.0-rc.3","clientId":"Unknown(321)"
    }`, string(data))
	c.Version = gossip.Version{Major: 4, Minor: 2, Patch: 3, Client: 1}
	node := clusterNode(&c)
	require.Equal(t, "4.2.3", node.Version)
	require.Equal(t, "JitoLabs", node.ClientID)
}
