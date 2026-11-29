package rpcserver

import (
	"fmt"

	"testing"

	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

func TestGetTransactionHistorySelection(t *testing.T) {
	for _, name := range []string{"unknown", "orphan", "unconfirmed", "canonical-with-orphan", "damaged-metadata", "bankhash-mismatch", "duplicate-canonical", "disabled"} {
		t.Run(name, func(t *testing.T) {
			server, block, endpoint := getBlockHistoryHTTPFixture(t)
			signature := solana.Signature(block.Records[0].FirstSignature)
			switch name {
			case "unknown":
				signature[0]++
			case "orphan":
				block.ID.Blockhash[0]++
			case "unconfirmed":
				server.SetRootedBankState(19, 6, 0)
			case "damaged-metadata":
				block.Records[0].Metadata = []byte{1}
			case "bankhash-mismatch":
				block.Bankhash[0]++
			case "duplicate-canonical":
				block.Records = append(block.Records, block.Records[0])
			case "canonical-with-orphan":
				orphan := block
				orphan.ID.Blockhash[0]++
				require.NoError(t, server.transactionHistory.WriteBlock(orphan))
			}
			require.NoError(t, server.transactionHistory.WriteBlock(block))
			if name == "disabled" {
				server.InitTransactionHistory(nil)
			}
			body := getBlockHistoryHTTPCall(t, endpoint, "getTransaction", fmt.Sprintf(`[%q]`, signature))
			switch name {
			case "unknown", "orphan", "unconfirmed":
				require.NotContains(t, body, "error")
				require.Equal(t, "null", string(body["result"]))
			case "canonical-with-orphan":
				require.NotContains(t, body, "error")
				require.NotEqual(t, "null", string(body["result"]))
			case "disabled":
				requireGetBlockHistoryError(t, body, -32011, "Transaction history is not available from this node")
			default:
				require.Contains(t, body, "error")
				require.NotContains(t, body, "result")
			}
		})
	}
}
