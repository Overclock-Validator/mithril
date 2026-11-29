package rpcserver

import (
	"sync"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/stretchr/testify/require"
)

type pausedBankhashRead struct {
	entered, release chan struct{}
	once             sync.Once
}

func (p *pausedBankhashRead) resume() { p.once.Do(func() { close(p.release) }) }

func pauseHistoryBankhashRead(t *testing.T, server *RpcServer) *pausedBankhashRead {
	t.Helper()
	p := &pausedBankhashRead{entered: make(chan struct{}), release: make(chan struct{})}
	historyReselectionHook(t, server, func(read int) error {
		if read == 1 {
			close(p.entered)
			<-p.release
		}
		return nil
	})
	t.Cleanup(p.resume)
	return p
}

func TestTransactionHistoryReadDoesNotBlockRecovery(t *testing.T) {
	for _, method := range []string{"block", "transaction"} {
		t.Run(method, func(t *testing.T) {
			server, block := transactionHistoryReadFixture(t)
			require.NoError(t, server.transactionHistory.WriteBlock(block))
			io := pauseHistoryBankhashRead(t, server)
			defer io.resume()
			query := make(chan error, 1)
			go func() {
				if method == "block" {
					_, _, err := server.readTransactionHistoryBlock(t.Context(), block.ID.Slot)
					query <- err
				} else {
					_, _, _, err := server.readTransactionHistoryTransaction(t.Context(), block.Records[0].FirstSignature, 20)
					query <- err
				}
			}()
			select {
			case <-io.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("history lookup did not reach the cold bankhash read")
			}
			rewind := make(chan error, 1)
			go func() {
				server.SetHistoryRecoveryPending(true)
				_, err := server.acctsDb.RewindToBatchBoundary(10)
				rewind <- err
			}()
			select {
			case err := <-rewind:
				require.NoError(t, err)
			case <-time.After(time.Second):
				t.Error("rewind waited for optional history I/O")
				io.resume()
				require.NoError(t, <-rewind)
			}
			io.resume()
			select {
			case err := <-query:
				require.ErrorIs(t, err, transactionhistory.ErrUnavailable)
			case <-time.After(5 * time.Second):
				t.Fatal("history lookup did not return after the rewind")
			}
			require.Zero(t, len(server.transactionHistoryReads))
		})
	}
}
