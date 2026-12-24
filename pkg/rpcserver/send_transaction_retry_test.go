package rpcserver

import (
	"context"
	"testing"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/leaderschedule"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/gagliardetto/solana-go"
	solanarpc "github.com/gagliardetto/solana-go/rpc"
	"github.com/stretchr/testify/require"
)

func checkRetryAccounts(t *testing.T, s *RpcServer, item pendingTransaction, recent, want bool) {
	t.Helper()
	require.NoError(t, s.readView(t.Context(), commitmentConfig{level: bankview.Processed}, func(r *bankview.Read) error {
		valid, err := s.retryAccountsValid(t.Context(), r, item, recent)
		require.NoError(t, err)
		require.Equal(t, want, valid)
		return nil
	}))
}

func TestTransactionRetryAdmission(t *testing.T) {
	q := make(transactionRetries)
	item := pendingTransaction{remaining: 1}
	for i := 0; i <= retryCapacity; i++ {
		item.signature = solana.Signature{byte(i), byte(i >> 8)}
		q.admit(item)
	}
	require.Len(t, q, retryCapacity)
	item.signature = solana.Signature{}
	newer := item
	newer.recovery++
	q.admit(newer)
	q.admit(item)
	duplicate := newer
	duplicate.remaining++
	q.admit(duplicate)
	require.Equal(t, newer, q[item.signature])
}

func TestTransactionRetryFences(t *testing.T) {
	leader := solana.PublicKey{8}
	old := global.Slot()
	global.SetSlot(20)
	global.SetLeaderSchedule(leaderschedule.NewLeaderScheduleFromKeyedSlots(map[solana.PublicKey][]uint64{leader: {0}}, 20))
	t.Cleanup(func() { global.SetSlot(old); global.SetLeaderSchedule(nil) })
	for _, name := range []string{"on time", "health lost", "landed during read", "recovery", "cache ahead", "incomplete", "unseen hash", "slow peer", "fork", "rooted", "failed"} {
		t.Run(name, func(t *testing.T) {
			item := pendingTransaction{signature: solana.Signature{7}, blockhash: solana.Hash{19}, remaining: 1, expires: time.Now().Add(time.Minute)}
			server := &RpcServer{}
			server.SetSlotCtx(&sealevel.SlotCtx{Slot: 20})
			server.SetHealthSlotSource(func() (uint64, bool) { return 20, true })
			source := &forkSwitchAccounts{viewAccounts: &viewAccounts{ws: accounts.NewWorkingSet(), durable: map[solana.PublicKey]*accounts.Account{}}, payer: sealevel.SysvarRecentBlockHashesAddr}
			recent := sealevel.SysvarRecentBlockhashes{{Blockhash: solana.Hash{20, 1}}, {Blockhash: item.blockhash}}
			putSysvar(source.viewAccounts, source.payer, recent.MustMarshal())
			server.BankViews().Reset(source)
			cache, err := txstatus.NewResultCache(txstatus.ResultBankID{Slot: 19, Blockhash: item.blockhash})
			require.NoError(t, err)
			server.resultCache = cache
			publish := func(slot uint64, results ...txstatus.SignatureResult) {
				bank := statusPublish(t, server, slot, name != "incomplete", results...)
				v := testView(t, slot, slot)
				v.Blockhash = bank.Blockhash
				server.BankViews().PublishProcessed(v)
			}
			publish(20)
			if name == "unseen hash" {
				item.blockhash = solana.Hash{21}
			}
			if name == "landed during read" {
				source.onRead = func() { publish(21, txstatus.SignatureResult{Signature: item.signature}) }
			}
			if name == "cache ahead" {
				statusPublish(t, server, 21, true)
			}

			server.clusterNodesFetcher = func(context.Context) ([]*solanarpc.GetClusterNodesResult, error) {
				if name == "health lost" {
					server.InvalidateHealth()
				}
				if name == "recovery" {
					server.SetHistoryRecoveryPending(true)
					server.SetHistoryRecoveryPending(false)
				}
				return []*solanarpc.GetClusterNodesResult{{Pubkey: leader, TPU: stringPtr("127.0.0.1:8701")}}, nil
			}
			sends := 0
			server.transactionSender = func(ctx context.Context, _ []byte, _ tpuEndpoint) error {
				sends++
				if name == "slow peer" && sends == 1 {
					<-ctx.Done()
					return ctx.Err()
				}
				return nil
			}
			q := transactionRetries{item.signature: item}
			switch name {
			case "fork", "rooted", "failed":
				result := txstatus.SignatureResult{Signature: item.signature}
				if name == "failed" {
					result.Error = []byte(`"AccountNotFound"`)
				}
				publish(21, result)
				if name == "rooted" {
					require.NoError(t, cache.Root(txstatus.ResultBankID{Slot: 21, Blockhash: solana.Hash{21, 1}}))
				}
				q.retry(t.Context(), server, time.Now())
				require.Zero(t, sends)
				if name == "fork" {
					require.Equal(t, uint(1), q[item.signature].remaining)
					require.NoError(t, cache.Unwind(txstatus.ResultBankID{Slot: 20, Blockhash: solana.Hash{20, 1}}))
					publish(22)
					q.retry(t.Context(), server, time.Now().Add(retryInterval))
					require.Equal(t, 1, sends)
				}
				require.Empty(t, q)
				return
			}
			if name == "slow peer" {
				other := item
				other.signature[0]++
				q.admit(other)
			}
			q.retry(t.Context(), server, time.Now())
			if name == "slow peer" {
				require.Equal(t, 2, sends)
				require.Empty(t, q)
				return
			}
			if name == "on time" {
				require.Equal(t, 1, sends)
				require.Empty(t, q)
				return
			}
			require.Zero(t, sends)
			if name == "landed during read" {
				require.Equal(t, 1, source.switched)
			}
			if name != "recovery" {
				require.Equal(t, uint(1), q[item.signature].remaining)
			}
		})
	}
}
