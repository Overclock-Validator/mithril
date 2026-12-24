package rpcserver

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/bankview"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/Overclock-Validator/mithril/pkg/txverify"
	"github.com/gagliardetto/solana-go"
)

const (
	retryInterval = 2 * time.Second
	retryCapacity = 1024
)

// Retain only the decoded wire buffer and fixed-size metadata, never the
// simulation accounts, resolved tables or HTTP request.
type pendingTransaction struct {
	signature                 solana.Signature
	blockhash                 solana.Hash
	wire                      []byte
	loaded                    [32]byte
	nonce                     bool
	recovery, minimum, height uint64
	remaining                 uint
	next, expires             time.Time
}

func resolvedKeysDigest(tx *solana.Transaction) [32]byte {
	if !replay.HasAddressTableLookups(tx) {
		return [32]byte{}
	}
	h := sha256.New()
	for i := range tx.Message.AccountKeys {
		h.Write(tx.Message.AccountKeys[i][:])
	}
	return [32]byte(h.Sum(nil))
}

func (s *RpcServer) queueTransactionRetry(tx *solana.Transaction, wire []byte, conf sendTransactionConfig, bank *replay.ChainTipSnapshot, recovery uint64) {
	if conf.maxRetries != nil && *conf.maxRetries == 0 {
		return
	}
	s.lifecycleMu.Lock()
	life, stopped := s.lifecycle, s.lifecycleStopped
	s.lifecycleMu.Unlock()
	if stopped || life == nil || life.retries == nil || tx.Message.RecentBlockhash.IsZero() {
		return
	}
	// A request that skipped preflight may forward once, but unverified
	// bytes must never occupy a signature's retry entry.
	if conf.skipPreflight && txverify.VerifyTransaction(tx) != nil {
		return
	}
	now := time.Now()
	item := pendingTransaction{
		signature: tx.Signatures[0], blockhash: tx.Message.RecentBlockhash, wire: wire,
		loaded: resolvedKeysDigest(tx), recovery: recovery, height: bank.BlockHeight,
		remaining: ^uint(0), next: now.Add(retryInterval), expires: now.Add(2 * time.Minute),
	}
	_, item.nonce = replay.NonceInstruction(tx, bank.Features)
	if conf.maxRetries != nil {
		item.remaining = *conf.maxRetries
	}
	if conf.minContextSlot != nil {
		item.minimum = *conf.minContextSlot
	}
	// A full retry queue does not undo a successful initial send.
	select {
	case life.retries <- item:
	default:
	}
}

type transactionRetries map[solana.Signature]pendingTransaction

func (q transactionRetries) admit(item pendingTransaction) {
	// New submissions can arrive before the worker clears a prior epoch.
	old, exists := q[item.signature]
	if exists && item.recovery > old.recovery || !exists && len(q) < retryCapacity {
		q[item.signature] = item
	}
}

func (s *RpcServer) runTransactionRetries(ctx context.Context, in <-chan pendingTransaction) {
	q := make(transactionRetries)
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case item := <-in:
			q.admit(item)
		case <-tick.C:
			if len(q) != 0 {
				q.retry(ctx, s, time.Now())
			}
		}
	}
}

// The single worker shares a leader lookup and a time budget across a round.
// No socket or task is retained per transaction.
func (q transactionRetries) retry(parent context.Context, s *RpcServer, now time.Time) {
	pending, epoch := s.recoveryState()
	var due []solana.Signature
	for sig, item := range q {
		if pending || epoch != item.recovery || !now.Before(item.expires) {
			delete(q, sig)
			continue
		}
		if !now.Before(item.next) && len(due) < 64 {
			due = append(due, sig)
		}
	}
	if len(due) == 0 || parent.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(parent, retryInterval)
	defer cancel()
	if _, err := s.GetHealth(ctx, nil); err != nil {
		return
	}
	var targets []tpuEndpoint
	for _, sig := range due {
		if ctx.Err() != nil {
			return
		}
		item := q[sig]
		item.next = now.Add(retryInterval)
		q[sig] = item
		send, retire := s.retryDisposition(ctx, item)
		if send && targets == nil {
			var err error
			targets, err = s.currentLeaderTargets(ctx)
			if err != nil || ctx.Err() != nil {
				return
			}
			// Resolving the first route can span a bank publication.
			send, retire = s.retryDisposition(ctx, item)
		}
		if retire || !time.Now().Before(item.expires) {
			delete(q, sig)
			continue
		}
		if !send || ctx.Err() != nil {
			continue
		}
		item.next = time.Now().Add(retryInterval)
		// Leave time for other signatures even when every leader is slow.
		sendCtx, stop := context.WithTimeout(ctx, 250*time.Millisecond)
		err := s.sendToLeaders(sendCtx, item.wire, targets, item.recovery)
		stop()
		item.remaining--
		if item.remaining == 0 || errors.Is(err, errHistoryRecovering) {
			delete(q, sig)
		} else {
			q[sig] = item
		}
	}
}

// Retry only a known miss at the exact published tip. A success on an
// unrooted fork suppresses sends without spending the remaining budget.
func (s *RpcServer) retryDisposition(ctx context.Context, item pendingTransaction) (send, retire bool) {
	var tip *bankview.View
	var generation uint64
	err := s.readView(ctx, commitmentConfig{level: bankview.Processed, minContextSlot: item.minimum}, func(r *bankview.Read) error {
		send, retire = false, false
		status, err := s.resultCache.Lookup([]solana.Signature{item.signature})
		if err != nil || status.Tip != (txstatus.ResultBankID{Slot: r.View.Slot, Blockhash: r.View.Blockhash}) {
			return err
		}
		tip, generation = r.View, status.Generation
		if result := status.Results[0]; result.Found {
			retire = result.Finalized || len(result.Error) != 0
			return nil
		}
		// A finite retention horizon also bounds long-lived nonces.
		if r.View.BlockHeight > item.height && r.View.BlockHeight-item.height > maxProcessingAge {
			retire = true
			return nil
		}
		recent, err := blockhashValidAt(r, item.blockhash)
		if err != nil {
			return err
		}
		if !recent && !item.nonce {
			// The sender may have seen a newer bank than this node.
			return nil
		}
		if recent && item.loaded == [32]byte{} {
			send = true
			return nil
		}
		send, err = s.retryAccountsValid(ctx, r, item, recent)
		retire = !send && err == nil
		return err
	})
	if err != nil {
		return false, false
	}
	// A forward publication does not invalidate the earlier account read.
	// Recheck both publishers after resolving leaders, tables and nonces.
	if send || retire {
		if _, err := s.GetHealth(ctx, nil); err != nil {
			return false, false
		}
		current, _, err := s.bankViews.Current(bankview.Processed)
		if err != nil || current != tip {
			return false, false
		}
		latest, err := s.resultCache.Lookup(nil)
		if err != nil || latest.Generation != generation {
			return false, false
		}
	}
	return send, retire
}

func (s *RpcServer) retryAccountsValid(ctx context.Context, r *bankview.Read, item pendingTransaction, recent bool) (bool, error) {
	tx, err := decodeTransactionExact(item.wire)
	if err != nil {
		return false, nil
	}
	bank, err := viewExecutionBank(ctx, r)
	if err != nil {
		return false, err
	}
	slot, resolved, view, lookupErr, err := s.captureSimulation(ctx, bank, viewSimulationSource{ctx: ctx, r: r}, tx, nil, false, false, nil)
	if err != nil || lookupErr != nil || resolvedKeysDigest(resolved) != item.loaded {
		return false, err
	}
	if recent {
		return true, nil
	}
	nonce, ok := replay.NonceInstruction(resolved, slot.Features)
	if !ok {
		return false, nil
	}
	view.capture(ctx, nonce.Accounts[0].Pubkey)
	if view.err != nil {
		return false, view.err
	}
	return sealevel.IsTransactionAgeValid(resolved, []sealevel.Instruction{nonce}, slot), nil
}
