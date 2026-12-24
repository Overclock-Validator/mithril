package rpcserver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/statsd"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/filecoin-project/go-jsonrpc"
)

const historyResponseTimeout = 30 * time.Second

// queryResponseWait bounds contention for a read or response permit.
const queryResponseWait = 250 * time.Millisecond

type historyResponseKey struct{}
type queryResponseKey struct{}
type snapshotResponseKey struct{}
type rpcWebSocketKey struct{}

var errQueryResponseUnavailable = errors.New("query response unavailable")

// historyResponseOwner belongs to one HTTP request. The pinned JSON-RPC server
// executes HTTP batch members sequentially, including serialization and writes.
type historyResponseOwner struct {
	slots      chan struct{}
	controller *http.ResponseController
	deadline   time.Time
	calls      int
	acquired   bool
	// wait is how long a call queues for a permit before it is refused.
	wait time.Duration
	// The first retained payload and its first snapshot share a queue deadline.
	readUntil time.Time
	// accountDataBytes tracks cumulative account bytes across getAccountInfo
	// calls within one HTTP request (including batches).
	accountDataBytes uint64
}

func historyResponseContext(ctx context.Context, w http.ResponseWriter, slots chan struct{}) (context.Context, *historyResponseOwner) {
	owner := newResponseOwner(ctx, w, slots, time.Now().Add(historyResponseTimeout))
	if owner == nil {
		return ctx, nil
	}
	return context.WithValue(ctx, historyResponseKey{}, owner), owner
}

func newResponseOwner(ctx context.Context, w http.ResponseWriter, slots chan struct{}, deadline time.Time) *historyResponseOwner {
	if slots == nil {
		return nil
	}
	if earlier, ok := ctx.Deadline(); ok && earlier.Before(deadline) {
		deadline = earlier
	}
	return &historyResponseOwner{slots: slots, controller: http.NewResponseController(w), deadline: deadline}
}

// A WAL sync can back up either queue even after the writer releases its
// lock. Share one deadline across both admissions, local to this batch member.
func (server *RpcServer) withHistoryRead(ctx context.Context, key any) context.Context {
	owner, _ := ctx.Value(key).(*historyResponseOwner)
	if server.transactionHistory == nil || owner == nil || owner.calls != 0 || owner.wait <= 0 {
		return ctx
	}
	owner.readUntil = time.Now().Add(time.Second)
	return context.WithValue(ctx, snapshotResponseKey{}, owner)
}

// acquireHistoryResponse admits at most two history payload calls per HTTP
// request. Later batch members are unavailable; metadata-only methods bypass it.
// A successful permit lasts until the outer HTTP handler finishes its writes.
func acquireHistoryResponse(ctx context.Context) error {
	owner, _ := ctx.Value(historyResponseKey{}).(*historyResponseOwner)
	return owner.acquire(ctx, transactionhistory.ErrUnavailable)
}

// Queries share two HTTP response permits and admit at most two calls per request.
func acquireQueryResponse(ctx context.Context) error {
	owner, _ := ctx.Value(queryResponseKey{}).(*historyResponseOwner)
	return owner.acquire(ctx, errQueryResponseUnavailable)
}

// acquireTransportQueryResponse enforces query response admission on every
// transport-dispatched request (HTTP and WebSocket) while allowing direct
// in-process Go callers (ConnectionTypeUnknown without rpcWebSocketKey, e.g.
// warmup and unit tests).
func acquireTransportQueryResponse(ctx context.Context) error {
	if jsonrpc.GetConnectionType(ctx) != jsonrpc.ConnectionTypeUnknown || ctx.Value(rpcWebSocketKey{}) != nil {
		return acquireQueryResponse(ctx)
	}
	return nil
}

// remainingAccountResponseBytes returns the remaining account-data budget for
// the current HTTP request (including batches). limited is false when no limit
// or no HTTP request owner applies.
func remainingAccountResponseBytes(ctx context.Context, limit uint64) (uint64, bool) {
	if limit == math.MaxUint64 {
		return math.MaxUint64, false
	}
	owner, _ := ctx.Value(queryResponseKey{}).(*historyResponseOwner)
	if owner == nil {
		return math.MaxUint64, false
	}
	if owner.accountDataBytes >= limit {
		return 0, true
	}
	return limit - owner.accountDataBytes, true
}

// chargeAccountResponseBytes bounds cumulative account data serialized across
// batched getAccountInfo calls within a single HTTP request.
func chargeAccountResponseBytes(ctx context.Context, n, limit uint64, limitMiB int) error {
	if n == 0 {
		return nil
	}
	owner, _ := ctx.Value(queryResponseKey{}).(*historyResponseOwner)
	if owner == nil {
		return nil
	}
	if limit != math.MaxUint64 && (n > limit || owner.accountDataBytes > limit-n) {
		return &InvalidParamsError{
			Message: fmt.Sprintf("batched account responses exceed %d MiB of data, the most this node returns in one request", limitMiB),
		}
	}
	if owner.accountDataBytes > math.MaxUint64-n {
		owner.accountDataBytes = math.MaxUint64
	} else {
		owner.accountDataBytes += n
	}
	return nil
}

func (owner *historyResponseOwner) acquire(ctx context.Context, unavailable error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if jsonrpc.GetConnectionType(ctx) != jsonrpc.ConnectionTypeHTTP {
		return unavailable
	}
	if owner == nil || owner.calls >= 2 {
		return unavailable
	}
	owner.calls++
	if !time.Now().Before(owner.deadline) {
		return context.DeadlineExceeded
	}
	if owner.acquired {
		return nil
	}
	wait := owner.wait
	if owner.calls == 1 && !owner.readUntil.IsZero() {
		wait = time.Until(owner.readUntil)
	}
	if err := acquireReadPermit(ctx, owner.slots, min(wait, time.Until(owner.deadline)), unavailable); err != nil {
		if err == transactionhistory.ErrUnavailable {
			_ = statsd.Count(statsd.HistoryQueueTimeouts, 1, []string{"response"})
		}
		return err
	}
	if err := owner.controller.SetWriteDeadline(owner.deadline); err != nil {
		<-owner.slots
		return errors.Join(unavailable, err)
	}
	owner.acquired = true
	return nil
}

func acquireReadPermit(ctx context.Context, slots chan struct{}, budget time.Duration, unavailable error) error {
	select {
	case slots <- struct{}{}:
		return nil
	default:
	}
	if budget <= 0 {
		return unavailable
	}
	timer := time.NewTimer(budget)
	defer timer.Stop()
	select {
	case slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return unavailable
	}
}

// release flushes the final HTTP buffer before returning the permit. It runs
// only after JSON-RPC serialization, never when a request is merely canceled.
// Clearing the deadline here preserves healthy keepalive connections; batch
// members cannot renew their fixed request deadline.
func (owner *historyResponseOwner) release() error {
	return finalizeResponseOwners(owner)
}

// finalizeResponseOwners keeps every acquired permit through one final flush
// and deadline clear. Mixed owners share the same HTTP writer and deadline.
func finalizeResponseOwners(owners ...*historyResponseOwner) error {
	var controller *http.ResponseController
	for _, owner := range owners {
		if owner != nil && owner.acquired {
			controller = owner.controller
			break
		}
	}
	if controller == nil {
		return nil
	}
	defer func() {
		for _, owner := range owners {
			if owner != nil && owner.acquired {
				owner.acquired = false
				<-owner.slots
			}
		}
	}()
	return errors.Join(controller.Flush(), controller.SetWriteDeadline(time.Time{}))
}
