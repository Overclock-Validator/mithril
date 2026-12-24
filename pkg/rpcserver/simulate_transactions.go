package rpcserver

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/metrics"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/filecoin-project/go-jsonrpc"
	"github.com/gagliardetto/solana-go"
)

// SimulateTransactionsResp wraps the context slot and sequential simulation
// results returned by simulateTransactions.
type SimulateTransactionsResp struct {
	Context SimulateTransactionRespContext `json:"context"`
	Value   SimulateTransactionsRespValue  `json:"value"`
}

type SimulateTransactionsRespValue struct {
	// Results holds one simulateTransaction result per transaction that ran.
	Results []SimulateTransactionRespValue `json:"results"`
	// FailedIndex is the position of the first transaction that failed, or
	// null.
	FailedIndex *int `json:"failedIndex"`
	// Stopped says why the sequence ended before its last transaction
	// without a failure, or null.
	Stopped *string `json:"stopped"`
}

// simulateTransactionsTimeLimit bounds one sequence. It holds one of the
// node's few simulation slots while it runs.
const (
	simulateTransactionsTimeLimit = 10 * time.Second
	maxSimulateTransactions       = 64
	maxSimulateCarriedBytes       = 64 << 20
	maxSimulateResponseBytes      = 64 << 20
)

// SimulateTransactions simulates an ordered sequence of up to 64 transactions
// against a shared starting state, carrying each transaction's account writes
// into the next without persisting changes.
//
//	params: [ [<transaction>, ...], <config> ]
//
// The config accepts simulateTransaction options (including slot,
// accountOverrides, and frozenClock). Execution stops at the first failing
// transaction unless continueOnError is true, in which case failed transactions
// retain only fee deductions and failedIndex records the first failure.
func (rpcServer *RpcServer) SimulateTransactions(ctx context.Context, p jsonrpc.RawParams) (SimulateTransactionsResp, error) {
	metrics.GlobalSimulate.TotalCalls.Inc()
	params, err := decodeBoundedParams(p, 0, 2)
	if err != nil {
		return SimulateTransactionsResp{}, &InvalidParamsError{Message: fmt.Sprintf("decoding params: %s", boundedErrorText(err.Error(), 128))}
	}
	if len(params) < 1 || len(params) > 2 {
		return SimulateTransactionsResp{}, &InvalidParamsError{Message: "simulateTransactions requires a non-empty array of transaction strings as first parameter"}
	}
	encoded, over, err := decodeBoundedStringArray(params[0], maxSimulateTransactions)
	if over {
		return SimulateTransactionsResp{}, &InvalidParamsError{Message: fmt.Sprintf("simulateTransactions accepts at most %d transactions", maxSimulateTransactions)}
	}
	if err != nil || len(encoded) == 0 {
		return SimulateTransactionsResp{}, &InvalidParamsError{Message: "simulateTransactions requires a non-empty array of transaction strings as first parameter"}
	}
	conf, err := parseSimulateConfig(params)
	if err != nil {
		return SimulateTransactionsResp{}, err
	}
	if err := checkSimulateConfig(conf); err != nil {
		return SimulateTransactionsResp{}, err
	}
	// Every transaction is decoded before any runs: a malformed one late in
	// the list is a bad request, not a partial result.
	txs := make([]*solana.Transaction, len(encoded))
	for i, txStr := range encoded {
		tx, err := decodeSimulationTransaction(txStr, conf)
		if err != nil {
			if invalid, ok := err.(*InvalidParamsError); ok {
				return SimulateTransactionsResp{}, &InvalidParamsError{Message: fmt.Sprintf("transaction %d: %s", i, invalid.Message)}
			}
			return SimulateTransactionsResp{}, err
		}
		txs[i] = tx
	}
	if err := acquireTransportQueryResponse(ctx); err != nil {
		return SimulateTransactionsResp{}, err
	}
	release, err := rpcServer.acquireSimulation(ctx)
	if err != nil {
		return SimulateTransactionsResp{}, err
	}
	defer release()

	// A rewind between transactions also invalidates the carried state.
	var result SimulateTransactionsResp
	err = rpcServer.outsideRecoveryGate(func() error {
		var err error
		result, err = rpcServer.simulateSequence(ctx, txs, conf)
		return err
	})
	if err != nil {
		return SimulateTransactionsResp{}, err
	}
	return result, nil
}

func (rpcServer *RpcServer) simulateSequence(ctx context.Context, txs []*solana.Transaction, conf simulateTransactionConfig) (SimulateTransactionsResp, error) {
	if conf.past != nil {
		// Every transaction runs on the same past slot: its bank is rebuilt
		// from account history once, not once per transaction.
		conf.past.keepBank = true
	}
	deadline := time.Now().Add(simulateTransactionsTimeLimit)
	carried := make(map[solana.PublicKey]accountOverride)
	var carriedBytes int
	var responseBytes int
	out := SimulateTransactionsResp{Value: SimulateTransactionsRespValue{Results: make([]SimulateTransactionRespValue, 0, len(txs))}}
	for i, tx := range txs {
		if err := ctx.Err(); err != nil {
			return SimulateTransactionsResp{}, err
		}
		if i > 0 && time.Now().After(deadline) {
			reason := fmt.Sprintf("time limit of %s reached before transaction %d", simulateTransactionsTimeLimit, i)
			out.Value.Stopped = &reason
			break
		}
		stepConf := conf
		remainingResp := maxSimulateResponseBytes - responseBytes
		if remainingResp <= 0 {
			return SimulateTransactionsResp{}, &InvalidParamsError{Message: fmt.Sprintf("simulateTransactions response exceeded %d byte limit", maxSimulateResponseBytes)}
		}
		var stepAccountBytes int
		stepConf.maxResponseBytes = remainingResp
		stepConf.renderedAccountBytes = &stepAccountBytes
		one, left, err := rpcServer.simulateDecoded(ctx, tx, stepConf, carried)
		if err != nil {
			if invalid, ok := err.(*InvalidParamsError); ok {
				return SimulateTransactionsResp{}, &InvalidParamsError{Message: fmt.Sprintf("transaction %d: %s", i, invalid.Message)}
			}
			return SimulateTransactionsResp{}, err
		}
		responseBytes += stepAccountBytes
		if one.Value.Logs != nil {
			for _, line := range *one.Value.Logs {
				responseBytes += len(line) + 16
			}
		}
		if one.Value.PreTokenBalances != nil {
			responseBytes += len(*one.Value.PreTokenBalances) * 160
		}
		if one.Value.PostTokenBalances != nil {
			responseBytes += len(*one.Value.PostTokenBalances) * 160
		}
		if one.Value.InnerInstructions != nil {
			if raw, err := json.Marshal(one.Value.InnerInstructions); err == nil {
				responseBytes += len(raw)
			}
		}
		if one.Value.ReturnData != nil {
			responseBytes += len(one.Value.ReturnData.ProgramId) + len(one.Value.ReturnData.Data[0]) + 64
		}
		if responseBytes > maxSimulateResponseBytes {
			return SimulateTransactionsResp{}, &InvalidParamsError{Message: fmt.Sprintf("simulateTransactions response exceeded %d byte limit", maxSimulateResponseBytes)}
		}
		out.Context = one.Context
		out.Value.Results = append(out.Value.Results, one.Value)
		if one.Value.Err != nil {
			if out.Value.FailedIndex == nil {
				failed := i
				out.Value.FailedIndex = &failed
			}
			if !conf.continueOnError {
				break
			}
		}
		for _, acct := range left {
			key := solana.PublicKey(acct.Key)
			if sealevel.IsBankSysvarAccount(key) {
				continue
			}
			if prev, exists := carried[key]; exists {
				carriedBytes -= len(prev.data)
			}
			carriedBytes += len(acct.Data)
			if carriedBytes > maxSimulateCarriedBytes {
				return SimulateTransactionsResp{}, &InvalidParamsError{Message: fmt.Sprintf("simulateTransactions carried account state exceeded %d byte limit", maxSimulateCarriedBytes)}
			}
			lamports, owner, executable := acct.Lamports, solana.PublicKey(acct.Owner), acct.Executable
			carried[key] = accountOverride{lamports: &lamports, data: acct.Data, hasData: true, owner: &owner, executable: &executable, whole: true}
		}
	}
	return out, nil
}
