package rpcserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/bankview"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/blockhistory"
	"github.com/Overclock-Validator/mithril/pkg/epochrewards"
	"github.com/Overclock-Validator/mithril/pkg/gossip"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/replay"
	"github.com/Overclock-Validator/mithril/pkg/rpcindex"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/transactionhistory"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/filecoin-project/go-jsonrpc"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
)

// rpcHandler exposes only public RPC methods to go-jsonrpc's reflection-based
// registration. Internal setters and lifecycle hooks remain Go-only.
type rpcHandler struct {
	rpcMethods
}

type rpcMethods interface {
	GetAccountInfo(context.Context, jsonrpc.RawParams) (GetAccountInfoResp, error)
	GetMultipleAccounts(context.Context, jsonrpc.RawParams) (GetMultipleAccountsResp, error)
	GetProgramAccounts(context.Context, jsonrpc.RawParams) (any, error)
	GetBalance(context.Context, jsonrpc.RawParams) (GetBalanceResp, error)
	GetLargestAccounts(context.Context, jsonrpc.RawParams) (GetLargestAccountsResp, error)
	GetSupply(context.Context, jsonrpc.RawParams) (GetSupplyResp, error)
	GetBankHash(context.Context, jsonrpc.RawParams) (string, error)
	getBlock(context.Context, jsonrpc.RawParams, *blockWriter) (GetBlockResp, error)
	GetBlocks(context.Context, jsonrpc.RawParams) ([]uint64, error)
	GetBlockHeight(context.Context, jsonrpc.RawParams) (uint64, error)
	GetBlockProduction(context.Context, jsonrpc.RawParams) (GetBlockProductionResp, error)
	GetEpochInfo(context.Context, jsonrpc.RawParams) (GetEpochInfoResp, error)
	GetFirstAvailableBlock(context.Context, jsonrpc.RawParams) (uint64, error)
	GetFeeForMessage(context.Context, jsonrpc.RawParams) (GetFeeForMessageResp, error)
	GetGenesisHash(context.Context, jsonrpc.RawParams) (string, error)
	GetAgGenesisCert(context.Context, jsonrpc.RawParams) (*AgGenesisCert, error)
	GetClusterNodes(context.Context, jsonrpc.RawParams) ([]ClusterNode, error)
	GetInflationReward(context.Context, jsonrpc.RawParams) ([]*InflationRewardResp, error)
	GetHealth(context.Context, jsonrpc.RawParams) (string, error)
	GetHistoryCoverage(context.Context, jsonrpc.RawParams) (HistoryCoverageResp, error)
	GetBlockDependencies(context.Context, jsonrpc.RawParams) (*BlockDependenciesResp, error)
	ReplayBlockTransaction(context.Context, jsonrpc.RawParams) (*ReplayBlockTransactionResp, error)
	GetIdentity(context.Context, jsonrpc.RawParams) (GetIdentityResp, error)
	GetLatestBlockhash(context.Context, jsonrpc.RawParams) (GetLatestBlockhashResp, error)
	GetLeaderSchedule(context.Context, jsonrpc.RawParams) (map[string][]uint64, error)
	GetMinimumBalanceForRentExemption(context.Context, jsonrpc.RawParams) (uint64, error)
	GetRecentPrioritizationFees(context.Context, jsonrpc.RawParams) ([]RecentPrioritizationFee, error)
	GetSignatureStatuses(context.Context, jsonrpc.RawParams) (GetSignatureStatusesResp, error)
	GetSignaturesForAddress(context.Context, jsonrpc.RawParams) ([]SignatureForAddress, error)
	GetSlot(context.Context, jsonrpc.RawParams) (uint64, error)
	GetSlotStatus(context.Context, jsonrpc.RawParams) (GetSlotStatusResp, error)
	GetTokenAccountBalance(context.Context, jsonrpc.RawParams) (GetTokenAmountResp, error)
	GetTokenAccountsByOwner(context.Context, jsonrpc.RawParams) (GetTokenAccountsByOwnerResp, error)
	GetTokenAccountsByDelegate(context.Context, jsonrpc.RawParams) (KeyedAccountsResp, error)
	GetTokenLargestAccounts(context.Context, jsonrpc.RawParams) (GetTokenLargestAccountsResp, error)
	GetTokenSupply(context.Context, jsonrpc.RawParams) (GetTokenAmountResp, error)
	GetTransaction(context.Context, jsonrpc.RawParams) (*GetTransactionResp, error)
	GetVatActiveSetRankMap(context.Context, jsonrpc.RawParams) (GetVatActiveSetRankMapResp, error)
	GetVoteAccounts(context.Context, jsonrpc.RawParams) (GetVoteAccountsResp, error)
	GetVersion(context.Context, jsonrpc.RawParams) (GetVersionResp, error)
	GetEpochSchedule(context.Context, jsonrpc.RawParams) (GetEpochScheduleResp, error)
	GetTransactionCount(context.Context, jsonrpc.RawParams) (uint64, error)
	GetSlotLeader(context.Context, jsonrpc.RawParams) (string, error)
	GetSlotLeaders(context.Context, jsonrpc.RawParams) ([]string, error)
	GetBlockTime(context.Context, jsonrpc.RawParams) (*int64, error)
	GetBlocksWithLimit(context.Context, jsonrpc.RawParams) ([]uint64, error)
	GetStakeMinimumDelegation(context.Context, jsonrpc.RawParams) (GetBalanceResp, error)
	GetInflationGovernor(context.Context, jsonrpc.RawParams) (GetInflationGovernorResp, error)
	GetInflationRate(context.Context, jsonrpc.RawParams) (GetInflationRateResp, error)
	GetBlockCommitment(context.Context, jsonrpc.RawParams) (GetBlockCommitmentResp, error)
	GetMaxShredInsertSlot(context.Context, jsonrpc.RawParams) (uint64, error)
	GetMaxRetransmitSlot(context.Context, jsonrpc.RawParams) (uint64, error)
	GetHighestSnapshotSlot(context.Context, jsonrpc.RawParams) (*GetHighestSnapshotSlotResp, error)
	GetRecentPerformanceSamples(context.Context, jsonrpc.RawParams) ([]PerfSample, error)
	MinimumLedgerSlot(context.Context, jsonrpc.RawParams) (uint64, error)
	SendTransaction(context.Context, jsonrpc.RawParams) (string, error)
	SimulateTransaction(context.Context, jsonrpc.RawParams) (SimulateTransactionResp, error)
	SimulateTransactions(context.Context, jsonrpc.RawParams) (SimulateTransactionsResp, error)
	IsBlockhashValid(context.Context, jsonrpc.RawParams) (IsBlockhashValidResp, error)
}

type RpcServer struct {
	historyRecoveryMu      sync.RWMutex
	historyRecoveryPending bool
	historyRecoveries      uint64 // recoveries begun

	// bankViews holds the completed banks replay publishes for reads.
	bankViews bankview.Publisher
	// history serves address history and transaction records; nil when off.
	history *rpcindex.Indexer
	// enumerator finds watched wallets' pre-existing token accounts.
	enumerator *rpcindex.Enumerator
	stopWallet func(context.Context) (bool, error)
	// priorityFees records recent blocks' prioritization fees.
	priorityFees prioritizationFees
	// inflation is replay's inflation configuration; perfSamples the
	// per-minute finalized-bank samples.
	inflation   atomic.Pointer[inflationState]
	perfSamples perfSampler

	isReady              bool
	rpcService           *jsonrpc.RPCServer
	serv                 *httptest.Server
	listener             net.Listener
	acctsDb              *accountsdb.AccountsDb
	epochSchedule        *sealevel.SysvarEpochSchedule
	slotCtx              *sealevel.SlotCtx
	slotCtxMu            sync.RWMutex
	healthSlot           func() (uint64, bool)
	healthReady          bool
	executionGeneration  uint64
	executionInvalidated bool
	simulationOnce       sync.Once
	simulationCalls      chan struct{}
	genesisHash          string
	epochRewards         *epochrewards.Store
	blockHistory         *blockhistory.Store
	rootedBank           atomic.Pointer[rootedBankState]
	slotHistory          atomic.Pointer[publishedSlotHistory]
	clusterContacts      atomic.Pointer[gossip.PublicContacts]
	vatRanks             vatRankCache
	identity             string
	identitySource       func() string
	snapshotSource       func() *GetHighestSnapshotSlotResp

	stakeCacheOnce      sync.Once
	warmVoteAccounts    bool
	stakeCache          rootedStakeCache
	voteRecordsOnce     sync.Once
	voteRecords         rootedVoteRecordCache
	transactionHistory  *transactionhistory.Store
	transactionReplayer TransactionReplayer
	// multipleAccountsMiB is the operator's getMultipleAccounts data limit
	// (see SetMultipleAccountsDataLimit).
	multipleAccountsMiB int
	// maxRequestMiB and maxBatchCalls are the operator's request limits
	// (see SetRequestLimits).
	maxRequestMiB, maxBatchCalls int
	historyRecorderStatus        func() (bool, string)
	historyWatched               atomic.Int64
	blockJSON                    blockJSONCache
	transactionHistoryReads      chan struct{}
	transactionHistoryResponses  chan struct{}
	// historyResponseWait is how long a history answer queues for a response
	// permit; zero refuses at once.
	historyResponseWait time.Duration
	queryResponses      chan struct{}
	resultCache         *txstatus.ResultCache
	lifecycleMu         sync.Mutex
	lifecycle           *rpcServerLifecycle
	lifecycleStopped    bool
	wsClients           int

	leaderTPUCacheMu         sync.RWMutex
	leaderTPUByIdentity      map[solana.PublicKey]tpuEndpoint
	leaderTPUCacheUpdatedAt  time.Time
	leaderTPURefreshMu       sync.Mutex
	leaderTPUFailedAt        time.Time
	clusterNodesRefreshEvery time.Duration

	clusterRPCEndpoints []string
	clusterNodesFetcher clusterNodesFetcher
	// transactionSender is injectable for tests; production supports QUIC with UDP fallback.
	transactionSender                 transactionSender
	sendTransactionLeaderForwardCount uint64
}

// rootedBankState identifies the durable AccountsDB view served by state RPCs.
// Publishing it only after a successful fold keeps response context and account
// values on the same finalized bank.
type rootedBankState struct {
	Slot             uint64
	BlockHeight      uint64
	TransactionCount uint64
	initialRoot      *rootedBankState
	executionBank    *replay.ChainTipSnapshot
	executionVersion uint64
	executionReady   bool
}

const maxQuietMethodProbeBody = 64 << 10

var supportedRPCMethods = map[string]struct{}{
	"getEpochSchedule":                  {},
	"getTransactionCount":               {},
	"getSlotLeader":                     {},
	"getSlotLeaders":                    {},
	"getBlockTime":                      {},
	"getBlocksWithLimit":                {},
	"getStakeMinimumDelegation":         {},
	"getInflationGovernor":              {},
	"getInflationRate":                  {},
	"getBlockCommitment":                {},
	"getBlockDependencies":              {},
	"replayBlockTransaction":            {},
	"getMaxShredInsertSlot":             {},
	"getMaxRetransmitSlot":              {},
	"getHighestSnapshotSlot":            {},
	"getRecentPerformanceSamples":       {},
	"getAccountInfo":                    {},
	"getBalance":                        {},
	"getLargestAccounts":                {},
	"getSupply":                         {},
	"getBankHash":                       {},
	"getBlock":                          {},
	"getBlockHeight":                    {},
	"getBlockProduction":                {},
	"getBlocks":                         {},
	"getEpochInfo":                      {},
	"getFeeForMessage":                  {},
	"getFirstAvailableBlock":            {},
	"getAgGenesisCert":                  {},
	"getClusterNodes":                   {},
	"getGenesisHash":                    {},
	"getHealth":                         {},
	"getHistoryCoverage":                {},
	"getIdentity":                       {},
	"getInflationReward":                {},
	"getLatestBlockhash":                {},
	"getLeaderSchedule":                 {},
	"getMinimumBalanceForRentExemption": {},
	"getMultipleAccounts":               {},
	"getProgramAccounts":                {},
	"getRecentPrioritizationFees":       {},
	"getSignatureStatuses":              {},
	"getSignaturesForAddress":           {},
	"getSlot":                           {},
	"getSlotStatus":                     {},
	"getTokenAccountBalance":            {},
	"getTokenAccountsByOwner":           {},
	"getTokenAccountsByDelegate":        {},
	"getTokenLargestAccounts":           {},
	"getTokenSupply":                    {},
	"getTransaction":                    {},
	"getVatActiveSetRankMap":            {},
	"getVersion":                        {},
	"getVoteAccounts":                   {},
	"isBlockhashValid":                  {},
	"minimumLedgerSlot":                 {},
	"sendTransaction":                   {},
	"simulateTransaction":               {},
	"simulateTransactions":              {},
}

func (rpcServer *RpcServer) EnableBlockHistory(dir string, retentionSlots, rootedSlot uint64) error {
	store, err := blockhistory.Open(dir, retentionSlots)
	if err != nil {
		return err
	}
	if err := store.SetRooted(rootedSlot); err != nil {
		return err
	}
	rpcServer.blockHistory = store
	return nil
}

func (rpcServer *RpcServer) RecordBlockHistory(block *b.Block) error {
	if rpcServer == nil || rpcServer.blockHistory == nil {
		return nil
	}
	return rpcServer.blockHistory.RecordBlock(block)
}

func (rpcServer *RpcServer) RecordSkippedBlockHistory(slot uint64) error {
	if rpcServer == nil || rpcServer.blockHistory == nil {
		return nil
	}
	return rpcServer.blockHistory.RecordSkipped(slot)
}

func (rpcServer *RpcServer) PrepareBlockHistory(through uint64) error {
	if rpcServer == nil || rpcServer.blockHistory == nil {
		return nil
	}
	return rpcServer.blockHistory.Prepare(through)
}

func (rpcServer *RpcServer) SetRootedBlockHistorySlot(slot uint64) error {
	if rpcServer == nil || rpcServer.blockHistory == nil {
		return nil
	}
	return rpcServer.blockHistory.SetRooted(slot)
}

func (rpcServer *RpcServer) RewindBlockHistory(slot uint64) error {
	if rpcServer == nil || rpcServer.blockHistory == nil {
		return nil
	}
	return rpcServer.blockHistory.Rewind(slot)
}

func (rpcServer *RpcServer) DiscardUnrootedBlockHistory(from uint64) error {
	if rpcServer == nil || rpcServer.blockHistory == nil {
		return nil
	}
	return rpcServer.blockHistory.DiscardUnrootedFrom(from)
}

// EnableEpochRewards attaches durable Alpenglow reward history to the RPC server.
func (rpcServer *RpcServer) EnableEpochRewards(dir string, retentionSlots, rootedSlot uint64) error {
	store, err := epochrewards.Open(dir, retentionSlots)
	if err != nil {
		return err
	}
	if err := store.SetRooted(rootedSlot); err != nil {
		return err
	}
	rpcServer.epochRewards = store
	return nil
}

// RecordEpochRewards records rewards from a successfully replayed block.
func (rpcServer *RpcServer) RecordEpochRewards(block *b.Block) error {
	if rpcServer == nil || rpcServer.epochRewards == nil {
		return nil
	}
	return rpcServer.epochRewards.RecordBlock(block)
}

// RecordEpochRewardStatus records coverage from the successfully replayed bank.
func (rpcServer *RpcServer) RecordEpochRewardStatus(block *b.Block, bank *sealevel.BankSysvars, partitioned bool) {
	if rpcServer == nil || rpcServer.epochRewards == nil || rpcServer.epochSchedule == nil || block == nil || block.Epoch == 0 {
		return
	}
	if block.ParentSlot >= block.Slot || rpcServer.epochSchedule.GetEpoch(block.Slot) != block.Epoch {
		return
	}
	boundary := rpcServer.epochSchedule.GetEpoch(block.ParentSlot) < block.Epoch
	complete := false
	if bank != nil && bank.Slot() == block.Slot {
		if partitioned {
			rewards, ok := bank.EpochRewards()
			complete = ok && !rewards.Active
		} else {
			complete = boundary
		}
	}
	rpcServer.epochRewards.RecordCoverage(block.Epoch-1, block.Slot, boundary, complete)
	if partitioned && bank != nil && bank.Slot() == block.Slot && block.BlockHeight != 0 {
		if rewards, ok := bank.EpochRewards(); ok && rewards.Active {
			rpcServer.epochRewards.RecordDistribution(block.Epoch-1, block.Slot, epochrewards.Distribution{
				BlockHeight: block.BlockHeight, StartingBlockHeight: rewards.DistributionStartingBlockHeight,
				NumPartitions: rewards.NumPartitions, ParentBlockhash: rewards.ParentBlockhash,
			})
		}
	}
}

// PrepareEpochRewards stages rewards with the matching durable fold.
func (rpcServer *RpcServer) PrepareEpochRewards(through uint64) error {
	if rpcServer == nil || rpcServer.epochRewards == nil {
		return nil
	}
	rpcServer.historyRecoveryMu.Lock()
	defer rpcServer.historyRecoveryMu.Unlock()
	return rpcServer.epochRewards.Prepare(through)
}

// PublishEpochRewards exposes a prefix that replay has verified as canonical.
// It is independent of the durable account checkpoint and is not an RPC method.
func (rpcServer *RpcServer) PublishEpochRewards(slot uint64) {
	if rpcServer == nil || rpcServer.epochRewards == nil {
		return
	}
	rpcServer.historyRecoveryMu.Lock()
	defer rpcServer.historyRecoveryMu.Unlock()
	if !rpcServer.historyRecoveryPending {
		rpcServer.epochRewards.Publish(slot)
	}
}

// ResetEpochRewardView withdraws process-local publication during replay recovery.
func (rpcServer *RpcServer) ResetEpochRewardView() {
	if rpcServer == nil || rpcServer.epochRewards == nil {
		return
	}
	rpcServer.historyRecoveryMu.Lock()
	defer rpcServer.historyRecoveryMu.Unlock()
	rpcServer.epochRewards.ResetPublished()
}

// SetRootedEpochRewardsSlot sets the durable reward watermark.
func (rpcServer *RpcServer) SetRootedEpochRewardsSlot(slot uint64) error {
	if rpcServer == nil || rpcServer.epochRewards == nil {
		return nil
	}
	rpcServer.historyRecoveryMu.Lock()
	defer rpcServer.historyRecoveryMu.Unlock()
	return rpcServer.epochRewards.SetRooted(slot)
}

// RewindEpochRewards drops speculative rewards from a discarded fork suffix.
func (rpcServer *RpcServer) RewindEpochRewards(fromSlot uint64) error {
	if rpcServer == nil || rpcServer.epochRewards == nil {
		return nil
	}
	rpcServer.historyRecoveryMu.Lock()
	defer rpcServer.historyRecoveryMu.Unlock()
	return rpcServer.epochRewards.Rewind(fromSlot)
}

// SetHistoryRecoveryPending blocks history reads during a durable account rewind.
// Failed recovery leaves the gate closed without deleting retained records.
func (rpcServer *RpcServer) SetHistoryRecoveryPending(pending bool) {
	if rpcServer == nil {
		return
	}
	rpcServer.historyRecoveryMu.Lock()
	defer rpcServer.historyRecoveryMu.Unlock()
	rpcServer.historyRecoveryPending = pending
	if pending {
		rpcServer.historyRecoveries++
	}
	if pending && rpcServer.epochRewards != nil {
		rpcServer.epochRewards.ResetPublished()
	}
}

func (rpcServer *RpcServer) SetRootedBankState(slot, blockHeight, transactionCount uint64) {
	rpcServer.rootedBank.Store(&rootedBankState{
		Slot:             slot,
		BlockHeight:      blockHeight,
		TransactionCount: transactionCount,
	})
	rpcServer.publishFallbackViews()
}

// SetRootedExecutionBank completes the matching durable publication. An old or
// incomplete bank must never replace a newer root's execution parameters.
func (rpcServer *RpcServer) SetRootedExecutionBank(bank *replay.ChainTipSnapshot) {
	if rpcServer == nil || bank == nil {
		return
	}
	for {
		root := rpcServer.rootedBank.Load()
		if root == nil || root.Slot != bank.Slot || root.BlockHeight != bank.BlockHeight {
			return
		}
		next := *root
		// Link only the first execution attachment to the exact publication
		// it completes. A replacement, even at the same slot, starts afresh.
		next.initialRoot = nil
		if root.executionBank == nil {
			next.initialRoot = root
		}
		next.executionBank = bank
		if rpcServer.acctsDb != nil {
			next.executionVersion, next.executionReady = rpcServer.acctsDb.CommittedAccountVersion()
			next.executionReady = next.executionReady && !rpcServer.rootedPublicationPending(bank.Slot)
		}
		if rpcServer.rootedBank.CompareAndSwap(root, &next) {
			rpcServer.slotCtxMu.Lock()
			rpcServer.executionGeneration++
			rpcServer.executionInvalidated = false
			rpcServer.slotCtxMu.Unlock()
			rpcServer.publishFallbackViews()
			return
		}
	}
}

func (rpcServer *RpcServer) getRootedBankState() (rootedBankState, bool) {
	rooted := rpcServer.rootedBank.Load()
	if rooted == nil {
		return rootedBankState{}, false
	}
	return *rooted, true
}

func (rpcServer *RpcServer) readRootedAccount(ctx context.Context, pubkey solana.PublicKey) (rootedBankState, *accounts.Account, error) {
	rooted, accountSet, err := rpcServer.readRootedAccounts(ctx, []solana.PublicKey{pubkey})
	if err != nil {
		return rooted, nil, err
	}
	// Batch reads use zero-lamport placeholders for absent/deleted accounts.
	// Translate that loader representation into absence at the RPC boundary.
	if len(accountSet) != 1 || accountSet[0] == nil || accountSet[0].Lamports == 0 {
		return rooted, nil, accountsdb.ErrNoAccount
	}
	return rooted, accountSet[0], nil
}

func (rpcServer *RpcServer) readRootedAccounts(ctx context.Context, pubkeys []solana.PublicKey) (rootedBankState, []*accounts.Account, error) {
	return rpcServer.readRootedAccountsWithBudget(ctx, pubkeys, nil)
}

func (rpcServer *RpcServer) readRootedAccountsWithBudget(ctx context.Context, pubkeys []solana.PublicKey, remaining *uint64) (rootedBankState, []*accounts.Account, error) {
	for {
		bank := rpcServer.rootedBank.Load()
		if bank == nil {
			return rootedBankState{}, nil, fmt.Errorf("node has no rooted bank available")
		}
		rooted := *bank
		if rpcServer.acctsDb == nil {
			return rootedBankState{}, nil, fmt.Errorf("node has no accounts database available")
		}
		version, stable := rpcServer.acctsDb.CommittedAccountVersion()
		if !stable || rpcServer.rootedPublicationPending(rooted.Slot) {
			if err := waitForRootedPublication(ctx); err != nil {
				return rooted, nil, err
			}
			continue
		}
		var accountSet []*accounts.Account
		var stats accountsdb.BatchReadStats
		var err error
		if remaining == nil {
			accountSet, stats, err = rpcServer.acctsDb.GetAccountsBatchSharedWithStats(ctx, rooted.Slot, pubkeys)
		} else {
			accountSet, stats, err = rpcServer.acctsDb.GetAccountsBatchSharedWithDataLimit(ctx, rooted.Slot, pubkeys, *remaining)
			*remaining -= stats.DataBytesCharged
			if errors.Is(err, accountsdb.ErrAccountDataLimit) {
				return rooted, nil, err
			}
		}
		latest, stable := rpcServer.acctsDb.CommittedAccountVersion()
		if !stable || latest != version || rpcServer.rootedBank.Load() != bank || stats.PendingFoldHits > 0 ||
			rpcServer.rootedPublicationPending(rooted.Slot) {
			if err := waitForRootedPublication(ctx); err != nil {
				return rooted, nil, err
			}
			continue
		}
		return rooted, accountSet, err
	}
}

func (rpcServer *RpcServer) rootedPublicationPending(rootedSlot uint64) bool {
	durableThrough := rpcServer.acctsDb.DurableThrough()
	// Zero means the snapshot baseline is active and no fold has committed yet.
	return durableThrough != 0 && durableThrough != rootedSlot
}

func waitForRootedPublication(ctx context.Context) error {
	timer := time.NewTimer(time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func NewRpcServer(acctsDb *accountsdb.AccountsDb, port uint16, epochSchedule *sealevel.SysvarEpochSchedule, genesisHash solana.Hash) *RpcServer {
	rpcServer, err := NewRpcServerWithBindAddress(acctsDb, "0.0.0.0", port, epochSchedule, genesisHash)
	if err != nil {
		panic(err)
	}
	return rpcServer
}

// NewRpcServerWithBindAddress binds the shared HTTP and WebSocket listener to
// an explicit IP. Reject empty addresses and hostnames rather than resolving a
// private-listener configuration to an unintended interface.
func NewRpcServerWithBindAddress(acctsDb *accountsdb.AccountsDb, bindAddress string, port uint16, epochSchedule *sealevel.SysvarEpochSchedule, genesisHash solana.Hash) (*RpcServer, error) {
	ip := net.ParseIP(bindAddress)
	if ip == nil {
		return nil, fmt.Errorf("RPC bind address must be a literal IP address: %q", bindAddress)
	}
	if epochSchedule == nil {
		if acctsDb == nil {
			return nil, errors.New("RPC requires an epoch schedule or account database")
		}
		acct, err := acctsDb.GetAccount(0, sealevel.SysvarEpochScheduleAddr)
		if err != nil {
			return nil, fmt.Errorf("read RPC epoch schedule: %w", err)
		}
		if acct == nil {
			return nil, errors.New("RPC epoch schedule is missing")
		}
		epochSchedule = new(sealevel.SysvarEpochSchedule)
		if err := epochSchedule.UnmarshalWithDecoder(bin.NewBinDecoder(acct.Data)); err != nil {
			return nil, fmt.Errorf("decode RPC epoch schedule: %w", err)
		}
		if epochSchedule.SlotsPerEpoch == 0 {
			return nil, errors.New("RPC epoch schedule has zero slots per epoch")
		}
	}
	addrStr := net.JoinHostPort(ip.String(), fmt.Sprint(port))
	listener, err := net.Listen("tcp", addrStr)
	if err != nil {
		return nil, fmt.Errorf("listen for RPC on %s: %w", addrStr, err)
	}
	rpcServer := &RpcServer{genesisHash: genesisHash.String(), listener: listener, queryResponses: make(chan struct{}, 2)}

	rpcServer.SetRequestLimits(0, 0)
	rpcServer.acctsDb = acctsDb
	rpcServer.epochSchedule = epochSchedule
	rpcServer.leaderTPUByIdentity = make(map[solana.PublicKey]tpuEndpoint)
	rpcServer.clusterNodesRefreshEvery = sendTransactionClusterNodesRefreshEvery
	rpcServer.clusterRPCEndpoints = configuredSendTransactionRPCEndpoints()
	rpcServer.transactionSender = defaultTransactionSender
	rpcServer.sendTransactionLeaderForwardCount = sendTransactionLeaderForwardCount

	return rpcServer, nil
}

func (rpcServer *RpcServer) configureRPCService(maxBytes int64) {
	rpcErrors := rpcErrorRegistry()
	rpcServer.rpcService = jsonrpc.NewServer(
		jsonrpc.WithMaxRequestSize(maxBytes),
		jsonrpc.WithServerMethodNameFormatter(
			func(namespace, method string) string {
				return strings.ToLower(string(method[0])) + method[1:]
			}),
		jsonrpc.WithServerErrors(rpcErrors),
	)

	rpcServer.rpcService.Register("MithrilRpc", rpcHandler{rpcServer})
}

func (rpcServer *RpcServer) SetSlotCtx(slotCtx *sealevel.SlotCtx) {
	rpcServer.slotCtxMu.Lock()
	rpcServer.slotCtx = slotCtx
	rpcServer.healthReady = slotCtx != nil
	rpcServer.executionGeneration++
	rpcServer.executionInvalidated = slotCtx == nil
	rpcServer.slotCtxMu.Unlock()
	rpcServer.publishFallbackViews()
}

func (rpcServer *RpcServer) SetIdentity(identity string) {
	rpcServer.slotCtxMu.Lock()
	rpcServer.identity = identity
	rpcServer.slotCtxMu.Unlock()
}

func (rpcServer *RpcServer) getSlotCtx() *sealevel.SlotCtx {
	rpcServer.slotCtxMu.RLock()
	defer rpcServer.slotCtxMu.RUnlock()
	return rpcServer.slotCtx
}

// Staging can delay history I/O before the account version changes. Allow
// one extra queue interval from staging through forward root publication.
// This is only an admission hint; readers still validate their own views.
func (rpcServer *RpcServer) queryAdmissionWait() time.Duration {
	db, root := rpcServer.acctsDb, rpcServer.rootedBank.Load()
	if db != nil && root != nil {
		version, stable := db.CommittedAccountVersion()
		if (version&1 != 0 && db.CanServePinnedAccountVersion(version-1, root.Slot)) ||
			(stable && (db.FoldInProgress() || db.DurableThrough() > root.Slot)) {
			return 2 * queryResponseWait
		}
	}
	return queryResponseWait
}

func (rpcServer *RpcServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	limitBodyTime(w, r)
	// go-jsonrpc uses this header to select its WebSocket transport. Route
	// upgrades before HTTP body inspection: a normal handshake has no body.
	if strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade") {
		if rpcServer.requiresHTTPOnly() {
			http.Error(w, "optional RPC profile requires HTTP without upgrades", http.StatusBadRequest)
			return
		}
		if strings.HasPrefix(r.URL.Path, pinnedPathPrefix) || r.Method != http.MethodGet || !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			http.Error(w, "invalid WebSocket upgrade", http.StatusBadRequest)
			return
		}
		// Older clients send an HTTP body with the handshake. Drain it
		// within the configured bound before handing the socket to Gorilla.
		if r.Body != nil && r.Body != http.NoBody {
			body := r.Body
			if limit, _ := rpcServer.requestLimits(); limit > 0 {
				body = http.MaxBytesReader(w, body, limit)
			}
			if _, err := io.Copy(io.Discard, body); err != nil {
				var over *http.MaxBytesError
				if errors.As(err, &over) {
					http.Error(w, "upgrade body too large", http.StatusRequestEntityTooLarge)
				} else {
					http.Error(w, "invalid upgrade body", http.StatusBadRequest)
				}
				return
			}
		}
		rpcServer.serveWebSocket(w, r)
		return
	}
	lazyDeadline := &deadlineResponseWriter{ResponseWriter: w}
	defer lazyDeadline.finish()
	r, ok := pinRequest(lazyDeadline, r)
	if !ok || quietNonRPCProbe(lazyDeadline, r) {
		return
	}
	body, refused := rpcServer.limitRequest(lazyDeadline, r)
	if refused {
		return
	}
	w = prepareRPC(lazyDeadline, r, body)
	if w == nil {
		return
	}
	if bw, ok := w.(*blockWriter); ok {
		r = r.WithContext(context.WithValue(r.Context(), blockWriterKey{}, bw))
	}
	// Mixed batches share a deadline across both response owners.
	deadline := time.Now().Add(historyResponseTimeout)
	wait := rpcServer.queryAdmissionWait()
	queryResponse := newResponseOwner(r.Context(), w, rpcServer.queryResponses, deadline)
	if queryResponse != nil {
		// Two at a time, since one answer can be tens of MiB, but a call
		// that finds both taken waits briefly instead of failing at once.
		queryResponse.wait = wait
		r = r.WithContext(context.WithValue(r.Context(), queryResponseKey{}, queryResponse))
	}
	var historyResponse *historyResponseOwner
	if rpcServer.transactionHistoryResponses != nil {
		historyResponse = newResponseOwner(r.Context(), w, rpcServer.transactionHistoryResponses, deadline)
		historyResponse.wait = rpcServer.historyResponseWait
		if rpcServer.transactionHistory != nil {
			historyResponse.wait = wait
		}
		r = r.WithContext(context.WithValue(r.Context(), historyResponseKey{}, historyResponse))
	}
	lazyDeadline.owners = [2]*historyResponseOwner{queryResponse, historyResponse}
	defer func() {
		if lazyDeadline.ownerAcquired() {
			lazyDeadline.set = false
		}
		if err := finalizeResponseOwners(queryResponse, historyResponse); err != nil {
			mlog.Log.Debugf("RPC response write failed: %v", err)
		}
	}()
	rpcServer.rpcService.ServeHTTP(w, r)
}

// deadlineResponseWriter installs a bounded write deadline on first HTTP write
// when no response owner already manages one, preventing slow TCP readers from
// pinning response buffers indefinitely across any RPC method.
type deadlineResponseWriter struct {
	http.ResponseWriter
	owners  [2]*historyResponseOwner
	started bool
	set     bool
}

func (w *deadlineResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *deadlineResponseWriter) ownerAcquired() bool {
	for _, owner := range w.owners {
		if owner != nil && owner.acquired {
			return true
		}
	}
	return false
}

func (w *deadlineResponseWriter) arm() {
	if w.started {
		return
	}
	w.started = true
	if w.ownerAcquired() {
		return
	}
	if err := http.NewResponseController(w.ResponseWriter).SetWriteDeadline(time.Now().Add(historyResponseTimeout)); err == nil {
		w.set = true
	}
}

func (w *deadlineResponseWriter) WriteHeader(code int) {
	w.arm()
	w.ResponseWriter.WriteHeader(code)
}

func (w *deadlineResponseWriter) Write(p []byte) (int, error) {
	w.arm()
	return w.ResponseWriter.Write(p)
}

func (w *deadlineResponseWriter) finish() {
	if !w.set || w.ownerAcquired() {
		return
	}
	ctrl := http.NewResponseController(w.ResponseWriter)
	_ = ctrl.Flush()
	_ = ctrl.SetWriteDeadline(time.Time{})
}

// rpcProbeID tracks every occurrence of "id" (including case variants) during
// JSON-RPC envelope probing so duplicate keys cannot hide an oversized or
// compound ID from validRPCID before go-jsonrpc decodes request.ID into any.
type rpcProbeID struct {
	raw     json.RawMessage
	seen    int
	invalid bool
}

func (id *rpcProbeID) UnmarshalJSON(data []byte) error {
	id.seen++
	if id.seen > 1 || !validRPCID(data) {
		id.invalid = true
		id.raw = nil
		return nil
	}
	id.raw = append(id.raw[:0], data...)
	return nil
}

type rpcMethodProbe struct {
	ID     rpcProbeID      `json:"id"`
	Method string          `json:"method"`
	Meta   json.RawMessage `json:"meta"`
}

type rpcProbeErrorResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Error   rpcProbeError   `json:"error"`
}

type rpcProbeError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func quietNonRPCProbe(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodPost {
		return false
	}
	http.NotFound(w, r)
	return true
}

func prepareRPC(w http.ResponseWriter, r *http.Request, body []byte) http.ResponseWriter {
	body = bytes.Trim(body, " \t\r\n")
	if len(body) == 0 {
		writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, "Invalid request")
		return nil
	}
	var calls []rpcMethodProbe
	batch := body[0] == '['
	var err error
	if batch {
		err = json.Unmarshal(body, &calls)
	} else {
		calls = make([]rpcMethodProbe, 1)
		err = json.Unmarshal(body, &calls[0])
	}
	if err != nil {
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) {
			writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, "Invalid request")
		} else {
			writeRPCProbeError(w, nil, http.StatusInternalServerError, -32700, "Parse error")
		}
		return nil
	}
	if len(calls) == 0 {
		writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, "Invalid request")
		return nil
	}
	var alias, known bool
	for _, call := range calls {
		if call.ID.invalid || !validRPCID(call.ID.raw) {
			writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, "Invalid request ID")
			return nil
		}
		_, ok := supportedRPCMethods[call.Method]
		known = known || ok
		alias = alias || needsIDAlias(call.ID.raw) || !ok || len(call.Meta) > 0
	}
	if known {
		if !alias {
			if !batch && calls[0].Method == "getBlock" && len(calls[0].ID.raw) > 0 {
				return &blockWriter{ResponseWriter: w}
			}
			return w
		}
		normalized, ids, err := aliasRPCRequests(body)
		if err != nil {
			writeRPCProbeError(w, nil, http.StatusBadRequest, -32600, "Invalid request")
			return nil
		}
		r.Body = io.NopCloser(bytes.NewReader(normalized))
		r.ContentLength = int64(len(normalized))
		return &rpcIDWriter{w, ids}
	}
	var replies []rpcProbeErrorResponse
	for _, req := range calls {
		status, code := http.StatusInternalServerError, -32601
		message := fmt.Sprintf("method '%s' not found", boundedErrorText(req.Method, 64))
		if req.Method == "" {
			status, code, message = http.StatusBadRequest, -32600, "Invalid request"
		} else if len(req.ID.raw) == 0 {
			continue
		}
		if !batch {
			writeRPCProbeError(w, req.ID.raw, status, code, message)
			return nil
		}
		replies = append(replies, rpcProbeErrorResponse{"2.0", normalizedRPCProbeID(req.ID.raw), rpcProbeError{code, message}})
	}
	if len(replies) != 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(replies)
	}
	return nil
}

// The dispatcher decodes numbers through float64 and cannot distinguish a
// null ID from a notification. Only use request-local aliases when necessary.
func needsIDAlias(id json.RawMessage) bool {
	return len(id) != 0 && id[0] != '"' && (id[0] == 'n' || len(id) >= 16 || bytes.ContainsAny(id, ".eE"))
}

type blockWriterKey struct{}

// blockWriter sends the result of one unaliased HTTP getBlock without running
// the full block through the dispatcher's JSON encoders a second time.
type blockWriter struct {
	http.ResponseWriter
	body []byte
}

func (w *blockWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *blockWriter) Write(p []byte) (int, error) {
	if w.body == nil {
		return w.ResponseWriter.Write(p)
	}
	// The dispatcher still owns the request ID. Only replace a successful
	// null result, independent of key order and whitespace.
	var envelope struct {
		JSONRPC           string
		ID, Result, Error json.RawMessage
	}
	if err := json.Unmarshal(p, &envelope); err != nil || envelope.JSONRPC != "2.0" ||
		len(envelope.ID) == 0 || len(envelope.Error) != 0 || string(envelope.Result) != "null" {
		return 0, errors.New("unexpected getBlock response envelope")
	}
	const (
		prefix = `{"id":`
		middle = `,"jsonrpc":"2.0","result":`
		suffix = "}\n"
	)
	w.ResponseWriter.Header().Set("Content-Length", strconv.Itoa(len(prefix)+len(envelope.ID)+len(middle)+len(w.body)+len(suffix)))
	for _, part := range [][]byte{[]byte(prefix), envelope.ID, []byte(middle), w.body, []byte(suffix)} {
		n, err := w.ResponseWriter.Write(part)
		if err != nil {
			return 0, err
		}
		if n != len(part) {
			return 0, io.ErrShortWrite
		}
	}
	return len(p), nil
}

type rpcIDWriter struct {
	http.ResponseWriter
	ids []json.RawMessage
}

func (w *rpcIDWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// Write rewrites top-level response IDs on each encoded JSON-RPC reply from
// the pinned dispatcher without inspecting payload bytes.
func (w *rpcIDWriter) Write(p []byte) (int, error) {
	return writeRPCIDs(w.ResponseWriter, w.ids, p)
}

func writeRPCIDs(w io.Writer, ids []json.RawMessage, p []byte) (int, error) {
	if len(p) == 0 || p[0] != '{' {
		return w.Write(p)
	}
	dec := json.NewDecoder(bytes.NewReader(p))
	if _, err := dec.Token(); err != nil {
		return 0, err
	}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return 0, err
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return 0, err
		}
		if key != "id" {
			continue
		}
		if bytes.Equal(raw, []byte("null")) {
			return w.Write(p)
		}
		i, err := strconv.Atoi(string(raw))
		if err != nil || i < 0 || i >= len(ids) || len(ids[i]) == 0 {
			return 0, errors.New("invalid RPC response ID")
		}
		end := int(dec.InputOffset())
		for _, part := range [][]byte{p[:end-len(raw)], ids[i], p[end:]} {
			if _, err := w.Write(part); err != nil {
				return 0, err
			}
		}
		return len(p), nil
	}
	return 0, errors.New("missing RPC response ID")
}

type rpcEnvelopeIn struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params,omitempty"`
}

type rpcEnvelopeOut struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

func aliasRPCRequests(body []byte) ([]byte, []json.RawMessage, error) {
	batch := body[0] == '['
	calls := make([]rpcEnvelopeIn, 1)
	var err error
	if batch {
		err = json.Unmarshal(body, &calls)
	} else {
		err = json.Unmarshal(body, &calls[0])
	}
	if err != nil {
		return nil, nil, err
	}
	ids := make([]json.RawMessage, 0, len(calls))
	kept := make([]rpcEnvelopeOut, 0, len(calls))
	for _, call := range calls {
		_, knownMethod := supportedRPCMethods[call.Method]
		if !knownMethod && call.Method != "" {
			if len(call.ID) == 0 {
				continue // no reply to an unknown notification
			}
			// Bound unknown method names before forwarding to go-jsonrpc so mixed
			// batches cannot amplify multi-MiB method strings in errors or logs.
			call.Method = boundedErrorText(call.Method, 64)
		}
		var outID json.RawMessage
		if len(call.ID) > 0 {
			outID, ids = strconv.AppendInt(nil, int64(len(ids)), 10), append(ids, call.ID)
		} else if !knownMethod {
			outID, ids = strconv.AppendInt(nil, int64(len(ids)), 10), append(ids, json.RawMessage("null"))
		}
		kept = append(kept, rpcEnvelopeOut{
			JSONRPC: "2.0",
			ID:      outID,
			Method:  call.Method,
			Params:  call.Params,
		})
	}
	var normalized bytes.Buffer
	enc := json.NewEncoder(&normalized)
	enc.SetEscapeHTML(false)
	if batch {
		err = enc.Encode(kept)
	} else {
		err = enc.Encode(kept[0])
	}
	return bytes.TrimSpace(normalized.Bytes()), ids, err
}

func writeRPCProbeError(w http.ResponseWriter, id json.RawMessage, status int, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(rpcProbeErrorResponse{
		JSONRPC: "2.0",
		ID:      normalizedRPCProbeID(id),
		Error: rpcProbeError{
			Code:    code,
			Message: message,
		},
	})
}

func normalizedRPCProbeID(id json.RawMessage) json.RawMessage {
	if len(id) == 0 {
		return json.RawMessage("null")
	}
	return id
}

func (rpcServer *RpcServer) startClusterNodesRefreshLoop(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	if !rpcServer.hasLeaderSource() {
		close(done)
		return done
	}
	go func() {
		defer close(done)
		if err := rpcServer.refreshLeaderTPUCache(ctx); err != nil && ctx.Err() == nil {
			mlog.Log.Warnf("sendTransaction: initial cluster node refresh failed: %v", err)
		}
		ticker := time.NewTicker(rpcServer.clusterNodesRefreshInterval())
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := rpcServer.refreshLeaderTPUCache(ctx); err != nil && ctx.Err() == nil {
					mlog.Log.Warnf("sendTransaction: periodic cluster node refresh failed: %v", err)
				}
			}
		}
	}()
	return done
}

func (rpcServer *RpcServer) clusterNodesRefreshInterval() time.Duration {
	if rpcServer.clusterNodesRefreshEvery > 0 {
		return rpcServer.clusterNodesRefreshEvery
	}
	return sendTransactionClusterNodesRefreshEvery
}
