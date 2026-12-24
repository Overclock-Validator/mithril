package replay

import (
	"context"
	"errors"
	"fmt"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accounts"
	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/bankhash"
	b "github.com/Overclock-Validator/mithril/pkg/block"
	"github.com/Overclock-Validator/mithril/pkg/fees"
	"github.com/Overclock-Validator/mithril/pkg/global"
	"github.com/Overclock-Validator/mithril/pkg/metrics"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/rent"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/txstatus"
	"github.com/gagliardetto/solana-go"
)

// blockExecution is the resumable state of one bank's execution. ProcessBlock
// drives it in one pass (plan, load, execute every transaction, finalize).
// Streaming execution opens it before the block is complete, feeds
// transaction groups as their shreds arrive, and finalizes against the
// complete block. Both paths share the opening (bank sysvars, SlotCtx) and the
// tail (fees, rent, footer, bank hash, commit), so a bank produced either way
// runs the same end-of-block code over the same SlotCtx.
type blockExecution struct {
	acctsDb             *accountsdb.AccountsDb
	block               *b.Block
	epochSchedule       *sealevel.SysvarEpochSchedule
	txParallelism       int
	dbgOpts             *DebugOptions
	persistedHashes     *persistedTracker
	tail                unrootedState
	transactionStatuses *TransactionStatusCache
	alpenglowClock      bool
	parentBankSysvars   *sealevel.BankSysvars

	blockSrc          blockAccountSource
	slotCtx           *sealevel.SlotCtx
	parentAccts       accounts.MemAccounts
	accts             accounts.Accounts
	bankSysvars       *sealevel.BankSysvars
	bankEpochSchedule *sealevel.SysvarEpochSchedule

	ctx            context.Context
	task           *trace.Task
	setReplayStage func(string)
	// recordStages writes the stage totals into this block's metrics; called
	// once, when the bank finalizes.
	recordStages func()
	watchdogDone chan struct{}
	sigverifyWg  sync.WaitGroup
	closed       bool

	// Whole-block inputs to the tail, set by ProcessBlock.
	executionPlan     blockTransactionExecutionPlan
	statusPreparation *transactionStatusPreparation
	statusValidation  transactionStatusValidation
	streamPrehash     *streamingPrehash

	// Incremental transaction bookkeeping in block order, maintained by
	// executeTransactionGroup. ProcessBlock does not use it.
	transactions        []*solana.Transaction
	identities          []txstatus.TransactionMessageIdentity
	execute             []bool
	seenMessages        map[[32]byte]int
	processedTxCount    uint64
	processedSignatures uint64
	groups              int

	txFeeAccumulator fees.TxFeeInfoAccumulator
	totalCU          uint64
	// computeUnits is what each transaction consumed, in block order: set
	// whole by ProcessBlock, grown group by group by streaming execution.
	computeUnits []uint64

	// Retained across global metric resets while a speculative stream waits.
	accountLoader metrics.AccountLoader

	metadata *blockMetadataCapture
	results  *blockResultCapture
}

// newBlockExecution installs the per-bank trace task, the stage watchdog and
// the account source; it does not touch bank state.
func newBlockExecution(
	acctsDb *accountsdb.AccountsDb,
	block *b.Block,
	epochSchedule *sealevel.SysvarEpochSchedule,
	txParallelism int,
	dbgOpts *DebugOptions,
	persistedHashes *persistedTracker,
	tail unrootedState,
	transactionStatuses *TransactionStatusCache,
	alpenglowClock bool,
	parentBankSysvars *sealevel.BankSysvars,
) *blockExecution {
	tail = normalizeUnrootedState(tail)
	exec := &blockExecution{
		acctsDb:             acctsDb,
		block:               block,
		epochSchedule:       epochSchedule,
		txParallelism:       txParallelism,
		dbgOpts:             dbgOpts,
		persistedHashes:     persistedHashes,
		tail:                tail,
		transactionStatuses: transactionStatuses,
		alpenglowClock:      alpenglowClock,
		parentBankSysvars:   parentBankSysvars,
		seenMessages:        make(map[[32]byte]int),
	}
	// Block accounts/sysvars load through the unrooted tail (overlay→durable)
	// so execution sees confirmed-but-unrooted state.
	exec.blockSrc = tail
	if block != nil && !block.PrivateReplay {
		clearWorkAheadRan(block.Slot) // this attempt's early executions set it again
	}

	ctx, task := trace.NewTask(context.Background(), "ProcessBlock")
	exec.ctx, exec.task = ctx, task
	trace.Log(ctx, "slot", fmt.Sprintf("%d", block.Slot))
	trace.Log(ctx, "txCount", fmt.Sprintf("%d", len(block.Transactions)))

	var replayStage atomic.Value
	var replayStageSince atomic.Int64
	// Stage accounting: each change ends the previous stage, so the stages tile
	// the bank's execution. Streaming changes stages from executor goroutines.
	var (
		stageMu    sync.Mutex
		stageName  string
		stageStart time.Time
		stageTimes = make(map[string]time.Duration, 16)
	)
	exec.setReplayStage = func(stage string) {
		stageMu.Lock()
		now := time.Now()
		replayStage.Store(stage)
		replayStageSince.Store(now.UnixNano())
		if stageName != "" {
			stageTimes[stageName] += now.Sub(stageStart)
		}
		stageName, stageStart = stage, now
		stageMu.Unlock()
	}
	exec.recordStages = func() {
		stageMu.Lock()
		defer stageMu.Unlock()
		if stageName != "" {
			now := time.Now()
			stageTimes[stageName] += now.Sub(stageStart)
			stageStart = now
		}
		if block.PrivateReplay {
			clear(stageTimes)
			return
		}
		if metrics.GlobalBlockReplay.ReplayStages == nil {
			metrics.GlobalBlockReplay.ReplayStages = make(map[string]metrics.Timing, len(stageTimes))
		}
		for name, d := range stageTimes {
			t := metrics.GlobalBlockReplay.ReplayStages[name]
			t.Count++
			t.SumNanoseconds += uint64(d)
			metrics.GlobalBlockReplay.ReplayStages[name] = t
		}
		clear(stageTimes)
	}

	exec.watchdogDone = make(chan struct{})
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		var lastLoggedStage string
		var lastLoggedSince int64
		for {
			select {
			case <-exec.watchdogDone:
				return
			case <-ticker.C:
				stageVal := replayStage.Load()
				stage, ok := stageVal.(string)
				if !ok || stage == "" {
					continue
				}
				sinceUnix := replayStageSince.Load()
				if sinceUnix == 0 {
					continue
				}
				if stage == lastLoggedStage && sinceUnix == lastLoggedSince {
					continue
				}
				stageDuration := time.Since(time.Unix(0, sinceUnix))
				if stageDuration < 10*time.Second {
					continue
				}
				mlog.Log.Warnf("REPLAY WATCHDOG: slot %d stuck in stage %s for %s | txs=%d | lightbringer=%t",
					block.Slot, stage, stageDuration.Round(time.Second), len(block.Transactions), block.FromLiveStream)
				lastLoggedStage = stage
				lastLoggedSince = sinceUnix
			}
		}
	}()
	return exec
}

// close joins outstanding signature verification, stops the watchdog and ends
// the trace task, in the order ProcessBlock's deferred cleanup always used. It
// is idempotent so a discarded stream and a finalized bank both call it.
func (exec *blockExecution) close() {
	if exec == nil || exec.closed {
		return
	}
	exec.closed = true
	exec.streamPrehash.discard()
	sigverifyJoinStart := time.Now()
	exec.sigverifyWg.Wait()
	metrics.GlobalBlockReplay.SignatureVerificationJoin.AddTimingSince(sigverifyJoinStart)
	if exec.watchdogDone != nil {
		close(exec.watchdogDone)
	}
	if exec.task != nil {
		exec.task.End()
	}
	if exec.results != nil && !exec.results.sealed {
		exec.results.fail(errors.New("block execution did not finish"))
	}
	if exec.metadata != nil && exec.metadata.Record == nil {
		exec.metadata.fail(errors.New("block execution did not finish"))
	}
}

// installSlotCtx publishes the loaded parent snapshot and derived bank sysvars
// as this bank's SlotCtx. The overlay/parent pair comes from
// loadBlockAccountsAndUpdateSysvars; streaming grows the parent snapshot
// afterwards, group by group, through loadTransactionAccounts.
func (exec *blockExecution) installSlotCtx(accts accounts.Accounts, parentAccts accounts.Accounts, accountMapCapacity int, bankSysvars *sealevel.BankSysvars) error {
	block := exec.block
	slotCtx := newSlotCtx(block, accts, parentAccts, exec.acctsDb, exec.tail, accountMapCapacity)
	if err := slotCtx.PublishBankSysvars(bankSysvars); err != nil {
		return fmt.Errorf("publish bank sysvars at slot %d: %w", block.Slot, err)
	}
	bankEpochScheduleValue, ok := bankSysvars.EpochSchedule()
	if !ok {
		return fmt.Errorf("bank-local EpochSchedule sysvar unavailable at slot %d", block.Slot)
	}
	slotCtx.TraceCtx = exec.ctx
	exec.slotCtx = slotCtx
	exec.accts = accts
	if mem, ok := parentAccts.(accounts.MemAccounts); ok {
		exec.parentAccts = mem
	}
	exec.bankSysvars = bankSysvars
	exec.bankEpochSchedule = &bankEpochScheduleValue
	return nil
}

// streamingOverlayKeys sizes a streamed bank's account overlay and write
// maps. The bank opens on a shell block with no transactions, so its own
// account count would give the overlay a single lock shard, which every
// transaction worker and the end-of-block writers then share. Mainnet blocks
// load about 2,000 accounts and write about 1,800.
const streamingOverlayKeys = 4096

// open performs the bank-start work that needs only the parent state: the
// parent sysvar pin and this bank's Clock/SlotHashes derivation, the parent
// snapshot for whatever transactions the block currently carries (none for a
// streaming shell), the overlay, and the SlotCtx. It is ProcessBlock's opening
// without the whole-block planner, so a streaming caller can start executing
// groups before any transaction of the block is known.
func (exec *blockExecution) open() error {
	defer exec.captureAccountLoader()()
	block := exec.block
	exec.setReplayStage("parameter_arena")
	if !block.PrivateReplay {
		resetSerializedParameterArena()
	}

	start := time.Now()
	exec.setReplayStage("load_accounts")
	loadAcctsRegion := trace.StartRegion(exec.ctx, "LoadBlockAccounts")
	accts, parentAccts, accountMapCapacity, bankSysvars, err := loadBlockAccountsAndUpdateSysvars(exec.blockSrc, block, exec.epochSchedule, exec.alpenglowClock, exec.parentBankSysvars, nil, streamingOverlayKeys)
	loadAcctsRegion.End()
	if err != nil {
		return fmt.Errorf("load slot accounts and update sysvars at slot %d: %w", block.Slot, err)
	}
	if err := bankSysvars.ValidateForExecution(); err != nil {
		return fmt.Errorf("invalid bank sysvar snapshot at slot %d: %w", block.Slot, err)
	}
	if !exec.block.PrivateReplay {
		metrics.GlobalBlockReplay.LoadBlockAccounts.AddTimingSince(start)
	}

	slotCtxSetupStart := time.Now()
	if err := exec.installSlotCtx(accts, parentAccts, accountMapCapacity, bankSysvars); err != nil {
		return err
	}
	metrics.GlobalBlockReplay.SlotCtxSetup.AddTimingSince(slotCtxSetupStart)
	return nil
}

// errBlockExecutionClosed reports a group offered after close or finalize.
var errBlockExecutionClosed = errors.New("block execution is closed")

// groupIdentitiesFor returns prepared identities for a transaction group,
// hashing the messages when the caller has none from signature verification.
func groupIdentitiesFor(txs []*solana.Transaction, identities *b.PreparedTransactionMessageIdentities) (*b.PreparedTransactionMessageIdentities, error) {
	if identities != nil {
		if identities.Len() != len(txs) {
			return nil, fmt.Errorf("group identities cover %d transactions, group has %d", identities.Len(), len(txs))
		}
		return identities, nil
	}
	view := &b.Block{Transactions: txs}
	return view.PrepareTransactionMessageIdentities()
}

// executeTransactionGroup executes the next transactions of the block, in
// block order, against the open SlotCtx. Every check ProcessBlock applies to a
// whole block is applied incrementally: message versions against the bank's
// features, duplicate messages across every group so far (a duplicate makes
// the whole block invalid, exactly as planBlockTransactionExecution reports
// it), ancestor status-cache validation, address-table resolution, account
// loading into the same parent snapshot, and a dependency plan over the group
// executed by up to txParallelism workers. Groups run strictly one after
// another, so cross-group ordering is the sequential block order.
//
// identities may carry the verifier's message identities for exactly these
// transactions; nil hashes them here. shouldVerifySignatures is passed to
// ProcessTransaction unchanged.
func (exec *blockExecution) executeTransactionGroup(txs []*solana.Transaction, identities *b.PreparedTransactionMessageIdentities, shouldVerifySignatures bool) error {
	if exec == nil || exec.slotCtx == nil {
		return errors.New("block execution is not open")
	}
	if exec.closed {
		return errBlockExecutionClosed
	}
	if len(txs) == 0 {
		return nil
	}
	block := exec.block
	slot := block.Slot
	base := len(exec.transactions)

	view := &b.Block{Slot: slot, Transactions: txs, Features: block.Features}
	if err := validateBlockTransactionVersions(view); err != nil {
		return fmt.Errorf("validate transaction versions for slot %d: %w", slot, err)
	}

	prepared, err := groupIdentitiesFor(txs, identities)
	if err != nil {
		return fmt.Errorf("validate transaction messages for slot %d: %w", slot, err)
	}
	execute := make([]bool, len(txs))
	var duplicates *DuplicateTransactionMessagesError
	for idx, tx := range txs {
		if tx == nil {
			return fmt.Errorf("validate transaction messages for slot %d: transaction %d is nil", slot, base+idx)
		}
		identity := prepared.Identity(idx)
		if firstIndex, duplicate := exec.seenMessages[identity.MessageHash]; duplicate {
			if duplicates == nil {
				duplicates = &DuplicateTransactionMessagesError{Slot: slot}
			}
			duplicates.DuplicateCount++
			if len(duplicates.Occurrences) < maxDuplicateTransactionOccurrences {
				duplicates.Occurrences = append(duplicates.Occurrences, DuplicateTransactionOccurrence{
					Index: base + idx, FirstIndex: firstIndex,
				})
			}
			continue
		}
		exec.seenMessages[identity.MessageHash] = base + idx
		execute[idx] = true
	}
	if duplicates != nil {
		return fmt.Errorf("validate transaction messages for slot %d: %w", slot, duplicates)
	}
	if exec.transactionStatuses != nil {
		if err := exec.transactionStatuses.validateTransactionsAgainstAncestors(slot, prepared); err != nil {
			return fmt.Errorf("validate transaction statuses for slot %d: %w", slot, err)
		}
	}

	// Record the group before executing so a failure after this point still
	// leaves the block-order view consistent for finalize's prefix proof.
	for idx, tx := range txs {
		exec.transactions = append(exec.transactions, tx)
		exec.identities = append(exec.identities, prepared.Identity(idx))
		exec.execute = append(exec.execute, execute[idx])
		if execute[idx] {
			exec.processedTxCount++
			exec.processedSignatures += uint64(tx.Message.Header.NumRequiredSignatures)
		}
	}
	exec.slotCtx.NumSignatures = exec.processedSignatures

	exec.setReplayStage("load_accounts")
	if err := exec.loadTransactionAccounts(view); err != nil {
		return err
	}
	recordFeeTransactions(exec.slotCtx, txs)

	exec.setReplayStage("tx_loop")
	start := time.Now()
	txLoopRegion := trace.StartRegion(exec.ctx, "TxLoop")
	feeInfos, computeUnits, err := exec.runTransactionGroup(txs, execute, shouldVerifySignatures, base)
	txLoopRegion.End()
	if !exec.block.PrivateReplay {
		metrics.GlobalBlockReplay.TxLoop.AddTimingSince(start)
	}
	if err != nil {
		return err
	}
	for idx, txFeeInfo := range feeInfos {
		if !execute[idx] {
			continue
		}
		exec.totalCU += computeUnits[idx]
		exec.txFeeAccumulator.Add(txFeeInfo)
	}
	exec.computeUnits = append(exec.computeUnits, computeUnits...)
	exec.slotCtx.TotalComputeUnitsConsumed = exec.totalCU
	exec.groups++
	metrics.GlobalBlockReplay.StreamingExecution.Groups++
	metrics.GlobalBlockReplay.StreamingExecution.Transactions += uint64(len(txs))
	return nil
}

// captureAccountLoader isolates this stream's loader work from the global
// record, which may belong to another replayed slot or be reset while waiting.
// Only the replay goroutine may enter this scope; loader workers are joined
// before it exits. Discarded streams never publish their retained totals.
func (exec *blockExecution) captureAccountLoader() func() {
	if exec.block != nil && exec.block.PrivateReplay {
		return func() {}
	}
	previous := metrics.GlobalBlockReplay.AccountLoader
	metrics.GlobalBlockReplay.AccountLoader = metrics.AccountLoader{}
	return func() {
		exec.accountLoader.Accumulate(metrics.GlobalBlockReplay.AccountLoader)
		metrics.GlobalBlockReplay.AccountLoader = previous
	}
}

// loadTransactionAccounts resolves the group's address-table lookups and adds
// the pristine parent image of every account the group can touch to the
// parent snapshot, exactly as the whole-block loader does for a block, except
// that accounts already present keep their earlier image: the batch read at
// block.Slot through the same source returns parent state regardless of the
// overlay, so the first image is the right one and later groups must not
// replace it.
func (exec *blockExecution) loadTransactionAccounts(view *b.Block) error {
	defer exec.captureAccountLoader()()
	phaseStart := time.Now()
	slotHashes, ok := exec.bankSysvars.SlotHashes()
	if !ok {
		return fmt.Errorf("resolve address table lookups at slot %d: bank has no SlotHashes sysvar", view.Slot)
	}
	if err := resolveAddrTableLookups(exec.blockSrc, view, slotHashes); err != nil {
		return fmt.Errorf("resolve address table lookups at slot %d: %w", view.Slot, err)
	}
	metrics.GlobalBlockReplay.AccountLoader.AddressTableLookups.AddTimingSince(phaseStart)

	phaseStart = time.Now()
	dedupedAccts, _ := extractAndDedupeBlockAccts(view)
	if exec.parentAccts.Map != nil {
		filtered := dedupedAccts[:0]
		for _, key := range dedupedAccts {
			if !exec.parentAccts.Has(key) {
				filtered = append(filtered, key)
			}
		}
		dedupedAccts = filtered
	}
	metrics.GlobalBlockReplay.AccountLoader.DedupeBlockAccounts.AddTimingSince(phaseStart)
	if len(dedupedAccts) == 0 {
		return nil
	}

	phaseStart = time.Now()
	slotAccts, batchStats, err := getAccountsBatchSharedWithStats(context.Background(), exec.blockSrc, view.Slot, dedupedAccts)
	metrics.GlobalBlockReplay.AccountLoader.SourceBatch.AddTimingSince(phaseStart)
	recordAccountLoaderBatchStats(&metrics.GlobalBlockReplay.AccountLoader, batchStats)
	if err != nil {
		return fmt.Errorf("load transaction accounts at slot %d: %w", view.Slot, err)
	}
	if exec.parentAccts.Map == nil {
		return fmt.Errorf("load transaction accounts at slot %d: parent snapshot is not a memory account set", view.Slot)
	}
	phaseStart = time.Now()
	for _, acct := range slotAccts {
		if acct == nil {
			continue
		}
		if exec.parentAccts.Has(acct.Key) {
			continue
		}
		key := [32]byte(acct.Key)
		if err := exec.parentAccts.SetAccount(&key, acct); err != nil {
			return err
		}
	}
	metrics.GlobalBlockReplay.AccountLoader.ParentAccounts += uint64(len(slotAccts))
	metrics.GlobalBlockReplay.AccountLoader.ParentMapBuild.AddTimingSince(phaseStart)
	return nil
}

// runTransactionGroup is parallelTxLoop over a transaction slice with a plan
// built for the group alone (indices are group-local; base is the group's
// block index, used only to report errors). Without the planner
// (txParallelism <= 1) it runs sequentially, which
// is always correct because groups are consumed in block order.
func (exec *blockExecution) runTransactionGroup(txs []*solana.Transaction, execute []bool, shouldVerifySignatures bool, base int) ([]*fees.TxFeeInfo, []uint64, error) {
	slotCtx := exec.slotCtx
	feeInfos := make([]*fees.TxFeeInfo, len(txs))
	computeUnits := make([]uint64, len(txs))
	dbgOpts := exec.dbgOpts

	workers := exec.txParallelism
	if workers > len(txs) {
		workers = len(txs)
	}
	view := &b.Block{Transactions: txs}
	if !canUseDependencyPlanner(view) {
		return nil, nil, errors.New("streaming group has unresolved address tables")
	}
	metadata := exec.metadata.beginGroup(slotCtx, txs, workers)
	results := exec.results.beginGroup(len(txs))
	var plan *dependencyPlan
	if workers > 1 {
		plannerBuildStart := time.Now()
		plannerAccounts, _ := plannerAccountsForBlock(view)
		plan = buildDependencyPlan(plannerAccounts)
		metrics.GlobalBlockReplay.DependencyPlannerBuild.AddTimingSince(plannerBuildStart)
	}
	if plan == nil {
		for idx, tx := range txs {
			if !execute[idx] {
				continue
			}
			var txErr error
			feeInfos[idx], computeUnits[idx], txErr = processTransactionWithResult(slotCtx, &exec.sigverifyWg, tx, nil, dbgOpts, nil, shouldVerifySignatures, nil, nil, metadata.transaction(idx), results.transaction(idx))
			if feeInfos[idx] == nil {
				return nil, nil, unprocessableTransactionError(base+idx, txErr)
			}
		}
		exec.metadata.finishGroup(metadata)
		return feeInfos, computeUnits, nil
	}

	metrics.GlobalBlockReplay.DependencyPlannerPrepared = 1
	txErrors := make([]error, len(txs))
	timings := newWorkerTransactionTimings(workers)
	defer timings.merge()
	do := make(chan int, len(txs))
	done := make(chan int, len(txs))
	plannerDone := make(chan struct{})
	workAhead := newWorkAhead(slotCtx, view, execute, dbgOpts)
	if workAhead != nil {
		workAhead.subscriptionLogs = len(results) != 0 && results[0].log != nil
	}
	if metadata.capturesEveryTransaction() {
		// Every transaction must execute in order to be captured, so an early
		// execution could never be adopted.
		workAhead = nil
	}
	processTx := func(workerIdx, idx int) {
		if !execute[idx] {
			return
		}
		workerArena := borrowedAccountArena(exec.block, workerIdx)
		executed, release := workAhead.claim(idx)
		if metadata.transaction(idx) != nil {
			executed = nil // a captured transaction executes here, not early
		}
		execStart := time.Now()
		feeInfos[idx], computeUnits[idx], txErrors[idx] = processTransactionWithResult(slotCtx, &exec.sigverifyWg, txs[idx], nil, dbgOpts, workerArena, shouldVerifySignatures, executed, timings.at(workerIdx), metadata.transaction(idx), results.transaction(idx))
		execElapsed := time.Since(execStart)
		release()
		workAhead.verify(idx, txErrors[idx], computeUnits[idx])
		workAhead.recordOutcome(idx, txErrors[idx], execElapsed, executed != nil)
	}
	if directDispatch && schedulingOnFor(slotCtx.Slot) {
		metrics.GlobalBlockReplay.DependencyPlannerDispatch.AddTiming(
			runDependencyPlan(plan, workers, workAhead, hintedSchedule(slotCtx, txs, scheduleFor(txs, slotCtx.Slot)), nil, processTx))
	} else {
		go func() {
			defer close(plannerDone)
			plannerDispatchStart := time.Now()
			if workAhead != nil {
				workAhead.dispatch(plan, do, done)
			} else {
				dispatchDependencyPlan(plan, do, done)
			}
			metrics.GlobalBlockReplay.DependencyPlannerDispatch.AddTimingSince(plannerDispatchStart)
		}()

		wg := &sync.WaitGroup{}
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func(workerIdx int) {
				defer wg.Done()
				for {
					idx, ahead, ok := workAhead.next(do)
					if !ok {
						break
					}
					if ahead {
						workAhead.run(idx)
						continue
					}
					processTx(workerIdx, idx)
					done <- idx
				}
			}(i)
		}
		wg.Wait()
		close(done)
		<-plannerDone
	}
	workAhead.finish(slotCtx.Slot)
	for idx := range txs {
		if execute[idx] && feeInfos[idx] == nil {
			return nil, nil, unprocessableTransactionError(base+idx, txErrors[idx])
		}
	}
	exec.metadata.finishGroup(metadata)
	return feeInfos, computeUnits, nil
}

// executedTransactions returns the block's transactions in block order as this
// bank executed them, with their address-table accounts resolved. A streamed
// bank executed copies of the transactions it received before the block was
// complete (the block's own objects stay unresolved), so its executed list is
// the one built group by group; a whole-block bank resolves and executes the
// block's transactions in place.
func (exec *blockExecution) executedTransactions() []*solana.Transaction {
	if exec.groups > 0 {
		return exec.transactions
	}
	return exec.block.Transactions
}

// UnprocessableTransactionError reports the first transaction, by block index,
// that produced no fee result. Instruction failures still carry charged fees
// and remain valid block entries. A missing fee result means transaction
// admission failed: discard the bank.
type UnprocessableTransactionError struct {
	Index int
	Err   error
}

func (e *UnprocessableTransactionError) Error() string {
	return fmt.Sprintf("unprocessable transaction %d: %v", e.Index, e.Err)
}

func (e *UnprocessableTransactionError) Unwrap() error { return e.Err }

func unprocessableTransactionError(index int, err error) error {
	if err == nil {
		err = errors.New("missing fee result")
	}
	return &UnprocessableTransactionError{Index: index, Err: err}
}

// finalize completes the bank once every transaction has executed. It starts
// the block's longest-chain measurement on its own goroutine and runs the
// end-of-block tail beside it; the replay loop collects the measurement when
// it writes the block's timing row. A bank whose tail fails is abandoned, so
// its measurement is joined here, before the caller discards the bank.
func (exec *blockExecution) finalize() (*sealevel.SlotCtx, error) {
	var chain *longestChainPass
	if !exec.block.PrivateReplay {
		chain = blockLongestChain.start(exec.slotCtx, exec.executedTransactions(), exec.computeUnits)
	}
	slotCtx, err := exec.finalizeTail()
	if err != nil {
		blockLongestChain.abandon(chain)
		return nil, err
	}
	return slotCtx, nil
}

// finalizeTail runs the end-of-block phases over the open SlotCtx: fees to the
// leader, rent, incinerator, the Alpenglow footer clock and vote rewards, bank
// sysvar finalization, bank hash, footer verification, state publication and
// transaction status commit. It is the unchanged tail of ProcessBlock and is
// shared by streaming execution, which calls it once the complete block has
// been matched against the executed prefix.
func (exec *blockExecution) finalizeTail() (*sealevel.SlotCtx, error) {
	block := exec.block
	slotCtx := exec.slotCtx
	tail := exec.tail
	setReplayStage := exec.setReplayStage
	alpenglowClock := exec.alpenglowClock
	bankEpochSchedule := exec.bankEpochSchedule
	txFeeAccumulator := exec.txFeeAccumulator
	executionPlan := exec.executionPlan
	transactionStatuses := exec.transactionStatuses
	persistedHashes := exec.persistedHashes
	var err error

	start := time.Now()
	setReplayStage("distribute_fees")

	if err := distributeBlockTxFees(slotCtx, block, &txFeeAccumulator); err != nil {
		return nil, err
	}
	if err := recordBlockFeeReward(block, slotCtx, &txFeeAccumulator); err != nil {
		return nil, err
	}
	metrics.GlobalBlockReplay.Reward.AddTimingSince(start)

	start = time.Now()
	setReplayStage("collect_rent")
	bankRent, ok := slotCtx.BankSysvars().Rent()
	if !ok {
		return nil, fmt.Errorf("bank-local Rent sysvar unavailable at slot %d", block.Slot)
	}
	rentAccts := rent.CollectRentEagerly(slotCtx, &bankRent, bankEpochSchedule)
	metrics.GlobalBlockReplay.Rent.AddTimingSince(start)

	start = time.Now()
	setReplayStage("run_incinerator")
	runIncinerator(slotCtx)
	metrics.GlobalBlockReplay.RunIncinerator.AddTimingSince(start)

	// Alpenglow banks set the Clock timestamp from the block footer after execution.
	var voteVersions votePublicationVersions
	if alpenglowClock {
		footerClockStart := time.Now()
		if err := applyAlpenglowFooterClockWithCache(slotCtx, block, bankEpochSchedule, !block.PrivateReplay); err != nil {
			metrics.GlobalBlockReplay.AlpenglowFooterClock.AddTimingSince(footerClockStart)
			return nil, fmt.Errorf("apply alpenglow footer clock at slot %d: %w", block.Slot, err)
		}
		if err := updateAlpenglowNanosecondClockAccount(slotCtx, block); err != nil {
			metrics.GlobalBlockReplay.AlpenglowFooterClock.AddTimingSince(footerClockStart)
			return nil, err
		}
		metrics.GlobalBlockReplay.AlpenglowFooterClock.AddTimingSince(footerClockStart)
		voteRewardsStart := time.Now()
		var voteVersionsPtr *votePublicationVersions
		if slotCtx.Replay {
			voteVersionsPtr = &voteVersions
		}
		voteRewardsErr := applyVoteRewardsWithVersions(slotCtx, block, bankEpochSchedule, block.SkipRewardCert, block.NotarRewardCert, block.BlockFinalCert, block.AlpenglowShredVersion, voteVersionsPtr)
		metrics.GlobalBlockReplay.AlpenglowVoteRewards.AddTimingSince(voteRewardsStart)
		if voteRewardsErr != nil {
			return nil, voteRewardsErr
		}
	}
	if err := finalizeBankSysvars(slotCtx); err != nil {
		return nil, fmt.Errorf("finalize bank sysvars at slot %d: %w", block.Slot, err)
	}

	setReplayStage("compile_accounts")
	start = time.Now()
	writableAccts, modifiedAccts, matchedPrehash := compileAccountsWithPrehash(slotCtx, block, rentAccts, voteVersions, exec.streamPrehash)
	metrics.GlobalBlockReplay.CompileWritableAndModifiedAccts.AddTimingSince(start)
	start = time.Now()
	ensureParentsErr := ensureParentAccountsForModified(slotCtx, modifiedAccts)
	metrics.GlobalBlockReplay.EnsureParentAccountsForModified.AddTimingSince(start)
	if ensureParentsErr != nil {
		return nil, ensureParentsErr
	}

	// Pre-build the WorkingSet's per-slot write map in parallel with BankHash:
	// modifiedAccts is immutable from here on, and the buffered channel avoids
	// leaking the worker if verification fails below.
	var preparedLayerCh chan *accounts.PreparedSlotLayer
	if _, isConcreteTail := tail.(*unrootedTail); isConcreteTail && len(modifiedAccts) >= 64 {
		preparedLayerCh = make(chan *accounts.PreparedSlotLayer, 1)
		go func() {
			preparedLayerCh <- accounts.PrepareSlotLayer(modifiedAccts)
		}()
	}

	start = time.Now()
	setReplayStage("bankhash")
	if exec.streamPrehash != nil && len(matchedPrehash) > 0 {
		slotCtx.PrehashedLtDeltas = exec.streamPrehash.populateDeltas(matchedPrehash, slotCtx.PrehashedLtDeltas)
	}
	slotCtx.FinalBankhash = bankhash.CalculateBankHash(slotCtx, writableAccts, modifiedAccts, block.ParentBankhash, slotCtx.NumSignatures, block.Blockhash)
	slotCtx.PrehashedLtDeltas = nil
	slotCtx.PrehashedBaseDelta = nil
	slotCtx.PrehashedSkip = nil
	slotCtx.PrehashedVotePublished = nil
	metrics.GlobalBlockReplay.BankHash.AddTimingSince(start)
	if alpenglowClock && !(block.PrivateReplay && block.PrivateNoBankhash) {
		footerVerificationStart := time.Now()
		footerVerificationErr := verifyAlpenglowBlockFooter(slotCtx, block, alpenglowClock)
		metrics.GlobalBlockReplay.AlpenglowFooterVerification.AddTimingSince(footerVerificationStart)
		if footerVerificationErr != nil && block.PrivateReplay {
			// A side replay's mismatch is its caller's to handle: no
			// consensus artifact, and no say in the node's work-ahead state.
			return nil, footerVerificationErr
		}
		if footerVerificationErr != nil {
			writeFooterBankhashMismatchArtifact(footerVerificationErr, block, slotCtx, writableAccts, modifiedAccts)
			// If this is the replay of a slot whose first attempt, with early
			// executions, failed here too, say whether speculation was the cause.
			return nil, workAheadReplayVerdict(block, slotCtx.FinalBankhash, footerVerificationErr)
		}
	}
	// The replay of a slot the footer shutoff refused: the verdict compares
	// the hashes itself, which matters when the clock mode above did not.
	// A private replay runs no early executions and answers to its caller,
	// which holds the bank hash the node computed for this slot.
	if !block.PrivateReplay {
		if err := workAheadReplayVerdict(block, slotCtx.FinalBankhash, nil); err != nil {
			writeFooterBankhashMismatchArtifact(err, block, slotCtx, writableAccts, modifiedAccts)
			return nil, err
		}
		// Early executions are only ever accepted in a block whose computed bank
		// hash was just compared with its footer's (work_ahead_guard.go).
		if err := workAheadRequireFooterHash(block, slotCtx.FinalBankhash); err != nil {
			return nil, err
		}
		if err := verifyCaptureBankHash(block.Slot, slotCtx.FinalBankhash); err != nil {
			return nil, err
		}
	}

	sealReplayHints(slotCtx, block)

	// Bankhash consensus enforcement is handled in the replay loop (not here)
	// because forkchoice is fed after ProcessBlock returns — checking here would
	// never see votes from recently submitted blocks and could deadlock.

	setReplayStage("store_accounts")
	// TransactionStatusCommit touches only transactionStatuses + block/plan,
	// disjoint from tail/slotCtx/persistedHashes, so run it concurrently with
	// the tail account publication.
	type statusCommitResult struct {
		waitDur   time.Duration
		commitDur time.Duration
		err       error
	}
	statusCh := make(chan statusCommitResult, 1)
	go func() {
		commitStart := time.Now()
		waitStart := commitStart
		preparedStatuses := exec.statusPreparation.wait()
		waitDur := time.Since(waitStart)
		commitErr := transactionStatuses.commitBlockWithValidation(block, executionPlan, preparedStatuses, exec.statusValidation)
		statusCh <- statusCommitResult{
			waitDur:   waitDur,
			commitDur: time.Since(commitStart),
			err:       commitErr,
		}
	}()

	blockUpdateStart := time.Now()
	persistedBankhash := append([]byte(nil), slotCtx.FinalBankhash...)
	// Buffer this slot's writes + bankhash in the unrooted tail (always, even
	// when empty, so the bankhash is recorded). Nothing reaches disk here: rooted
	// slots become durable only when promotion folds them.
	recordSlotChanges(tail, slotCtx, modifiedAccts)
	discoverTokenAccounts(slotCtx, modifiedAccts)
	if preparedLayerCh != nil {
		tail.(*unrootedTail).AddPrepared(slotCtx.Slot, <-preparedLayerCh, persistedBankhash)
	} else {
		tail.Add(slotCtx.Slot, modifiedAccts, persistedBankhash)
	}
	persistedHashes.Set(block.Slot, persistedBankhash)
	metrics.GlobalBlockReplay.BlockUpdateAccounts.AddTimingSince(blockUpdateStart)

	statusRes := <-statusCh
	metrics.GlobalBlockReplay.TransactionStatusPreparationWait.AddTiming(statusRes.waitDur)
	metrics.GlobalBlockReplay.TransactionStatusCommit.AddTiming(statusRes.commitDur)
	if statusRes.err != nil {
		return nil, fmt.Errorf("commit transaction statuses for slot %d after bank state commit: %w", block.Slot, statusRes.err)
	}

	if !block.PrivateReplay {
		global.IncrTransactionCount(executionPlan.processedTxCount)
	}
	setReplayStage("done")
	if exec.metadata != nil || exec.results != nil {
		exec.sigverifyWg.Wait()
		exec.metadata.seal(block, slotCtx)
		exec.results.seal(block)
	}
	exec.recordStages()
	return slotCtx, err
}
