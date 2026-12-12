package replay

import (
	consensusengine "github.com/Overclock-Validator/mithril/pkg/consensus"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/state"
)

// FoldCommitEvent delivers the immutable, already-captured state of a durably
// committed fold batch so downstream snapshot/checkpoint consumers never re-lock
// replay state or touch WorkingSet/TransactionStatusCache.
type FoldCommitEvent struct {
	ThroughSlot    uint64
	Context        *state.ResumeContext
	EpochStakes    []epochstakes.Snapshot
	StatusSnapshot TransactionStatusSnapshot
}

// ConsensusOpts optionally carries the Alpenglow certificate engine. Replay is
// always Alpenglow; a nil Engine (or nil opts) uses delegated (RPC-attested)
// finality.
type ConsensusOpts struct {
	Engine consensusengine.Engine

	// TransactionStatusCheckpointAfterCommit performs advisory sidecar
	// retention after AccountsDB has durably selected a checkpoint reference.
	// Replay logs and ignores its error because the account fold is committed.
	TransactionStatusCheckpointAfterCommit func(*state.TransactionStatusCheckpointRef) error

	// OnRootedFoldCommitted is an advisory post-commit hook fired synchronously
	// on the replay loop right after a rooted fold is committed and durable.
	OnRootedFoldCommitted func(FoldCommitEvent)

	// BeforeRewind / AfterRewind synchronize background fold consumers (such as
	// SnapshotService) around fork-switch rewinds.
	BeforeRewind func()
	AfterRewind  func(newThrough uint64)

	// OnSlotReplayState is an optional lock-free signal fired strictly in live
	// mode around active block execution so background snapshot I/O can yield
	// during the short ~35ms execution window and run in the ~365ms slot gap.
	OnSlotReplayState func(executing bool)
}
