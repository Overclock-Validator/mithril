package state

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/mr-tron/base58"
)

const StateFileName = "mithril_state.json"
const HistoryFileName = "mithril_state.history.jsonl"

// CurrentStateSchemaVersion is the current version of the state file format.
// Increment this when making breaking changes to the state file structure.
// Version 3 requires computed epoch-stake metadata to retain vote-account
// balances; older checkpoints cannot prove SIMD-0357 VAT admission on resume.
const CurrentStateSchemaVersion uint32 = 3

// Snapshot-origin state remains v3. Genesis uses v6 so an older reader cannot
// mistake a completed slot-zero bank for an absent snapshot/recovery root.
const GenesisStateSchemaVersion uint32 = 6

// GenesisReplayStateSchemaVersion fences stores that may contain offline child
// checkpoints. The immutable genesis marker remains the slot-0 anchor; AccountsDB fold
// manifests select the durable replay position, without claiming finality.
const GenesisReplayStateSchemaVersion uint32 = 7

// GenesisLiveStateSchemaVersion marks a genesis store that `mithril run` has
// taken over. From then on it is an ordinary rooted store whose base happens to
// be slot 0: folds advance it and a restart resumes from the last rooted slot.
const GenesisLiveStateSchemaVersion uint32 = 8

// MithrilState tracks the current state of the mithril node.
// The state file serves as an atomic marker of validity - AccountsDB is valid
// if and only if this file exists with Stage == "ready".
type MithrilState struct {
	Origin  string         `json:"origin,omitempty"`
	Genesis *GenesisOrigin `json:"genesis,omitempty"`
	// =========================================================================
	// Schema & Run Lineage
	// =========================================================================
	StateSchemaVersion uint32 `json:"state_schema_version"`
	// Run lineage - tracks the chain of sessions that have used this AccountsDB
	RootRunID    string `json:"root_run_id,omitempty"`    // Run that built AccountsDB from snapshot (never changes)
	ParentRunID  string `json:"parent_run_id,omitempty"`  // Run we resumed from (empty if fresh start)
	CurrentRunID string `json:"current_run_id,omitempty"` // Run that last wrote this file

	// =========================================================================
	// Writer Metadata (who last wrote this file and why they stopped)
	// =========================================================================
	LastWriterVersion  string    `json:"last_writer_version,omitempty"`  // Semver tag (e.g., "v0.1.0" or "dev")
	LastWriterCommit   string    `json:"last_writer_commit,omitempty"`   // Git commit hash of writer binary
	LastWriterBranch   string    `json:"last_writer_branch,omitempty"`   // Git branch name (may be empty)
	LastShutdownReason string    `json:"last_shutdown_reason,omitempty"` // human-readable reason
	LastShutdownAt     time.Time `json:"last_shutdown_at,omitempty"`     // when shutdown occurred

	// =========================================================================
	// AccountsDB Origin (snapshot info - set once, never changes)
	// =========================================================================
	Stage          string        `json:"stage"`                        // "ready", "downloading", "building", "corrupted"
	SnapshotSlot   uint64        `json:"snapshot_slot"`                // Slot of the snapshot used to build AccountsDB
	SnapshotEpoch  uint64        `json:"snapshot_epoch,omitempty"`     // Epoch of the snapshot
	FullSnapshot   *SnapshotInfo `json:"full_snapshot,omitempty"`      // Full snapshot file info
	IncrSnapshot   *SnapshotInfo `json:"incr_snapshot,omitempty"`      // Incremental snapshot file info
	BuildCompleted time.Time     `json:"build_completed_at,omitempty"` // When AccountsDB build finished
	BuildStartedAt time.Time     `json:"build_started_at,omitempty"`   // When bootstrap started
	BuildMode      string        `json:"build_mode,omitempty"`         // "auto", "snapshot", "new-snapshot", "accountsdb"
	Cluster        string        `json:"cluster,omitempty"`            // canonical cluster name ("mainnet", "testnet", "devnet", or custom); lineage is bound by GenesisHash
	GenesisHash    string        `json:"genesis_hash,omitempty"`       // Base58 genesis hash from RPC

	// Corruption tracking - set when integrity check fails
	CorruptionReason     string    `json:"corruption_reason,omitempty"`
	CorruptionDetectedAt time.Time `json:"corruption_detected_at,omitempty"`

	// =========================================================================
	// Manifest Seed Data (copied from manifest at snapshot build time)
	// Used ONLY for fresh-start replay. Resume uses Last* fields instead.
	// =========================================================================

	// Block configuration seed
	ManifestParentSlot     uint64 `json:"manifest_parent_slot,omitempty"`
	ManifestParentBankhash string `json:"manifest_parent_bankhash,omitempty"` // base58
	ManifestBlockHeight    uint64 `json:"manifest_block_height,omitempty"`
	ManifestAcctsLtHash    string `json:"manifest_accts_lt_hash,omitempty"` // base64

	// Fee rate governor seed (static fields only)
	ManifestFeeRateGovernor *ManifestFeeRateGovernorSeed `json:"manifest_fee_rate_governor,omitempty"`

	// Signature/fee state at snapshot
	ManifestSignatureCount       uint64 `json:"manifest_signature_count,omitempty"`
	ManifestLamportsPerSignature uint64 `json:"manifest_lamports_per_sig,omitempty"`

	// Blockhash context (150 recent + 1 evicted)
	ManifestRecentBlockhashes []BlockhashEntry `json:"manifest_recent_blockhashes,omitempty"`
	ManifestEvictedBlockhash  string           `json:"manifest_evicted_blockhash,omitempty"` // base58

	// ReplayCtx seed (inflation/capitalization at snapshot)
	ManifestCapitalization          uint64                     `json:"manifest_capitalization,omitempty"`
	ManifestSlotsPerYear            float64                    `json:"manifest_slots_per_year,omitempty"`
	ManifestInflationInitial        float64                    `json:"manifest_inflation_initial,omitempty"`
	ManifestInflationTerminal       float64                    `json:"manifest_inflation_terminal,omitempty"`
	ManifestInflationTaper          float64                    `json:"manifest_inflation_taper,omitempty"`
	ManifestInflationFoundation     float64                    `json:"manifest_inflation_foundation,omitempty"`
	ManifestInflationFoundationTerm float64                    `json:"manifest_inflation_foundation_term,omitempty"`
	ManifestEpochSchedule           *ManifestEpochScheduleSeed `json:"manifest_epoch_schedule,omitempty"`

	// Epoch account hash (base64 for consistency with LtHash)
	ManifestEpochAcctsHash string `json:"manifest_epoch_accts_hash,omitempty"` // base64

	// ManifestBankSettings are passed on in the snapshots this node makes.
	ManifestBankSettings *ManifestBankSettings `json:"manifest_bank_settings,omitempty"`

	// Transaction count at snapshot slot
	ManifestTransactionCount uint64 `json:"manifest_transaction_count,omitempty"`

	// Epoch stakes seed - AGGREGATED vote-account stakes only (NOT full VersionedEpochStakes)
	// Same format as ComputedEpochStakes (PersistedEpochStakes JSON)
	// Cleared after first replayed slot to save space.
	ManifestEpochStakes map[uint64]string `json:"manifest_epoch_stakes,omitempty"`

	// =========================================================================
	// Current Position (where we left off)
	// =========================================================================
	LastSlot        uint64 `json:"last_slot,omitempty"`         // Last successfully replayed slot (the replayed tip)
	LastEpoch       uint64 `json:"last_epoch,omitempty"`        // Epoch of last replayed slot
	LastBankhash    string `json:"last_bankhash,omitempty"`     // Bankhash of last replayed slot (base58)
	LastBlockHeight uint64 `json:"last_block_height,omitempty"` // Block height of last replayed slot

	// Rooted-durable watermark: the canonical store holds only rooted (finalized) slots
	// through here while replay runs ahead in RAM. Resume starts at the next slot. Zero = legacy.
	LastRootedSlot     uint64 `json:"last_rooted_slot,omitempty"`     // Highest durably-committed (rooted) slot
	LastRootedBankhash string `json:"last_rooted_bankhash,omitempty"` // Bankhash of the last rooted slot (base58)

	// LastRootedContext is the replay context as of the last rooted slot; rooted-durable
	// resume restarts from the next slot using it. nil in legacy mode.
	LastRootedContext *ResumeContext `json:"last_rooted_context,omitempty"`

	// AlpenglowEvidence persists finality mismatches/conflicts that halted promotion,
	// so a restart cannot fold the disputed slot under delegated trust. An entry
	// clears when its slot promotes with a matching block/skip outcome; conflict
	// entries block promotion until removed by an operator.
	AlpenglowEvidence []AlpenglowFinalityEvidence `json:"alpenglow_finality_evidence,omitempty"`

	// ReplayDivergenceEvidence records trailing-verifier execution mismatches
	// (replayed results vs RPC metadata). Deterministic divergence is not
	// self-healing: while evidence is present the node refuses to fold at or
	// past the disputed slot; the operator clears it after triage.
	ReplayDivergenceEvidence []ReplayDivergenceRecord `json:"replay_divergence_evidence,omitempty"`

	// =========================================================================
	// Resume Context (everything needed to continue replay from LastSlot)
	// These fields capture state at the end of the last successfully replayed slot
	// =========================================================================

	// LtHash and fee state
	LastAcctsLtHash          string `json:"last_accts_lt_hash,omitempty"`         // base64 encoded cumulative LtHash
	LastLamportsPerSignature uint64 `json:"last_lamports_per_sig,omitempty"`      // FeeRateGovernor.LamportsPerSignature
	LastPrevLamportsPerSig   uint64 `json:"last_prev_lamports_per_sig,omitempty"` // FeeRateGovernor.PrevLamportsPerSignature
	LastNumSignatures        uint64 `json:"last_num_signatures,omitempty"`        // SlotCtx.NumSignatures

	// Blockhash context - required because appendvec writes are not fsynced
	LastRecentBlockhashes []BlockhashEntry `json:"last_recent_blockhashes,omitempty"` // 150 entries, newest first
	LastEvictedBlockhash  string           `json:"last_evicted_blockhash,omitempty"`  // 151st blockhash (base58)
	LastBlockhash         string           `json:"last_blockhash,omitempty"`          // Blockhash of last slot (base58)

	// SlotHashes context - vote program needs accurate slot→hash mappings
	LastSlotHashes []SlotHashEntry `json:"last_slot_hashes,omitempty"` // up to 512 entries, newest first

	// ReplayCtx fields - so resume uses fresh values instead of stale manifest
	LastCapitalization          uint64  `json:"last_capitalization,omitempty"`    // Total lamports in circulation
	LastSlotsPerYear            float64 `json:"last_slots_per_year,omitempty"`    // Slots per year for inflation calc
	LastInflationInitial        float64 `json:"last_inflation_initial,omitempty"` // Inflation parameters
	LastInflationTerminal       float64 `json:"last_inflation_terminal,omitempty"`
	LastInflationTaper          float64 `json:"last_inflation_taper,omitempty"`
	LastInflationFoundation     float64 `json:"last_inflation_foundation,omitempty"`
	LastInflationFoundationTerm float64 `json:"last_inflation_foundation_term,omitempty"`

	// EpochStakes - computed at epoch boundaries, required for leader schedule on resume
	// Key: epoch number (leader schedule epoch), Value: JSON-serialized epoch stakes
	// These are NOT loaded from manifest - they are computed during replay and persisted.
	ComputedEpochStakes map[uint64]string `json:"computed_epoch_stakes,omitempty"`

	// RepairPeerHints are peers that recently served repair, saved so a
	// restarted node can repair before gossip rediscovers peers. Hints only
	// seed the repair peer list; they never affect replay or bank state, and
	// a stale hint just stops being selected.
	RepairPeerHints []RepairPeerHint `json:"repair_peer_hints,omitempty"`

	// =========================================================================
	// Legacy fields - kept for backwards compatibility
	// =========================================================================
	// TODO: Remove after v1.0 release
	LastCommit string    `json:"last_commit,omitempty"` // Deprecated: use last_writer_commit
	LastRunID  string    `json:"last_run_id,omitempty"` // Deprecated: use current_run_id
	LastRunAt  time.Time `json:"last_run_at,omitempty"` // Deprecated: tracked via last_shutdown_at
}

// Shutdown reason constants - these are stored in the state file and should be
// human-readable without needing to look up what they mean.
const (
	ShutdownReasonNormal         = "graceful shutdown (Ctrl+C)"
	ShutdownReasonStall          = "block fetch stalled - no RPC progress for 5+ minutes"
	ShutdownReasonLeaderSchedule = "leader schedule fetch failed from all RPC endpoints"
	ShutdownReasonError          = "replay error" // Will be suffixed with actual error
	ShutdownReasonCompleted      = "replay completed - reached end slot"
)

// BlockhashEntry represents a single entry in the RecentBlockhashes sysvar
type BlockhashEntry struct {
	Blockhash            string `json:"blockhash"`
	LamportsPerSignature uint64 `json:"lamports_per_sig"`
}

// ManifestFeeRateGovernorSeed contains the static fields from FeeRateGovernor
// that do not change during replay. Dynamic fields (LamportsPerSignature,
// PrevLamportsPerSignature) are stored separately and updated on resume.
type ManifestFeeRateGovernorSeed struct {
	TargetLamportsPerSignature uint64 `json:"target_lamports_per_sig"`
	TargetSignaturesPerSlot    uint64 `json:"target_sigs_per_slot"`
	MinLamportsPerSignature    uint64 `json:"min_lamports_per_sig"`
	MaxLamportsPerSignature    uint64 `json:"max_lamports_per_sig"`
	BurnPercent                byte   `json:"burn_percent"`
}

// ManifestEpochScheduleSeed contains the bank epoch schedule serialized in the
// snapshot manifest. Some clusters can expose a divergent EpochSchedule sysvar
// account, so replay uses this bank schedule for epoch/leader/rewards logic.
type ManifestEpochScheduleSeed struct {
	SlotsPerEpoch            uint64 `json:"slots_per_epoch"`
	LeaderScheduleSlotOffset uint64 `json:"leader_schedule_slot_offset"`
	Warmup                   bool   `json:"warmup"`
	FirstNormalEpoch         uint64 `json:"first_normal_epoch"`
	FirstNormalSlot          uint64 `json:"first_normal_slot"`
}

// ManifestBankSettings are bank settings that never change. Mithril does not
// use them, but a validator that starts from a snapshot checks them.
type ManifestBankSettings struct {
	GenesisCreationTime int64      `json:"genesis_creation_time"` // Unix seconds
	HardForks           []HardFork `json:"hard_forks,omitempty"`
}

// HardFork is a slot at which the cluster was restarted, and how many times.
type HardFork struct {
	Slot  uint64 `json:"slot"`
	Count uint64 `json:"count"`
}

// SlotHashEntry represents a single entry in the SlotHashes sysvar
type SlotHashEntry struct {
	Slot uint64 `json:"slot"`
	Hash string `json:"hash"` // base58 encoded
}

// ResumeContext bundles the end-of-slot replay context to continue replay from a slot.
// In rooted-durable mode it is captured as of the last rooted slot (stored in
// MithrilState.LastRootedContext). Epoch stakes live in ComputedEpochStakes, not here.
// AlpenglowFinalityEvidence is one persisted promotion-gate violation: an executed
// block-id contradicting the certificate-finalized block/skip outcome, or a
// certificate conflict (Conflict=true, empty hashes).
type AlpenglowFinalityEvidence struct {
	Slot      uint64 `json:"slot"`
	Executed  string `json:"executed,omitempty"`  // hex block-id
	Finalized string `json:"finalized,omitempty"` // hex block-id
	Skip      bool   `json:"skip,omitempty"`      // finalized ancestry omitted this slot
	Conflict  bool   `json:"conflict,omitempty"`
}

// ReplayDivergenceRecord is one trailing-verifier execution mismatch.
type ReplayDivergenceRecord struct {
	Slot        uint64 `json:"slot"`
	TxIndex     int    `json:"tx_index"`
	TxSignature string `json:"tx_signature,omitempty"`
	Kind        string `json:"kind"`
	Detail      string `json:"detail"`
	RecordedAt  string `json:"recorded_at"`
}

// TransactionStatusCheckpointRef identifies an immutable, content-addressed
// transaction-status checkpoint stored beside AccountsDB. The checkpoint bytes
// deliberately do not ride in ResumeContext: a real 300-root status window is
// tens of megabytes, while every retained fold manifest needs only this small
// reference in order to recover or rewind safely.
//
// The fold manifest carrying this reference is the commit selector. A sidecar
// may be prepared before that manifest is durable, but it is not current until
// a committed manifest references it.
type TransactionStatusCheckpointRef struct {
	Version uint32 `json:"version"`
	Root    uint64 `json:"root"`
	File    string `json:"file"`
	Size    uint64 `json:"size"`
	SHA256  string `json:"sha256"`
}

type ResumeContext struct {
	Slot                       uint64           `json:"slot"`
	Bankhash                   string           `json:"bankhash"`                                // base58
	AlpenglowBlockID           string           `json:"alpenglow_block_id,omitempty"`            // double-merkle identity of Slot
	AlpenglowChainedMerkleRoot string           `json:"alpenglow_chained_merkle_root,omitempty"` // last data-shred root of Slot
	BlockHeight                uint64           `json:"block_height"`
	Epoch                      uint64           `json:"epoch"`
	AcctsLtHash                string           `json:"accts_lt_hash"` // base64
	LamportsPerSignature       uint64           `json:"lamports_per_sig"`
	PrevLamportsPerSig         uint64           `json:"prev_lamports_per_sig"`
	NumSignatures              uint64           `json:"num_signatures"`
	RecentBlockhashes          []BlockhashEntry `json:"recent_blockhashes"`
	EvictedBlockhash           string           `json:"evicted_blockhash"` // base58
	Blockhash                  string           `json:"blockhash"`         // base58
	SlotHashes                 []SlotHashEntry  `json:"slot_hashes"`
	Clock                      string           `json:"clock"` // base64 of the Clock sysvar account data as of the last rooted slot
	Capitalization             uint64           `json:"capitalization"`
	SlotsPerYear               float64          `json:"slots_per_year"`
	InflationInitial           float64          `json:"inflation_initial"`
	InflationTerminal          float64          `json:"inflation_terminal"`
	InflationTaper             float64          `json:"inflation_taper"`
	InflationFoundation        float64          `json:"inflation_foundation"`
	InflationFoundationTerm    float64          `json:"inflation_foundation_term"`
	// TransactionCount is the running chain transaction count as of this slot, so
	// resume and the in-loop fork-switch unwind restore it exactly (getEpochInfo
	// and future bank metadata must not carry a discarded fork's transactions).
	// A pointer so presence is explicit: nil = context predates the field
	// (callers fall back to the snapshot-manifest count and flag the count as
	// approximate); non-nil is exact even when the value is zero (dev genesis).
	TransactionCount *uint64 `json:"transaction_count,omitempty"`
	// TransactionStatusCheckpoint is durability metadata, not execution state.
	// Startup and rewind consume it before replay; ResumeState intentionally does
	// not copy it into the bank execution context.
	TransactionStatusCheckpoint *TransactionStatusCheckpointRef `json:"transaction_status_checkpoint,omitempty"`
	// DelegatedStake is the delegated stake per vote account, summed over
	// stake accounts in the Stake state, in durable state as of Slot. Startup
	// uses it instead of scanning every stake account. nil means the context
	// predates the field or the totals were not tracked, and startup scans.
	DelegatedStake *DelegatedStakeTotals `json:"delegated_stake,omitempty"`
}

// VoteDelegation is one vote account's delegated stake and the number of
// stake accounts delegating it.
type VoteDelegation struct {
	Stake    uint64
	Accounts uint64
}

// DelegatedStakeTotals is a compact encoding of delegations per vote
// account: Votes records of a 32-byte vote account key, an 8-byte stake and
// an 8-byte account count (little-endian), sorted by key, base64-encoded in
// Packed.
type DelegatedStakeTotals struct {
	Votes  int    `json:"votes"`
	Packed string `json:"packed"`
	// IndexKeys and IndexDigest identify the stake pubkey index key set the
	// totals were computed over (an order-independent digest, hex). The index
	// file can hold keys the totals never saw (it is appended before a fold
	// commits and is not cut back by a rewind), so startup uses the totals
	// only when the index it loads has this exact key set.
	IndexKeys   uint64 `json:"index_keys,omitempty"`
	IndexDigest string `json:"index_digest,omitempty"`
}

const delegatedStakeRecordBytes = 32 + 8 + 8

// EncodeDelegatedStake encodes per-vote-account delegations for a resume
// context.
func EncodeDelegatedStake(totals map[[32]byte]VoteDelegation) *DelegatedStakeTotals {
	keys := make([][32]byte, 0, len(totals))
	for key := range totals {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i][:], keys[j][:]) < 0 })
	raw := make([]byte, 0, len(keys)*delegatedStakeRecordBytes)
	for _, key := range keys {
		raw = append(raw, key[:]...)
		raw = binary.LittleEndian.AppendUint64(raw, totals[key].Stake)
		raw = binary.LittleEndian.AppendUint64(raw, totals[key].Accounts)
	}
	return &DelegatedStakeTotals{Votes: len(keys), Packed: base64.StdEncoding.EncodeToString(raw)}
}

// Decode returns the delegations, or an error when the encoding is
// inconsistent.
func (d *DelegatedStakeTotals) Decode() (map[[32]byte]VoteDelegation, error) {
	if d == nil {
		return nil, fmt.Errorf("no delegated stake totals")
	}
	raw, err := base64.StdEncoding.DecodeString(d.Packed)
	if err != nil {
		return nil, fmt.Errorf("decode delegated stake totals: %w", err)
	}
	if d.Votes < 0 || len(raw) != d.Votes*delegatedStakeRecordBytes {
		return nil, fmt.Errorf("delegated stake totals: %d bytes for %d vote accounts", len(raw), d.Votes)
	}
	totals := make(map[[32]byte]VoteDelegation, d.Votes)
	for off := 0; off < len(raw); off += delegatedStakeRecordBytes {
		var key [32]byte
		copy(key[:], raw[off:off+32])
		if _, dup := totals[key]; dup {
			return nil, fmt.Errorf("delegated stake totals: duplicate vote account")
		}
		totals[key] = VoteDelegation{
			Stake:    binary.LittleEndian.Uint64(raw[off+32 : off+40]),
			Accounts: binary.LittleEndian.Uint64(raw[off+40 : off+48]),
		}
	}
	return totals, nil
}

// RepairPeerHint is one remembered repair peer: its identity (repair
// requests are addressed to it) and serve-repair UDP address.
type RepairPeerHint struct {
	Pubkey string `json:"pubkey"` // base58
	Addr   string `json:"addr"`   // host:port
}

var repairPeerHintsProvider atomic.Pointer[func() []RepairPeerHint]

// SetRepairPeerHintsProvider installs fn to supply current repair peer hints
// on every Save; nil removes it. Saves keep the previous hints when fn has
// none (for example right after startup).
func SetRepairPeerHintsProvider(fn func() []RepairPeerHint) {
	if fn == nil {
		repairPeerHintsProvider.Store(nil)
		return
	}
	repairPeerHintsProvider.Store(&fn)
}

// SnapshotInfo contains metadata about a downloaded snapshot file.
type SnapshotInfo struct {
	Path     string `json:"path"`
	Slot     uint64 `json:"slot"`
	BaseSlot uint64 `json:"base_slot,omitempty"` // only for incrementals
}

// LoadState loads the state file from the accountsdb directory.
// Returns nil and no error if the file doesn't exist.
// Handles migration from older schema versions automatically.
func LoadState(accountsDbDir string) (*MithrilState, error) {
	stateFile := filepath.Join(accountsDbDir, StateFileName)

	data, err := os.ReadFile(stateFile)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to read state file: %w", err)
	}

	var state MithrilState
	if err := json.Unmarshal(data, &state); err != nil {
		return nil, fmt.Errorf("failed to parse state file: %w", err)
	}

	if state.StateSchemaVersion == GenesisStateSchemaVersion || state.StateSchemaVersion == GenesisReplayStateSchemaVersion {
		if err := state.ValidateGenesisOrigin(); err != nil {
			return nil, err
		}
	} else if state.StateSchemaVersion == GenesisLiveStateSchemaVersion {
		if err := state.ValidateGenesisLive(); err != nil {
			return nil, err
		}
	} else if state.StateSchemaVersion != CurrentStateSchemaVersion || state.Origin != "" && state.Origin != "snapshot" || state.Genesis != nil {
		return nil, fmt.Errorf("unsupported state schema/origin: version %d, origin %q; use a compatible Mithril binary", state.StateSchemaVersion, state.Origin)
	}

	return &state, nil
}

// Save writes the state to the accountsdb directory.
func (s *MithrilState) Save(accountsDbDir string) error {
	stateFile := filepath.Join(accountsDbDir, StateFileName)
	if provider := repairPeerHintsProvider.Load(); provider != nil {
		if hints := (*provider)(); len(hints) > 0 {
			s.RepairPeerHints = hints
		}
	}

	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal state: %w", err)
	}

	// Full-durability write: tmp + fsync + rename + dir fsync. Atomicity alone
	// (tmp+rename) survives process crashes but a power cut can lose the
	// un-synced rename and revert to the old file. Most state fields self-heal
	// from the fsynced fold manifests at startup, but the epoch stakes saved at
	// an epoch boundary have no other durable home — losing that save would
	// force a snapshot re-bootstrap. Save is called only at rare moments
	// (bootstrap, epoch boundary, shutdown, halt evidence), so the fsyncs are
	// free.
	tmpFile := stateFile + ".tmp"
	f, err := os.OpenFile(tmpFile, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return fmt.Errorf("failed to create state tmp file: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmpFile)
		return fmt.Errorf("failed to write state file: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmpFile)
		return fmt.Errorf("failed to fsync state file: %w", err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmpFile)
		return fmt.Errorf("failed to close state tmp file: %w", err)
	}

	if err := os.Rename(tmpFile, stateFile); err != nil {
		os.Remove(tmpFile)
		return fmt.Errorf("failed to rename state file: %w", err)
	}
	// Make the rename itself durable.
	dir, err := os.Open(accountsDbDir)
	if err != nil {
		return fmt.Errorf("failed to open state directory for fsync: %w", err)
	}
	syncErr := dir.Sync()
	closeErr := dir.Close()
	if syncErr != nil {
		return fmt.Errorf("failed to fsync state directory: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("failed to close state directory: %w", closeErr)
	}

	return nil
}

// IsReady returns true if the state indicates AccountsDB is valid and ready.
func (s *MithrilState) IsReady() bool {
	return s != nil && s.Stage == "ready"
}

// IsCorrupted returns true if the state indicates AccountsDB is corrupted.
func (s *MithrilState) IsCorrupted() bool {
	return s != nil && s.Stage == "corrupted"
}

// MarkCorrupted updates the state file to indicate AccountsDB is corrupted.
// This persists the corruption status so the next startup knows to rebuild.
func (s *MithrilState) MarkCorrupted(accountsDbDir string, reason string) error {
	s.Stage = "corrupted"
	s.CorruptionReason = reason
	s.CorruptionDetectedAt = time.Now()
	return s.Save(accountsDbDir)
}

// ShutdownContext contains the data to persist on graceful shutdown.
// This is passed to UpdateOnShutdown to save the current session state.
type ShutdownContext struct {
	// Current session's run ID (becomes CurrentRunID in state file)
	RunID string

	// Writer info
	WriterVersion string // Semver tag (e.g., "v0.1.0" or "dev")
	WriterCommit  string // Git commit hash
	WriterBranch  string // Git branch name (may be empty if not available)

	// Shutdown reason
	ShutdownReason string // Why the session ended (see ShutdownReason* constants)

	// Epoch of the last replayed slot
	Epoch uint64
	// Block height of the last replayed slot
	BlockHeight uint64

	// LtHash and fee state
	AcctsLtHash          string // base64 encoded
	LamportsPerSignature uint64
	PrevLamportsPerSig   uint64
	NumSignatures        uint64

	// Blockhash context
	RecentBlockhashes []BlockhashEntry // 150 entries, newest first
	EvictedBlockhash  string           // base58 encoded, 151st blockhash
	LastBlockhash     string           // base58 encoded, blockhash of last slot (parent for next)

	// SlotHashes context - vote program uses this to verify slot→hash mappings
	SlotHashes []SlotHashEntry // up to 512 entries, newest first

	// ReplayCtx fields - so resume uses fresh values instead of stale manifest
	Capitalization          uint64  // Total lamports in circulation
	SlotsPerYear            float64 // Slots per year for inflation calc
	InflationInitial        float64
	InflationTerminal       float64
	InflationTaper          float64
	InflationFoundation     float64
	InflationFoundationTerm float64

	// EpochStakes - computed at epoch boundaries, required for leader schedule on resume
	// Key: epoch number, Value: JSON-serialized epoch stakes (as []byte)
	ComputedEpochStakes map[uint64][]byte
}

// UpdateLastSlot updates the last slot and bankhash in the state file.
// This should be called after successfully committing a slot during replay.
func (s *MithrilState) UpdateLastSlot(accountsDbDir string, slot uint64, bankhash []byte) error {
	s.LastSlot = slot
	s.LastBankhash = base58.Encode(bankhash)
	return s.Save(accountsDbDir)
}

// UpdateOnShutdown updates the state file with full shutdown context.
// This handles the run lineage: the current session's RunID becomes CurrentRunID,
// and if this is a resume, the previous CurrentRunID becomes ParentRunID.
func (s *MithrilState) UpdateOnShutdown(accountsDbDir string, slot uint64, bankhash []byte, ctx *ShutdownContext) error {
	s.LastSlot = slot
	s.LastBankhash = base58.Encode(bankhash)
	if ctx != nil {
		s.LastBlockHeight = ctx.BlockHeight
	}

	if ctx != nil {
		// Update run lineage:
		// - If this is first run (RootRunID empty), set RootRunID = CurrentRunID = ctx.RunID
		// - If resuming, ParentRunID = old CurrentRunID, CurrentRunID = ctx.RunID
		if s.RootRunID == "" {
			// First run - this session built AccountsDB from snapshot
			s.RootRunID = ctx.RunID
		}
		if s.CurrentRunID != "" && s.CurrentRunID != ctx.RunID {
			// We're a new session resuming from a previous one
			s.ParentRunID = s.CurrentRunID
		}
		s.CurrentRunID = ctx.RunID

		// Writer info
		s.LastWriterVersion = ctx.WriterVersion
		s.LastWriterCommit = ctx.WriterCommit
		s.LastWriterBranch = ctx.WriterBranch
		s.LastCommit = ctx.WriterCommit // Legacy field

		// Shutdown tracking
		if ctx.ShutdownReason != "" {
			s.LastShutdownReason = ctx.ShutdownReason
			s.LastShutdownAt = time.Now()
		}

		// Position and epoch
		s.LastEpoch = ctx.Epoch
		s.LastBlockHeight = ctx.BlockHeight

		// Resume context - LtHash and fee state
		s.LastAcctsLtHash = ctx.AcctsLtHash
		s.LastLamportsPerSignature = ctx.LamportsPerSignature
		s.LastPrevLamportsPerSig = ctx.PrevLamportsPerSig
		s.LastNumSignatures = ctx.NumSignatures

		// Blockhash context
		s.LastRecentBlockhashes = ctx.RecentBlockhashes
		s.LastEvictedBlockhash = ctx.EvictedBlockhash
		s.LastBlockhash = ctx.LastBlockhash

		// SlotHashes context
		s.LastSlotHashes = ctx.SlotHashes

		// ReplayCtx fields
		s.LastCapitalization = ctx.Capitalization
		s.LastSlotsPerYear = ctx.SlotsPerYear
		s.LastInflationInitial = ctx.InflationInitial
		s.LastInflationTerminal = ctx.InflationTerminal
		s.LastInflationTaper = ctx.InflationTaper
		s.LastInflationFoundation = ctx.InflationFoundation
		s.LastInflationFoundationTerm = ctx.InflationFoundationTerm

		// EpochStakes - convert []byte values to string for JSON storage
		if len(ctx.ComputedEpochStakes) > 0 {
			s.ComputedEpochStakes = make(map[uint64]string, len(ctx.ComputedEpochStakes))
			for epoch, data := range ctx.ComputedEpochStakes {
				s.ComputedEpochStakes[epoch] = string(data)
			}
		}

		// Also update legacy fields for backwards compatibility
		s.LastRunID = ctx.RunID
		s.LastRunAt = time.Now()
	}

	// Ensure schema version is set. A live genesis store keeps its own version,
	// so a binary without genesis support never opens it as a snapshot store.
	if !s.IsGenesisLive() {
		s.StateSchemaVersion = CurrentStateSchemaVersion
	}

	return s.Save(accountsDbDir)
}

// HasResumeData returns true if the state has resume context stored.
// This indicates the state was saved during a graceful shutdown with full context.
func (s *MithrilState) HasResumeData() bool {
	return s != nil && s.LastSlot > 0 && s.LastAcctsLtHash != ""
}

// ClearManifestEpochStakes removes the manifest epoch stakes after they're no longer needed.
// Call it only once the durable state is past the snapshot slot: a restart at the
// snapshot slot reads them.
func (s *MithrilState) ClearManifestEpochStakes() {
	s.ManifestEpochStakes = nil
}

// getWriterCommit returns the writer commit, preferring the new field but falling back to legacy.
func (s *MithrilState) getWriterCommit() string {
	if s.LastWriterCommit != "" {
		return s.LastWriterCommit
	}
	return s.LastCommit // Legacy field fallback
}

// GetResumeSlot returns the slot to resume replay from: the slot after the last
// rooted slot in rooted-durable mode (the in-RAM slots above the last rooted slot
// are lost on restart), else LastSlot+1, else SnapshotSlot+1.
func (s *MithrilState) GetResumeSlot() uint64 {
	if s.HasGenesisRoot() {
		return s.Genesis.NextReplaySlot
	}
	if s.LastRootedSlot > 0 {
		return s.LastRootedSlot + 1
	}
	if s.LastSlot > 0 {
		return s.LastSlot + 1
	}
	return s.SnapshotSlot + 1
}

// DurableHighWater returns the highest slot durably committed: the rooted watermark
// in rooted-durable mode, else the replayed/snapshot slot (legacy).
func (s *MithrilState) DurableHighWater() uint64 {
	if s.LastRootedSlot > 0 {
		return s.LastRootedSlot
	}
	return s.GetCurrentSlot()
}

// GetCurrentSlot returns the most recent slot (LastSlot if replayed, else SnapshotSlot).
func (s *MithrilState) GetCurrentSlot() uint64 {
	if s.LastSlot > 0 {
		return s.LastSlot
	}
	return s.SnapshotSlot
}

// IsStale returns true if the state is significantly behind the given slot.
func (s *MithrilState) IsStale(latestSlot uint64, threshold uint64) bool {
	currentSlot := s.GetCurrentSlot()
	return latestSlot > currentSlot && (latestSlot-currentSlot) > threshold
}

// BankhashGetter is an interface for getting bankhashes by slot.
// This is used for integrity validation without creating import cycles.
type BankhashGetter interface {
	GetBankHashForSlot(slot uint64) ([]byte, error)
}

// ValidateAgainstBankhashDB checks if AccountsDB has been modified beyond state file.
// This detects cases where the process was killed (Ctrl+Z, kill -9) without
// updating the state file, leaving AccountsDB in an inconsistent state.
func (s *MithrilState) ValidateAgainstBankhashDB(bankhashDb BankhashGetter) error {
	if s.HasGenesisRoot() {
		return s.validateGenesisBankhash(bankhashDb)
	}
	// Rooted-durable: the fold meta + manifests are the commit authority (see
	// accountsdb.RecoverFoldState, which reconciles R before this runs).
	// Bankhash rows BEYOND R are legal: fold bankhashes are written NoSync and
	// batches can carry rows for slots above a partially-advanced state file.
	// The only hard check left is that R itself matches.
	if s.LastRootedSlot > 0 {
		rootedBankhash, err := bankhashDb.GetBankHashForSlot(s.LastRootedSlot)
		if err != nil || len(rootedBankhash) == 0 {
			return fmt.Errorf("state file shows last_rooted_slot=%d, but no bankhash found in bankhash_db", s.LastRootedSlot)
		}
		if s.LastRootedBankhash != "" && base58.Encode(rootedBankhash) != s.LastRootedBankhash {
			return fmt.Errorf("rooted bankhash mismatch for slot %d: state file has %s, bankhash_db has %s",
				s.LastRootedSlot, s.LastRootedBankhash, base58.Encode(rootedBankhash))
		}
		return nil
	}

	if s.LastSlot == 0 {
		// No replay happened according to state file
		// Check if bankhash exists for snapshot_slot + 1
		checkSlot := s.SnapshotSlot + 1
		bankhash, err := bankhashDb.GetBankHashForSlot(checkSlot)
		if err == nil && len(bankhash) > 0 {
			return fmt.Errorf("state file shows no replay (last_slot=0), but bankhash_db has entry for slot %d - AccountsDB may be corrupted", checkSlot)
		}
	} else {
		// Replay happened, check for slots beyond last_slot
		checkSlot := s.LastSlot + 1
		bankhash, err := bankhashDb.GetBankHashForSlot(checkSlot)
		if err == nil && len(bankhash) > 0 {
			return fmt.Errorf("state file shows last_slot=%d, but bankhash_db has entry for slot %d - AccountsDB may be corrupted", s.LastSlot, checkSlot)
		}

		// Also verify last_slot's bankhash matches
		expectedBankhash, err := bankhashDb.GetBankHashForSlot(s.LastSlot)
		if err != nil || len(expectedBankhash) == 0 {
			return fmt.Errorf("state file shows last_slot=%d, but no bankhash found in bankhash_db", s.LastSlot)
		}
		if s.LastBankhash != "" && base58.Encode(expectedBankhash) != s.LastBankhash {
			return fmt.Errorf("bankhash mismatch for slot %d: state file has %s, bankhash_db has %s",
				s.LastSlot, s.LastBankhash, base58.Encode(expectedBankhash))
		}
	}
	return nil
}

// NewReadyStateOpts contains options for creating a new ready state.
type NewReadyStateOpts struct {
	SnapshotSlot     uint64
	SnapshotEpoch    uint64
	FullSnapshotPath string
	IncrSnapshotPath string
	IncrBaseSlot     uint64
	IncrSlot         uint64
	BuildMode        string // "auto", "snapshot", "new-snapshot", "accountsdb"
	BuildStartedAt   time.Time
	Cluster          string // canonical cluster name ("mainnet", "testnet", "devnet", or custom); lineage is bound by GenesisHash
	GenesisHash      string // Base58 genesis hash
	WriterVersion    string // Semver tag
	WriterCommit     string // Git commit hash
}

// NewReadyState creates a new state marking the AccountsDB as ready.
func NewReadyState(snapshotSlot uint64, snapshotEpoch uint64, fullSnapshotPath string, incrSnapshotPath string, incrBaseSlot uint64, incrSlot uint64) *MithrilState {
	return NewReadyStateWithOpts(NewReadyStateOpts{
		SnapshotSlot:     snapshotSlot,
		SnapshotEpoch:    snapshotEpoch,
		FullSnapshotPath: fullSnapshotPath,
		IncrSnapshotPath: incrSnapshotPath,
		IncrBaseSlot:     incrBaseSlot,
		IncrSlot:         incrSlot,
	})
}

// NewReadyStateWithOpts creates a new state with full options including cluster and version info.
func NewReadyStateWithOpts(opts NewReadyStateOpts) *MithrilState {
	state := &MithrilState{
		StateSchemaVersion: CurrentStateSchemaVersion,
		Stage:              "ready",
		SnapshotSlot:       opts.SnapshotSlot,
		SnapshotEpoch:      opts.SnapshotEpoch,
		BuildCompleted:     time.Now(),
		BuildStartedAt:     opts.BuildStartedAt,
		BuildMode:          opts.BuildMode,
		Cluster:            opts.Cluster,
		GenesisHash:        opts.GenesisHash,
		LastWriterVersion:  opts.WriterVersion,
		LastWriterCommit:   opts.WriterCommit,
		LastCommit:         opts.WriterCommit, // Also set legacy field
	}

	if opts.FullSnapshotPath != "" {
		state.FullSnapshot = &SnapshotInfo{
			Path: opts.FullSnapshotPath,
			Slot: opts.SnapshotSlot,
		}
	}

	if opts.IncrSnapshotPath != "" {
		state.IncrSnapshot = &SnapshotInfo{
			Path:     opts.IncrSnapshotPath,
			BaseSlot: opts.IncrBaseSlot,
			Slot:     opts.IncrSlot,
		}
	}

	return state
}

// ValidateGenesisHash checks if the stored genesis hash matches the expected value.
// Returns an error if there's a mismatch (prevents mainnet/testnet mixups).
// Returns nil if state has no genesis hash stored (first run after upgrade).
func (s *MithrilState) ValidateGenesisHash(expectedGenesisHash string) error {
	if s.GenesisHash == "" {
		// No genesis hash stored (older state file) - allow but log warning
		return nil
	}
	if s.GenesisHash != expectedGenesisHash {
		return fmt.Errorf("genesis hash mismatch: state has %s, RPC returned %s - refusing to use AccountsDB built for a different cluster",
			s.GenesisHash, expectedGenesisHash)
	}
	return nil
}

// SetClusterInfo updates the cluster and genesis hash in the state.
// Should be called on first run after upgrade if genesis hash is missing.
func (s *MithrilState) SetClusterInfo(cluster, genesisHash string) {
	s.Cluster = cluster
	s.GenesisHash = genesisHash
}

// DeleteState removes the state file from the accountsdb directory.
func DeleteState(accountsDbDir string) error {
	stateFile := filepath.Join(accountsDbDir, StateFileName)
	err := os.Remove(stateFile)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to delete state file: %w", err)
	}
	return nil
}

// ValidateAccountsDbArtifacts checks if expected AccountsDB artifacts exist.
// This provides an extra layer of validation beyond just checking the state file.
func ValidateAccountsDbArtifacts(accountsDbDir string) error {
	return requireArtifacts(accountsDbDir, "mithril_db", "bankhash_db", "accounts", "largest_file_id", "bank_hash", "manifest")
}

func requireArtifacts(accountsDbDir string, requiredFiles ...string) error {
	for _, file := range requiredFiles {
		path := filepath.Join(accountsDbDir, file)
		if _, err := os.Stat(path); err != nil {
			if os.IsNotExist(err) {
				return fmt.Errorf("missing required artifact: %s", file)
			}
			return fmt.Errorf("error checking artifact %s: %w", file, err)
		}
	}

	return nil
}

// CheckAndLoadValidState loads state and validates that AccountsDB is ready.
// Returns (state, nil) if valid, or (nil, nil) if state is invalid/missing.
// Returns (nil, error) only for unexpected errors.
func CheckAndLoadValidState(accountsDbDir string) (*MithrilState, error) {
	state, err := LoadState(accountsDbDir)
	if err != nil {
		mlog.Log.Infof("error loading state file: %v", err)
		return nil, err
	}

	if state == nil {
		mlog.Log.Infof("no state file found in %s", accountsDbDir)
		return nil, nil
	}
	if state.StateSchemaVersion == GenesisReplayStateSchemaVersion {
		return nil, fmt.Errorf("genesis replay store requires manifest-aware replay.OpenGenesisReplay; the state marker only describes the slot-0 anchor")
	}

	// Handle corrupted state with specific logging
	if state.IsCorrupted() {
		mlog.Log.Infof("previous corruption detected: %s", state.CorruptionReason)
		return nil, nil
	}

	if !state.IsReady() {
		mlog.Log.Infof("state file exists but stage is %q (not ready)", state.Stage)
		return nil, nil
	}

	// Extra validation: check that artifacts actually exist
	if state.IsGenesisLive() {
		if err := state.ValidateGenesisLiveArtifacts(accountsDbDir); err != nil {
			return nil, fmt.Errorf("invalid genesis AccountsDB artifacts: %w", err)
		}
	} else if state.HasGenesisRoot() {
		if err := state.ValidateGenesisArtifacts(accountsDbDir); err != nil {
			return nil, fmt.Errorf("invalid genesis AccountsDB artifacts: %w", err)
		}
	} else if err := ValidateAccountsDbArtifacts(accountsDbDir); err != nil {
		mlog.Log.Infof("state file says ready but artifacts invalid: %v", err)
		return nil, nil
	}

	return state, nil
}
