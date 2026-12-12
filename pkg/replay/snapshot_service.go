package replay

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/Overclock-Validator/mithril/pkg/epochstakes"
	"github.com/Overclock-Validator/mithril/pkg/lthash"
	"github.com/Overclock-Validator/mithril/pkg/mlog"
	"github.com/Overclock-Validator/mithril/pkg/rewards"
	"github.com/Overclock-Validator/mithril/pkg/sealevel"
	"github.com/Overclock-Validator/mithril/pkg/snapshot"
	"github.com/Overclock-Validator/mithril/pkg/state"
	bin "github.com/gagliardetto/binary"
	"github.com/gagliardetto/solana-go"
	"github.com/klauspost/compress/zstd"
	"github.com/mr-tron/base58"
	"github.com/zeebo/blake3"
)

const (
	SnapshotTimingTandem      = "tandem"
	SnapshotTimingStaggered   = "staggered"
	SnapshotTimingUnthrottled = "unthrottled"
)

// SnapshotSeedTemplate holds immutable chain/genesis metadata copied once from
// the startup snapshot manifest / state so mid-replay snapshots do not retain the
// full 160+ MiB startup manifest in memory.
type SnapshotSeedTemplate struct {
	TicksPerSlot        uint64
	NsPerSlot           bin.Uint128
	GenesisCreationTime uint64
	HashesPerTick       *uint64
	FeeRateGovernor     sealevel.FeeRateGovernor
	EpochSchedule       sealevel.SysvarEpochSchedule
	Rent                sealevel.SysvarRent
	Inflation           rewards.Inflation
	AccountsDbVersion   uint64
	MaxBlockhashAge     uint64

	InitialSlot           uint64
	InitialBankhash       [32]byte
	InitialSnapshotHash   [32]byte
	InitialCapitalization uint64
	InitialBaseIsDelta    bool
	HasFeeRateGovernor    bool
	HasInflation          bool
}

// NewSnapshotSeedTemplate extracts the lightweight static chain template from the
// startup manifest and MithrilState. Safe when manifest is partially nil.
func NewSnapshotSeedTemplate(manifest *snapshot.SnapshotManifest, st *state.MithrilState) *SnapshotSeedTemplate {
	tpl := &SnapshotSeedTemplate{
		TicksPerSlot:      64,
		NsPerSlot:         bin.Uint128{Lo: 400_000_000},
		AccountsDbVersion: 0,
		MaxBlockhashAge:   300,
		FeeRateGovernor: sealevel.FeeRateGovernor{
			TargetLamportsPerSignature: 10_000,
			TargetSignaturesPerSlot:    20_000,
			MinLamportsPerSignature:    5_000,
			MaxLamportsPerSignature:    100_000,
			BurnPercent:                50,
		},
		EpochSchedule: sealevel.SysvarEpochSchedule{
			SlotsPerEpoch:            432_000,
			LeaderScheduleSlotOffset: 432_000,
		},
		Rent: sealevel.SysvarRent{
			LamportsPerUint8Year: 3_480,
			ExemptionThreshold:   2.0,
			BurnPercent:          50,
		},
		Inflation: rewards.Inflation{
			Initial:        0.08,
			Terminal:       0.015,
			Taper:          0.15,
			FoundationVal:  0.05,
			FoundationTerm: 7,
		},
	}
	if manifest != nil {
		if manifest.AccountsDb != nil {
			tpl.AccountsDbVersion = manifest.AccountsDb.Version
			tpl.InitialSnapshotHash = manifest.AccountsDb.BankHashInfo.SnapshotHash
		}
		if manifest.Bank != nil {
			b := manifest.Bank
			if b.TicksPerSlot > 0 {
				tpl.TicksPerSlot = b.TicksPerSlot
			}
			if b.NsPerSlot.Lo != 0 || b.NsPerSlot.Hi != 0 {
				tpl.NsPerSlot = b.NsPerSlot
			}
			tpl.GenesisCreationTime = b.GenesisCreationTime
			if b.HashesPerTick != nil {
				v := *b.HashesPerTick
				tpl.HashesPerTick = &v
			}
			if b.BlockhashQueue.MaxAge > 0 {
				tpl.MaxBlockhashAge = b.BlockhashQueue.MaxAge
			}
			if b.FeeRateGovernor.TargetLamportsPerSignature > 0 || manifest != nil {
				tpl.FeeRateGovernor = b.FeeRateGovernor
				tpl.HasFeeRateGovernor = true
			}
			if b.EpochSchedule.SlotsPerEpoch > 0 {
				tpl.EpochSchedule = b.EpochSchedule
			}
			if b.RentCollector.Rent.ExemptionThreshold > 0 {
				tpl.Rent = b.RentCollector.Rent
			}
			if b.Inflation.Initial > 0 || b.Inflation.Terminal > 0 || manifest != nil {
				tpl.Inflation = b.Inflation
				tpl.HasInflation = true
			}
			tpl.InitialSlot = b.Slot
			tpl.InitialBankhash = b.Hash
			tpl.InitialCapitalization = b.Capitalization
		}
		if manifest.BankIncrementalSnapshotPersistence != nil || manifest.BootstrapFullSlot > 0 || manifest.BootstrapIncrementalPath != "" {
			tpl.InitialBaseIsDelta = true
		}
	}
	if st != nil {
		if st.IncrSnapshot != nil && (st.IncrSnapshot.Path != "" || st.IncrSnapshot.Slot > 0) {
			// Booted from an incremental snapshot: incremental exports cannot chain onto
			// another incremental snapshot, so wait for a newly generated full base first.
			tpl.InitialBaseIsDelta = true
		}
		if tpl.InitialSlot == 0 && st.SnapshotSlot > 0 {
			tpl.InitialSlot = st.SnapshotSlot
			if manifest == nil {
				// Resuming an existing AccountsDB has no verified local full archive at SnapshotSlot;
				// wait for the first newly generated full before emitting incrementals when fulls are scheduled.
				tpl.InitialBaseIsDelta = true
			}
		}
		if st.LastRootedSlot > tpl.InitialSlot {
			// Resumed AccountsDB already folded past the bootstrap manifest slot; older fold
			// segments may have been compacted away, so force waiting for a new full snapshot.
			tpl.InitialSlot = st.LastRootedSlot
			tpl.InitialBaseIsDelta = true
		}
		if tpl.InitialCapitalization == 0 && st.ManifestCapitalization > 0 {
			tpl.InitialCapitalization = st.ManifestCapitalization
		}
		if tpl.InitialBankhash == ([32]byte{}) && st.ManifestParentBankhash != "" {
			if dec, err := base58.Decode(st.ManifestParentBankhash); err == nil && len(dec) == 32 {
				copy(tpl.InitialBankhash[:], dec)
			}
		}
		if tpl.InitialSnapshotHash == ([32]byte{}) {
			tpl.InitialSnapshotHash = tpl.InitialBankhash
		}
		if st.ManifestEpochSchedule != nil && st.ManifestEpochSchedule.SlotsPerEpoch > 0 {
			tpl.EpochSchedule = sealevel.SysvarEpochSchedule{
				SlotsPerEpoch:            st.ManifestEpochSchedule.SlotsPerEpoch,
				LeaderScheduleSlotOffset: st.ManifestEpochSchedule.LeaderScheduleSlotOffset,
				Warmup:                   st.ManifestEpochSchedule.Warmup,
				FirstNormalEpoch:         st.ManifestEpochSchedule.FirstNormalEpoch,
				FirstNormalSlot:          st.ManifestEpochSchedule.FirstNormalSlot,
			}
		}
		if st.ManifestFeeRateGovernor != nil && !tpl.HasFeeRateGovernor {
			tpl.FeeRateGovernor = sealevel.FeeRateGovernor{
				TargetLamportsPerSignature: st.ManifestFeeRateGovernor.TargetLamportsPerSignature,
				TargetSignaturesPerSlot:    st.ManifestFeeRateGovernor.TargetSignaturesPerSlot,
				MinLamportsPerSignature:    st.ManifestFeeRateGovernor.MinLamportsPerSignature,
				MaxLamportsPerSignature:    st.ManifestFeeRateGovernor.MaxLamportsPerSignature,
				BurnPercent:                st.ManifestFeeRateGovernor.BurnPercent,
			}
			tpl.HasFeeRateGovernor = true
		}
	}
	return tpl
}

// BuildManifestFromFold synthesizes a self-consistent SnapshotManifest for the
// rooted fold boundary captured in ev.
func BuildManifestFromFold(
	seed *SnapshotSeedTemplate,
	ev FoldCommitEvent,
	isIncremental bool,
	baseFullSlot uint64,
	baseFullHash [32]byte,
	baseFullCap uint64,
) (*snapshot.SnapshotManifest, error) {
	if seed == nil {
		return nil, fmt.Errorf("snapshot manifest builder: seed template is nil")
	}
	if ev.Context == nil {
		return nil, fmt.Errorf("snapshot manifest builder: fold event context at slot %d is nil", ev.ThroughSlot)
	}
	ctx := ev.Context
	bankHashBytes, err := base58.Decode(ctx.Bankhash)
	if err != nil || len(bankHashBytes) != 32 {
		return nil, fmt.Errorf("snapshot manifest builder: decode bankhash %q: %w", ctx.Bankhash, err)
	}
	var bankHash [32]byte
	copy(bankHash[:], bankHashBytes)

	ltHashBytes, err := base64.StdEncoding.DecodeString(ctx.AcctsLtHash)
	if err != nil || len(ltHashBytes) != 2048 {
		return nil, fmt.Errorf("snapshot manifest builder: decode ltHash at slot %d (len=%d): %w", ctx.Slot, len(ltHashBytes), err)
	}
	lt := new(lthash.LtHash)
	lt.InitWithHash(ltHashBytes)
	snapshotHash := [32]byte(blake3.Sum256(ltHashBytes))

	var parentSlot uint64
	if ctx.Slot > 0 {
		parentSlot = ctx.Slot - 1
	}
	var parentHash [32]byte
	if len(ctx.SlotHashes) > 0 {
		parentSlot = ctx.SlotHashes[0].Slot
		if dec, derr := base58.Decode(ctx.SlotHashes[0].Hash); derr == nil && len(dec) == 32 {
			copy(parentHash[:], dec)
		}
	}

	// Reconstruct BlockhashQueue so PopulateManifestSeed recovers exact 150
	// RecentBlockhashes newest-first plus the 151st EvictedBlockhash.
	ages := make([]snapshot.HashAgePair, 0, len(ctx.RecentBlockhashes)+1)
	nRecent := len(ctx.RecentBlockhashes)
	var newestHash *[32]byte
	for i, bh := range ctx.RecentBlockhashes {
		dec, derr := base58.Decode(bh.Blockhash)
		if derr != nil || len(dec) != 32 {
			return nil, fmt.Errorf("snapshot manifest builder: invalid recent blockhash %d: %w", i, derr)
		}
		var k [32]byte
		copy(k[:], dec)
		if i == 0 {
			tmp := k
			newestHash = &tmp
		}
		ages = append(ages, snapshot.HashAgePair{
			Key: k,
			Val: snapshot.HashAge{
				FeeCalculator: sealevel.FeeCalculator{LamportsPerSignature: bh.LamportsPerSignature},
				HashIndex:     uint64(nRecent - i),
			},
		})
	}
	if ctx.EvictedBlockhash != "" {
		dec, derr := base58.Decode(ctx.EvictedBlockhash)
		if derr != nil || len(dec) != 32 {
			return nil, fmt.Errorf("snapshot manifest builder: invalid evicted blockhash: %w", derr)
		}
		var evKey [32]byte
		copy(evKey[:], dec)
		if evKey != ([32]byte{}) {
			ages = append(ages, snapshot.HashAgePair{
				Key: evKey,
				Val: snapshot.HashAge{
					FeeCalculator: sealevel.FeeCalculator{LamportsPerSignature: ctx.LamportsPerSignature},
					HashIndex:     0,
				},
			})
		}
	}

	var txCount uint64
	if ctx.TransactionCount != nil {
		txCount = *ctx.TransactionCount
	}
	epoch := ctx.Epoch
	if seed.EpochSchedule.SlotsPerEpoch > 0 {
		epoch = seed.EpochSchedule.GetEpoch(ctx.Slot)
	}
	fg := seed.FeeRateGovernor
	fg.LamportsPerSignature = ctx.LamportsPerSignature
	fg.PrevLamportsPerSignature = ctx.PrevLamportsPerSig

	inf := seed.Inflation
	if ctx.InflationInitial > 0 || ctx.InflationTerminal > 0 {
		inf.Initial = ctx.InflationInitial
		inf.Terminal = ctx.InflationTerminal
		inf.Taper = ctx.InflationTaper
		inf.FoundationVal = ctx.InflationFoundation
		inf.FoundationTerm = ctx.InflationFoundationTerm
	}
	slotsPerYear := ctx.SlotsPerYear
	if slotsPerYear == 0 {
		slotsPerYear = 78_892_314.984
	}

	vesPairs, err := convertEpochSnapshotsToManifest(ev.EpochStakes)
	if err != nil {
		return nil, err
	}

	var hpt *uint64
	if seed.HashesPerTick != nil {
		v := *seed.HashesPerTick
		hpt = &v
	}

	tps := max(seed.TicksPerSlot, 1)

	manifest := &snapshot.SnapshotManifest{
		Bank: &snapshot.DeserializableVersionedBank{
			BlockhashQueue: snapshot.BlockHashVec{
				LastHashIndex: uint64(nRecent),
				LastHash:      newestHash,
				HashAndAge:    ages,
				MaxAge:        max(seed.MaxBlockhashAge, 300),
			},
			Hash:                bankHash,
			ParentHash:          parentHash,
			ParentSlot:          parentSlot,
			TransactionCount:    txCount,
			TickHeight:          (ctx.Slot + 1) * tps,
			SignatureCount:      ctx.NumSignatures,
			Capitalization:      ctx.Capitalization,
			MaxTickHeight:       (ctx.Slot + 1) * tps,
			HashesPerTick:       hpt,
			TicksPerSlot:        tps,
			NsPerSlot:           seed.NsPerSlot,
			GenesisCreationTime: seed.GenesisCreationTime,
			SlotsPerYear:        slotsPerYear,
			Slot:                ctx.Slot,
			Epoch:               epoch,
			BlockHeight:         ctx.BlockHeight,
			FeeCalculator:       sealevel.FeeCalculator{LamportsPerSignature: ctx.LamportsPerSignature},
			FeeRateGovernor:     fg,
			RentCollector: snapshot.RentCollector{
				Epoch:         epoch,
				EpochSchedule: seed.EpochSchedule,
				SlotsPerYear:  slotsPerYear,
				Rent:          seed.Rent,
			},
			EpochSchedule: seed.EpochSchedule,
			Inflation:     inf,
			Stakes: snapshot.Stakes{
				Epoch: epoch,
			},
			// Agave sets Bank::is_delta whenever processed_transactions_count > 0 (!bank.is_empty()),
			// independent of whether the archive is full or incremental.
			IsDelta: txCount > 0,
		},
		AccountsDb: &snapshot.AccountsDbFields{
			// Leave Storages empty (Agave 4.4 layout supported by BuildAccountsDbPaths).
			Version: seed.AccountsDbVersion,
			Slot:    ctx.Slot,
			BankHashInfo: snapshot.BankHashInfo{
				Hash:         bankHash,
				SnapshotHash: snapshotHash,
			},
		},
		LamportsPerSignature: ctx.LamportsPerSignature,
		VersionedEpochStakes: vesPairs,
		LtHash:               lt,
	}
	if isIncremental {
		manifest.BankIncrementalSnapshotPersistence = &snapshot.BankIncrementalSnapshotPersistence{
			FullSlot:                  baseFullSlot,
			FullHash:                  solana.PublicKeyFromBytes(baseFullHash[:]),
			FullCapitalization:        baseFullCap,
			IncrementalHash:           solana.PublicKeyFromBytes(snapshotHash[:]),
			IncrementalCapitalization: ctx.Capitalization,
		}
	}
	return manifest, nil
}

func convertEpochSnapshotsToManifest(snaps []epochstakes.Snapshot) ([]snapshot.VersionedEpochStakesPair, error) {
	if len(snaps) == 0 {
		return nil, fmt.Errorf("snapshot manifest builder: no epoch stakes snapshots supplied")
	}
	ordered := make([]epochstakes.Snapshot, len(snaps))
	copy(ordered, snaps)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Epoch < ordered[j].Epoch })

	out := make([]snapshot.VersionedEpochStakesPair, 0, len(ordered))
	for _, es := range ordered {
		votePairs := make([]snapshot.VoteAccountsPair, 0, len(es.VoteAccounts))
		byNode := make(map[solana.PublicKey]*snapshot.NodeVoteAccounts)
		pks := make([]solana.PublicKey, 0, len(es.VoteAccounts))
		for pk := range es.VoteAccounts {
			pks = append(pks, pk)
		}
		sort.Slice(pks, func(i, j int) bool { return bytes.Compare(pks[i][:], pks[j][:]) < 0 })
		for _, pk := range pks {
			va := es.VoteAccounts[pk]
			if va == nil {
				return nil, fmt.Errorf("snapshot manifest builder: epoch %d vote account %s is nil", es.Epoch, pk)
			}
			if va.BlockRevenueCollector == nil {
				return nil, fmt.Errorf("snapshot manifest builder: epoch %d vote account %s missing historical BlockRevenueCollector", es.Epoch, pk)
			}
			if va.InflationRewardsCommissionBps == nil {
				return nil, fmt.Errorf("snapshot manifest builder: epoch %d vote account %s missing historical InflationRewardsCommissionBps", es.Epoch, pk)
			}
			stake := es.Stakes[pk]
			if va.NodePubkey != (solana.PublicKey{}) {
				nva := byNode[va.NodePubkey]
				if nva == nil {
					nva = &snapshot.NodeVoteAccounts{}
					byNode[va.NodePubkey] = nva
				}
				nva.VoteAccounts = append(nva.VoteAccounts, pk)
				nva.TotalStake += stake
			}
			var bls *[48]byte
			if va.BlsPubkeyCompressed != nil {
				cp := *va.BlsPubkeyCompressed
				bls = &cp
			}
			collector := *va.BlockRevenueCollector
			comm := *va.InflationRewardsCommissionBps
			votePairs = append(votePairs, snapshot.VoteAccountsPair{
				Key:   pk,
				Stake: stake,
				Value: snapshot.VoteAccount{
					Lamports:                      va.Lamports,
					NodePubkey:                    va.NodePubkey,
					BlsPubkeyCompressed:           bls,
					BlockRevenueCollector:         &collector,
					InflationRewardsCommissionBps: &comm,
					LastTimestampTs:               va.LastTimestampTs,
					LastTimestampSlot:             va.LastTimestampSlot,
					Owner:                         va.Owner,
					Executable:                    va.Executable,
					RentEpoch:                     va.RentEpoch,
				},
			})
		}
		ep := es.Epoch
		nodeKeys := make([]solana.PublicKey, 0, len(byNode))
		for nk := range byNode {
			nodeKeys = append(nodeKeys, nk)
		}
		sort.Slice(nodeKeys, func(i, j int) bool { return bytes.Compare(nodeKeys[i][:], nodeKeys[j][:]) < 0 })
		nodePairs := make([]snapshot.NodeVoteAccountsPair, 0, len(nodeKeys))
		for _, nk := range nodeKeys {
			nodePairs = append(nodePairs, snapshot.NodeVoteAccountsPair{
				Key: nk,
				Val: *byNode[nk],
			})
		}
		out = append(out, snapshot.VersionedEpochStakesPair{
			Epoch: ep,
			Val: snapshot.VersionedEpochStakes{
				TotalStake: es.TotalStake,
				Stakes: snapshot.Stake{
					Epoch:        ep,
					VoteAccounts: votePairs,
				},
				NodeIdToVoteAccounts: nodePairs,
			},
		})
	}
	return out, nil
}

// SnapshotScheduleConfig configures background fold-tandem snapshot generation.
type SnapshotScheduleConfig struct {
	Enabled             bool
	OutputDir           string
	AcctsDb             *accountsdb.AccountsDb
	Seed                *SnapshotSeedTemplate
	FullEveryFolds      int
	IncrEveryFolds      int
	FullIntervalSlots   uint64 // slot-based trigger (e.g. 25000); immune to FoldMaxBytes early folds
	IncrIntervalSlots   uint64 // slot-based trigger (e.g. 1000); aligns 1k incremental rhythm cleanly
	TimingMode          string // tandem | staggered | unthrottled
	MaxWriteMBps        int64
	ZstdConcurrency     int
	ReadWorkers         int
	KeepFull            int    // service-owned full snapshot chains to retain on disk (default 2)
	MaxIncrBaseAgeSlots uint64 // max slots a base full pin stays anchored if full rotation fails
	LogErrors           bool
}

const (
	defaultKeepFullSnapshots = 2
	defaultMaxIncrBaseAge    = uint64(50_000)
	maxRetainedServiceErrors = 64
	maxServiceWorkersLimit   = 16
)

// SnapshotServiceReport summarizes all snapshot archives produced during a run.
type SnapshotServiceReport struct {
	FoldsObserved int
	FullBuilt     int
	IncrBuilt     int
	FullBusySkips int
	IncrBusySkips int
	Errors        []string
	Archives      []*snapshot.SnapshotWriteStats
}

type queuedSnapshotJob struct {
	isIncr             bool
	event              FoldCommitEvent
	boundary           *accountsdb.SnapshotBoundary
	pendingIncrBase    uint64
	hasPendingIncrBase bool
	baseSlot           uint64
	baseHash           [32]byte
	baseCap            uint64
	prevTrigSlot       uint64
}

// SnapshotService orchestrates full and incremental snapshot archives off the
// replay loop using fold-boundary pinning and configurable concurrency/pacing.
type SnapshotService struct {
	cfg SnapshotScheduleConfig

	parentCtx context.Context
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup

	fullCh chan queuedSnapshotJob
	incrCh chan queuedSnapshotJob
	sendMu sync.RWMutex
	closed bool

	mu                   sync.Mutex
	foldsObserved        int
	lastFoldSlot         uint64
	hasBaseFull          bool
	baseFullSlot         uint64
	baseFullHash         [32]byte
	baseFullSnapshotHash [32]byte
	baseFullCap          uint64
	lastFullTrigSlot     uint64
	lastIncrTrigSlot     uint64
	fullBusySkips        int
	incrBusySkips        int
	archives             []*snapshot.SnapshotWriteStats
	errors               []string
	fullInFlight         atomic.Bool
	incrInFlight         atomic.Bool
	aborted              atomic.Bool
	pinnedIncrBase       uint64
	hasPinnedIncrBase    bool
}

// NewSnapshotService starts background workers configured by cfg. Call Drain()
// or AbortAndDrain() before closing AccountsDb.
func NewSnapshotService(parent context.Context, cfg SnapshotScheduleConfig) *SnapshotService {
	if parent == nil {
		parent = context.Background()
	}
	if cfg.TimingMode == "" {
		cfg.TimingMode = SnapshotTimingTandem
	}
	if cfg.KeepFull <= 0 {
		cfg.KeepFull = defaultKeepFullSnapshots
	}
	if cfg.MaxIncrBaseAgeSlots == 0 {
		if cfg.FullIntervalSlots > 0 {
			cfg.MaxIncrBaseAgeSlots = max(cfg.FullIntervalSlots*2, defaultMaxIncrBaseAge)
		} else {
			cfg.MaxIncrBaseAgeSlots = defaultMaxIncrBaseAge
		}
	}
	ctx, cancel := context.WithCancel(parent)
	hasIncrSchedule := cfg.IncrEveryFolds > 0 || cfg.IncrIntervalSlots > 0
	var hasBaseFull bool
	var baseSlot uint64
	var trigSlot uint64
	var baseHash [32]byte
	var baseSnapshotHash [32]byte
	var baseCap uint64
	if cfg.Seed != nil {
		trigSlot = cfg.Seed.InitialSlot
		if cfg.Seed.InitialBaseIsDelta {
			mlog.Log.Infof("snapshot builder: startup state is an incremental delta (slot=%d); incremental exports will wait for a generated full snapshot", cfg.Seed.InitialSlot)
		} else {
			hasBaseFull = true
			baseSlot = cfg.Seed.InitialSlot
			baseHash = cfg.Seed.InitialBankhash
			baseSnapshotHash = cfg.Seed.InitialSnapshotHash
			if baseSnapshotHash == ([32]byte{}) {
				baseSnapshotHash = baseHash
			}
			baseCap = cfg.Seed.InitialCapitalization
		}
	}
	hasFullSchedule := cfg.FullEveryFolds > 0 || cfg.FullIntervalSlots > 0
	if hasIncrSchedule && !hasFullSchedule && !hasBaseFull {
		mlog.Log.Warnf("snapshot builder: incremental-only schedule started on a delta/empty base with no full schedule; waiting/skipping incrementals")
	}
	s := &SnapshotService{
		cfg:                  cfg,
		parentCtx:            parent,
		ctx:                  ctx,
		cancel:               cancel,
		fullCh:               make(chan queuedSnapshotJob, 2),
		incrCh:               make(chan queuedSnapshotJob, 4),
		hasBaseFull:          hasBaseFull,
		baseFullSlot:         baseSlot,
		baseFullHash:         baseHash,
		baseFullSnapshotHash: baseSnapshotHash,
		baseFullCap:          baseCap,
		lastFullTrigSlot:     trigSlot,
		lastIncrTrigSlot:     trigSlot,
	}
	if hasIncrSchedule && hasBaseFull && cfg.AcctsDb != nil {
		cfg.AcctsDb.AddSnapshotIncrBase(baseSlot)
		s.pinnedIncrBase = baseSlot
		s.hasPinnedIncrBase = true
	}
	s.wg.Add(2)
	go s.runWorker(s.fullCh, &s.fullInFlight)
	go s.runWorker(s.incrCh, &s.incrInFlight)
	return s
}

// OutputDir returns the directory where snapshot archives are written.
func (s *SnapshotService) OutputDir() string {
	if s == nil {
		return ""
	}
	return s.cfg.OutputDir
}

// OnFoldCommitted is meant to wire into ConsensusOpts.OnRootedFoldCommitted. It
// pins the fold boundary and leaves full file enumeration to the worker.
func (s *SnapshotService) OnFoldCommitted(ev FoldCommitEvent) {
	if s == nil || !s.cfg.Enabled || s.cfg.AcctsDb == nil {
		return
	}
	if ev.Context == nil {
		s.recordError(fmt.Errorf("snapshot builder: fold at slot %d has nil context", ev.ThroughSlot))
		return
	}
	if ev.Context.Slot != ev.ThroughSlot {
		s.recordError(fmt.Errorf("snapshot builder: fold context slot %d != throughSlot %d", ev.Context.Slot, ev.ThroughSlot))
		return
	}

	s.mu.Lock()
	nextFoldNum := s.foldsObserved + 1
	wantFull := s.cfg.FullEveryFolds > 0 && nextFoldNum%s.cfg.FullEveryFolds == 0
	if !wantFull && s.cfg.FullIntervalSlots > 0 && ev.ThroughSlot > s.lastFullTrigSlot &&
		ev.ThroughSlot-s.lastFullTrigSlot >= s.cfg.FullIntervalSlots {
		wantFull = true
	}
	wantIncr := s.cfg.IncrEveryFolds > 0 && nextFoldNum%s.cfg.IncrEveryFolds == 0
	if !wantIncr && s.cfg.IncrIntervalSlots > 0 && ev.ThroughSlot > s.lastIncrTrigSlot &&
		ev.ThroughSlot-s.lastIncrTrigSlot >= s.cfg.IncrIntervalSlots {
		wantIncr = true
	}
	if wantFull {
		wantIncr = false
	}
	if s.foldsObserved > 0 && ev.ThroughSlot <= s.lastFoldSlot &&
		(wantFull || wantIncr || (s.hasBaseFull && ev.ThroughSlot <= s.baseFullSlot)) {
		last := s.lastFoldSlot
		s.mu.Unlock()
		s.recordError(fmt.Errorf("snapshot builder: non-monotonic fold slot %d <= %d", ev.ThroughSlot, last))
		return
	}
	s.foldsObserved = nextFoldNum
	if ev.ThroughSlot > s.lastFoldSlot {
		s.lastFoldSlot = ev.ThroughSlot
	}
	foldNum := s.foldsObserved

	if s.hasBaseFull && s.cfg.MaxIncrBaseAgeSlots > 0 && ev.ThroughSlot > s.baseFullSlot &&
		ev.ThroughSlot-s.baseFullSlot > s.cfg.MaxIncrBaseAgeSlots {
		mlog.Log.Warnf("snapshot builder: releasing stale incremental base slot %d (age %d > max %d) so compaction is not blocked",
			s.baseFullSlot, ev.ThroughSlot-s.baseFullSlot, s.cfg.MaxIncrBaseAgeSlots)
		if s.hasPinnedIncrBase && s.cfg.AcctsDb != nil {
			s.cfg.AcctsDb.ReleaseSnapshotIncrBase(s.pinnedIncrBase)
			s.hasPinnedIncrBase = false
			s.pinnedIncrBase = 0
		}
		s.hasBaseFull = false
		s.baseFullSlot = 0
		s.baseFullHash = [32]byte{}
		s.baseFullSnapshotHash = [32]byte{}
		s.baseFullCap = 0
	}

	hasBaseFull := s.hasBaseFull
	baseSlot := s.baseFullSlot
	baseHash := s.baseFullSnapshotHash
	if baseHash == ([32]byte{}) {
		baseHash = s.baseFullHash
	}
	baseCap := s.baseFullCap
	hasIncrSchedule := s.cfg.IncrEveryFolds > 0 || s.cfg.IncrIntervalSlots > 0

	wantIncr = wantIncr && hasBaseFull && ev.ThroughSlot > baseSlot
	if (wantFull || wantIncr) && ev.StatusSnapshot == nil {
		s.mu.Unlock()
		s.recordError(fmt.Errorf("snapshot builder: fold at slot %d has nil transaction status snapshot", ev.ThroughSlot))
		return
	}

	var holdIncrBase uint64
	var heldIncrBase bool
	if wantIncr {
		s.cfg.AcctsDb.AddSnapshotIncrBase(baseSlot)
		holdIncrBase = baseSlot
		heldIncrBase = true
	}
	s.mu.Unlock()
	if heldIncrBase {
		defer s.cfg.AcctsDb.ReleaseSnapshotIncrBase(holdIncrBase)
	}

	if wantFull {
		if !s.fullInFlight.CompareAndSwap(false, true) {
			s.mu.Lock()
			s.fullBusySkips++
			s.mu.Unlock()
		} else {
			boundary, err := s.cfg.AcctsDb.BeginFullSnapshotPin(ev.ThroughSlot)
			if err != nil {
				s.fullInFlight.Store(false)
				s.recordError(fmt.Errorf("fold %d pin full at slot %d: %w", foldNum, ev.ThroughSlot, err))
			} else {
				var pendingIncrBase uint64
				var hasPendingIncrBase bool
				if hasIncrSchedule {
					s.cfg.AcctsDb.AddSnapshotIncrBase(ev.ThroughSlot)
					pendingIncrBase = ev.ThroughSlot
					hasPendingIncrBase = true
				}
				s.mu.Lock()
				prevFullTrig := s.lastFullTrigSlot
				if ev.ThroughSlot > s.lastFullTrigSlot {
					s.lastFullTrigSlot = ev.ThroughSlot
				}
				s.mu.Unlock()
				job := queuedSnapshotJob{
					isIncr:             false,
					event:              ev,
					boundary:           boundary,
					pendingIncrBase:    pendingIncrBase,
					hasPendingIncrBase: hasPendingIncrBase,
					prevTrigSlot:       prevFullTrig,
				}
				enqueued := false
				s.sendMu.RLock()
				if !s.closed {
					select {
					case s.fullCh <- job:
						enqueued = true
					default:
					}
				}
				s.sendMu.RUnlock()
				if !enqueued {
					s.fullInFlight.Store(false)
					boundary.Release()
					if hasPendingIncrBase {
						s.cfg.AcctsDb.ReleaseSnapshotIncrBase(pendingIncrBase)
					}
					s.mu.Lock()
					if s.lastFullTrigSlot == ev.ThroughSlot {
						s.lastFullTrigSlot = prevFullTrig
					}
					s.fullBusySkips++
					s.mu.Unlock()
				}
			}
		}
	}

	if wantIncr {
		if !s.incrInFlight.CompareAndSwap(false, true) {
			s.mu.Lock()
			s.incrBusySkips++
			s.mu.Unlock()
		} else {
			boundary, err := s.cfg.AcctsDb.PinFoldSegmentsSince(baseSlot, ev.ThroughSlot)
			if err != nil {
				s.incrInFlight.Store(false)
				s.recordError(fmt.Errorf("fold %d pin incremental (%d..%d]: %w", foldNum, baseSlot, ev.ThroughSlot, err))
			} else {
				s.mu.Lock()
				prevIncrTrig := s.lastIncrTrigSlot
				if ev.ThroughSlot > s.lastIncrTrigSlot {
					s.lastIncrTrigSlot = ev.ThroughSlot
				}
				s.mu.Unlock()
				job := queuedSnapshotJob{
					isIncr:       true,
					event:        ev,
					boundary:     boundary,
					baseSlot:     baseSlot,
					baseHash:     baseHash,
					baseCap:      baseCap,
					prevTrigSlot: prevIncrTrig,
				}
				enqueued := false
				s.sendMu.RLock()
				if !s.closed {
					select {
					case s.incrCh <- job:
						enqueued = true
					default:
					}
				}
				s.sendMu.RUnlock()
				if !enqueued {
					s.incrInFlight.Store(false)
					boundary.Release()
					s.mu.Lock()
					if s.lastIncrTrigSlot == ev.ThroughSlot {
						s.lastIncrTrigSlot = prevIncrTrig
					}
					s.incrBusySkips++
					s.mu.Unlock()
				}
			}
		}
	}
}

func (s *SnapshotService) runWorker(ch <-chan queuedSnapshotJob, inFlight *atomic.Bool) {
	defer s.wg.Done()
	for job := range ch {
		s.executeJob(job)
		inFlight.Store(false)
	}
}

func (s *SnapshotService) rollbackTriggerWatermark(job queuedSnapshotJob) {
	s.mu.Lock()
	if job.isIncr {
		if s.lastIncrTrigSlot == job.event.ThroughSlot {
			s.lastIncrTrigSlot = job.prevTrigSlot
		}
	} else {
		if s.lastFullTrigSlot == job.event.ThroughSlot {
			s.lastFullTrigSlot = job.prevTrigSlot
		}
	}
	s.mu.Unlock()
}

func (s *SnapshotService) executeJob(job queuedSnapshotJob) {
	defer job.boundary.Release()
	if job.hasPendingIncrBase && s.cfg.AcctsDb != nil {
		defer s.cfg.AcctsDb.ReleaseSnapshotIncrBase(job.pendingIncrBase)
	}

	isCanceledExpected := func(err error) bool {
		return errors.Is(err, context.Canceled) && (s.aborted.Load() || s.ctx.Err() != nil)
	}

	if err := job.boundary.Resolve(s.ctx); err != nil {
		if !isCanceledExpected(err) {
			s.rollbackTriggerWatermark(job)
			s.recordError(err)
		}
		return
	}
	manifest, err := BuildManifestFromFold(s.cfg.Seed, job.event, job.isIncr, job.baseSlot, job.baseHash, job.baseCap)
	if err != nil {
		if !isCanceledExpected(err) {
			s.rollbackTriggerWatermark(job)
			s.recordError(err)
		}
		return
	}
	exporter, ok := job.event.StatusSnapshot.(AgaveTransactionStatusExporter)
	if !ok {
		s.rollbackTriggerWatermark(job)
		s.recordError(fmt.Errorf("snapshot builder: fold at slot %d status snapshot does not support snapshot export", job.event.ThroughSlot))
		return
	}
	statusDeltas := exporter.ToAgaveSlotDeltas()
	if _, verr := ValidateAgaveStatusSnapshotDeltas(statusDeltas, job.event.ThroughSlot); verr != nil {
		s.rollbackTriggerWatermark(job)
		s.recordError(fmt.Errorf("snapshot builder: transaction status snapshot at slot %d is not replay-eligible: %w", job.event.ThroughSlot, verr))
		return
	}

	opts := s.buildWriteOptions(job.isIncr)
	var baseSlotForArchive uint64
	if job.isIncr {
		baseSlotForArchive = job.baseSlot
	}
	stats, err := snapshot.WriteSnapshotArchive(s.ctx, snapshot.SnapshotBuildSpec{
		Manifest:            manifest,
		StatusCache:         statusDeltas,
		Boundary:            job.boundary,
		OutputDir:           s.cfg.OutputDir,
		IncrementalBaseSlot: baseSlotForArchive,
		IsIncremental:       job.isIncr,
		Options:             opts,
	})
	if err != nil {
		if !isCanceledExpected(err) {
			s.rollbackTriggerWatermark(job)
			s.recordError(err)
		}
		return
	}

	var toRemove []*snapshot.SnapshotWriteStats
	s.mu.Lock()
	s.archives = append(s.archives, stats)
	hasIncr := s.cfg.IncrEveryFolds > 0 || s.cfg.IncrIntervalSlots > 0
	if !job.isIncr && (!s.hasBaseFull || stats.Slot >= s.baseFullSlot) {
		s.hasBaseFull = true
		s.baseFullSlot = stats.Slot
		s.baseFullHash = manifest.Bank.Hash
		if manifest.AccountsDb != nil {
			s.baseFullSnapshotHash = manifest.AccountsDb.BankHashInfo.SnapshotHash
		}
		if s.baseFullSnapshotHash == ([32]byte{}) {
			s.baseFullSnapshotHash = s.baseFullHash
		}
		s.baseFullCap = manifest.Bank.Capitalization
		if s.lastIncrTrigSlot < stats.Slot {
			s.lastIncrTrigSlot = stats.Slot
		}
		if hasIncr && s.cfg.AcctsDb != nil {
			oldPinned := s.pinnedIncrBase
			wasPinned := s.hasPinnedIncrBase
			s.cfg.AcctsDb.AddSnapshotIncrBase(stats.Slot)
			s.pinnedIncrBase = stats.Slot
			s.hasPinnedIncrBase = true
			if wasPinned && oldPinned != stats.Slot {
				s.cfg.AcctsDb.ReleaseSnapshotIncrBase(oldPinned)
			}
		}
		toRemove = s.pruneRetainedArchivesLocked()
	}
	s.mu.Unlock()

	for _, rm := range toRemove {
		if err := os.Remove(rm.Path); err != nil && !os.IsNotExist(err) {
			mlog.Log.Warnf("snapshot builder: prune old archive %s: %v", rm.Path, err)
		}
	}

	kind := "full"
	acctsLabel := "n/a"
	if job.isIncr {
		kind = fmt.Sprintf("incremental (base=%d)", job.baseSlot)
		acctsLabel = strconv.FormatInt(stats.AccountsWritten, 10)
	}
	mlog.Log.Infof("snapshot archive ready [%s]: slot=%d size=%.2fMiB raw=%.2fMiB accts=%s files=%d yields=%d dur=%s path=%s",
		kind, stats.Slot, float64(stats.ArchiveBytes)/(1<<20), float64(stats.RawPayloadBytes)/(1<<20),
		acctsLabel, stats.AccountFiles, stats.FoldYields, stats.Duration.Round(time.Millisecond), stats.Path)
}

func (s *SnapshotService) pruneRetainedArchivesLocked() []*snapshot.SnapshotWriteStats {
	keepFull := s.cfg.KeepFull
	if keepFull <= 0 {
		keepFull = defaultKeepFullSnapshots
	}
	var fullSlots []uint64
	seenFull := make(map[uint64]struct{})
	for _, a := range s.archives {
		if !a.IsIncremental {
			if _, ok := seenFull[a.Slot]; !ok {
				seenFull[a.Slot] = struct{}{}
				fullSlots = append(fullSlots, a.Slot)
			}
		}
	}
	if len(fullSlots) <= keepFull {
		return nil
	}
	sort.Slice(fullSlots, func(i, j int) bool { return fullSlots[i] > fullSlots[j] })
	retainFull := make(map[uint64]struct{}, keepFull)
	for i := 0; i < keepFull && i < len(fullSlots); i++ {
		retainFull[fullSlots[i]] = struct{}{}
	}
	if s.hasBaseFull {
		retainFull[s.baseFullSlot] = struct{}{}
	}
	var kept []*snapshot.SnapshotWriteStats
	var removed []*snapshot.SnapshotWriteStats
	for _, a := range s.archives {
		keep := false
		if !a.IsIncremental {
			_, keep = retainFull[a.Slot]
		} else {
			_, keep = retainFull[a.BaseSlot]
		}
		if keep {
			kept = append(kept, a)
		} else {
			removed = append(removed, a)
		}
	}
	s.archives = kept
	return removed
}

func (s *SnapshotService) buildWriteOptions(isIncr bool) snapshot.SnapshotWriteOptions {
	var maxWriteBytes int64
	if s.cfg.MaxWriteMBps > 0 {
		if s.cfg.MaxWriteMBps >= math.MaxInt64>>20 {
			maxWriteBytes = math.MaxInt64
		} else {
			maxWriteBytes = s.cfg.MaxWriteMBps << 20
		}
	}
	readWorkers := min(s.cfg.ReadWorkers, maxServiceWorkersLimit)
	opts := snapshot.SnapshotWriteOptions{
		ZstdLevel:           zstd.SpeedFastest,
		MaxWriteBytesPerSec: maxWriteBytes,
		ReadWorkers:         readWorkers,
	}
	switch s.cfg.TimingMode {
	case SnapshotTimingUnthrottled:
		opts.MaxWriteBytesPerSec = 0
		opts.IsFoldBusy = nil
		opts.ZstdConcurrency = 4
		if opts.ReadWorkers <= 0 {
			opts.ReadWorkers = 4
		}
	case SnapshotTimingStaggered:
		if s.cfg.AcctsDb != nil {
			opts.IsFoldBusy = s.cfg.AcctsDb.IsFoldDiskBusy
		}
		if isIncr {
			opts.ZstdConcurrency = 1
		} else {
			opts.ZstdConcurrency = 2
			if opts.ReadWorkers <= 0 {
				opts.ReadWorkers = 2
			}
		}
	default: // tandem: rate-paced parallel execution without yielding full writes
		opts.IsFoldBusy = nil
		if isIncr {
			opts.ZstdConcurrency = 1
		} else {
			opts.ZstdConcurrency = 2
			if opts.ReadWorkers <= 0 {
				opts.ReadWorkers = 2
			}
		}
	}
	if s.cfg.ZstdConcurrency > 0 {
		opts.ZstdConcurrency = min(s.cfg.ZstdConcurrency, maxServiceWorkersLimit)
	}
	return opts
}

func (s *SnapshotService) recordError(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if len(s.errors) >= maxRetainedServiceErrors {
		copy(s.errors, s.errors[1:])
		s.errors[len(s.errors)-1] = err.Error()
	} else {
		s.errors = append(s.errors, err.Error())
	}
	s.mu.Unlock()
	if s.cfg.LogErrors {
		mlog.Log.Errorf("snapshot builder error: %v", err)
	}
}

// Drain closes queues and waits for all enqueued snapshot builds to finish and
// release their AccountsDB file pins before returning.
func (s *SnapshotService) Drain() SnapshotServiceReport {
	return s.drain(false)
}

// AbortAndDrain cancels any in-progress snapshot build (removing partial temp
// files), closes queues, and waits for workers to release AccountsDB pins.
func (s *SnapshotService) AbortAndDrain() SnapshotServiceReport {
	return s.drain(true)
}

func (s *SnapshotService) drain(abort bool) SnapshotServiceReport {
	if s == nil {
		return SnapshotServiceReport{}
	}
	if abort {
		s.aborted.Store(true)
		s.cancel()
	}
	s.sendMu.Lock()
	if !s.closed {
		s.closed = true
		close(s.fullCh)
		close(s.incrCh)
	}
	s.sendMu.Unlock()
	s.wg.Wait()
	s.cancel()

	s.mu.Lock()
	if s.hasPinnedIncrBase && s.cfg.AcctsDb != nil {
		s.cfg.AcctsDb.ReleaseSnapshotIncrBase(s.pinnedIncrBase)
		s.hasPinnedIncrBase = false
		s.pinnedIncrBase = 0
	}
	rep := SnapshotServiceReport{
		FoldsObserved: s.foldsObserved,
		FullBusySkips: s.fullBusySkips,
		IncrBusySkips: s.incrBusySkips,
		Errors:        append([]string(nil), s.errors...),
		Archives:      append([]*snapshot.SnapshotWriteStats(nil), s.archives...),
	}
	for _, a := range s.archives {
		if a.IsIncremental {
			rep.IncrBuilt++
		} else {
			rep.FullBuilt++
		}
	}
	s.mu.Unlock()
	return rep
}

// AbortForRewind cancels in-flight snapshot builds and waits for workers to
// release all file/slot pins before AccountsDB executes a fork-switch rewind.
func (s *SnapshotService) AbortForRewind() {
	if s == nil {
		return
	}
	s.aborted.Store(true)
	s.cancel()
	s.sendMu.Lock()
	if !s.closed {
		s.closed = true
		close(s.fullCh)
		close(s.incrCh)
	}
	s.sendMu.Unlock()
	s.wg.Wait()
}

// RestartAfterRewind discards any snapshot chain state anchored above newThrough,
// removes service-owned archive files from abandoned fork slots > newThrough,
// and restarts worker goroutines on fresh channels after a fork-switch rewind.
func (s *SnapshotService) RestartAfterRewind(newThrough uint64) {
	if s == nil {
		return
	}
	s.sendMu.Lock()
	s.mu.Lock()
	if s.baseFullSlot > newThrough {
		s.hasBaseFull = false
		s.baseFullSlot = 0
		s.baseFullHash = [32]byte{}
		s.baseFullSnapshotHash = [32]byte{}
		s.baseFullCap = 0
		if s.hasPinnedIncrBase && s.cfg.AcctsDb != nil {
			s.cfg.AcctsDb.ReleaseSnapshotIncrBase(s.pinnedIncrBase)
			s.hasPinnedIncrBase = false
			s.pinnedIncrBase = 0
		}
	} else if s.hasPinnedIncrBase && s.pinnedIncrBase > newThrough && s.cfg.AcctsDb != nil {
		s.cfg.AcctsDb.ReleaseSnapshotIncrBase(s.pinnedIncrBase)
		s.hasPinnedIncrBase = false
		s.pinnedIncrBase = 0
	}
	var toDelete []*snapshot.SnapshotWriteStats
	var keptArchives []*snapshot.SnapshotWriteStats
	for _, a := range s.archives {
		if a.Slot > newThrough {
			toDelete = append(toDelete, a)
		} else {
			keptArchives = append(keptArchives, a)
		}
	}
	s.archives = keptArchives
	if s.lastFoldSlot > newThrough {
		s.lastFoldSlot = newThrough
	}
	if s.lastFullTrigSlot > newThrough {
		s.lastFullTrigSlot = newThrough
	}
	if s.lastIncrTrigSlot > newThrough {
		s.lastIncrTrigSlot = newThrough
	}
	ctx, cancel := context.WithCancel(s.parentCtx)
	s.ctx = ctx
	s.cancel = cancel
	s.aborted.Store(false)
	s.fullCh = make(chan queuedSnapshotJob, 2)
	s.incrCh = make(chan queuedSnapshotJob, 4)
	s.closed = false
	s.fullInFlight.Store(false)
	s.incrInFlight.Store(false)
	s.wg.Add(2)
	go s.runWorker(s.fullCh, &s.fullInFlight)
	go s.runWorker(s.incrCh, &s.incrInFlight)
	s.mu.Unlock()
	s.sendMu.Unlock()

	for _, rm := range toDelete {
		if err := os.Remove(rm.Path); err != nil && !os.IsNotExist(err) {
			mlog.Log.Warnf("snapshot builder: remove rewound archive %s: %v", rm.Path, err)
		}
	}
}
