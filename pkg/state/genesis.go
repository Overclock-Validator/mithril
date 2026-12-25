package state

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/Overclock-Validator/mithril/pkg/accountsdb"
	"github.com/mr-tron/base58"
)

const GenesisStorageFormat = "pebble-v1"

const GenesisBankFileName = "genesis_bank.json"
const GenesisInitializingFileName = "genesis_initializing.json"

// GenesisOrigin records an explicit durable root, including slot zero. The
// separately versioned metadata file contains the full bank bootstrap seed.
type GenesisOrigin struct {
	StorageFormat  string `json:"storage_format"`
	Version        uint32 `json:"version"`
	RootSlot       uint64 `json:"root_slot"`
	BankHash       string `json:"bank_hash"`
	NextReplaySlot uint64 `json:"next_replay_slot"`
	MetadataSHA256 string `json:"metadata_sha256"`
}

func (s *MithrilState) HasGenesisRoot() bool {
	return s != nil && (s.StateSchemaVersion == GenesisStateSchemaVersion || s.StateSchemaVersion == GenesisReplayStateSchemaVersion) && s.Origin == "genesis" && s.Genesis != nil
}

// IsGenesisLive reports a genesis store that `mithril run` advances.
func (s *MithrilState) IsGenesisLive() bool {
	return s != nil && s.StateSchemaVersion == GenesisLiveStateSchemaVersion && s.Origin == "genesis" && s.Genesis != nil
}

// HasDurableRoot distinguishes genesis's real slot-zero root from no watermark.
func (s *MithrilState) HasDurableRoot() bool {
	return s != nil && (s.HasGenesisRoot() || s.IsGenesisLive() || s.LastRootedSlot > 0)
}
func (s *MithrilState) ValidateGenesisOrigin() error {
	if !s.HasGenesisRoot() || s.Genesis.Version != 1 || s.Genesis.StorageFormat != GenesisStorageFormat || s.Genesis.RootSlot != 0 || s.Genesis.NextReplaySlot != 1 || s.SnapshotSlot != 0 || s.FullSnapshot != nil || s.IncrSnapshot != nil || s.LastSlot != 0 || s.LastRootedSlot != 0 {
		return fmt.Errorf("unsupported or malformed genesis-origin state")
	}
	return s.validateGenesisHashes()
}

// ValidateGenesisLive checks the parts of a live genesis state that never
// change. Its replay position is validated like any other rooted store's.
func (s *MithrilState) ValidateGenesisLive() error {
	if !s.IsGenesisLive() || s.Genesis.Version != 1 || s.Genesis.StorageFormat != GenesisStorageFormat || s.Genesis.RootSlot != 0 || s.Genesis.NextReplaySlot != 1 ||
		s.SnapshotSlot != 0 || s.FullSnapshot != nil || s.IncrSnapshot != nil ||
		s.ManifestParentSlot != 0 || s.ManifestParentBankhash != s.Genesis.BankHash {
		return fmt.Errorf("unsupported or malformed live genesis state")
	}
	return s.validateGenesisHashes()
}

// ValidateGenesisLiveArtifacts checks the files a live genesis store needs on
// every start. The accounts have moved on from slot 0, so only the genesis
// itself and its metadata are compared with the state.
func (s *MithrilState) ValidateGenesisLiveArtifacts(root string) error {
	if err := s.ValidateGenesisLive(); err != nil {
		return err
	}
	if err := requireArtifacts(root, "mithril_db", "bankhash_db", "accounts", "largest_file_id"); err != nil {
		return err
	}
	return s.validateGenesisFiles(root)
}

func (s *MithrilState) validateGenesisHashes() error {
	for _, value := range []string{s.GenesisHash, s.Genesis.BankHash} {
		b, err := base58.Decode(value)
		if err != nil || len(b) != 32 || bytes.Equal(b, make([]byte, 32)) {
			return fmt.Errorf("invalid genesis-origin hash")
		}
	}
	digest, err := hex.DecodeString(s.Genesis.MetadataSHA256)
	if err != nil || len(digest) != 32 {
		return fmt.Errorf("invalid genesis metadata digest")
	}
	return nil
}
func (s *MithrilState) validateGenesisBankhash(db BankhashGetter) error {
	if err := s.ValidateGenesisOrigin(); err != nil {
		return err
	}
	h, err := db.GetBankHashForSlot(0)
	if err != nil {
		return err
	}
	if base58.Encode(h) != s.Genesis.BankHash {
		return fmt.Errorf("genesis slot-0 bank hash does not match database")
	}
	return nil
}
func (s *MithrilState) ValidateGenesisArtifacts(root string) error {
	if err := s.ValidateGenesisOrigin(); err != nil {
		return err
	}
	if err := accountsdb.ValidateBootstrapStoreArtifacts(root); err != nil {
		return err
	}
	return s.ValidateGenesisSidecars(root)
}

// ValidateGenesisSidecars may be called while holding the exclusive AccountsDB guard.
// The guarded database opener validates the account index itself.
func (s *MithrilState) ValidateGenesisSidecars(root string) error {
	if err := s.ValidateGenesisOrigin(); err != nil {
		return err
	}
	for _, name := range []string{"accounts", "bankhash_db"} {
		info, err := os.Lstat(filepath.Join(root, name))
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("genesis artifact %s is not a real directory", name)
		}
	}
	for _, name := range []string{GenesisBankFileName, "genesis.bin", "bank_hash"} {
		info, err := os.Lstat(filepath.Join(root, name))
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() > 10_000_000 {
			return fmt.Errorf("invalid genesis artifact %s", name)
		}
	}
	if err := s.validateGenesisFiles(root); err != nil {
		return err
	}
	if _, err := accountsdb.ValidateLargestFileID(root); err != nil {
		return err
	}
	if _, err := accountsdb.ReadBootstrapHighFileID(root); err != nil {
		return err
	}
	_, err := accountsdb.ValidateStakePubkeyIndex(filepath.Join(root, "stake_pubkeys.idx"))
	return err
}

func (s *MithrilState) validateGenesisFiles(root string) error {
	metadata, err := os.ReadFile(filepath.Join(root, GenesisBankFileName))
	if err != nil {
		return err
	}
	digest := sha256.Sum256(metadata)
	if hex.EncodeToString(digest[:]) != s.Genesis.MetadataSHA256 {
		return fmt.Errorf("genesis bootstrap metadata checksum mismatch")
	}
	raw, err := os.ReadFile(filepath.Join(root, "genesis.bin"))
	if err != nil {
		return err
	}
	hash := sha256.Sum256(raw)
	if base58.Encode(hash[:]) != s.GenesisHash {
		return fmt.Errorf("persisted genesis hash mismatch")
	}
	bankhash, err := os.ReadFile(filepath.Join(root, "bank_hash"))
	if err != nil {
		return err
	}
	if base58.Encode(bankhash) != s.Genesis.BankHash {
		return fmt.Errorf("genesis bank_hash mismatch")
	}
	return nil
}

// GenesisLaunch says what `mithril run` finds in an AccountsDB directory.
type GenesisLaunch int

const (
	NoGenesisStore    GenesisLaunch = iota
	GenesisStoreReady               // completed by `mithril genesis init`, never run
	GenesisStoreLive                // already taken over by `mithril run`
)

// InspectGenesisLaunch runs before startup can clean a database or choose RPC.
// An interrupted initialization, an offline replay store and a state written by
// a newer binary are errors, so none of them is mistaken for an absent database.
func InspectGenesisLaunch(root string) (GenesisLaunch, error) {
	if root == "" {
		return NoGenesisStore, nil
	}
	if _, err := os.Lstat(filepath.Join(root, GenesisInitializingFileName)); err == nil {
		return NoGenesisStore, fmt.Errorf("genesis-origin AccountsDB detected: `mithril genesis init` did not finish; database preserved")
	} else if !os.IsNotExist(err) {
		return NoGenesisStore, err
	}
	s, err := LoadState(root)
	if err != nil {
		// Ordinary snapshot replacement retains its existing error policy. A
		// recognized genesis or newer schema must never reach that cleanup path.
		raw, readErr := os.ReadFile(filepath.Join(root, StateFileName))
		if readErr != nil {
			return NoGenesisStore, readErr
		}
		var header struct {
			Version uint32 `json:"state_schema_version"`
			Origin  string `json:"origin"`
		}
		if json.Unmarshal(raw, &header) == nil && (header.Version > CurrentStateSchemaVersion || header.Origin == "genesis") {
			return NoGenesisStore, err
		}
		s = nil
	}
	switch {
	case s.IsGenesisLive():
		return GenesisStoreLive, nil
	case s.HasGenesisRoot() && s.StateSchemaVersion == GenesisStateSchemaVersion:
		return GenesisStoreReady, nil
	case s.HasGenesisRoot():
		return NoGenesisStore, fmt.Errorf("genesis-origin AccountsDB detected: it holds offline replay checkpoints and cannot run live; database preserved")
	}
	if _, err := os.Lstat(filepath.Join(root, GenesisBankFileName)); err == nil {
		return NoGenesisStore, fmt.Errorf("genesis-origin AccountsDB detected without its state file; database preserved")
	} else if !os.IsNotExist(err) {
		return NoGenesisStore, err
	}
	return NoGenesisStore, nil
}

// RejectGenesisLaunch protects a genesis store from the paths that build an
// AccountsDB from a snapshot: those would delete it.
func RejectGenesisLaunch(root string) error {
	kind, err := InspectGenesisLaunch(root)
	if err != nil {
		return err
	}
	if kind != NoGenesisStore {
		return fmt.Errorf("genesis-origin AccountsDB detected: refusing to replace it with a snapshot; database preserved")
	}
	return nil
}
