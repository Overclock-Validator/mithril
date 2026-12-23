package genesis

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"

	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/gagliardetto/solana-go"
)

// Program is an on-chain program that exists from genesis on, written the way
// Agave's `solana-genesis --bpf-program` and `--upgradeable-program` write it.
type Program struct {
	Address string `toml:"address" json:"address"`
	// Loader is the program that owns it, one of BPF loader 1, 2 or 3.
	Loader string `toml:"loader" json:"loader"`
	// File is the ELF file, relative to the genesis specification.
	File string `toml:"file" json:"-"`
	// SHA256 pins the file's contents. It may be left out of a specification.
	SHA256 string `toml:"sha256,omitempty" json:"sha256"`
	// UpgradeAuthority may replace a loader 3 program. Without one, or with
	// "none", nobody can.
	UpgradeAuthority string `toml:"upgrade_authority,omitempty" json:"upgrade_authority,omitempty"`

	elf []byte
}

const (
	noAuthority = "none"

	// Loader 3 account layouts: a u32 tag, then the fields.
	loader3Program         = 2
	loader3ProgramData     = 3
	loader3ProgramSize     = 4 + 32
	loader3ProgramDataSize = 4 + 8 + 1 + 32 // slot 0 and Some(authority)
)

// corePrograms used to be built into validators. Agave no longer has them, so a
// network without them cannot use what they do.
var corePrograms = []struct {
	address solana.PublicKey
	without string
}{
	{addresses.StakeProgramAddr, "nobody can stake after launch, so no validator can be added"},
	{addresses.AddressLookupTableAddr, "transactions cannot use address lookup tables"},
	{addresses.ConfigProgramAddr, "the Config program is missing"},
	{addresses.FeatureAddr, "a pending feature activation cannot be revoked"},
}

// LoadPrograms reads the program files. Relative paths start at dir.
func (c *Config) LoadPrograms(dir string) error {
	for i := range c.Programs {
		p := &c.Programs[i]
		path := p.File
		if path == "" {
			return fmt.Errorf("program %s has no file", p.Address)
		}
		if !filepath.IsAbs(path) {
			path = filepath.Join(dir, path)
		}
		elf, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("program %s: %w", p.Address, err)
		}
		p.elf = elf
	}
	return nil
}

// MissingCorePrograms explains what a network built from c cannot do.
func (c *Config) MissingCorePrograms() []string {
	have := map[string]bool{}
	for _, p := range c.Programs {
		have[p.Address] = true
	}
	var out []string
	for _, p := range corePrograms {
		if address := p.address.String(); !have[address] {
			out = append(out, fmt.Sprintf("no program at %s: %s", address, p.without))
		}
	}
	return out
}

func isCoreProgram(key solana.PublicKey) bool {
	for _, p := range corePrograms {
		if p.address == key {
			return true
		}
	}
	return false
}

func isLoader(key solana.PublicKey) bool {
	return key == addresses.BpfLoaderDeprecatedAddr || key == addresses.BpfLoader2Addr || key == addresses.BpfLoaderUpgradeableAddr
}

// resolve checks p and returns its accounts. It clears what only the
// specification needs, so that p equals what programOf reads back.
func (p *Program) resolve() ([]AccountEntry, error) {
	address, err := publicKey(p.Address)
	if err != nil {
		return nil, err
	}
	loader, err := publicKey(p.Loader)
	if err != nil {
		return nil, err
	}
	if !isLoader(loader) {
		return nil, fmt.Errorf("program %s: %s is not a BPF loader", p.Address, p.Loader)
	}
	if !bytes.HasPrefix(p.elf, []byte("\x7fELF")) {
		return nil, fmt.Errorf("program %s: %q is not an ELF file", p.Address, p.File)
	}
	sum := sha256.Sum256(p.elf)
	if got := hex.EncodeToString(sum[:]); p.SHA256 != "" && p.SHA256 != got {
		return nil, fmt.Errorf("program %s: %q has SHA-256 %s, not %s", p.Address, p.File, got, p.SHA256)
	} else {
		p.SHA256 = got
	}
	p.File = ""
	account := func(key solana.PublicKey, data []byte, executable bool) AccountEntry {
		a := entry(key, loader, uint64(128+len(data))*6960, data)
		a.Executable = executable
		return a
	}
	if loader != addresses.BpfLoaderUpgradeableAddr {
		if p.UpgradeAuthority != "" && p.UpgradeAuthority != noAuthority {
			return nil, fmt.Errorf("program %s: only programs of %s can have an upgrade authority", p.Address, solana.PublicKey(addresses.BpfLoaderUpgradeableAddr))
		}
		p.UpgradeAuthority = ""
		return []AccountEntry{account(address, p.elf, true)}, nil
	}
	// Agave stores "none" as the all-zero key, not as an absent authority.
	var authority solana.PublicKey
	if p.UpgradeAuthority == "" {
		p.UpgradeAuthority = noAuthority
	}
	if p.UpgradeAuthority != noAuthority {
		if authority, err = publicKey(p.UpgradeAuthority); err != nil {
			return nil, err
		}
	}
	dataAddress, err := programDataAddress(address)
	if err != nil {
		return nil, err
	}
	data := make([]byte, loader3ProgramDataSize, loader3ProgramDataSize+len(p.elf))
	binary.LittleEndian.PutUint32(data, loader3ProgramData)
	data[12] = 1
	copy(data[13:], authority[:])
	program := binary.LittleEndian.AppendUint32(nil, loader3Program)
	program = append(program, dataAddress[:]...)
	return []AccountEntry{account(address, program, true), account(dataAddress, append(data, p.elf...), false)}, nil
}

func programDataAddress(program solana.PublicKey) (solana.PublicKey, error) {
	key, _, err := solana.FindProgramAddress([][]byte{program[:]}, addresses.BpfLoaderUpgradeableAddr)
	return key, err
}

// programOf reads back the program whose account is a, and returns the
// addresses it takes up. The caller compares the accounts byte for byte with
// rebuilt ones, so nothing else is checked here. It returns nil for an account
// that is no program.
func programOf(a AccountEntry, rows map[solana.PublicKey]AccountEntry) (*Program, []solana.PublicKey, error) {
	if !a.Executable || !isLoader(a.Owner) {
		return nil, nil, nil
	}
	key := solana.PublicKey(a.Pubkey)
	p := &Program{Address: key.String(), Loader: solana.PublicKey(a.Owner).String()}
	if a.Owner != addresses.BpfLoaderUpgradeableAddr {
		p.elf = a.Data
		return p, []solana.PublicKey{key}, nil
	}
	dataAddress, err := programDataAddress(key)
	if err != nil {
		return nil, nil, err
	}
	data, ok := rows[dataAddress]
	if !ok || len(data.Data) < loader3ProgramDataSize {
		return nil, nil, fmt.Errorf("genesis program %s has no program data", p.Address)
	}
	p.elf = data.Data[loader3ProgramDataSize:]
	p.UpgradeAuthority = noAuthority
	if authority := solana.PublicKeyFromBytes(data.Data[13:loader3ProgramDataSize]); !authority.IsZero() {
		p.UpgradeAuthority = authority.String()
	}
	return p, []solana.PublicKey{key, dataAddress}, nil
}
