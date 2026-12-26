package genesis

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/gagliardetto/solana-go"
	"github.com/stretchr/testify/require"
)

const (
	loader1 = "BPFLoader1111111111111111111111111111111111"
	loader2 = "BPFLoader2111111111111111111111111111111111"
	loader3 = "BPFLoaderUpgradeab1e11111111111111111111111"
	token   = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
)

func programsTestConfig(t *testing.T) Config {
	c := mainnetTestConfig()
	c.Programs = []Program{
		{Address: token, Loader: loader2, elf: []byte("\x7fELF token")},
		{Address: "Memo1UhkJRfHyvLMcVucJwxXeuD728EqVDDwQDxFMNo", Loader: loader1, UpgradeAuthority: "none", elf: []byte("\x7fELF memo")},
		{Address: addresses.StakeProgramAddrStr, Loader: loader3, elf: []byte("\x7fELF stake")},
		{Address: "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb", Loader: loader3, UpgradeAuthority: c.Accounts[0].Address, elf: []byte("\x7fELF token 2022")},
	}
	return c
}

func TestProgramsAreWrittenAsAgaveWritesThem(t *testing.T) {
	c := programsTestConfig(t)
	g, resolved, err := Build(t.Context(), c)
	require.NoError(t, err)
	rows := map[solana.PublicKey]AccountEntry{}
	for _, a := range g.Accounts {
		rows[a.Pubkey] = a
	}
	plain := rows[solana.MustPublicKeyFromBase58(token)]
	require.Equal(t, []byte("\x7fELF token"), plain.Data)
	require.True(t, plain.Executable)
	require.Equal(t, uint64(128+10)*6960, plain.Lamports)
	require.Equal(t, loader2, solana.PublicKey(plain.Owner).String())

	stake := solana.PublicKey(addresses.StakeProgramAddr)
	stakeData, err := programDataAddress(stake)
	require.NoError(t, err)
	require.Equal(t, append([]byte{2, 0, 0, 0}, stakeData[:]...), rows[stake].Data)
	require.True(t, rows[stake].Executable)
	require.False(t, rows[stakeData].Executable)
	want := append([]byte{3, 0, 0, 0}, make([]byte, 8)...) // slot 0
	want = append(want, 1)                                 // Some
	want = append(want, make([]byte, 32)...)               // the all-zero key
	require.Equal(t, append(want, "\x7fELF stake"...), rows[stakeData].Data)

	// The genesis file alone gives the same programs back.
	raw, err := Encode(g)
	require.NoError(t, err)
	decoded, _, err := Decode(raw)
	require.NoError(t, err)
	again, err := ValidateProfile(t.Context(), decoded)
	require.NoError(t, err)
	require.Equal(t, resolved, again)
	require.Len(t, again.Programs, 4)
	bank, err := ConstructInitialBank(t.Context(), decoded)
	require.NoError(t, err)
	require.NotEqual(t, bank.Frozen.Metadata.GenesisHash, "")

	for name, change := range map[string]func(*Genesis){
		"code":      func(g *Genesis) { account(g, stakeData).Data[50] ^= 1; account(g, stakeData).Data[4] = 1 },
		"no data":   func(g *Genesis) { account(g, stakeData).Pubkey[0] ^= 1 },
		"authority": func(g *Genesis) { account(g, stakeData).Data[12] = 0 },
		"lamports":  func(g *Genesis) { account(g, stake).Lamports++ },
	} {
		bad := *decoded
		bad.Accounts = cloneEntries(decoded.Accounts)
		change(&bad)
		_, err = ValidateProfile(t.Context(), &bad)
		require.Error(t, err, name)
	}
}

func account(g *Genesis, key solana.PublicKey) *AccountEntry {
	for i := range g.Accounts {
		if g.Accounts[i].Pubkey == key {
			return &g.Accounts[i]
		}
	}
	return nil
}

func TestProgramMistakesAreRejected(t *testing.T) {
	for want, change := range map[string]func(*Program){
		"is not a BPF loader":        func(p *Program) { p.Loader = token },
		"is not an ELF file":         func(p *Program) { p.elf = []byte("text") },
		"has SHA-256":                func(p *Program) { p.SHA256 = strings.Repeat("0", 64) },
		"can have an upgrade":        func(p *Program) { p.UpgradeAuthority = token },
		"duplicate or reserved":      func(p *Program) { p.Address = "Vote111111111111111111111111111111111111111" },
		"duplicate or reserved acco": func(p *Program) { p.Address = addresses.StakeProgramAddrStr },
	} {
		c := programsTestConfig(t)
		change(&c.Programs[0])
		_, _, err := Build(t.Context(), c)
		require.ErrorContains(t, err, want)
	}
	// Only a program can take a core program's address.
	c := programsTestConfig(t)
	c.Programs = nil
	c.Accounts[0].Address = addresses.StakeProgramAddrStr
	_, _, err := Build(t.Context(), c)
	require.ErrorContains(t, err, "reserved")
}

// The example lists every core program, and the files it names are found next
// to the specification.
func TestExamplePrograms(t *testing.T) {
	raw, err := os.ReadFile("../../examples/genesis-programs.toml")
	require.NoError(t, err)
	c, err := ParseConfig(strings.NewReader(string(raw)))
	require.NoError(t, err)
	require.Len(t, c.Programs, 10)
	require.Empty(t, c.MissingCorePrograms())
	require.Len(t, (&Config{}).MissingCorePrograms(), 4)

	dir := t.TempDir()
	require.ErrorContains(t, c.LoadPrograms(dir), "no such file")
	require.NoError(t, os.Mkdir(filepath.Join(dir, "programs"), 0o755))
	full := mainnetTestConfig()
	full.Programs = c.Programs
	for i, p := range full.Programs {
		elf := []byte("\x7fELF " + p.Address)
		require.NoError(t, os.WriteFile(filepath.Join(dir, p.File), elf, 0o644))
		sum := sha256.Sum256(elf)
		full.Programs[i].SHA256 = hex.EncodeToString(sum[:])
	}
	require.NoError(t, full.LoadPrograms(dir))
	g, _, err := Build(t.Context(), full)
	require.NoError(t, err)
	_, err = ValidateProfile(t.Context(), g)
	require.NoError(t, err)
}
