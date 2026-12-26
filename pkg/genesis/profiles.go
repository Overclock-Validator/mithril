package genesis

import (
	_ "embed"
	"encoding/json"
	"fmt"

	"github.com/Overclock-Validator/mithril/pkg/addresses"
	"github.com/Overclock-Validator/mithril/pkg/features"
	"github.com/gagliardetto/solana-go"
)

// MainnetProfile describes a network that runs the same code paths as mainnet:
// the deployed Alpenglow feature, the accounts current Agave derives from it,
// and the features active on mainnet when the profile was recorded.
//
// Profile (v1) stays pinned to the older Agave revision its recorded banks
// came from. That revision used another Alpenglow feature address, so a v1
// network can only be replayed offline, not launched with `mithril run`.
const MainnetProfile = "alpenglow-mainnet-v2"

// MainnetProfileSource identifies the profile's feature list. The list leaves
// out the rent-rate features: they take effect at an epoch boundary, not when
// a genesis already holds them, so listing them would claim a rate the first
// bank does not charge.
const MainnetProfileSource = "mainnet features at slot 483245563"

//go:embed profile/mainnet-features.json
var mainnetFeatureBytes []byte

type profileSpec struct {
	name   string
	source string
	// base returns the protocol accounts and parameters, without any funded
	// account or validator. Each call returns an independent value.
	base     func() (*Genesis, error)
	features func() []Feature
	// builtins are the programs, with their names, that the first bank adds.
	builtins map[solana.PublicKey]string
}

var profileSpecs = []profileSpec{
	{name: Profile, source: AgaveRevision, base: fixedProfile, features: ProfileFeatures, builtins: builtinAccounts},
	{name: MainnetProfile, source: MainnetProfileSource, base: mainnetProfile, features: mainnetProfileFeatures, builtins: mainnetBuiltins},
}

// mainnetBuiltins are the names Agave v4.5.0 writes. It no longer has the older
// token proof program or the fourth loader.
var mainnetBuiltins = map[solana.PublicKey]string{
	solana.SystemProgramID: "solana_system_program", solana.VoteProgramID: "solana_vote_program",
	addresses.BpfLoaderDeprecatedAddr: "solana_bpf_loader_program", addresses.BpfLoader2Addr: "solana_bpf_loader_program", addresses.BpfLoaderUpgradeableAddr: "solana_bpf_loader_upgradeable_program",
	solana.ComputeBudget: "compute_budget_program", addresses.ZkElgamalProofProgramAddr: "zk_elgamal_proof_program",
	addresses.Ed25519PrecompileAddr: "", addresses.Secp256kPrecompileAddr: "", addresses.Secp256r1PrecompileAddr: "",
}

func profileByName(name string) (profileSpec, error) {
	for _, p := range profileSpecs {
		if p.name == name {
			return p, nil
		}
	}
	return profileSpec{}, fmt.Errorf("unsupported genesis profile %q", name)
}

// profileOf identifies a genesis by the Alpenglow feature account it holds.
// The caller still compares the whole genesis with a rebuilt one.
func profileOf(g *Genesis) (profileSpec, error) {
	deployed := solana.PublicKey(features.Alpenglow.Address)
	for _, a := range g.Accounts {
		if a.Pubkey == deployed {
			return profileByName(MainnetProfile)
		}
	}
	return profileByName(Profile)
}

func mainnetProfileFeatures() []Feature {
	var f []Feature
	if err := json.Unmarshal(mainnetFeatureBytes, &f); err != nil {
		panic(err)
	}
	return f
}

func alpenglowPDA(seed string, feature features.FeatureGate) solana.PublicKey {
	key, _, err := solana.FindProgramAddress([][]byte{[]byte(seed)}, solana.PublicKey(feature.Address))
	if err != nil {
		panic(err)
	}
	return key
}

// Accounts the runtime writes under the deployed Alpenglow feature address.
var (
	genesisCertificateAddr = alpenglowPDA("carlgration", features.Alpenglow)
	voteRewardAddr         = alpenglowPDA("vote_reward_account", features.Alpenglow)
	nanosecondClockAddr    = alpenglowPDA("alpenclock", features.Alpenglow)
	rewardStakesAddr       = alpenglowPDA("reward_epoch_delegated_stakes", features.Alpenglow)
)

// mainnetProfile starts from the v1 parameters and replaces every account that
// depends on the Alpenglow feature address.
func mainnetProfile() (*Genesis, error) {
	g, err := fixedProfile()
	if err != nil {
		return nil, err
	}
	oldCertificate := alpenglowPDA("carlgration", features.AlpenglowGenesisV1)
	var certificate, feature *AccountEntry
	var kept []AccountEntry
	for i := range g.Accounts {
		a := g.Accounts[i]
		switch {
		case a.Pubkey == oldCertificate:
			certificate = &a
		case a.Owner == addresses.FeatureAddr:
			feature = &a
		default:
			kept = append(kept, a)
		}
	}
	if certificate == nil || feature == nil {
		return nil, fmt.Errorf("genesis base profile has no certificate or feature account")
	}
	for _, f := range mainnetProfileFeatures() {
		key, err := publicKey(f.Address)
		if err != nil {
			return nil, err
		}
		kept = append(kept, entry(key, addresses.FeatureAddr, feature.Lamports, append([]byte(nil), feature.Data...)))
	}
	kept = append(kept, entry(genesisCertificateAddr, certificate.Owner, certificate.Lamports, certificate.Data))
	// Agave's EpochInflationAccountState for epoch 0: no voting reward budget,
	// this genesis's epoch length, and no previous epoch.
	kept = append(kept, entry(voteRewardAddr, solana.SystemProgramID, uint64(128+voteRewardLen)*6960, voteRewardState(g.EpochSchedule.SlotPerEpoch)))
	g.Accounts = kept
	sortAccounts(g.Accounts)
	// Agave refuses a genesis in the older form, 3480 with threshold 2.
	g.Rent.LamportsPerByteYear, g.Rent.ExemptionThreshold = 6960, 1
	return g, nil
}

const voteRewardLen = 25

func voteRewardState(slotsPerEpoch uint64) []byte {
	data := append(le64(0), le64(slotsPerEpoch)...)
	data = append(data, le64(0)...)
	return append(data, 0)
}

// setSlotsPerEpoch changes the schedule and the one account that repeats it.
func setSlotsPerEpoch(g *Genesis, slots uint64) {
	g.EpochSchedule.SlotPerEpoch = slots
	g.EpochSchedule.LeaderScheduleSlotOffset = slots
	for i := range g.Accounts {
		if g.Accounts[i].Pubkey == voteRewardAddr {
			g.Accounts[i].Data = voteRewardState(slots)
		}
	}
}
