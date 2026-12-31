package features

import (
	"testing"

	"github.com/Overclock-Validator/mithril/pkg/base58"
	"github.com/stretchr/testify/require"
)

type pinnedGate struct {
	gate    FeatureGate
	agave   string // module name in Agave's feature-set/src/lib.rs
	address string
}

// agaveGates pins the address of every Mithril gate that Agave still declares,
// copied from feature-set/src/lib.rs at Agave commit 0055fdc545cb (2026-12-12).
//
// Agave commit a949e79766 moved the gates no cluster had activated to new keys.
// Agave 4.4.x releases still declare the previous addresses of those gates.
var agaveGates = []pinnedGate{
	{StopTruncatingStringsInSyscalls, "stop_truncating_strings_in_syscalls", "16FMCmgLzCNNz6eTwGanbyN2ZxvTBSLuQ6DZhgeMshg"},
	{EnablePartitionedEpochRewardsSuperfeature, "partitioned_epoch_rewards_superfeature", "PERzQrt5gBD1XEe2c9XdFWqwgHY3mr7cYWbm5V772V8"},
	{LastRestartSlotSysvar, "last_restart_slot_sysvar", "HooKD5NC9QNxk25QuzCssB8ecrEzGt6eXEPBUxWp1LaR"},
	{Libsecp256k1FailOnBadCount, "libsecp256k1_fail_on_bad_count", "52oCWo3U9di8LdfjYFfGqg3ZvaCMLo8QFWxCA1uzPrfc"},
	{Libsecp256k1FailOnBadCount2, "libsecp256k1_fail_on_bad_count2", "54KAoNiUERNoWWUhTWWwXgym94gzoXFVnHyQwPA18V9A"},
	{EnableBpfLoaderSetAuthorityCheckedIx, "enable_bpf_loader_set_authority_checked_ix", "5x3825XS7M2A3Ekbn5VGGkvFoAg5qrRWkTrY4bARP1GL"},
	{LoosenCpiSizeRestriction, "loosen_cpi_size_restriction", "GDH5TVdbTPUpRnXaRyQqiKUa7uZAbZ28Q2N9bhbKoMLm"},
	{VoteStateAddVoteLatency, "vote_state_add_vote_latency", "7axKe5BTYBDD87ftzWbk5DfzWMGyRvqmWTduuo22Yaqy"},
	{AllowCommissionDecreaseAtAnyTime, "allow_commission_decrease_at_any_time", "decoMktMcnmiq6t3u7g5BfgcQu91nKZr6RvMYf9z1Jb"},
	{CommissionUpdatesOnlyAllowedInFirstHalfOfEpoch, "commission_updates_only_allowed_in_first_half_of_epoch", "noRuG2kzACwgaY7TVmLRnUNPLKNVQE1fb7X55YWBehp"},
	{TimelyVoteCredits, "timely_vote_credits", "tvcF6b1TRz353zKuhBjinZkKzjmihXmBAHJdjNYw1sQ"},
	{ReduceStakeWarmupCooldown, "reduce_stake_warmup_cooldown", "GwtDQBghCTBgmX2cpEGNPxTEBUTQRaDMGTr5qychdGMj"},
	{StakeRaiseMinimumDelegationTo1Sol, "stake_raise_minimum_delegation_to_1_sol", "9onWzzvCzNC2jfhxxeqRgs5q7nFAAKpCUvkj6T6GJK9i"},
	{RequireRentExemptSplitDestination, "require_rent_exempt_split_destination", "D2aip4BBr8NPWtU9vLrwrBvbuaQ8w1zV38zFLxx4pfBV"},
	{RelaxAuthoritySignerCheckForLookupTableCreation, "relax_authority_signer_check_for_lookup_table_creation", "FKAcEvNgSY79RpqsPNUV5gDyumopH4cEHqUxyfm8b8Ap"},
	{DedupeConfigProgramSigners, "dedupe_config_program_signers", "8kEuAshXLsgkUEdcFVLqrjCGGHVWFW99ZZpxvAzzMtBp"},
	{Ed25519PrecompileVerifyStrict, "ed25519_precompile_verify_strict", "ed9tNscbWLYBooxWA7FE2B5KHWs8A6sxfY8EzezEcoo"},
	{AbortOnInvalidCurve, "abort_on_invalid_curve", "FuS3FPfJDKSNot99ECLXtp3rueq36hMNStJkPJwWodLh"},
	{Blake3SyscallEnabled, "blake3_syscall_enabled", "6CSztLtGqDRdqDK5j62DyUPoz3w1yQv2VyPhWvdjJaBF"},
	{Curve25519SyscallEnabled, "curve25519_syscall_enabled", "7rcw5UtqgDTBBv2EcynNfYckgdAaH1MAsCjKgXMkN7Ri"},
	{SimplifyAltBn128SyscallErrorCodes, "simplify_alt_bn128_syscall_error_codes", "JDn5q3GBeqzvUa7z67BbmVHVdE3EbUAjvFep3weR3jxX"},
	{EnableAltbn128CompressionSyscall, "enable_alt_bn128_compression_syscall", "EJJewYSddEEtSZHiqugnvhQHiWyZKjkFDQASd7oKSagn"},
	{EnableAltBn128Syscall, "enable_alt_bn128_syscall", "A16q37opZdQMCbe5qJ6xpBB9usykfv8jZaMkxvZQi4GJ"},
	{DisableFeesSysvar, "disable_fees_sysvar", "JAN1trEUEtZjgXYzNBYHU9DYd7GnThhXfFP7SzPXkPsG"},
	{DisableRentFeesCollection, "disable_rent_fees_collection", "CJzY83ggJHqPGDq8VisV3U91jDJLuEaALZooBrXtnnLU"},
	{DeprecateUnusedLegacyVotePlumbing, "deprecate_unused_legacy_vote_plumbing", "6Uf8S75PVh91MYgPQSHnjRAPQq6an5BDv9vomrCwDqLe"},
	{RewardFullPriorityFee, "reward_full_priority_fee", "3opE3EzAKnUftUDURkzMgwpNgimBAypW1mNDYH4x4Zg7"},
	{MoveStakeAndMoveLamportsIxs, "move_stake_and_move_lamports_ixs", "7bTK6Jis8Xpfrs8ZoUfiMDPazTcdPcTWheZFJTA5Z6X4"},
	{GetSysvarSyscallEnabled, "get_sysvar_syscall_enabled", "CLCoTADvV64PSrnR6QXty6Fwrt9Xc6EdxSJE4wLRePjq"},
	{AddNewReservedAccountKeys, "add_new_reserved_account_keys", "8U4skmMVnF6k2kMvrWbQuRUT3qQSiTYpSjqmhmgfthZu"},
	{EnableSecp256r1Precompile, "enable_secp256r1_precompile", "srremy31J5Y25FrAApwVb9kZcfXbusYMMsvTK9aWv5q"},
	{FixAltBn128MultiplicationInputLength, "fix_alt_bn128_multiplication_input_length", "bn2puAyxUx6JUabAxYdKdJ5QHbNNmKw8dCGuGCyRrFN"},
	{EnableTowerSyncIx, "enable_tower_sync_ix", "tSynMCspg4xFiCj1v3TDb4c7crMR5tSBhLz4sF7rrNA"},
	{SkipRentRewrites, "skip_rent_rewrites", "CGB2jM8pwZkeeiXQ66kBMyBR6Np61mggL7XUsmLjVcrw"},
	{FullInflationVote, "vote", "BzBBveUDymEYoYzcMWNQCx3cd4jQs7puaVFHLtsbB6fm"},
	{FullInflationEnable, "enable", "7XRJcS5Ud5vxGB54JbK9N2vBZVwnwdBNeJW1ibRgD9gx"},
	{FullInflationDevnetAndTestnet, "devnet_and_testnet", "DT4n6ABDqs6w4bnfwrXT9rsprcPf6cdDga1egctaPkLC"},
	{PicoInflation, "pico_inflation", "4RWNif6C2WCNiKVW7otP4G7dkmkHGyKQWRpuZ1pxKU5m"},
	{DisableAccountLoaderSpecialCase, "disable_account_loader_special_case", "EQUMpNFr7Nacb1sva56xn1aLfBxppEoSBH8RRVdkcD1x"},
	{EnableGetEpochStakeSyscall, "enable_get_epoch_stake_syscall", "FKe75t4LXxGaQnVHdUKM6DSFifVVraGZ8LyNo7oPwy1Z"},
	{ReserveMinimalCUsForBuiltinInstructions, "reserve_minimal_cus_for_builtin_instructions", "C9oAhLxDBm3ssWtJx1yBGzPY55r2rArHmN1pbQn6HogH"},
	{RelaxIntraBatchAccountLocks, "relax_intrabatch_account_locks", "4WeHX6QoXCCwqbSFgi6dxnB6QsPo6YApaNTH7P4MLQ99"},
	{MaskOutRentEpochInVmSerialization, "mask_out_rent_epoch_in_vm_serialization", "RENtePQcDLrAbxAsP3k8dwVcnNYQ466hi2uKvALjnXx"},
	{DepleteCuMeterOnVmFailure, "deplete_cu_meter_on_vm_failure", "B7H2caeia4ZFcpE3QcgMqbiWiBtWrdBRBSJ1DY6Ktxbq"},
	{RemoveAccountsExecutableFlagChecks, "remove_accounts_executable_flag_checks", "FXs1zh47QbNnhXcnB6YiAQoJ4sGB91tKF3UFHLcKT7PM"},
	{AccountsLtHash, "accounts_lt_hash", "LTHasHQX6661DaDD4S6A2TFi6QBuiwXKv66fB1obfHq"},
	{RemoveAccountsDeltaHash, "remove_accounts_delta_hash", "LTdLt9Ycbyoipz5fLysCi1NnDnASsZfmJLJXts5ZxZz"},
	{EnableSbpfV1DeploymentAndExecution, "enable_sbpf_v1_deployment_and_execution", "JE86WkYvTrzW8HgNmrHY7dFYpCmSptUpKupbo2AdQ9cG"},
	{EnableSbpfV2DeploymentAndExecution, "enable_sbpf_v2_deployment_and_execution", "F6UVKh1ujTEFK3en2SyAL3cdVnqko1FVEXWhmdLRu6WP"},
	{EnableSbpfV3DeploymentAndExecution, "enable_sbpf_v3_deployment_and_execution", "5cC3foj77CWun58pC51ebHFUWavHWKarWyR5UUik7dnC"},
	{DisableSbpfV0V1V2Deployment, "disable_sbpf_v0_v1_v2_deployment", "B8JJXCy5amZyWG9r7EnUYLwzXSXTxG7GZ1qZ1qggo83g"},
	{DisableSbpfV0Execution, "disable_sbpf_v0_execution", "TestFeature11111111111111111111111111111111"},
	{ReenableSbpfV0Execution, "reenable_sbpf_v0_execution", "TestFeature21111111111111111111111111111111"},
	{FormalizeLoadedTransactionDataSize, "formalize_loaded_transaction_data_size", "DeS7sR48ZcFTUmt5FFEVDr1v1bh73aAbZiZq3SYr8Eh8"},
	{EnableTxV1, "enable_tx_v1", "txv1aq4pp281K9um3tnPgkfX8UqtFT6wcVW3hNezGLL"},
	{DefineLtdsFeeOnlySemantics, "define_ltds_fee_only_semantics", "LTDSzjZKFJMKHYpNycG1FrWwGGTaFFwqEFjB5GGLNVD"},
	{RelaxPostExecMinBalanceCheck, "relax_post_exec_min_balance_check", "BY4JhHLahVzS9ynfDz4exzGPbVXhFmJvEyMWsXbDBqME"},
	{RelaxFeePayerConstraint, "relax_fee_payer_constraint", "2nMPTaaS3Y2DJAyfMxzYskvn3r16zduat8gHuDfhbgRf"},
	{RaiseBlockLimitsTo100m, "raise_block_limits_to_100m", "P1BCUMpAC7V2GRBRiJCNUgpMyWZhoqt3LKo712ePqsz"},
	{Alpenglow, "alpenglow", "A1pengvuM6JEcyNuTnMqepBKhwHE3N6PmUrdATGawhJS"},
	{ValidatorAdmissionTicket, "validator_admission_ticket", "VAT9huvhPjRN9cyrPytq9rwvEJ3J4ADtjdncgZRyANJ"},
	{ReduceSlotTimeTo350ms, "reduce_slot_time_to_350ms", "iBRL5RuWhw4yqaAZu96RUULHckHTZAoe2b77qaV38JZ"},
	{ReduceSlotTimeTo300ms, "reduce_slot_time_to_300ms", "iBRLL3k18HST852F1Mf3Lv83waTNQmmqvKDxvYGwQFL"},
	{ReduceSlotTimeTo250ms, "reduce_slot_time_to_250ms", "iBRLMc81UjRa8fn8A6eE8bJTnRbgQoPTynM51akENCV"},
	{ReduceSlotTimeTo200ms, "reduce_slot_time_to_200ms", "iBRLjhJnkmDZgNoZRDMW11d8ZV7HvsL3vAyRjZB5npW"},
	{IncreaseCpiAccountInfoLimit, "increase_cpi_account_info_limit", "H6iVbVaDZgDphcPbcZwc5LoznMPWQfnJ1AM7L1xzqvt5"},
	{StaticInstructionLimit, "static_instruction_limit", "64ixypL1HPu8WtJhNSMb9mSgfFaJvsANuRkTbHyuLfnx"},
	{PoseidonEnforcePadding, "poseidon_enforce_padding", "poUdAqRXXsNmfqAZ6UqpjbeYgwBygbfQLEvWSqVhSnb"},
	{FixAltBn128PairingLengthCheck, "fix_alt_bn128_pairing_length_check", "bnYzodLwmybj7e1HAe98yZrdJTd7we69eMMLgCXqKZm"},
	{DeprecateRentExemptionThreshold, "deprecate_rent_exemption_threshold", "rent6iVy6PDoViPBeJ6k5EJQrkj62h7DPyLbWGHwjrC"},
	{SetLamportsPerByteTo6333, "set_lamports_per_byte_to_6333", "4a6f7o7iTcA8hRDCrPLkSatnt5Ykxiu36wo5p1Tt12wC"},
	{SetLamportsPerByteTo5080, "set_lamports_per_byte_to_5080", "61BtM7BkDEE8Yq5fskEVAQT9mYA8qCejJWoLe5apqg81"},
	{SetLamportsPerByteTo2575, "set_lamports_per_byte_to_2575", "rntCigrTppP5JdZz7K8TyN9sMzLdAcXp8SejYpVpX6D"},
	{SetLamportsPerByteTo1322, "set_lamports_per_byte_to_1322", "4FHGMQnBFgEQWE9YVqPQq1gdNUNJGWUC2xkHRgaiQGx6"},
	{SetLamportsPerByteTo696, "set_lamports_per_byte_to_696", "4u5Ax8mtSGzGSQsG1cX8XKpizhocnmUTTdZyuxUfKgME"},
	{SetLamportsPerByteTo6960, "set_lamports_per_byte_to_6960", "FKHykrPqQnrgc2NEmgRC3TTH62TAW7MkmHNmdcoL5CzM"},
	{ProvideInstructionDataOffsetInVmR2, "provide_instruction_data_offset_in_vm_r2", "5xXZc66h4UdB6Yq7FzdBxBiRAFMMScMLwHxk2QZDaNZL"},
	{SyscallParameterAddressRestrictions, "syscall_parameter_address_restrictions", "EDGMC5kxFxGk4ixsNkGt8bW7QL5hDMXnbwaZvYMwNfzF"},
	{VirtualAddressSpaceAdjustments, "virtual_address_space_adjustments", "7VgiehxNxu53KdxgLspGQY8myE6f7UokaWa4jsGcaSz"},
	{AccountDataDirectMapping, "account_data_direct_mapping", "CR3dVN2Yoo95Y96kLSTaziWDAQT2MNEpiWh5cqVq2pNE"},
	{DirectAccountPointersInProgramInput, "direct_account_pointers_in_program_input", "ptr9umikaeAS7ZBBp2fsfRhie16F1V2jCKA2y6gXNAK"},
	{VoteStateV4, "vote_state_v4", "Gx4XFcrVMt4HUvPzTpTSVkdDVgcDSjKhDN1RqRS6KDuZ"},
	{BlsPubkeyManagementInVoteAccount, "bls_pubkey_management_in_vote_account", "AnAP9zPV4KL7czAPQbFhpDKV2tx7g4UGNbK9wvXwjaRo"},
	{CommissionRateInBasisPoints, "commission_rate_in_basis_points", "Eg7tXEwMZzS98xaZ1YHUbdRHsaYZiCsSaR6sKgxreoaj"},
	{CustomCommissionCollector, "custom_commission_collector", "3HcSrCTGXTUnrTueHi4DAwNuMxZSsm5xui2Ax3mgxHqf"},
	{BlockRevenueSharing, "block_revenue_sharing", "BSJU9mabq6RAZb9cYsunqts1LfZ4Fp9GDAZxFWwevumX"},
	{VoteAccountInitializeV2, "vote_account_initialize_v2", "VoteAccount1nitia1izeV211111111111111111111"},
	{RelaxProgramdataAccountCheckMigration, "relax_programdata_account_check_migration", "rexav5eNTUSNT1K2N7cfRjnthwhcP5BC25v2tA4rW4h"},
	{ReplaceSplTokenWithPToken, "replace_spl_token_with_p_token", "ptokFjwyJtrwCa9Kgo9xoDS59V4QccBGEaRFnRPnSdP"},
	{CreateAccountAllowPrefund, "create_account_allow_prefund", "6sPDzwyARRExKH52LECxcGoqziH8G7SZofwuxi8Ja331"},
	{RemoveSimpleVoteFromCostModel, "remove_simple_vote_from_cost_model", "2GCrNXbzmt4xrwdcKS2RdsLzsgu4V5zHAemW57pcHT6a"},
	{DisableZkElgamalProofProgram, "disable_zk_elgamal_proof_program", "zkdoVwnSFnSLtGJG7irJPEYUpmb4i7sGMGcnN6T9rnC"},
	{ReenableZkElgamalProofProgram, "reenable_zk_elgamal_proof_program", "zkexuyPRdyTVbZqEAREueqL2xvvoBhRgth9xGSc1tMN"},
	{AltBn128LittleEndian, "alt_bn128_little_endian", "bn2oPgpkzQPT3tohMaAsMVGjhDmmDa4jCaVPqCFmtxM"},
	{EnableAltBn128G2Syscalls, "enable_alt_bn128_g2_syscalls", "bn1hKNURMGQaQoEVxahcEAcqiX3NwRs6hgKKNSLeKxH"},
	{EnableBls12_381Syscall, "enable_bls12_381_syscall", "b1sgUiJ3qu7hYm3tNDyyqZNQd6gLGJmJppnLNa93PCQ"},
	{UpgradeBpfStakeProgramToV5, "upgrade_bpf_stake_program_to_v5", "STk5Xj8hdAx3sTzmtJ3QysKkq6X2A3yj73JtxttiRyk"},
	{UpgradeBpfStakeProgramToV5_1, "upgrade_bpf_stake_program_to_v5_1", "s51VGwCAgebo2745DSUris72RavoLkXGUmVJosESCXr"},
	{DelayCommissionUpdates, "delay_commission_updates", "76dHtohc2s5dR3ahJyBxs7eJJVipFkaPdih9CLgTTb4B"},
	{ValidateChainedBlockId, "validate_chained_block_id", "vcmrbYbiMVKaq1snKP6eCacNDcr6qZvpCNUjmk6gxvZ"},
	{DiscardUnexpectedDataCompleteShreds, "discard_unexpected_data_complete_shreds", "disCA4efguFL6Wqa4pGdG7jpjC7C5uiKzKnhEBqchBe"},
	{LoaderV3MinimumExtendProgramSize, "loader_v3_minimum_extend_program_size", "YbbRLkvenrocjGPGyoQE4wjnvYzTgfsk38NFmcYK7a5"},
	{LoaderV3ProgramDataSizeFloor, "loaderv3_programdata_size_floor", "8whkDenELnfwYLirBc4Wb4H2Z1z5K7tiykpdxJS7cWg1"},
	{LoaderV3SetProgramDataToELFLength, "loader_v3_set_program_data_to_elf_length", "EhisBfVtGvEA8bVCVN5VMaYEaX6iTfoUrmcDi8LY7Kxy"},
	{EnableSha512Syscall, "enable_sha512_syscall", "s512oDwgx8hjMnaQjXfqqrZroVj4HvC6TkN3iSSWXCh"},
	{EnforceFixedFECSet, "enforce_fixed_fec_set", "fixfecLZYMfkGzwq6NJA11Yw6KYztzXiK9QcL3K78in"},
	{EnforceCorrectProofSize, "enforce_correct_proof_size", "turbzzBJLGMJJikLvgCCJu9e1hTmfxwarrbLndYAsK5"},
	{RemoveInactiveStakes, "remove_inactive_stakes", "RMsTKfD6hZnBhhNvgGBeKNrqCNkeoP3DYYxNtcuWtRg"},
	{RequireStaticNonceAccount, "require_static_nonce_account", "7VVhpg5oAjAmnmz1zCcSHb2Z9ecZB2FQqpnEwReka9Zm"},
}

// retiredGates pins the gates that commit no longer declares. None was active
// on mainnet, testnet or devnet when the list was made.
var retiredGates = []pinnedGate{
	{EnablePartitionedEpochReward, "", "9bn2vTJUsUcnpiZWbu2woSKtTGW3ErZC9ERv88SDqQjK"},
	{IncreaseTxAccountLockLimit, "increase_tx_account_lock_limit", "9LZdXeKGeBV6hRLdxS1rHbHoEUsKqesCC2ZAPTPKJAbK"},
	{StakeRedelegateInstruction, "", "2KKG3C6RBnxQo9jVVrbzsoSh41TDXLK7gBc9gduyxSzW"},
	{DeprecateExecutableMetaUpdateInBpfLoader, "", "k6uR1J9VtKJnTukBV2Eo15BEy434MBg8bT6hHQgmU8v"},
	{RemainingComputeUnitsSyscallEnabled, "remaining_compute_units_syscall_enabled", "5TuppMutoyzhUSfuYdhgzD47F92GL1g89KpCZQKqedxP"},
	{StakeMinimumDelegationForRewards, "", "G6ANXD6ptCSyNd9znZm7j4dEczAJCfx7Cy43oBx3rKHJ"},
	{AlpenglowDevContext, "", "8KpruRFrT59jQ9NfFX9DU6j8a1hW7y6xchvZNQ5rxD4P"},
}

func TestFeatureAddressesMatchPinnedList(t *testing.T) {
	registered := make(map[uint16]string, len(AllFeatureGates))
	for _, gate := range AllFeatureGates {
		registered[gate.index] = gate.Name
	}
	seen := make(map[string]string)
	for _, pins := range [][]pinnedGate{agaveGates, retiredGates} {
		for _, pin := range pins {
			require.Equal(t, pin.address, base58.Encode(pin.gate.Address[:]), "%s (Agave %q)", pin.gate.Name, pin.agave)
			require.Contains(t, registered, pin.gate.index, "%s is not in AllFeatureGates", pin.gate.Name)
			require.NotContains(t, seen, pin.address, "%s is pinned twice", pin.gate.Name)
			seen[pin.address] = pin.gate.Name
			delete(registered, pin.gate.index)
		}
	}
	require.Empty(t, registered, "gates without a pinned address")
	require.EqualValues(t, registeredGates, len(AllFeatureGates), "gates missing from AllFeatureGates")
}

// These addresses were replaced. A gate must not go back to one of them.
func TestReplacedFeatureAddressesAreUnused(t *testing.T) {
	for _, address := range []string{
		"dcomRRWHXP1FVWPqi9Mm4oxJhF4ehC795SvAtUdA9os",  // DiscardUnexpectedDataCompleteShreds
		"FEEXbxUuKobtrt1qNK5pjtzbPQhsppBTrNNG74xu4mai", // RelaxFeePayerConstraint
		"rntD7invRBswCAdKtRsh1G4psKjrPdS3BKqtnA78C7N",  // SetLamportsPerByteTo1322
		"rntTjNZ9boq8owDxjGVFHPfWNQPDaKiM5JcjxmDGg47",  // SetLamportsPerByteTo696
		"7MYx95UBiJufqnumyN7HfskJ9vKdcGMmhreVguqrE97K", // BlockRevenueSharing
		"HTW2pSyErTj4BV6KBM9NZ9VBUJVxt7sacNWcf76wtzb3", // Blake3SyscallEnabled
		"8aXvSuopd1PUj7UhehfXJRg6619RHp8ZvwTyyJHdUYsj", // Libsecp256k1FailOnBadCount
		"2aQJYqER2aKyb3cZw22v4SL2xMX7vwXBRWfvS4pTrtED", // EnableLoaderV4
	} {
		for _, gate := range AllFeatureGates {
			require.NotEqual(t, address, base58.Encode(gate.Address[:]), gate.Name)
		}
	}
}
