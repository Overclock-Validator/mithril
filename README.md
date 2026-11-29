# Mithril

> **Unaudited software. Use at your own risk.** Mithril has not been through a security audit for at least a year and is provided "as is" under its open-source license. See the [disclaimer](docs/DISCLAIMER.md) before running it.

Mithril is a Solana validator client (Alpenglow), and Solana full node client (Alpenglow & pre-Alpenglow) written in Golang. 

Mithril was originally built for the purpose of serving as a "verifying full node" with lower hardware requirements than that of Solana validators and RPC nodes. Now that Mithril has begun its journey as a validator implementation, we still aim for Mithril to be deployable on accessible server platforms. This project is being developed upon the foundations of [Radiance](https://github.com/firedancer-io/radiance), which was built by Richard Patel (@ripatel) with contributions from @leoluk.

While Mithril is already functional and runs reliably for many use cases, it is not yet considered production-ready. Users should expect occasional bugs, incomplete features, and ongoing changes as development progresses. Please use with appropriate caution and follow the **alpha** branch for the latest stable updates.

### Release Channels

- **alpenglow-dev**: Alpenglow validator and full node
- **dev**: pre-Alpenglow full node

---

## Running Mithril

The `run` command starts Mithril as a live full node - it bootstraps from a Solana snapshot and continuously verifies new blocks as they are produced.

Every cluster runs Alpenglow: native turbine, certificate-driven fork choice, speculative replay, and rooted-durable storage. `network.cluster` names the chain: `mainnet` (the default; `mainnet-beta` is accepted as an alias), `testnet`, or `devnet`. Each built-in cluster carries its genesis hash and public gossip entrypoint, and startup refuses an RPC endpoint whose genesis belongs to another cluster.

A custom (private) cluster uses any other name and must supply `network.genesis_hash`, `network.rpc`, and `turbine.gossip_entrypoint` itself; the shred version is discovered from the entrypoint unless `turbine.shred_version` is set. State files and ledger artifacts are bound to the genesis hash, so a node never mixes state across clusters.

Mithril in its `alpenglow-dev` branch can be run via a command of the following form:
```
./mithril run   --bootstrap new-snapshot   --cluster mainnet   --accounts-path /mnt/mithril-accounts   --ledger-path /mnt/mithril-ledger   --block-source turbine   --turbine-bind-addr 0.0.0.0:8025   --turbine-gossip-bind-addr 0.0.0.0:8020   --turbine-advertised-ip X.Y.X.Y  --consensus-mode validator   --alpenglow-observer-bind-addr 0.0.0.0:8010   --tpu-quic-bind-addr 0.0.0.0:8011   --validator-advertised-ip X.Y.X.Y   --identity-keypair ./validator-keypair.json   --vote-account-keypair ./vote-account-keypair.json   --rpc https://your-rpc.example.com
```

For a custom cluster add `--cluster <name> --genesis-hash <base58 genesis> --turbine-gossip-entrypoint <host:port>`.

### Nix (NixOS / nix-darwin / Home Manager)

See `docs/nix.md` for flake and module usage.

### Hardware Requirements

> **Tip for new users:** The easiest way to run Mithril is on a dedicated small server or mini PC. This avoids disk management headaches from sharing storage with other applications and simplifies the setup process significantly.

**Operating System**
- Ubuntu 24.04 LTS (recommended)

**CPU**
- Higher clock speed CPUs are recommended such as Zen4 Ryzen CPUs, at least 3.5 GHz base clock
- The 6-core AMD Ryzen 5 7640HS performs exceptionally well in our testing
- We haven't extensively tested a wide range of hardware yet - join the `#mithril-hardware` channel on the [Overclock Validator Discord](https://discord.gg/KHAs9ujrN8) to discuss hardware configurations

**Storage**
- Minimum 1 TB PCIe 4.0 NVMe SSD (more storage can be nice, espeecially to retain larger ledger size)
- Two NVMe drives preferable for optimal performance:
  - **Fast NVMe**: Mithril's AccountsDB (requires high IOPS)
  - **Secondary NVMe**: Block storage and snapshots (can be slower)
- Samsung 990 Pro has been exceptional in our testing
- **Filesystem**: We are still testing optimal filesystem configurations (xfs vs ext4) - more guidance coming soon

**Network**
- Mithril works on a home internet connections
- Slower internet speeds will result in longer snapshot download times
- The integrated snapshot finder automatically selects the fastest available snapshot source

### Getting Started

**Step 1: Clone the repository**

```bash
git clone https://github.com/Overclock-Validator/mithril.git
cd mithril
git checkout alpha  # More stable alpha branch
# OR
git checkout dev    # Cutting-edge, may be less stable
```

**Step 2 (Optional): Run setup scripts**

We provide helper scripts for setting up your system. See the [scripts documentation](scripts/README.md) for a detailed walkthrough:
- **Server Setup** - Fresh Ubuntu install (rescue mode) or security hardening (existing Ubuntu)
- **Disk Setup** - Benchmark NVMe drives, format with optimal settings, reset Mithril data
- **Performance Tuning** - Kernel settings, CPU optimization, etc.

```bash
# These scripts require root privileges
sudo ./scripts/disk-setup.sh --setup
sudo ./scripts/performance-tune.sh
```

The scripts create the following directory structure and automatically set ownership to your user:

```
/mnt/mithril-accounts/   # AccountsDB (needs higher random IOPS - use fastest drive)
/mnt/mithril-ledger/     # Blockstore and snapshots (can use slower drive)
    ├── blockstore/
    └── snapshots/
/mnt/mithril-logs/       # Log files (auto-rotated)
```

**Step 3: Install build dependencies**

Mithril requires a C compiler for the zstd compression library:

```bash
sudo apt-get update && sudo apt-get install -y build-essential
```

**Step 4: Install Go 1.27.3**

Mithril pins Go 1.27.3 (see `go.mod`); this is the version CI builds with. Go's "green tea" garbage collector (since 1.25) gives better performance for memory-intensive applications like Mithril.

```bash
# Set Go version and detect architecture
GO_VERSION="1.27.3"
case $(uname -m) in
    x86_64)  GOARCH="amd64" ;;
    aarch64) GOARCH="arm64" ;;
    *) echo "Unsupported architecture"; exit 1 ;;
esac

# Download and install
wget "https://go.dev/dl/go${GO_VERSION}.linux-${GOARCH}.tar.gz"
sudo rm -rf /usr/local/go && sudo tar -C /usr/local -xzf "go${GO_VERSION}.linux-${GOARCH}.tar.gz"
echo 'export PATH=/usr/local/go/bin:$PATH' >> ~/.bashrc
source ~/.bashrc
go version
```

**Step 5: Build Mithril**

```bash
make build
```

This builds the `mithril` binary with version, commit, and branch information embedded. Alternatively, you can use `make release` for a smaller binary with debug symbols stripped.

### Configuration

Mithril runs as one of two node types, selected by `[consensus].mode`:

- **Verifying node** (`mode = "verifying"`, the default) — non-voting: observes, executes, and verifies the cluster. No keypairs required.
- **Validator** (`mode = "validator"`, Alpenglow only) — enables Votor voting, TPU ingress, and scheduled block production. It enforces an identity plus vote-account address, the turbine block source with a gossip entrypoint, a public advertised IP, and the Votor QUIC listener. Like Agave, the authorized voter defaults to the identity; configure a separate authorized-voter keypair when applicable.

Alpenglow verifying and validator modes share the same certificate fork choice. Classic clusters do not start the Alpenglow engine and retain their existing verifying flow.

Generate a starter config for your node type:

```bash
# Verifying node (default)
./mithril config init

# Validator (keypair/socket fields laid out and required)
./mithril config init --validator
```

This creates `config.toml`. **We strongly recommend reviewing [`config.example.toml`](config.example.toml)** for all available options and detailed documentation. At minimum, set:

- `[network].rpc` — RPC endpoint(s), used for catchup, tip polling, and execution verification
- Alpenglow only: `[turbine].gossip_entrypoint` — a cluster gossip entrypoint. **Required for the default turbine block source**: without it the node cannot join the shred tree. Classic clusters default to RPC and do not require turbine gossip.
- Validator profile only: the `[validator]` identity and vote-account keypair paths. Keep the authorized-withdrawer keypair **offline** — it is not needed at runtime.

There is also an interactive wizard (`./mithril setup`) that asks for the node type first and generates the matching config, and `./mithril doctor` validates an existing one.

**Important: RPC Configuration**

Public RPC endpoints have low rate limits. For reliable operation, use a dedicated RPC endpoint for your Alpenglow cluster as the primary:

```toml
[network]
    # Primary RPC first, fallbacks after
    rpc = ["https://your-rpc-provider.example.com", "https://public-fallback.example.com"]
```

Mithril uses the first endpoint and fails over to the others if needed.

### Running Mithril

From inside the `mithril` directory (where you built the binary):

```bash
# If you're not already there:
cd ~/mithril

# Start Mithril (uses config.toml in current directory by default)
./mithril run
```

The `./` prefix tells your shell to run the `mithril` binary in the current directory. Without it, your shell will look for `mithril` in your system PATH.

You can also specify a config file explicitly:
```bash
./mithril run --config /path/to/custom-config.toml
```

**Note:** Do not run Mithril with `sudo`. The setup scripts automatically configure directory permissions for your user.

**What happens:**
1. Mithril queries the cluster to find reliable snapshot sources
2. The full snapshot is streamed and processed (optionally saved to disk for faster restarts)
3. An incremental snapshot is fetched to bring the state closer to the tip
4. Replay catches up toward the tip with RPC `getBlock` calls, then hands off to live blocks reconstructed from native turbine shreds (which carry the Alpenglow block ids and footer certificates)
5. Blocks execute the moment they are assembled; Alpenglow certificates drive fork choice and gate what is promoted to durable storage, and a trailing verifier cross-checks execution results against finalized RPC blocks

### Mithril's Simple RPC Server

Mithril includes a basic RPC server implementation that exposes a subset of Solana-compatible JSON-RPC methods. This is still under active development and not yet feature-complete.

To enable it, set the port in your config:

```toml
[rpc]
    port = 8899
```

Once running, you can query Mithril like any Solana RPC:

```bash
# Query from the same machine
curl http://localhost:8899 -X POST -H "Content-Type: application/json" -d '
  {"jsonrpc":"2.0","id":1,"method":"getBlockHeight"}
'

# Query from another server (replace with your Mithril host IP)
curl http://YOUR_MITHRIL_IP:8899 -X POST -H "Content-Type: application/json" -d '
  {"jsonrpc":"2.0","id":1,"method":"getAccountInfo","params":["YOUR_PUBKEY",{"encoding":"base64"}]}
'
```

**Currently supported RPC methods:**
- `getAccountInfo` - Get account data and lamports
- `getBalance` - Get an account's lamport balance
- `getBankHash` - Get bankhash for a slot (Mithril extension, not standard Solana RPC)
- `getBlockHeight` - Get current block height
- `getBlockProduction` - Get produced and assigned block counts by validator
- `getBlock` - Get retained block summaries or recorded transactions
- `getBlocks` - List produced slots across a retained rooted range
- `getEpochInfo` - Get current epoch info
- `getFirstAvailableBlock` - Get the oldest retained block
- `getInflationReward` - Get retained inflation rewards for an epoch
- `getGenesisHash` - Get the cluster genesis hash
- `getHealth` - Check whether the node is keeping up with the cluster
- `getLatestBlockhash` - Get recent blockhash
- `getLeaderSchedule` - Get the leader schedule for an epoch
- `getMultipleAccounts` - Read up to 100 accounts from one rooted view
- `getSignatureStatuses` - Look up recent signature outcomes or retained receipts
- `getSlot` - Get the slot at the requested commitment (defaults to finalized)
- `getVoteAccounts` - Get current and delinquent vote accounts
- `getTransaction` - Get a recorded transaction by its first signature
- `minimumLedgerSlot` - Get the oldest slot covered by retained block history
- `sendTransaction` - Forward a signed transaction to upcoming leaders. The node sends one round, even when `maxRetries` is set. A returned signature does not confirm the transaction.
- `simulateTransaction` - Simulate a transaction

On Alpenglow, `getInflationReward` can publish verified canonical rewards before
the account checkpoint reaches disk. `confirmed` and `finalized` share that view;
`processed` is not supported. The default epoch and `minContextSlot` check use the
same reward-read slot. Other RPC methods may still use an older durable view.
Recovery withdraws the in-memory view, and a restart restores only
durable history. Retention follows durable checkpoints. Advisory or disabled
execution verification keeps reward reads on the durable view.
Credited rewards are readable while other staking partitions are still pending.
Requests for pending partitions return `-32017` with verified distribution
progress; pruned history returns `-32001`, and unknown history returns `-32004`.

`getSlot` accepts an optional config object with `commitment` and `minContextSlot`.
On Alpenglow, `processed` uses the live replay slot; `confirmed` and `finalized`
use the published rooted slot. If that slot is below `minContextSlot`, the request
returns error `-32016` with the available slot in `data.contextSlot`.

`getAccountInfo`, `getBalance`, `getVoteAccounts`, `getLeaderSchedule`, and
`getBlockProduction` use the rooted view and do not support `processed`.

On an Alpenglow verifying node, set `[rpc].transaction_history = true` to
record transactions for `getTransaction` and full `getBlock` responses. Set
`[rpc].signature_statuses = true` to serve recent signature statuses. Both are
off by default and require a nonzero RPC port. Enabling either option makes the
RPC listener HTTP-only.
After starting from a fresh snapshot, recent signature statuses are unavailable
until the first durable checkpoint.

History does not backfill and may miss blocks even while enabled. Historical
lookups require both a retained receipt and its matching block summary.
Block summaries use a separate rolling window of two epochs' worth of slots,
pruned at batch boundaries. A `null` lookup means no verified result was found
locally, not that the transaction never landed.

Historical `getSignatureStatuses` searches require both options. Retained
transactions support `json` and `base64` encoding. `getBlock` supports
`transactionDetails: "none"` for summaries and `"full"` when history is enabled;
`"accounts"` and `"signatures"` are not supported. History responses omit
`transactionIndex` and `costUnits`.

`getBlocks` and `getMultipleAccounts` are HTTP methods. Block ranges are limited
to retained rooted summaries. Account batches accept up to 100 addresses and
use the rooted view for `confirmed` and `finalized`; `processed` is not supported.
Account batches have a 16 MiB raw account-data limit before `dataSlice` is
applied and a 32 MiB limit on the JSON-encoded values for `jsonParsed` requests.

### Current Limitations

- **RPC still required**: live near-tip blocks stream from turbine shreds, but RPC `getBlock` is still used for catchup and by the trailing execution verifier (Alpenglow certificates attest block *data*, not execution results, so an external oracle cross-checks execution until peer bankhash cross-checking lands).
- **Alpenglow voting is experimental**: validator mode now signs, persists, self-verifies, and broadcasts Votor votes, but should be exercised on the community cluster before production use. Vote history is identity-bound and startup fails closed if it is corrupt. A `vote landed source=votor-quic proof=verified-aggregate` log is emitted only when an exact network-received, BLS-verified certificate includes the validator's rank for a vote present in its durable history; periodic `alpenglow voting stats` lines expose the cumulative confirmation and broadcast counters.
- **Leader edge cases fail closed**: local production intentionally misses epoch-transition slots and slots with active partitioned epoch rewards until producer-side transition handling is implemented. TPU sanitation currently accepts legacy transactions only; versioned transactions are dropped rather than produced incorrectly.
- **Remaining validator services**: repair serving and Rotor relay duty are still future work.

### RPC Sources

Mithril fetches blocks via `getBlock` RPC calls during catchup and uses RPC for trailing execution verification. For **short-term testing**, most free Solana RPC plans are sufficient to try out Mithril.

For **extended testing** or if you'd like to help with longer-running nodes, reach out to us on the [Overclock Validator Discord](https://discord.gg/overclock) — we can provide access to our RPC endpoints.

### Updating Mithril

To update Mithril to a newer version:

```bash
# Stop Mithril (Ctrl+C or kill the process)

# Pull latest changes and rebuild
cd mithril
git pull
make build

# Restart
./mithril run --config config.toml
```

**Note:** The default `bootstrap.mode = "auto"` will reuse an existing valid AccountsDB when available, otherwise it downloads a snapshot. Set `bootstrap.mode = "snapshot"` to use an existing snapshot if available, or `bootstrap.mode = "new-snapshot"` to always download a fresh one.

### Operational Best Practices

**Clean Shutdown**: Always use `Ctrl+C` to stop Mithril cleanly rather than killing the terminal or closing the SSH session. This allows Mithril to flush data and exit gracefully.

**Replay Failures**: `mithril run` returns a nonzero exit status after saving shutdown state and closing AccountsDB when replay fails. A clean cancellation returns success unless shutdown itself fails. Service managers using `Restart=on-failure`, including the Nix systemd service, will restart after a replay failure. A deterministic bank hash mismatch can recur at the same slot on every restart; use a bounded restart policy and investigate repeated failures.

For detailed troubleshooting tips, see [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md).

---

## Compatibility

See [COMPATIBILITY.md](COMPATIBILITY.md) for supported networks and feature gate requirements per release.

---

## Development Milestones

### Milestone 1 (Completed): Reimplementation of the Solana Virtual Machine in Golang
- Completed in August 2024, read more [here](https://overclock.one/rnd/unveiling-mithril).
- Reimplementation of all syscalls, with a comprehensive test suite developed and exercised; bugs found as a result fixed.
- Reimplementation of all native programs, with a comprehensive test suite developed and exercised; bugs found as a result fixed.
- Implementation of the remainder of the runtime and VM, with a comprehensive test suite also developed. Any bugs found as a result of testing and review to be fixed.
- Successfully tested against [Firedancer's Solana conformance suite](https://github.com/firedancer-io/solana-conformance)

### Milestone 2 (Completed): Block Replay and Simple RPC Interface
- Snapshot retrieval and loading.
- Full implementation of transaction (and therefore block) handling (consistently match Mainnet bankhashes).
- Incorporate the AccountsDB and Blockstore facilities that are necessary for data storage and retrieval.
- Minimal RPC interface.
- **Status**: Mithril can retrieve and replay current MainnetBeta blocks. There are rare bankhash mismatches that we are actively investigating.

### Milestone 3 (In Progress): Alpha Release and System Optimization
- First formal audit. No audit is in progress at present, and the code has not been audited for at least a year (see the [disclaimer](docs/DISCLAIMER.md)). This milestone includes development and intensive use of a robust and comprehensive 'conformance suite' for verification of compliance of the VM, interpreter, and runtime as a complete unit. Differential fuzzing will be used to detect differences versus relevant versions of the Labs client, and guided fuzzing will be used generally to uncover security and loss-of-availability issues. Any bugs identified during this phase will be remediated.
- Thorough optimization work on entire system, including on components such as the Virtual Machine and AccountsDB.
- Consensus verification implementation (landed on this branch: the Alpenglow certificate engine drives fork choice and durable-state promotion).
- Direct shred replay support (landed on this branch: native turbine is the default Alpenglow block source; classic clusters default to RPC).
- Achieve multi-epoch runs without bugs (e.g. bankhash mismatches with mainnet)
- Transaction simulation and transaction sending
- Earlier testing on testnet environments.
- **Target**: More polished release midway through Q1 2026.

### Future Directions
- Complete Alpenglow validator mode: add the voting engine (Votor event loop, BLS vote signing, durable vote history), versioned-transaction TPU handling, epoch-transition/reward production, repair serving, and Rotor relay duty on top of the existing fork choice and block producer.
- Add Agave ledger-tool type features for Mithril
- gRPC interface support.
- Expanded RPC feature set.
- Implementation of 'archival node' features including historical replay compatibility.
- Ongoing performance improvements and any bug fixes.
- We welcome community suggestions - please open an issue or join our Discord to discuss ideas!

---

## Community

- **Discord**: Join the [Overclock Validator Discord](https://discord.gg/overclock) for support and discussion
- **Hardware Discussion**: `#mithril-hardware` channel for hardware recommendations
- **GitHub Issues**: Report bugs and feature requests on the GitHub repository
