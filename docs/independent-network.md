# Running an independent network

Mithril nodes can start a network from its own genesis and run it without any
outside RPC, snapshot or entrypoint. The profile `alpenglow-mainnet-v2` starts
with the Alpenglow feature deployed on mainnet.

## 1. Create the genesis

Give each validator an identity, a vote account and a stake account keypair, for
example with `solana-keygen`. Print the BLS key each one will vote with:

```sh
mithril genesis bls-pubkey validator-1.json
```

List them in a TOML file as in [examples/genesis.toml](../examples/genesis.toml),
with the newer profile, plus a funded account to pay for transactions:

```toml
profile = "alpenglow-mainnet-v2"
creation_time = "2026-12-18T00:00:00Z"
```

One validator must have more stake than every other; one lamport is enough. Keep
the default of 8,192 slots per epoch, see Limits. Then create the genesis once and
give the same file to every node:

```sh
mithril genesis create --config genesis.toml --output genesis
mithril genesis init --genesis genesis/genesis.tar.bz2 --accounts-path /data/accounts
```

## 2. Configure the nodes

Each node runs `genesis init` into its own empty accounts directory, then
`mithril run --config node.toml`. These settings differ from a mainnet node:

```toml
[storage]
accounts = "/data/accounts"
shredstore = "/data/shreds"

[network]
cluster = "my-network"
rpc = []                                  # no outside RPC

[block]
source = "turbine"
turbine_bind_addr = "0.0.0.0:8001"

[validator]
identity_keypair = "/keys/validator-1.json"
vote_account_keypair = "/keys/vote-1.json"
tpu_quic_bind_addr = "0.0.0.0:8004"
advertised_ip = "203.0.113.1"             # reachable by the other nodes

[consensus]
mode = "validator"                        # "verifying" for a node that does not vote
alpenglow_observer_bind_addr = "0.0.0.0:8010"

[turbine]
gossip_entrypoint = ""                    # first node only
gossip_bind_addr = "0.0.0.0:8002"         # open for UDP and TCP
serve_repair_bind_addr = "0.0.0.0:8003"
```

Start one validator without an entrypoint. Every other node uses the gossip
address of any running node. The first node makes no blocks until it can reach
another one, unless it is the network's only validator. Send transactions to any validator's RPC with
`sendTransaction`; it finds the leaders through gossip.

## Stopping and restarting

- Blocks stay final while validators holding at least 60% of the stake vote. With
  equal stakes that is 3 of 4.
- A restarted node repairs the blocks it missed from the others.
- After every node has stopped, start them all again with the same configuration.
  Each continues from its own store and recorded votes. Never delete a
  validator's vote history or run two nodes with one identity.

## Limits

- **Falling behind or joining late.** A node knows the leader schedule to the end
  of the epoch after its own. Once the network is past that, the node ignores
  live blocks and waits forever. So a node can be offline for at most one to two
  epochs, and a new node, which starts at genesis, can join only during the first
  two. Lifting this needs snapshots of the network, which Mithril does not
  produce yet. Use the longest epochs: 8,192 slots take 30 to 55 minutes at 0.2 to
  0.4 s a block.
- **Old blocks.** A node that catches up repairs every block it missed, so its
  peers must still hold them: raise `turbine.serve_repair_history_gb` if needed.
- **RPC balances.** `getAccountInfo` reads the last state written to disk, which
  can be up to 128 slots old.
- The leader does not produce an epoch's first block when that block replaces a
  builtin program. Another leader's block is then needed.
