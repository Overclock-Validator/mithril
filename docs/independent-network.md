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

One validator must have more stake than every other; one lamport is enough.

**Programs.** A new network has only the programs listed in its genesis, besides
the few that are built in. Append
[examples/genesis-programs.toml](../examples/genesis-programs.toml) and copy the
files it names. Without the Stake program nobody can stake after launch, so the
network can never add a validator.

**Epoch length.** `slots_per_epoch` takes 32 to 432,000 slots, by default 8,192.
It cannot change later.

| Slots | Epoch at 0.2 to 0.4 s a block | For |
|---|---|---|
| 256 | 1 to 2 minutes | tests of epoch changes; a node away for that long needs a snapshot |
| 8,192 | 30 to 55 minutes | development |
| 432,000 | 1 to 2 days | the same as mainnet; new stake waits as long to count |

Then create the genesis once and give the same file to every node:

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

## 3. Snapshots for nodes that join later

A node that starts from genesis can only join in the first two epochs. After
that it needs a snapshot. Let at least one node build and serve them:

```toml
[snapshot.build]
full_interval_slots = 4000
incremental_interval_slots = 500          # 0 for full snapshots only
serve = true                              # on the RPC port

[rpc]
port = 8899
bind_address = "0.0.0.0"
```

Both kinds are off by default, and `config.example.toml` describes the other
settings. Take snapshots more often than once an epoch: one from an earlier epoch
than the network's previous one is too old to follow from.

The new node needs no genesis file, only its hash and the address of one or more
nodes that serve snapshots. Its accounts directory starts empty:

```toml
[storage]
accounts = "/data/accounts"
shredstore = "/data/shreds"
snapshots = "/data/snapshots"

[network]
cluster = "my-network"
genesis_hash = "<printed by genesis create, in genesis-summary.json>"
rpc = ["http://203.0.113.1:8899"]
```

It takes the newest state on offer, then repairs the blocks since then. The other
settings are the same as above. The node checks that the accounts are the ones
the snapshot's manifest was made for. It cannot tell whether the manifest is the
network's own, so only name nodes you trust.

A validator that was away too long returns the same way, with a new accounts
directory. Keep its `shredstore`: that holds its record of past votes.

## 4. Validators that join later

The network needs the Stake program from its genesis. Create a vote account for
the new validator, add its BLS key, then delegate stake to it. Mithril has no
command for these transactions yet. With mainnet's features the vote account is
made with `InitializeAccount` and the key is added with `Authorize`
(`VoterWithBLS`, with a proof of possession); `InitializeAccountV2`, which does
both, is not active.

The stake counts from the next epoch, and the validator votes and makes blocks
from the epoch after that. Only 9% of the network's stake can be added per epoch;
more waits its turn. The vote account also needs 0.8 SOL for every epoch it votes
in (1.6 SOL on a network with 400 ms slots). The node itself starts from a
snapshot, as above, with `mode = "validator"`.

## Stopping and restarting

- Blocks stay final while validators holding at least 60% of the stake vote. With
  equal stakes that is 3 of 4.
- A restarted node repairs the blocks it missed from the others.
- After every node has stopped, start them all again with the same configuration.
  Each continues from its own store and recorded votes. Never delete a
  validator's vote history or run two nodes with one identity.
- A node that joined from a snapshot needs one of its `rpc` nodes running when it
  starts, and waits a few slots before it votes. So a network that has stopped as
  a whole needs validators with at least 60% of the stake that still have the
  store they made from the genesis file.

## Limits

- **Falling behind.** A node knows the leader schedule to the end of the epoch
  after its own. Once the network is past that, it needs a snapshot. Longer epochs
  give more time.
- **Other clients.** Snapshots have the format that Agave and Firedancer use, and
  the loading code of Agave 4.5.0 and Firedancer 26.12.1 accepts them. Running
  either client in such a network has not been tried. Firedancer takes epochs of
  at most 432,000 slots.
- **Transactions.** `sendTransaction` forwards a transaction once. One sent while
  the network has stopped is lost and has to be sent again.
- **Old blocks.** A node that catches up repairs every block it missed, so its
  peers must still hold them: raise `turbine.serve_repair_history_gb` if needed.
- **RPC balances.** `getAccountInfo` reads the last state written to disk, which
  can be up to 128 slots old.
- The leader does not produce an epoch's first block when that block replaces a
  builtin program. Another leader's block is then needed.
