# Mithril MCP

Mithril MCP works with Codex, Claude Code, Cursor, VS Code, and other clients
that support stdio MCP. It lets them inspect a Mithril node through its RPC,
metrics, logs, state, and replay data. The default `monitor` profile is
read-only.

The client launches Mithril as a local stdio process and stops it when the
session ends. A remote connection uses the same stdio transport over SSH.

## Quick start

Build Mithril:

```bash
make build
```

### Codex

```bash
./mithril mcp setup codex
codex mcp list
```

Setup leaves a matching entry and its custom settings alone. If a different
`mithril` entry exists, edit it in Codex. Setup records the binary's absolute
path. After a Nix upgrade, update the entry if that path changes, or point
your client at the stable path in your Nix profile.

### Claude Code

```bash
./mithril mcp setup claude
claude mcp get mithril
```

The Codex and Claude Code setup commands register Mithril for the current user
and record the binary's absolute path.

### Cursor

Run `./mithril mcp config`, then put its output under `mcpServers.mithril` in
`~/.cursor/mcp.json` or a project `.cursor/mcp.json`:

```json
{
  "mcpServers": {
    "mithril": {
      "type": "stdio",
      "command": "/absolute/path/to/mithril",
      "args": ["mcp"]
    }
  }
}
```

### VS Code

```bash
./mithril mcp setup vscode
```

Review the command and arguments in VS Code before choosing **Install**.

For a workspace-specific setup, run `./mithril mcp config`, then put its output
under `servers.mithril` in `.vscode/mcp.json`:

```json
{
  "servers": {
    "mithril": {
      "type": "stdio",
      "command": "/absolute/path/to/mithril",
      "args": ["mcp"]
    }
  }
}
```

### Other MCP clients

`mithril mcp config` prints a standard stdio server entry:

```json
{
  "type": "stdio",
  "command": "/absolute/path/to/mithril",
  "args": ["mcp"]
}
```

Add the entry as a server named `mithril` using your client's MCP settings.
MCP clients use different names for the outer configuration object, but the
server entry is the same.

## Remote node

First confirm that SSH works without a password or host-key prompt:

```bash
ssh NODE true
```

Codex can add the remote server directly:

```bash
./mithril mcp setup codex \
  --ssh NODE \
  --remote-binary /absolute/path/to/mithril
```

For another client, generate its stdio entry:

```bash
./mithril mcp config \
  --ssh NODE \
  --remote-binary /absolute/path/to/mithril
```

SSH uses your existing host alias, known-hosts entry, and authentication
configuration.

## Check the connection

Ask the client to call `mithril_mcp_info`, then `mithril_diagnose`. Both calls
should return structured node information. The remaining monitor tools cover
slots, metrics, logs, replay state, rewards, bank hashes, and shutdown state.

With `--config`, MCP uses the node's local RPC and metrics listeners. If the
listener isn't an unambiguous local address, set `MITHRIL_RPC_URL` or
`MITHRIL_METRICS_URL` explicitly. An empty override disables that source.

When MCP loads a node config, it checks each RPC endpoint's genesis hash
against the configured network before sending the tool's request. A mismatch
or a failed check stops that request. Without a node config, MCP does not
assume a network. A matching hash identifies the cluster, not the operator or
the bank that will answer the next request.

When a network is configured, health checks exclude state files with a missing
or different genesis hash. You can still inspect the file with
`mithril_read_shutdown_state`. Replay statistics also remain readable as
history. For a current replay verdict, diagnosis needs a file updated within
the past minute and at least 20 complete samples from the end of the file with
ordered completion times in that minute. It scans up to 8 MiB from the end
and keeps up to 100 matching records. The full window remains available as
`replay_stats`; `recent_replay_stats` shows what was used for the verdict.

`mithril_read_divergence` scans legacy bank-hash mismatch files. An empty
scan does not establish that the active database is healthy.
`mithril_read_rewards` compares calculated voting rewards with the recorded
RPC list. A match does not verify payouts.

With a reference RPC configured, `mithril_cross_check_slot` reports two
independent observations: Mithril's unfinalized replay position (which may
still be executing) and the reference slot with its **requested** commitment.
This monitor cannot verify a completed Mithril bank at that commitment. Even
equal positions are `not_comparable`, and diagnosis marks the cross-check
`unknown`. No lag or threshold verdict is produced; the configured
`slots_behind_warn` value in `mithril_mcp_info` is not applied.

## Agent instructions

Mithril returns usage guidance through MCP discovery or legacy initialization, so a project rule is
not required. To pin the same workflow in a repository, add this to
`AGENTS.md`, `CLAUDE.md`, or your client's project instructions:

> For Mithril node questions, use the Mithril MCP tools. Call
> `mithril_mcp_info` first, then `mithril_diagnose`; treat `unknown` or
> `evidence_complete=false` as incomplete evidence.

## Profiles

- `monitor` is the default read-only profile.
- `diagnostic` adds account reads, transaction simulation, and profiling. Use
  `./mithril mcp config --profile diagnostic` only when those tools are needed.

Metrics require a node build that identifies its Mithril metrics endpoint.
Upgrading only the monitor won't enable metrics on an older node.
Starting a live node leaves existing MCP processes running. If startup reports
a possible competing validator, inspect it and stop it with its service manager
before retrying.
CPU and heap profiling require the node's optional debug listener with Mithril's
MCP profile routes. Keep it private; MCP does not use generic Go profiling.

The profile limits which tools a client can call. It does not change Linux
file permissions. Run MCP as a separate unprivileged user; for SSH, use that
user on the node. Do not use the validator's account or give MCP sudo access.

Give this user read access only to the observations you want to share:
`mithril_state.json`, the selected logs and `replay_timings.jsonl`, and any
reward or divergence files you need. Allow directory traversal and, where MCP
lists artifacts, directory listing. Keep these files non-writable by MCP,
including after rotation or replacement. Do not grant access to identity or
vote keys, private node configuration, or the contents of the account store.
If you pass `--config`, use a separate readable TOML with the network and paths
MCP needs, not a copy containing operator credentials.
