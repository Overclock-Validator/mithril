# Transaction history and signature statuses

These optional features run on an Alpenglow node in `verifying` mode. Voting
and block-producing configurations reject them. Both options are off by default.
They do not provide archival backfill or query an external history provider.

## Setup

Add these settings to an otherwise working verifying-node configuration:

```toml
[consensus]
mode = "verifying"

[rpc]
port = 8899
transaction_history = true
transaction_history_slots = 16384
transaction_history_max_mib = 1024
transaction_history_reserve_mib = 2048
signature_statuses = true
```

Block history (`block_history = true`, `--rpc-block-history`) retains two epochs of
rooted block summaries for `getBlock`, `getBlocks` and `getFirstAvailableBlock`. It is
off by default, and enabling history or signature statuses turns it on.

The primary setting is `serve` (`--rpc-serve`): `none`, `accounts`, `blocks`,
`wallet` or `history`. Each level includes the ones before it and turns on what it
needs, so `serve = "wallet"` is enough for send and confirm, and `serve = "history"`
for `getTransaction`. The individual switches above still work and can add a
feature to a lower level.

To inspect a folded block with `getBlockDependencies` or `replayBlockTransaction`,
use `serve = "wallet"` with `account_history = true` and transaction recording
off. The node needs the retained block and matching account history. With
`serve = "history"` or `transaction_history = true`, it uses stored receipts
instead of installing the replayer. Both inspection methods then return
`-32011` even when `getTransaction` succeeds.

An existing account history directory must include the durable fold with
the same bank hash as AccountsDB. A mismatch disables account history before
repair. Preserve that directory and restore a matching checkpoint or select a
new, empty history directory. New recording starts at the next fold.

`index_wallets` (`--rpc-index-wallets`) indexes selected addresses for
`getSignaturesForAddress` and owner token queries without filtering recorded
transactions. Use it with `serve = "wallet"` or `"history"`. To also stream
whole blocks, choose `"history"` and enable `block_subscriptions`.

Use `watch` (`--rpc-watch`) instead of `index_wallets` to filter stored transaction
history. With recording enabled, only transactions naming a watched address are
stored and available through `getTransaction`. Because each block may be partial,
`getBlock` accepts `transactionDetails: "none"` but rejects `full`, `accounts` and
`signatures`. This is not access control. Without recording, `account_history`
can reconstruct transactions outside the watch list.

Whole-block history and watched history use separate stores. A watched store
can reopen only on the same network with the same addresses, in any order.
Before changing the list, stop the node and move
`rpc-watched-transaction-history` out of the accounts directory. Preserve it
for rollback. The new store does not backfill older blocks. Moving this store
does not clear previously indexed wallets. Changing `index_wallets` does not
change whole-block recording.

`getHistoryCoverage` (no parameters) reports what the node holds: the retained
block range, the recorded transaction range and size, whether the recorder is
still running and why not, and which rooted blocks in that range have no recorded
transactions. A lookup alone cannot tell such a hole from a transaction that does
not exist. It checks at most the newest 65,536 slots and names at most 64 holes.
Counts describe retained candidates, including forks. The hole check uses one
transaction snapshot and stops at the published root. Retry if a rewind or
pruning invalidates the range. A completion record does not verify every payload.

The coverage check does not reserve data for later calls. The byte limit can
evict records before the slot limit, especially during catch-up. Recheck
`transactions.firstSlot` during long scans. If it passes a slot you still
need, use a source that retains that slot.

History and signature statuses can be enabled independently. The corresponding
flags are `--rpc-transaction-history`, `--rpc-transaction-history-slots`,
`--rpc-transaction-history-max-mib`, `--rpc-transaction-history-reserve-mib` and
`--rpc-signature-statuses`. RPC must have a valid, nonzero port. The example uses
default budgets, not measured hardware recommendations. The logical history
budget must be at least 80 MiB; retention and the free-space reserve must be positive.

Whole-block history lives in `rpc-transaction-history` below the accounts
directory and is bound to the genesis hash. Its WAL remains enabled independently
of the AccountsDB index-WAL setting. Use the same access controls as other RPCs.
Enabling transaction history, signature statuses, account history, or wallet
indexing disables WebSocket upgrades on the base RPC port.
Otherwise the base port accepts individual RPC requests over WebSocket,
up to four in flight per connection. Sending more closes the connection.
It is not a subscription endpoint.
Subscriptions use the same bind address on the next port (8899 → 8900).
They are unavailable if the base port is 65535 or the next port cannot bind.
Restrict both listeners. Configuration must remain unchanged while the server runs.

Use `serve = "wallet"` or `signature_statuses = true` for recent signature
notifications. A watch list alone does not cover arbitrary signatures.

`sendTransaction` needs an explicit `network.rpc` or `--rpc` for leader
discovery. Offline replay never forwards. The returned signature confirms
forwarding, not execution. Without status tracking only the initial send is
attempted. With tracking, `maxRetries` limits additional attempts; zero
disables them. The node can retry at most once every two seconds while
healthy, on a complete processed bank where the signature is absent and
the blockhash or nonce is still valid. A processed success pauses retries
until finalization or rollback. The queue holds up to 1,024 signatures for
at most two minutes; recovery or shutdown clears it. Check
`getSignatureStatuses` before deciding to resubmit.

`programSubscribe` reads writes at each selected replay bank and needs no
account index. It sends no initial snapshot. A client that loses its connection
must resynchronize; for a snapshot via `getProgramAccounts`, configure the
program index first. A folded bank no longer has a complete write set.

Set `log_subscriptions = true` under `[rpc]` to enable `logsSubscribe` on
a verifying node. This enables at least the wallet service and captures logs
even when no clients are connected. Subscribe to `"all"`, `"allWithVotes"`, or
`{"mentions":["<address>"]}` with one address. The default is finalized;
processed notifications can be rolled back. The live buffer retains at most
64 banks and charges up to 128 MiB, not a process memory limit. No historical
logs are replayed on connect. A capture gap, evicted bank or slow reader can
close the connection. Reconcile missed slots separately before resuming.

For slot timing, use `slotsUpdatesSubscribe` without parameters on a
verifying Turbine node with signature results (`serve = "wallet"` or
`"history"`). This is an unstable, live-only feed. Timestamps are Unix
milliseconds at the source. `firstShredReceived` comes from the receiver.
`completed` means local assembly finished, including assembly from stored
shreds during catch-up. It does not prove live arrival. A streamed bank's
open time is reported only once its input is validated, so timestamps
can arrive out of order.

`frozen` requires complete transaction results and entry indices. It counts
nonempty entries and separates successful and failed transactions. `dead`
currently reports only rejected bank footer times outside the allowed range,
not discarded attempts or skipped slots. `optimisticConfirmation` and `root`
are emitted together at finalization. Reconnect after a reset or overflow.

For live blocks, set `block_subscriptions = true` with `serve = "history"`
and no `watch` filter. Subscribe on the WebSocket port:

```json
{"jsonrpc":"2.0","id":1,"method":"blockSubscribe","params":["all",{"maxSupportedTransactionVersion":1}]}
```

Use `{"mentionsAccountOrProgram":"<address>"}` instead of `"all"` to receive
only matching transactions. Both confirmed and finalized wait for finality.
Defaults are base64, full details and no rewards. Live blocks also support
accounts, signatures and none. A version
error repeats at the affected slot until you resubscribe with a suitable
version. A missing or oversized block reports `BlockStoreError`; reconcile
that slot separately. A reset, backlog or slow connection can disconnect
the client. This feed does not backfill on reconnect.

The server allows eight block subscriptions and keeps up to 64 banks or
128 MiB of charged receipts plus one conversion. This is not an RSS limit.

## Block and transaction responses

```json
{"jsonrpc":"2.0","id":1,"method":"getBlock","params":[123,{"encoding":"json","maxSupportedTransactionVersion":1}]}
```

```json
{"jsonrpc":"2.0","id":2,"method":"getTransaction","params":["TRANSACTION_SIGNATURE",{"encoding":"base64","maxSupportedTransactionVersion":1}]}
```

Replace the slot and first signature with retained data from this node.
Only advertise versions your client can decode. A newer transaction returns
`-32015` rather than being skipped. When known, `numRewardPartitions` is
independent of the `rewards` option.
`getBlock` defaults to `transactionDetails: "full"`. Use `accounts` to return
signatures, resolved account keys and balance metadata without instructions
or logs. Both modes enforce the requested transaction version. Full responses
support JSON, base64, `jsonParsed`, and (when `maxSupportedTransactionVersion`
is omitted or `0`) `base58` and `binary`. `jsonParsed` resolves addresses from
the recorded transaction, including inner instructions. It parses System
transfers, allocation, assignment, and account creation, Token/Token-2022
transfers (including checked transfers), `initializeAccount3`,
`initializeImmutableOwner`, `getAccountDataSize`, and UTF-8 memos. Other
instructions return the program ID, account addresses, and base58 data. The
HTTP parsed transaction array is limited to 32 MiB; use base64 if an expanded
block exceeds it.

`signatures` returns the first signature of each transaction in block order,
without a transaction-version limit. It verifies the complete stored block
without keeping copies of the transaction bodies. Only `none` skips reading
transactions entirely. Use `rewards: false` to omit block rewards. Missing
payloads never silently become summary-only responses.

Recorded metadata includes execution errors, fees, pre/post lamport and token
balances, inner instructions, resolved addresses, compute units and return data.
New receipts also retain bounded execution logs and transaction cost units.
The recorder skips a message if it would bring the total to 10,000 bytes
or if it already holds 10,000 entries. It inserts one `Log truncated` marker
on the first skip. Later messages can still fit. A node with a different
log limit can return more or fewer lines for the same transaction.
A captured empty log is `[]`; an unavailable log is `null`. Version-1 receipts
without logs or `costUnits` remain readable with null logs and no `costUnits`.
Replaying an existing block can upgrade a stored receipt only when the core
encoding matches exactly; the store charges the extra bytes against retention
and keeps the existing receipt if it cannot make room.
Transaction rewards are an empty list when requested. Block rewards come
from block history. `getTransaction` includes the zero-based `transactionIndex`
when the original position is known. Watched receipts omit it because their
position in a filtered list is not the position in the block.

With stored history, `getBlockTime` and `getBlock` with `rewards: false`
can answer from a retained finalized bank before the next accounts fold.
`getTransaction` and block requests that include transactions or signatures
also need the committed receipts. The node verifies the selected chain,
bank and parent against the stored header. A receipt alone cannot establish
finality. Block rewards and the durable coverage range still wait for the fold.

Confirmed and finalized receipt reads share the finalized view. Processed
reads are refused.

`getTransaction` returns null when there is no retained canonical match, including
pruned and not-yet-finalized transactions. Disabled or unavailable history,
including a read that cannot establish a consistent bank, returns `-32011`.
Damaged or ambiguous records return the same error, not a partial receipt. Full block
requests fail when payloads are missing or invalid.

## Watched addresses

`getSignaturesForAddress` pages through transactions captured for a watched
address, newest first. Both signature bounds are exclusive. The limit is 1–1,000;
`minContextSlot` applies to the selected bank, not to each transaction. A cursor
outside the index is an error. A watch does not backfill earlier blocks.

If the index worker falls behind, retry. A known dropped transaction capture
instead leaves a gap marker in the wallet index. A token scan or restart cannot
recover that history. Rebuild from the missing range or start a new index in a
fresh `rpc.wallet_index_dir` and treat its coverage as starting there.

## Signature statuses

```json
{"jsonrpc":"2.0","id":3,"method":"getSignatureStatuses","params":[["TRANSACTION_SIGNATURE"],{"searchTransactionHistory":true}]}
```

Requests accept at most 256 first signatures within 32 KiB of parameters and
preserve order and duplicates. Omit the config, pass null, or pass an empty
object for recent-only lookup. When present, `searchTransactionHistory` must
be a boolean.

The response context is the selected replay slot. With a result cache, the
default is `processed`. Outcomes covered by the verified finalized bank are
`finalized` with null confirmations, even before the bank is folded to disk.
Newer outcomes are `processed` with zero confirmations. The cache does not
infer `confirmed` from elapsed slots or establish finality itself.

With only the replay history available, the default is the finalized bank.
An explicit `processed` request can return finalized hits with the processed
context, but a miss while that context is ahead of finality is unavailable.

A clean miss returns null. An unresolved miss across a retained capture gap,
recovery or conflicting identities returns `Signature status unavailable`
(`-32000`). The in-memory cache starts cold after restart; its 128 MiB logical
entry budget is not a whole-process memory limit or a guarantee that 300 dense
banks fit. Historical search uses retained transaction history when enabled.
Otherwise it can use the account-history signature index. If the method is
enabled but neither history source is available, a historical request returns
`-32011`. Stored results must match canonical block summaries and bank hashes.

If replay appends a newer bank during a stored-history lookup, a batch of
positive results at or below the unchanged root can keep its selected bank
and context slot. This requires the same chain and a valid account view.
An unresolved signature, a root change or a fork switch cannot use this path.

For `-32000`, check `rpc_signature_status_refusals_total` by reason.
`view_changed` means the read still needed a fresh bank selection after
one retry. `admission` counts failures to acquire an HTTP response permit.
Other reasons are `recovery`, `limit`, `timeout`, `canceled`
and `unavailable`. The counter excludes subscription polls and successful retries.

## Resource limits and recovery

Observer replay waits for its previous history write before admitting another
capture. Oversized or incomplete captures leave gaps. Recording failures do not
change execution decisions; conversion or storage errors stop new recording,
while retention refusals allow later writes to retry.

Retention counts candidate blocks, including forks, from the newest retained or
incoming candidate. A deep rewind can leave gaps until replay catches up. A
write prunes at most 64 candidates. Logical-byte limits exclude WALs, engine
overhead, obsolete files and versions pinned by readers. Deletion does not
guarantee immediate filesystem space recovery. Opening and writing require the
free-space reserve plus one maximum batch; low space can also refuse pruning.

Two stored-history responses may be in flight at once (16 response permits when
replaying from account history, serialized by `rpc.concurrent_replays`).
`getSignatureStatuses` shares the separate two-permit query pool with other
expensive query methods (see [rpc-queries.md](rpc-queries.md)). Each HTTP
request can admit at most two calls per pool, including batch members.
Admission remains held through serialization and the final flush. Mixed batches
share one fixed 30-second socket-write deadline, which does not bound CPU work,
database mutex waits or total handler lifetime.

For a refused read, check `rpc_history_queue_timeouts_total` by `stage`.
`response` counts timeouts waiting for a stored-history response permit;
`snapshot` counts timeouts waiting for a transaction snapshot permit.
Neither counter measures time spent syncing a write.

The transaction store uses a 32 MiB database cache. The engine reserves
space against that budget for write buffers, with a 16 MiB memtable size.
This is separate from the on-disk history limit. Single HTTP `getBlock`
requests for full JSON transactions can reuse up to 64 encoded results totaling
at most 64 MiB (each at most 16 MiB). Every read still checks the selected bank,
receipt bytes and signature index. A different header, transaction digest or
request configuration forces a fresh encoding. These bounds exclude in-flight
responses and temporary buffers.

Shutdown joins HTTP handlers, the peer-refresh loop and the history writer before
closing borrowed stores. A timeout leaves databases open until process exit.
Recovery blocks new canonical reads until account recovery, resume reconstruction
and root publication complete. Existing owned read snapshots may finish against
their previously selected view.

## Diagnostics

The existing metrics endpoint reports `transaction_history_captures_total{result}`,
write duration, pending-write start time, candidate count, logical bytes and first
and last candidate slots. A pending-write timestamp of zero means no write is
pending. Storage gauges describe recorded candidates, not gap-free coverage or
verified finality. Compare capture refusals, write duration and actual disk space
when diagnosing missing receipts. Pebble fatal storage errors can terminate the
process; this profile is restricted to non-voting nodes.
