# Block-range and multi-account queries

`getBlocks` accepts confirmed and finalized commitments and rejects processed.
Stored summaries stop at the published durable root. A replay-only node
can also list finalized blocks that have not yet folded into the store.
`getMultipleAccounts` uses the
same bank selection as `getAccountInfo`: confirmed selects the finalized bank,
and processed selects the published processed bank. Both methods are HTTP-only
and do not query an external RPC.

`getHighestSnapshotSlot` lists the highest full archive and the highest
incremental built on it (or `null`). The node discovers local archives in
the configured download directory and explicit snapshot paths at startup.
Deleted and empty files no longer count. A retained bank without a full
archive returns `-32008`. This is an inventory, not a verification of contents.

## Block ranges

```json
{"jsonrpc":"2.0","id":1,"method":"getBlocks","params":[123,150,{"commitment":"finalized","minContextSlot":150}]}
```

The response lists produced slots in ascending order, with inclusive endpoints.
The end defaults to the start plus 500,000, saturating on overflow, and is clamped
to the selected tip. After clamping, endpoints may differ by at most 500,000.
An end below the start returns an empty array. `minContextSlot` is checked even
for an empty range.

In stored mode every slot in the selected range needs rooted summary coverage.
Known skipped slots are omitted; an unknown or pruned slot returns
`Block not available` (`-32004`), rather than a partial list. Summary recording
is provided by the Alpenglow block-history integration. This method does not
add backfill or change summary retention.

A listed slot does not guarantee its transaction payload is still retained.
Full blocks require stored transaction history or the inputs to reconstruct
them by replay; see [transaction history](transaction-history.md). A scanner
should persist the last consumed block identity separately from the last scanned
slot, verify that identity on resume, and use `minContextSlot` before advancing
through a requested end beyond the node's current root.

## Multiple accounts

```json
{"jsonrpc":"2.0","id":2,"method":"getMultipleAccounts","params":[["11111111111111111111111111111111"],{"encoding":"base64","commitment":"finalized"}]}
```

Requests accept up to 100 public keys, including an empty array, within 16 KiB of
parameters. Results retain request order and duplicates. Missing or zero-lamport
accounts return null. All results share one context slot.

Base64 is the default. Explicit `base58`, legacy `binary`, `base64` and
`base64+zstd` encodings are supported. Base58 and binary are limited to 128 bytes
of selected data. `dataSlice` requires unsigned integer `offset` and `length`;
`space` continues to report the account's full data length. `minContextSlot`
returns `-32016` when the selected bank is behind the requested slot.
`jsonParsed` uses the same vote-account parser as `getAccountInfo`, including
the V4 BLS public key. Unsupported or malformed account data falls back to
base64. Parsed encoding cannot be combined with `dataSlice`. The single-account
method keeps its separate legacy binary default.

The default account-data budget is 64 MiB per read and cumulatively across
batched account reads in one HTTP request. Slicing does not reduce the charge,
and duplicates count. Set `rpc.multiple_accounts_max_mib` to a positive limit
in MiB, zero for the default, or a negative value to disable both limits. A
retry on a newly selected bank starts a new read budget.

Parsed requests also have twice the data budget (128 MiB by default) for JSON-encoded account
values, counting duplicates, nulls and base64 fallbacks. The fixed response
envelope is separate. Values are measured after encoding; decoder allocations
remain proportional to the charged input, and one value's encoding scratch space
is not covered by this output budget. This is not a whole-process memory limit.

## Admission and recovery

Expensive query methods (including block ranges, multi-account reads, signature
statuses, indexed account queries, vote/leader/block-production/supply/largest-account
queries, cluster nodes, simulations, and large or historical account reads)
share two in-flight response permits. A queued request
waits up to 250 ms for a permit, or 500 ms during a forward fold (including
segment staging) or while the published bank trails the durable root.
Stored block and transaction responses use a separate two-permit pool.
History snapshots also have two permits. If the first call in either pool
requests stored blocks, transactions or historical statuses, it has one second
total to queue for its response permit and its first snapshot permit.
Time spent between those admissions counts against the shared budget. This
does not extend the deadline for the HTTP response or change what is visible.

An HTTP request, including a JSON-RPC batch, can admit two calls from that group.
Admission is held through serialization and the final response flush. Expensive
queries can be refused while other RPC methods remain available. Mixed history
and query batches share one fixed 30-second write deadline; it does not bound
all CPU work or database waits.

Stored block ranges check summary publication and the history-recovery gate.
A changed view cannot return a partially accumulated range. No query infers
finality from retention alone.

Contracts: [getBlocks](https://solana.com/docs/rpc/http/getblocks) and
[getMultipleAccounts](https://solana.com/docs/rpc/http/getmultipleaccounts).
