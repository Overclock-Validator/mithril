# Rooted stake totals for getVoteAccounts

`getVoteAccounts` maintains activated stake by vote account in memory. The
initial scan loads the existing stake-candidate index and reads accounts in
batches of up to 2,048 keys. Up to four workers split a 64 MiB account-data
budget. These reads do not admit accounts to the replay cache. The stake
lock covers at most 512 candidates at a time. Subsequent account commits
update only changed delegations.

By default the first request starts the scan. Set `warm_vote_accounts = true`
in `[rpc]` to scan in the background at startup, then decode vote records
through the normal request path. An early request shares the scan and may
still wait. Check the startup log for
`RPC vote stake cache ready` before routing vote traffic. This is separate
from node health. Shutdown cancels the scan and waits for the workers;
recovery or a failed scan can require a new on-demand scan.

Filtered requests select one vote record and one total; unfiltered requests still
enumerate vote accounts, but neither path rescans stake accounts on each request.
Initialized vote-account records are decoded lazily and reused until a committed
write touches that account. The cache owns the RPC fields and up to five credit
entries, not account buffers. Stake totals, epoch membership and delinquency are
applied per request. Returned credit slices are copies owned by the caller.

The writer only invalidates touched vote records; it performs no additional vote
decoding or I/O. Rewind, recovery and failed writes clear all parsed records. Loads
check the account version under the invalidation lock before entering the cache,
so an old in-flight decode cannot resurrect a record after a concurrent commit.
The final response still checks bank identity and account version even on a fully
cached read. Unknown or invalid filtered keys do not create negative cache entries.

The retained data is one compact delegation/contribution per live delegated
stake account, plus totals per vote account. Full account buffers are not retained.
Memory is proportional to delegated stake accounts. Bootstrap temporarily tracks
changed keys while loading candidates. Recalculation walks the existing map
without allocating or copying a whole-cache key list.

## RPC options

`getVoteAccounts`, `getLeaderSchedule` and `getBlockProduction` read the
published rooted state. They accept `confirmed` and
`finalized`; `processed` returns an unsupported-commitment error rather than a
rooted result mislabeled as processed. This does not provide a separate optimistic
confirmed account view. `getBalance` and `getAccountInfo` also support reads
at the published processed bank.

`keepUnstakedDelinquents: true` includes unstaked accounts in the delinquent list.
The default is false. It does not change the current-account list.

`getLeaderSchedule` supports `keyByVoteAccount: true` when the retained schedule
contains the selected vote account for each leader slot. The `identity` filter
still selects a node identity. A node-keyed compatibility schedule without vote
account provenance returns an error for this option; it does not infer a vote
account from the node identity.

## Publication and recovery contract

- AccountsDB brackets writes with a process-local version. An odd version or
  failed write cannot serve a committed cache view.
- Observers receive borrowed changed accounts after successful writes, before the
  version becomes readable. They perform no I/O and retain only decoded values.
- A response must match both the account version and the RPC's published bank
  identity from start to finish. A durable fold alone does not publish its
  account values under the previous RPC bank context.
- Initialization merges commits while scanning. Placeholders cannot resurrect
  closed accounts, and accounts created after the candidate snapshot are supplied
  by the observer. No unchanged-root interval spanning the full scan is required.
- Epoch, stake-history, or warmup-feature changes trigger a RAM-only recalculation
  in bounded chunks. Per-entry calculation tags count concurrent updates exactly
  once; new activation inputs cancel an unfinished calculation.
- Recalculation holds the cache mutex for every map iterator step, read and write,
  releasing it after each 512 visited entries, including already-counted entries.
  Commits between chunks may delete or insert keys: the observer removes old
  contributions and counts updated/new entries with the current calculation tag.
  Those tags prevent double counting whether the iterator sees an insertion or
  skips it, as permitted by [Go's map range semantics](https://go.dev/ref/spec#For_range).
  After each lock reacquisition, generation and calculation checks reject resets
  or changed activation inputs before the iterator advances again. This bounds
  entries processed per lock hold, not a hard wall-clock latency guarantee.
- Rewind, recovery, and failed writes invalidate the derived view. Recovery also
  clears old account-read caches before a rebuild. Reusing the same slot on another
  fork cannot reuse its old stake totals. Failed writes require successful repair
  or a subsequent successful write before the account version is readable again.

This cache adds no durable index, disk writes, or manifest format changes. It is
reconstructed after process restart.

The durable vote-candidate index also keeps the original version-1 manifest
format: `PrevValid` is exactly 0 or 1, as required by older rewind readers.
Vote membership is an in-memory hint during normal commits. Recovery derives it
from account headers in the CRC-checked segment before atomically installing the
primary index, vote candidates, and fold watermark. This adds header reads only
for batches whose index application must be replayed. Metadata/read failures
leave that batch's files intact and do not advance its watermark.

The reader also accepts v1 manifests carrying an optional bit-1 vote hint,
preserving their undo pointers while new manifests emit strictly 0 or 1. A
format-version bump alone would not preserve downgrade compatibility, because
v1 recovery treats unknown manifest headers as orphans.

## Startup and readiness

The first request and recovery scan delegated stake accounts from storage.
Epoch and stake-history changes recalculate totals in memory without a disk
scan. Normal commits inspect changed accounts and decode only stake candidates
on the writer path. RPC callers waiting for initialization can cancel between
batches.

Before routing vote traffic after startup or a rewind, send one private
unfiltered `getVoteAccounts` request with a startup timeout, check for an RPC
error, then verify with a known `votePubkey`. Healthy replay alone does not
mean this cache or the separate account indexes have finished warming up.
