# Rooted stake totals for getVoteAccounts

`getVoteAccounts` maintains activated stake by vote account in memory. The
initial request loads the existing stake-candidate index and reads accounts in
batches of 512. Subsequent account commits update only changed delegations.
Filtered requests select one vote record and one total; unfiltered requests still
enumerate vote accounts, but neither path rescans stake accounts on each scrape.
Initialized vote-account records are decoded lazily and reused until a committed
write touches that account. The cache owns the RPC fields and up to five credit
entries, not account buffers. Stake totals, epoch membership and delinquency are
applied per request. Returned credit slices are copies owned by the caller.

The first unfiltered request after startup, recovery or rewind also scans the
account index to refresh vote-account candidates. This can take
longer on large stores; cancelled scans can resume after the last completed batch
on the next request unless the account view was invalidated. Reopening or
rewinding the database starts a fresh scan.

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

`getVoteAccounts`, `getBalance`, `getLeaderSchedule`, `getBlockProduction`, and
`getAccountInfo` read the published rooted state. They accept `confirmed` and
`finalized`; `processed` returns an unsupported-commitment error rather than a
rooted result mislabeled as processed. This does not provide a separate optimistic
confirmed account view for classic consensus. `getSlot` and `getEpochInfo` keep
their existing processed-counter support.

`keepUnstakedDelinquents: true` includes unstaked accounts in the delinquent list.
The default is false. It does not change the current-account list.

`getLeaderSchedule` supports `keyByVoteAccount: true` when the retained schedule
contains the selected vote account for each leader slot. The `identity` filter
still selects a node identity. A node-keyed compatibility schedule without vote
account provenance returns an error for this option; it does not infer a vote
account from the node identity.

## Publication and recovery contract

- AccountsDB brackets writes with a process-local version. An odd version,
  pending legacy write, or failed write cannot serve a committed cache view.
- Observers receive borrowed changed accounts after successful writes, before the
  version becomes readable. They perform no I/O and retain only decoded values.
- A response must match both the account version and the RPC's published bank
  identity from start to finish. A durable fold or completed legacy write alone
  does not publish its account values under the previous RPC bank context.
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

The reader still accepts the 2/3 flag bytes emitted by earlier revisions of the
RPC branch, preserving their undo pointers. Existing files are not automatically
rewritten: stores that already contain those flags must use the corrected reader
for recovery/rewind, or be rebuilt before downgrading to a pre-RPC binary. Newly
written manifests are compatible with the original reader. A format-version bump
alone would not make downgrade safe, because older recovery treats unknown
manifest headers as orphans.

## Work and validation

The first request and recovery still require account reads. Epoch/input changes
require work proportional to delegated stake accounts, but no disk scan. Normal
commits inspect changed accounts and decode only stake candidates; this cost is
paid by the account writer. RPC callers waiting for initialization can cancel.
The cache checks cancellation between read/calculation batches.

```sh
GOMAXPROCS=2 go test -race ./pkg/accountsdb ./pkg/rpcserver
GOMAXPROCS=2 go vet ./pkg/accountsdb ./pkg/rpcserver
```
