# Serving repairs

A Mithril node that takes part in gossip answers other nodes' signed repair
requests from the shreds it has verified. It is on by default when
`storage.shredstore` and a gossip entrypoint are set. Open UDP port 8003 inbound.

```toml
[turbine]
serve_repair_bind_addr = "0.0.0.0:8003"      # "" disables it
serve_repair_history_gb = 8                  # 0: only the last 512 slots
serve_repair_max_bytes_per_second = 12000000 # Agave's limit, all peers together
```

If the port cannot be opened, the node logs a warning and runs without serving.

## Requests

| Variant | Request | Answer |
|---|---|---|
| 8 | WindowIndex | the data shred at that index |
| 9 | HighestWindowIndex | the slot's highest data shred, if it is at or above the index or ends the slot |
| 10 | Orphan | the highest data shred of the slot and of up to 10 ancestors |
| 12 | ParentAndFecSetCount | the parent and FEC set count behind a block ID, with a Merkle proof |
| 13 | FecSetRoot | one FEC set root behind a block ID, with a Merkle proof |
| 14 | WindowIndexForBlockId | the data shred at that index, if it belongs to that block |

Variant 11, AncestorHashes, is not answered; Agave has dropped it too. The
answers to 12 to 14 need a block ID this process has seen: blocks completed
before a restart are served by 8 to 10 only.

## What is served

- **Spool.** Replay's own shred spool: every shred that passed signature
  verification, and the data shreds rebuilt from coding shreds, which are written
  in the background once their slot completes.
- **History.** Slots the spool no longer needs, and the blocks this node
  produced. It lives in `repair-history` inside the spool directory and drops its
  oldest slots at the size limit.

Neither is a ledger. Both are caches that may be deleted while the node is down.
A lookup reads one record by offset and checks its checksum, slot and index. It
holds the spool's lock, which live intake also takes, only to find the offset.

## Limits

- A request must name this node, carry a timestamp within 10 minutes and have a
  valid signature.
- The first request from an identity and address is answered with a signed ping.
  Shreds are sent only after the matching pong, so a forged source address
  cannot direct shreds at someone else. A pong is valid for 20 minutes.
- Each source may send 2,000 requests per second. All answers together stay
  within `serve_repair_max_bytes_per_second`.
- Pings to this node are answered at up to 10 per second per source and 1,000 in
  all. Pongs that match no outstanding ping are dropped before their signature
  is checked.
- Tables of peers hold at most 65,536 entries.

The file log reports `serve repair stats` with the counts for each kind of
request, answer and drop.

## Not tested

Interoperability is tested between Mithril nodes and against the wire format in
Agave's source, not against a running Agave node.
