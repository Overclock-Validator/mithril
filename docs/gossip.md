# Gossip

A node running `block.source = "turbine"` takes part in Solana gossip. It speaks
Agave's protocol and exchanges contacts only: where each node receives shreds,
repair requests, votes and transactions. Votes, epoch slots and other values are
read past and not stored.

- **Push.** Every 2 seconds it sends its signed contact to up to 128 nodes,
  with one more packet of other nodes' recent contacts, in rotation.
- **Pull.** It asks up to 8 random nodes for the contacts it lacks, first after
  half a second, then at growing intervals up to 10 seconds.
- **Answering pulls.** It sends the caller the contacts it lacks, up to about
  40 KB per request and 1 MB per second in all. The caller must first return a
  signed ping from the address it sent from.
- **Table.** It holds up to 8,192 contacts and drops those not renewed for 15
  minutes. Contacts with another shred version are ignored.

## Starting a network

The first node has no entrypoint. It needs its own address and the shred
version; `gossip.Client` accepts an empty entrypoint when both are set. Every
later node uses any running node as its entrypoint and learns both from it over
TCP, on the same port number as the gossip socket. Open that port for UDP and
TCP, and set it with `turbine.gossip_bind_addr`: the default is a random port.

The TCP service answers with the caller's address and the shred version. It does
not probe the caller's ports, so an Agave node joining through a Mithril
entrypoint must skip its port check.

## Not implemented

Prune messages are ignored: relaying costs each peer one packet per push, which
a prune would not reduce. Contacts are not weighted by stake.
