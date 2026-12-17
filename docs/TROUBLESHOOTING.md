# Troubleshooting Guide

## Clean Shutdown

Always use `Ctrl+C` to stop Mithril cleanly rather than killing the terminal or closing the SSH session. This allows Mithril to flush data and exit gracefully, preventing data corruption and ensuring file handles are properly released.

## Startup reports another Mithril process

A live `mithril run` checks visible processes named `mithril` without
signaling them. It allows a recognized monitor (such as `mithril mcp`) and
ignores a confirmed exit. It refuses to start if it finds another `run` or
cannot identify a candidate. Check the reported PID, its owner, and its
service. Stop only a confirmed competing node using its service manager or
`Ctrl+C`, then retry. If the candidate is unreadable, check the service's
process visibility; do not terminate it based on its name alone.

## Disk usage differs between df and du

A running process can hold a deleted file open: `df` still counts its blocks
but `du` no longer sees the file. On Linux, `lsof +L1` lists open, unlinked
files visible to your account. Check the filesystem and the owning process
before arranging a graceful close. A zombie is already exited and has no
open files; its parent must reap it, not signal it.

## Slow Snapshot Downloads

The snapshot finder automatically tests many nodes and selects the fastest. If downloads are consistently slow:

1. Check your network bandwidth
2. Try increasing stage 2 parameters in config
3. Enable `verbose = true` in the `[snapshot]` config section to see detailed node discovery statistics

## High Disk I/O

- Ensure AccountsDB is on your fastest NVMe drive
- Consider using a higher-endurance drive (Samsung 990 Pro or better recommended)

## Out of Memory

- By default, Mithril saves snapshots to disk (`max_full_snapshots = 1`). Set `max_full_snapshots = 0` for stream-only mode which doesn't require disk space for snapshot files.
- Initial sync uses more RAM than steady-state replay
- Consider increasing swap space for systems with limited RAM
