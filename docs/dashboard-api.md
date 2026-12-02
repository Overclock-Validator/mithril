# Dashboard API

`mithril-dashboard` reads a private status feed from one Mithril process and
serves a read-only API. The feed is disabled by default.

## Managed HTTPS configuration

On a provisioned Linux host, put the profile and the browser's exact HTTPS
origin in the node's existing Mithril TOML. Use the browser's serialized
origin with a lowercase ASCII hostname or canonical IP address. Omit the
default `:443` port and trailing slash.

```toml
[dashboard]
profile = "standard"
public_origin = "https://dashboard.example.com"
```

Start Mithril through its normal node service after provisioning the reader
and gateway. For a standalone node, the equivalent command is

```sh
mithril run --config /etc/mithril/config.toml
```

1. Provision the account, reader and authenticated HTTPS gateway. Install
   the viewer assets if you want the gateway to serve a UI.
   [Production HTTPS setup](#production-https-setup)
2. Apply the node configuration at a planned restart. On first setup, verify
   the fresh feed and origin with `mithril-dashboard --from-node --check` as
   the reader account, then enable the reader path unit.
3. Through the authenticated gateway, request
   `/api/v1/status?include=advanced_status`. Check that `source_state` is
   `fresh` and `node.run_id` identifies the expected run. If you installed
   the viewer, open the same HTTPS origin to view those readings.

The managed reader gets the validated origin through the private Unix feed
and applies the standard API details. The reader account needs the feed
group. Keep the node TOML and node data inaccessible to that account.

For a local reader, enable `dashboard.enabled` or configure `dashboard.socket`
explicitly. [Private setup](#private-setup)

## Data coverage

Even with the feed disabled, this checkout records bank-level transaction
classification and compute-unit counters during replay and block production.
Their production overhead has not been established; disabling the feed is not
a guarantee of zero instrumentation cost. When account observations are
enabled, the replay owner samples up to two accounts at completed-bank
boundaries, normally at most once per second; changed epoch-cache facts can
trigger an earlier sample. Those reads can reach AccountsDB. Measure their
latency and replay impact on the target workload before production use.

It covers node identity and lifecycle, replay, Go runtime and process resources,
Alpenglow consensus and voting observations, RPC method metrics and the selected
startup recovery state, local replay throughput, gossip and TPU pipeline
observations. The reader does not scan accounts or query external dashboards.
Non-voting nodes use the same API; their voting group stays unavailable. Bounded
selected-and-folded certificate and leader outcome counts are available in
bounded windows. Percentages describe the known outcomes in the reported window.

## Connecting a dashboard

After the [public profile](#public-profile) and its HTTPS proxy are configured,
a dashboard can read one node from that origin. The example reader service
starts in the private profile by default; a running service alone does not
provide `/api/v1/status` for the separate frontend. The public profile provides:

- `GET /api/v1/status` returns the current public status object.
- `GET /api/v1/features` lists the reader's basic optional route families; add
  `?include=advanced_status` to list advanced families.
- `/websocket?include=advanced_status` sends status updates through the
  bundled HTTPS gateway with topic `mithril` and key `public`. The `value`
  has the same shape as the advanced status response. The direct reader also
  supports `/websocket` for the basic profile.

For the example gateway, replace the hostname below and enter the operator
password when prompted.

```sh
curl --fail --silent --show-error --max-time 5 -i --user dashboard-operator \
  https://dashboard.example.com/api/v1/status
```

The response can be unavailable or stale even when the reader is reachable.
Check `source_state` and each child observation's state. For HTTP, respect
the remaining status lease from before the request. WebSocket frames have no
lease and can be buffered; age their source timestamps and treat a disconnect as
loss of current updates. Treat missing values as unknown, not zero. Slots and
64-bit counters are decimal strings when present; use an exact integer type
when comparing or subtracting them.
See [Public fields and freshness](dashboard-api-reference.md#public-fields-and-freshness) for the contract.
The public profile is read-only, not authenticated; its disclosure and proxy
boundary require an operator decision before exposure.

The private `/snapshot` response includes `Mithril-Status-Remaining-Milliseconds`,
the cached sample's remaining lifetime, capped at five seconds. The reader
counts that lifetime from before its request and does not renew an unchanged
sample. A zero, expired or invalid lifetime cannot make the sample fresh. A
reader still accepts a legacy feed that has never sent this header; once a run
has sent it, removing it cannot silently restore legacy freshness for that run.
Within one run, a repeated sample timestamp must have the same decoded fields;
changed data under that timestamp is rejected, while unknown private fields
remain ignored. This check survives a projection failure. An identical retry
can recover if projection succeeds, without extending its original lease.
The reader also provides a bounded freshness header on public HTTP status, as
described below. Neither header establishes a trustworthy whole-host clock;
status remains stale when its timestamp or clock checks fail.

For field definitions, optional routes, and the WebSocket contract, see the
[API reference](dashboard-api-reference.md).

## Optional dashboard data

The node and reader enable additional observations separately. The standard
presets are explicit opt-ins. Individual options default to off otherwise.
Node options require the dashboard socket. The matching
reader options require a public profile and, for resource-related details,
`--public-resources`. Enable only the information you intend to share.

| Node option | Reader option | Data |
| --- | --- | --- |
| `--dashboard-replay-details` | `--replay-details` | Bounded replay, selected-slot and rooted-bank details |
| `--dashboard-fast-executed` | `--fast-executed` | Provisional local-execution updates; requires replay details on both |
| `--dashboard-network-details` | `--network-details` | Locally owned network and repair observations |
| `--dashboard-cache-details` | `--cache-details` | AccountsDB cache observations |
| `--dashboard-storage-details` | `--storage-details` | Database write-stall observations |
| `--dashboard-local-peers` | `--local-peers` | Locally observed signed-contact metadata |
| `--dashboard-shred-history` | `--reception-history` | Bounded authenticated shred reception history |

The standard node and reader presets enable host, process and filesystem
resources, replay and schedule details, provisional execution updates,
network details and local peers, cache gauges, and storage and I/O details.
Explicit options override the preset, including `false`. Reception recording,
cache activity, cgroup details and cluster collection have separate opt-ins.

For fast execution, enable `--dashboard-replay-details` and
`--dashboard-fast-executed` on the node and configure the public profile and
HTTPS proxy. For a provisioned Linux feed, the equivalent node settings are:

```toml
[dashboard]
enabled = true
replay_details = true
fast_executed = true
```

The node must be restarted to apply its configuration. Both reader flags are
also required; for example:

```sh
./mithril-dashboard --public-origin https://dashboard.example.com \
  --public-resources --replay-details --fast-executed
```

Replace the origin with the provisioned value. The example service
uses the private profile by default; edit its reader options to enable this.

Local peers require the node's network details. Reception history requires
the node's replay and network details with a Turbine block source, and the
reader's replay and network details. Cgroup resources, cache activity and
storage I/O have separate node opt-ins. See `mithril run --help` and
`mithril-dashboard --help` for their requirements.

The enabled node's private Unix feed supports
`GET /details/reception/block/<recording-id>/<slot>/<block-id>` under the
recording lease. It returns the parent, assembly source generation, and
ordered FEC roots of one accepted Alpenglow assembly, with up to 48 recent
blocks retained. Roots are ordered by FEC start index in steps of 32 data
shreds. A matching socket occurrence belongs to a committed FEC set. Replay
selection, packet use by the assembler, and complete reception coverage
require their own evidence. The reader does not expose this private route.

The reader's `GET /api/v1/details/reception/selected/<slot>/<block-id>`
joins the current selected replay bank to the private assembly proof and
matches its retained authenticated TVU and nonce-matched repair occurrences
from the minute before replay. It returns the observed span as
`lower_bound_nanoseconds` with both original status and detail leases.
Occurrence counts can include duplicate receipts. The span is a lower bound
because the recording and its cache may omit occurrences. The route returns
unavailable for an expired binding, a missing commitment, or fewer than two
distinct matching receipt times. Provisional execution rows are ineligible.

With cache activity enabled and the fixed common-cache layout, a measured
cache window may report the payload bytes copied to callers on small-tier
hits. Shared references and internal staging copies are not counted.
The reader's `--public-harmonic` separately includes configured Harmonic
health in the advanced status profile when public resources are enabled.

The reader can read an external cluster snapshot with an absolute
`--cluster-file` path provisioned by the operator. The separate
`mithril-dashboard-collect` command writes it for the supported community and
Mainnet profiles. A provider failure is reported as such. External data does
not establish the linked node's state.

Cgroup values describe the visible local
cgroup and may not reflect limits imposed by its ancestors. A missing or stale
peer capture is not an empty peer list.
See [Optional routes](dashboard-api-reference.md#optional-routes) for the
route families and freshness expectations.

## Private setup

### Optional configuration-driven Linux service

The example Linux service can start the separate reader automatically when the
node creates its feed socket. This requires one-time operator provisioning:

1. Create an unprivileged reader account and dedicated
   `mithril-dashboard-feed` group. Give the reader only the feed group, and
   verify it cannot access the node's keys, databases, processes or other IPC.
2. Provision `/run/mithril-dashboard-feed` owned by the node's effective
   user and the feed group, with exact mode `2710`. Arrange for the directory
   to be recreated on reboot. Review trusted ancestors, ACLs and labels.
3. Install the example reader service and
   [path unit](../examples/dashboard/mithril-dashboard.path), adapting the
   reader's account, executable and inaccessible paths. Enable the path unit
   with `systemctl enable --now mithril-dashboard.path`. Verify the service
   isolation as described below before using it on a validator.

After provisioning, enable the feed in the node configuration:

```toml
[dashboard]
enabled = true
```

The equivalent flag is `--dashboard-enabled`. This Linux-only profile uses
`/run/mithril-dashboard-feed/dashboard.sock` and group
`mithril-dashboard-feed`; it cannot be combined with a nonempty socket or
socket-group setting. The node needs a planned restart to apply the change.
This example uses one fixed socket and reader port per host. For multiple
nodes, configure separate sockets, reader units and ports manually.
The path unit starts the reader when the socket appears. The reader defaults to
loopback and the private profile; other local processes may still reach it.
On Linux, a manually started `mithril-dashboard` also defaults to this socket,
so no `--node-socket` argument is needed for the provisioned profile. Use
`--node-socket` to select a different private feed; it is required on other
platforms. The reader trusts the selected socket path and does not authenticate
its peer, so the directory, its ancestors and ACLs must be correctly secured.
The reader can start before the feed exists; a running reader alone does not
mean it is connected.
Stopping the node leaves the reader running with unavailable or stale data.
An unclean node exit leaves the old socket in place, so the path unit can start
the reader against a node that is not running; the next node start replaces
that socket as described below.
If repeated starts hit systemd's start limit, the path unit can fail and must be
inspected and restarted by the operator. This does not install a service or
publish a URL.

The following manual setup remains available on supported platforms.

Build both executables from the same checkout:

```sh
go build -o mithril ./cmd/mithril
go build -o mithril-dashboard ./cmd/mithril-dashboard
```

Without release build flags, the dashboard feed reports `0.0.0-dev`; the CLI
may show `dev`. The displayed commit may identify only the base revision when
the checkout has uncommitted changes; build metadata may also be absent. Record
the binary hash and, when available, `go version -m ./mithril` for additional
build information.

Create a private directory owned by the account that runs both processes:

```sh
install -d -m 700 "$HOME/.local/run/mithril-dashboard"
```

Add this flag to the node's existing run command, without changing its other
arguments. A running node needs an operator-planned restart to load the new
binary or enable the feed; starting the reader alone does not change the node:

```sh
--dashboard-socket "$HOME/.local/run/mithril-dashboard/dashboard.sock"
```

The equivalent configuration uses an absolute path (replace the placeholder):

```toml
[dashboard]
socket = "/absolute/private/directory/dashboard.sock"
```

Start the reader on the node host, using the same absolute socket path:

```sh
./mithril-dashboard \
  --node-socket "$HOME/.local/run/mithril-dashboard/dashboard.sock" \
  --listen 127.0.0.1:8080
```

To check the private feed from an account with socket access:

```sh
curl --fail --silent --show-error --max-time 5 -i \
  --unix-socket "$HOME/.local/run/mithril-dashboard/dashboard.sock" \
  http://node/snapshot
```

Inspect `Mithril-Status-Remaining-Milliseconds`: a zero lease means the
sample is not fresh, even if the response is HTTP 200. For a positive lease,
consumers must subtract elapsed monotonic time from the start of the request;
the response must not renew the sample's lifetime. This checks the private
feed, not the reader's WebSocket; do not publish the private response.

For remote viewing, forward the reader's loopback endpoint over SSH. Keep the
reader beside the node's Unix feed; do not tunnel the raw feed over a WAN.

The node also has a separate Prometheus listener that defaults to `:9090` on
all interfaces. If it is not needed, add `--no-metrics-server` to the node
command or set `no_metrics_server = true` in `[reporting]`; otherwise restrict
it with host or network controls. The dashboard reader's loopback binding and
reverse proxy do not secure that listener.

The socket is mode `0600`; its immediate parent must be a private directory
owned by the node's user. Use a trusted parent path, not a directory writable by
other accounts. Graceful shutdown removes its socket. After an unclean node exit
(for example SIGKILL or an out-of-memory kill), the next start replaces the old
socket only if it is owned by the node's user and nothing accepts connections on
it. The node uses a private `<socket>.lock` file alongside the socket to exclude
another feed owner. Leave that file in place while a node is running or starting.
Any other existing socket path is left in place and the feed stays off. A feed
setup failure is logged and does not stop the node.

The feed serves one request per connection, with at most four concurrent
connections. The basic feed allows four connections per second (burst four).
With detail samplers enabled, it allows 64 per second (burst 16). The basic
snapshot is sampled once per second; detail sampling intervals vary.

Unix socket paths have platform-specific length limits. If a long path causes a
bind error, choose a shorter trusted directory and use the same socket path for
the node and reader.

On Linux, a systemd-managed node can use a dedicated runtime directory for the
socket, so systemd removes the old path when the node's service stops or
restarts. For a system service running the node directly as the same user as
the reader, the relevant service settings are (choose a name unique to this
node service):

```ini
RuntimeDirectory=mithril-dashboard-feed
RuntimeDirectoryMode=0700
RuntimeDirectoryPreserve=no
```

Use `/run/mithril-dashboard-feed/dashboard.sock` as the socket path. This
directory must contain only disposable runtime files, never ledger, account or
signing data: systemd removes it when the service stops. This does not itself
configure automatic restart, and does not clean the path when a wrapper keeps
the service running while restarting only its child. Check ownership, permissions
and reader reconnection for the actual service configuration. See the
[systemd runtime-directory documentation](https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html#RuntimeDirectory=).

Keep the executable name `mithril-dashboard`: the node's existing startup process
cleanup matches executables named `mithril`.

The node and reader in this setup run as the same user. A separate process
isolates browser parsing and slow writes from replay, but it is not a key-isolation
sandbox: code running as that user may have the same file access as the node.

### Optional Linux feed group

To let a separately configured reader user connect on Linux, provision a
dedicated group and a trusted feed-only directory owned by the node's effective
UID and that group, with exact mode `2710` (including setgid). Then supply both
node flags:

```text
--dashboard-socket /run/mithril-dashboard-feed/dashboard.sock
--dashboard-socket-group mithril-dashboard-feed
```

The equivalent configuration is:

```toml
[dashboard]
socket = "/run/mithril-dashboard-feed/dashboard.sock"
socket_group = "mithril-dashboard-feed"
```

The node resolves the named group, checks the immediate directory's ownership,
group and mode, and creates a socket owned by the node and that group with mode
`0620`. The reader needs directory search and socket write permission through
the dedicated group; it does not need directory write access. The operator must
verify trusted ancestor directories, ACLs, group membership and security labels:
the feed does not audit those. A bad group, directory or socket setup, or use of
this mode on a non-Linux system, leaves the feed unavailable and is logged; it
does not fall back to a less restrictive mode or stop the node. Without the
group setting, the private `0600` default above is unchanged.

The reader receives the whole private feed before publishing its public
projection. Restricting its access to node keys, storage, processes and other
IPC requires a separately reviewed and tested service policy.

The viewer listener accepts only a literal loopback IP. Local access is not
authentication: other local processes may read it. Remote private access can use
an SSH tunnel, with the same local and remote port. If a request supplies an
Origin, it must use HTTP or HTTPS and match the request Host and port. Requests
without an Origin are also accepted; these checks do not authenticate clients.
The reader does not serve HTML or accept a separate UI origin. Forwarded headers
do not bypass Host or Origin checks. This private profile refuses any request
carrying a proxy header (`Forwarded`, `Via`, `X-Forwarded-*` or `X-Real-IP`):
a proxy's default upstream Host is the loopback listener itself, so the Host
check alone would admit remote clients that send no Origin. Put a reverse proxy
only in front of the public profile below.

## Public profile

The reader has an explicit public-only profile. It still listens on loopback and
requires an HTTPS reverse proxy. Use the managed setup above or pass the exact
external origin directly when starting a manual reader.

```sh
./mithril-dashboard \
  --node-socket "$HOME/.local/run/mithril-dashboard/dashboard.sock" \
  --listen 127.0.0.1:8080 \
  --public-origin https://dashboard.example.com
```

For a public deployment, use the Linux feed-group setup above and run this
command as a distinct reader user whose only node access is that feed group:

```sh
./mithril-dashboard \
  --node-socket /run/mithril-dashboard-feed/dashboard.sock \
  --listen 127.0.0.1:8080 \
  --public-origin https://dashboard.example.com
```

The reader must not inherit access to node keys, databases, process control or
other private sockets. A separate UID and feed group are only part of that
boundary; review filesystem permissions, supplementary groups and service
confinement on the target host. The reader receives the whole private feed, not
just its public fields.

### Production HTTPS setup

This walkthrough uses one Linux systemd host, a fixed node service account,
a separate reader account and an authenticated gateway. Install `setpriv`
(`util-linux` on Debian and Ubuntu). The Nginx example also uses Nginx and
`htpasswd` (`apache2-utils` on Debian and Ubuntu). Choose the API-only
release bundle or the bundle with a viewer. Both contain matched binaries,
service examples and documentation. Obtain the expected archive SHA-256 from
your release channel, check it before extracting into a fresh directory,
then verify the extracted files there. [Building release bundles](#building-release-bundles)

```sh
sha256sum -c SHA256SUMS
```

Run the setup below from the verified bundle directory.
Install `bin/mithril` through the node's normal release procedure at the
planned restart. The setup commands below are for a new reader. For an
upgrade, back up existing binaries and overrides and keep any site-specific
unit paths.

**1. Provision the reader and feed.** Replace `mithril` with the existing node
service's fixed `User=`. The reader has its own primary group. Its service gains
feed access through `SupplementaryGroups=` without changing node account membership.

```sh
(
  set -eu
  node_user=mithril
  getent passwd "$node_user" >/dev/null
  getent group mithril-dashboard >/dev/null || sudo groupadd --system mithril-dashboard
  getent group mithril-dashboard-feed >/dev/null || sudo groupadd --system mithril-dashboard-feed
  if ! getent passwd mithril-dashboard >/dev/null; then
    sudo useradd --system --gid mithril-dashboard --no-create-home \
      --home-dir /nonexistent --shell /usr/sbin/nologin mithril-dashboard
  fi
  test "$(id -u mithril-dashboard)" -ne 0
  test "$(id -gn mithril-dashboard)" = mithril-dashboard
  test "$(id -G mithril-dashboard)" = "$(id -g mithril-dashboard)"
  printf 'd /run/mithril-dashboard-feed 2710 %s mithril-dashboard-feed - -\n' "$node_user" |
    sudo tee /etc/tmpfiles.d/mithril-dashboard-feed.conf >/dev/null
  sudo systemd-tmpfiles --create /etc/tmpfiles.d/mithril-dashboard-feed.conf
  test "$(stat -c '%a %U %G' /run/mithril-dashboard-feed)" = "2710 $node_user mithril-dashboard-feed"
)
```

The tmpfiles rule recreates the node-owned feed directory after reboot. Apply
the actual host's ACL and service isolation checks before continuing.
[systemd tmpfiles rules](https://www.freedesktop.org/software/systemd/man/latest/tmpfiles.d.html)

**2. Stage the reader and HTTPS gateway.** Install the existing hardened units
and the managed drop-in. Before enabling them, edit the base unit's
`InaccessiblePaths=` to cover the actual node keys, state, database and admin
sockets, including the node configuration if it lives separately. Keep the
feed directory outside those masks. The drop-in starts the reader with
`--from-node`.

```sh
sudo install -m 0755 bin/mithril-dashboard /usr/local/bin/mithril-dashboard
sudo install -m 0644 examples/dashboard/mithril-dashboard.service \
  examples/dashboard/mithril-dashboard.path /etc/systemd/system/
sudo install -D -m 0644 examples/dashboard/mithril-dashboard.service.d/20-standard-origin.conf \
  /etc/systemd/system/mithril-dashboard.service.d/20-standard-origin.conf
sudoedit /etc/systemd/system/mithril-dashboard.service
sudo systemd-analyze verify /etc/systemd/system/mithril-dashboard.service \
  /etc/systemd/system/mithril-dashboard.path
```

If serving a viewer, install it into a new release directory. Set `release` to a
fresh identifier for this bundle. An exclusive directory keeps the current viewer
available for rollback while the new files are copied. The viewer connects to
the API on its own HTTPS origin.

```sh
(
  set -eu
  release=2026-11-20-01
  root=/srv/mithril-dashboard/releases
  sudo install -d -m 0755 "$root"
  sudo mkdir -m 0755 "$root/$release"
  sudo cp -R dist "$root/$release/"
  sudo chmod -R a+rX "$root/$release/dist"
  printf 'Gateway document root: %s\n' "$root/$release/dist"
)
```

Keep the gateway restricted to the operator test account. For the
[Nginx example](../examples/dashboard/mithril-dashboard.nginx.conf), use an
existing HTTPS certificate and put the file in a directory included by the
`http` block. On Debian and Ubuntu this is commonly `/etc/nginx/conf.d`.
Before replacing an existing site, save its active configuration outside
the Nginx include directory. If upgrading an existing operator account,
retain its password file. Choose the document root before editing the site.
For an API-only install, create an empty directory with
`sudo install -d -m 0755 /srv/mithril-dashboard/api-only` and set `root` to
that path. For a viewer install, use its release directory.

In the site file, set `server_name` to the hostname in `dashboard.public_origin`
and match its exact HTTP authority in the `$http_host` check. Include any
non-default port and, if Nginx serves that origin directly, use the same
port for `listen`. Set the certificate, key and password-file paths.
Use your Nginx worker's group in place of `www-data`.

```sh
sudo install -m 0644 examples/dashboard/mithril-dashboard.nginx.conf \
  /etc/nginx/conf.d/mithril-dashboard.conf
sudoedit /etc/nginx/conf.d/mithril-dashboard.conf
```

For a new operator account, set the password interactively. Use the existing
password file and account on an upgrade.

```sh
nginx_group=www-data
sudo test -f /etc/nginx/mithril-dashboard.htpasswd ||
  sudo install -m 0640 -o root -g "$nginx_group" /dev/null /etc/nginx/mithril-dashboard.htpasswd
sudo htpasswd -B /etc/nginx/mithril-dashboard.htpasswd dashboard-operator
sudo chown "root:$nginx_group" /etc/nginx/mithril-dashboard.htpasswd
sudo chmod 0640 /etc/nginx/mithril-dashboard.htpasswd
```

Validate the site before applying it.

```sh
sudo nginx -t && sudo systemctl reload-or-restart nginx
```

If `nginx -t` fails during an upgrade, restore the saved site configuration
before testing and reloading again. With an empty document root, a signed-in
request to `/` returns 404. The API and WebSocket routes use the same reader
upstream. With a viewer, the entrypoint uses `Cache-Control: no-store`.

You can also use an existing gateway. Follow the
[reverse proxy requirements](#reverse-proxy-boundary) before starting the reader.

**3. Enable the feed and preflight as the reader.** Apply the
[managed configuration](#managed-https-configuration) at the planned node
restart. This selects the provisioned Linux socket. Once the node is running,
run the check with the service's fixed UID, primary group and feed group.
For a custom socket, omit `dashboard.public_origin` and configure the reader's
`--node-socket` and `--public-origin` directly. [Manual reader](#public-profile)

```sh
sudo setpriv --reuid="$(id -u mithril-dashboard)" \
  --regid="$(id -g mithril-dashboard)" \
  --groups="$(getent group mithril-dashboard-feed | cut -d: -f3)" \
  --no-new-privs /usr/local/bin/mithril-dashboard --from-node --check
```

The check reports the configured HTTPS origin and fresh private feed. It
leaves the TCP listener closed and omits the snapshot body. Confirm the
reported origin matches the gateway. During normal starts the managed reader
waits for a current feed before listening, so an active unit can still be
waiting for the node. The smoke checks below cover optional routes and gateway
behavior. Check the service's isolation separately.

**4. Start the reader, then open access.** After preflight succeeds, enable the
path unit and load the new reader settings.

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now mithril-dashboard.path
sudo systemctl try-restart mithril-dashboard.service
sudo systemctl status mithril-dashboard.path mithril-dashboard.service
```

Through the staged gateway, verify the certificate and confirm that anonymous
requests to the UI, API and WebSocket receive no dashboard data. The Nginx
example responds with HTTP `401` for these unauthenticated requests.

```sh
origin=https://dashboard.example.com
(
  set -eu
  for route in / '/api/v1/status?include=advanced_status'; do
    code=$(curl -sS --max-time 5 -o /dev/null -w '%{http_code}' "$origin$route")
    test "$code" = 401
  done
  code=$(curl -sS --http1.1 --max-time 5 -o /dev/null -w '%{http_code}' \
    -H "Origin: $origin" -H 'Connection: Upgrade' -H 'Upgrade: websocket' \
    -H 'Sec-WebSocket-Version: 13' -H 'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==' \
    "$origin/websocket?include=advanced_status")
  test "$code" = 401
)
```

Sign in through the viewer if installed, or use the
[authenticated status request](#connecting-a-dashboard) for an API client.
Check `/api/v1/features?include=advanced_status` for the expected families,
`/api/v1/status?include=advanced_status` for the intended node and a positive
remaining lease, and `/websocket?include=advanced_status` for an upgrade and
valid status updates. If the viewer uses v2, verify the separate
`/websocket?include=advanced_status&recent_executed=v2` upgrade and a valid
challenge-bound frame. Confirm that wrong Origin and unlisted paths are rejected.
Compare the status response's `replay.completed.slot` with the node log for
the same `node.run_id`. If you installed the viewer, confirm it shows the
same replay progress before granting access.

#### Collector account for optional data sources

After configuring the dashboard reader, create the shared collection account
once before enabling voting comparisons or Cluster provider data.

```sh
(
  set -eu
  if ! getent passwd mithril-dashboard-collect >/dev/null; then
    sudo useradd --system --gid mithril-dashboard --no-create-home \
      --home-dir /nonexistent --shell /usr/sbin/nologin mithril-dashboard-collect
  fi
  test "$(id -u mithril-dashboard-collect)" -ne 0
  test "$(id -gn mithril-dashboard-collect)" = mithril-dashboard
  test "$(id -G mithril-dashboard-collect)" = "$(id -g mithril-dashboard-collect)"
)
```

#### Optional Mainnet voting comparison

Overview compares a watched public Mainnet vote account with its peers across
up to five completed epochs. **Vote arrival** measures when receivers observed
its first-round votes. **Fast inclusion** measures how often the account
appeared in the observed fast certificates. The importer runs independently
of the node. The gateway serves its summary at `/voting-performance.json`
under the viewer's existing authentication. Live local certificate counts
use the node's own vote account and replay window.

The collector account above needs `/usr/bin/python3` (3.8 or newer),
`/usr/bin/curl`, and outbound HTTPS to `api.trillium.so` and `api.vx.tools`.
Install the files from the same release or checkout. In the root-owned
`/etc/mithril-dashboard/voting.env`, set `VOTE_ACCOUNT=<public-base58-vote-account>`
using the watched vote account address. On upgrade, keep this file and any
site-specific unit overrides. Adapt the unit's `InaccessiblePaths=` to the
node's actual private paths.

```sh
sudo install -D -m 0644 scripts/dashboard-voting.py /usr/local/libexec/mithril-dashboard-voting.py
sudo install -m 0644 examples/dashboard/mithril-dashboard-voting.service \
  examples/dashboard/mithril-dashboard-voting.timer /etc/systemd/system/
sudo install -d -m 0755 /etc/mithril-dashboard
sudoedit /etc/mithril-dashboard/voting.env
sudo systemctl daemon-reload
sudo systemctl restart mithril-dashboard-voting.service &&
  sudo systemctl enable --now mithril-dashboard-voting.timer
```

Apply the Nginx voting location with the existing host, TLS and access settings.
Use the default `open_file_cache off` in this location so a newly published or
withdrawn file takes effect on the next request.
The collector writes the public summary with mode `0644` and its private
refresh state with mode `0600`. Only the summary has a gateway route. An
anonymous GET must return 401. After a successful import, use
`curl --fail --user dashboard-operator "$origin/voting-performance.json"`
and check `voteAccount` and `epoch`. An outage may leave the last completed
comparison available for the same account and geography method. After a change
of account or method, the importer withdraws the old summary before fetching
from providers. A failed refresh then leaves the comparison unavailable.
The timer checks for a new epoch hourly and rechecks recent epochs for source
corrections after 24 hours. A private file in the service's state directory
records the last checks. Each point retains its observation epoch and peer
count. When the source supports a range of fast-certificate counts, the
epoch detail shows the bounds. An unavailable observation leaves a gap.
The browser downloads one summary of at most 16 KiB.

City comparisons require matching country and locality evidence for the
epoch. Frankfurt am Main accepts a short list of city and district names.
The New York and Frankfurt metro comparisons cover specific sets of localities.

An exact data-center comparison requires a private, dated record of the
watched vote account and at least five measured peers at the same physical
facility for each statistic, including delivery breadth. Set the optional
`VOTING_FACILITY_MAP` in the same environment file to
the absolute path of a map readable by the collector. For example, place the
map under `/etc/mithril-dashboard`, owned by `mithril-dashboard-collect` with
mode `0400`. Keep it outside the web root and voting state directory. Only
aggregate results reach the viewer.
The map has `version: 1`, `cluster: "mainnet-beta"` and an `epochs` array.
Each entry has a numeric `epoch` and a `records` array. Each record supplies
`voteAccount`, `nodeIdentity`, an operator-chosen `facilityId`, `attestedBy`
(`operator` or `hosting-provider`), and an HTTPS `source` reference. Verify that
the evidence covers the active installation in that epoch before adding it.
The importer also accepts a single `epoch` and `records` at the top level.
After changing the watched account or updating or withdrawing facility
attestations, run `sudo systemctl restart mithril-dashboard-voting.service`
so even an active job reloads the settings. For archived inputs and history
length, run `/usr/bin/python3 -I /usr/local/libexec/mithril-dashboard-voting.py --help`.

To disable voting comparisons and withdraw the served summary, stop the
timer and any import, then remove the two generated files.

```sh
sudo systemctl disable --now mithril-dashboard-voting.timer
sudo systemctl stop mithril-dashboard-voting.service
sudo rm -f /var/lib/mithril-dashboard-voting/voting-performance.json \
  /var/lib/mithril-dashboard-voting/.voting-performance.json.import-state
```

An authenticated GET to `/voting-performance.json` should now return 404.

#### Optional Cluster provider data

Run the bundled collector under its own account. It publishes an independent
provider cache. Choose `mainnet-publicnode` for a Mainnet node or `alpenglow`
for the Alpenglow community cluster. Match the reader's node genesis to the
cache genesis. The viewer withholds a cache from another network.

For a new collector, install the bundled
[service](../examples/dashboard/mithril-dashboard-collect.service) and
[timer](../examples/dashboard/mithril-dashboard-collect.timer) from the
verified bundle. An existing installation should keep its unit and paths.
Update that writer and timer in place so two collectors do not write to
the same cache.

```sh
(
  set -eu
  sudo install -m 0755 bin/mithril-dashboard-collect /usr/local/bin/mithril-dashboard-collect
  sudo install -m 0644 examples/dashboard/mithril-dashboard-collect.service \
    examples/dashboard/mithril-dashboard-collect.timer /etc/systemd/system/
  sudo systemctl daemon-reload
)
```

Check the collector unit's `InaccessiblePaths=` against your actual node
configuration, keys, storage and sockets. Keep the collector out of
`mithril-dashboard-feed`. Set the command with
`sudo systemctl edit mithril-dashboard-collect.service`. Use this override
for Mainnet. Replace `mainnet-publicnode` with `alpenglow` for the community
cluster. Use the single-sample option in place of the previous history flag.

```ini
[Service]
ExecStart=
ExecStart=/usr/local/bin/mithril-dashboard-collect --profile mainnet-publicnode --performance-sample --output /var/lib/mithril-dashboard-cluster/cluster.json
```

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now mithril-dashboard-collect.timer
sudo systemctl start mithril-dashboard-collect.service
sudo stat -c '%a %U %G %n' /var/lib/mithril-dashboard-cluster \
  /var/lib/mithril-dashboard-cluster/cluster.json
sudo -u mithril-dashboard test -r /var/lib/mithril-dashboard-cluster/cluster.json
```

The example service provisions the directory with mode `0750`. The collector
atomically publishes a mode-`0640` file owned by `mithril-dashboard-collect`
with group `mithril-dashboard`. A failed provider can yield a degraded cache
and a failed service run. Inspect the collector's journal if needed.
Add `--cluster-file /var/lib/mithril-dashboard-cluster/cluster.json` to the
reader drop-in alongside `--from-node`, reload systemd and restart only the
reader.

After opening the authenticated status endpoint, run this in the browser
console. It checks the gateway routes and the remaining lease of a single
matching generation. If a collection turns over during the check, reread
the map and retry.

```js
(async () => {
  const read = async (path, header) => {
    const start = performance.now();
    const response = await fetch(path, { cache: 'no-store', credentials: 'same-origin', redirect: 'error' });
    if (!response.ok) throw new Error(`${path} returned ${response.status}`);
    const lease = response.headers.get(header);
    const value = await response.json();
    if (!/^[1-9]\d{0,5}$/.test(lease) || start + Number(lease) <= performance.now())
      throw new Error(`${path} has no current lease`);
    return { value, until: start + Number(lease) };
  };
  const clusterLease = 'Mithril-Cluster-Remaining-Milliseconds';
  const status = await read('/api/v1/status?include=advanced_status', 'Mithril-Status-Remaining-Milliseconds');
  const map = await read('/api/v1/cluster-map', clusterLease);
  const { generation, genesis_hash: genesis, state, scope } = map.value;
  if (!/^[0-9a-f]{64}$/.test(generation) || state !== 'fresh' ||
      scope !== 'independent_cluster' || !genesis || status.value.node?.genesis_hash !== genesis)
    throw new Error('Cluster map is stale or belongs to another network');
  const identity = '{validatorIdentity}'; // Use a known validator identity.
  if (!/^[1-9A-HJ-NP-Za-km-z]{32,44}$/.test(identity))
    throw new Error('Set a validator identity first');
  const directory = await read(`/api/v1/cluster?search=${identity}&generation=${generation}`, clusterLease);
  if ([status, map, directory].some(sample => sample.until <= performance.now()) ||
      directory.value.generation !== generation || directory.value.genesis_hash !== genesis ||
      directory.value.state !== 'fresh' || directory.value.captured_at !== map.value.captured_at)
    throw new Error('Cluster generation or lease changed during the check');
  console.log(directory.value.validators.find(row => row.identity === identity)?.version ?? 'unavailable',
              map.value.rpc_performance ?? 'unavailable');
})();
```

To withdraw Cluster data, disable the timer with
`sudo systemctl disable --now mithril-dashboard-collect.timer`, stop
`mithril-dashboard-collect.service`, remove `--cluster-file` and its path
from the reader options, then reload systemd and restart the reader. The
signed-in request for `/api/v1/cluster-map` should now return 404.

**Origin changes.** Stage matching gateway routing, certificate and access
controls before changing the node origin. When a valid, fresh private
snapshot announces a changed or withdrawn origin, the managed reader exits
and systemd restarts it. After startup, a temporary feed outage leaves the
reader running with stale or unavailable data.
If the reader reaches its restart limit, correct the node configuration,
rerun the check, then reset and start the units.

```sh
sudo systemctl reset-failed mithril-dashboard.path mithril-dashboard.service
sudo systemctl start mithril-dashboard.path mithril-dashboard.service
```

**If a check fails**

| Symptom | Check |
| --- | --- |
| Reader configuration rejected | Check `dashboard.public_origin`, the exact gateway hostname and the managed drop-in. For a custom `--listen`, use a loopback IP and port. |
| Feed socket missing or inaccessible | Verify the planned node start loaded the profile. Check node ownership, mode `2710`, the feed group, socket and ancestor permissions. Inspect the node log for feed startup errors. |
| Feed path is not a socket | Verify that the absolute path in the check and unit points to the node's actual Unix socket. |
| Snapshot rejected or no fresh status | Verify that both binaries come from the matched release, node replay is running and the emitted timestamps and snapshot lease are current. Repeat `--check`. |
| Managed origin missing or withdrawn | Set `dashboard.public_origin` in the node configuration, apply it at the planned restart and rerun `--from-node --check`. |
| Reader fails to bind | Check which service owns the configured loopback port. If you choose a different port, update both the reader and the gateway upstream. |
| Preflight succeeds but HTTPS or WebSocket fails | Check unit status, gateway authentication, certificate, exact Host and Origin, and the unchanged upgrade path and query. |
| Reader works but fields are absent | Inspect the advanced features response and the individual observation state. Confirm matching node and reader options for that family. |

**Rollback.** Restrict gateway access first. For an upgrade, restore the
previous reader binary, drop-in and any changed gateway configuration.
If the rollout replaced viewer assets, restore their previous release.
Reload systemd and restart the reader. Test any restored Nginx configuration
with `nginx -t` before reloading it.

For a first reader installation, stop the path unit before the reader so
the socket cannot trigger a new reader start.

```sh
sudo systemctl disable --now mithril-dashboard.path
sudo systemctl stop mithril-dashboard.service
```

Repeat the gateway checks before restoring access. If the origin or node
profile also needs to be reverted, restore the matching gateway settings
and node TOML at a planned node restart. Keep the binary, viewer and proxy
revisions in the rollout record.

### Migrating an earlier dashboard installation

Check custom systemd overrides, node TOML and API clients before upgrading.
Keep the previous matched release if a client still needs a retired dataset.

| Earlier interface | Migration |
| --- | --- |
| Reader `--history-dir`, `/api/v1/history` | Remove the flag and preserve the existing history directory. For recent transaction rates use `/api/v1/details/activity-history`. |
| Reader `--machine-details`, `--production-details` | Remove these flags, their node flags `--dashboard-machine-details` and `--dashboard-production-details`, and the corresponding `[dashboard]` keys `machine_details` and `production_details`. The standalone `/api/v1/details/machine` and `/api/v1/details/production` routes are retired. |
| Collector `--performance-history`, `/api/v1/cluster-performance-history`, `/api/v1/cluster-versions` | Use `--performance-sample` and `/api/v1/cluster-map` for the latest sample. Look up an individual validator's version with `/api/v1/cluster?search=<identity>&generation=<generation>`. |
| `/api/v1/node-display` | Read node identity and run information from `/api/v1/status?include=advanced_status`. |

For clients using the example gateway, request `/api/v1/details/peers?view=summary`
for contact counts. Use the selected or replayed bank receipt for reception data.
The raw reception cursor and time-query interfaces are retired.

### Building release bundles

Build on the target Linux AMD64 host with Go 1.27.3 or newer, CGO enabled,
a C compiler, Make and Python 3. Use a new archive name in an existing
writable directory. For the backend and operator files only, run

```sh
make dashboard-api-bundle VERSION=release-version DASHBOARD_BUNDLE_TARGET=linux-amd64 \
  DASHBOARD_BUNDLE="$PWD/mithril-dashboard-api-linux-amd64.tar.gz"
```

To include a viewer, supply its approved build and file-to-SHA-256 manifest.

```sh
make dashboard-bundle VERSION=release-version DASHBOARD_BUNDLE_TARGET=linux-amd64 \
  DASHBOARD_VIEWER_DIST=/abs/viewer/dist \
  DASHBOARD_VIEWER_MANIFEST=/abs/assets.json \
  DASHBOARD_BUNDLE=/abs/mithril-dashboard-linux-amd64.tar.gz
```

### Linux reader service example

For a new fixed-user deployment, copy the complete
[reader unit](../examples/dashboard/mithril-dashboard.service) only after
adapting its paths and account names. It defaults to the private profile.
The [production HTTPS setup](#production-https-setup) installs the separate
managed drop-in, which enables `--from-node` and preserves the base unit's
confinement.
It assumes an existing unprivileged `mithril-dashboard` account whose only
additional group is `mithril-dashboard-feed`, an executable at the shown path,
and the separately provisioned feed directory above. The illustrative node
private paths must be replaced with the actual key, database, state and admin
socket paths; they must exist and must not contain the feed directory.

The unit runs as a distinct fixed reader account with only the feed group,
allows at most three starts within 60 seconds, and never restarts the node.
The process can start before the feed; use the dated API state, not systemd's
`active` state, to verify that the intended node is being observed.

The resource values are examples to measure and adjust, not production limits.
`ProtectSystem=strict` makes most filesystem paths read-only; it does not hide
readable files or stop connections to Unix sockets. Path masks alone do not
cover other mounts or IPC.
The IP filter requires supported cgroup filtering and still permits connections
to other loopback services; restrict and test those services separately.
Verify the reader's full group list, DAC/ACLs, labels, inherited descriptors and
all actual node paths. Confirm that the reader cannot read or write dummy key
and database canaries, inspect or signal the node process, or connect to its
admin sockets. Also test the feed, reader restart, proxy, and resource limits in
the actual service context. Do not use `PrivateNetwork=yes` with this same-host
proxy arrangement: it separates the reader's loopback from the proxy.

Check the target systemd and kernel support for each directive, including the
syscall filter, before use. This fragment does not establish the complete
unit's runtime policy.
See the [execution policy](https://www.freedesktop.org/software/systemd/man/latest/systemd.exec.html)
and [resource controls](https://www.freedesktop.org/software/systemd/man/latest/systemd.resource-control.html)
references. An unsupported IP filter can be ineffective; verify its enforcement,
not just whether the service starts.
Validate the policy against the actual validator paths and the complete proxy
configuration. Existing dynamic-user node units require their own directory
ownership and lifecycle design; do not change an installed node identity to fit
this example. Shared-kernel and host resource risks remain even after a policy
passes its tests.

For sampled interface MTU on the enabled `/api/v1/details/network` route, the
client must request both `Mithril-Network-Pull-Requests: 1` and
`Mithril-Network-Mtu: 1`. A separately deployed HTTPS proxy with a request-header
allowlist must forward both to the reader when this extended response is
intended. The repair-gate field also uses `Mithril-Network-Repair-Gate: 1`.
For an existing Nginx location for this route, add these forwards to its other
policy.

```nginx
proxy_set_header Mithril-Network-Pull-Requests $http_mithril_network_pull_requests;
proxy_set_header Mithril-Network-Mtu $http_mithril_network_mtu;
proxy_set_header Mithril-Network-Repair-Gate $http_mithril_network_repair_gate;
```

These headers negotiate additional response fields, not authorization. They do
not enable the node/reader public, resource or network opt-ins, or bypass
Host/Origin checks. Keep the existing disclosure defaults and TLS/proxy policy.
MTU is the sampled interface setting, not measured path MTU or bandwidth.

The proxy must preserve the configured Host and browser Origin. Use a lowercase
HTTPS origin without credentials, a path, trailing slash, query or fragment.
Host and Origin are compared exactly, including an explicitly configured port;
omit the default `:443` so browser normalization does not cause a mismatch. The public
profile always serves `/api/v1/features`, `/api/v1/status` and `/websocket`.
The status endpoint returns the cached public JSON object and allows a request without an Origin;
when an Origin is present it must match exactly. The WebSocket requires exactly
one matching Origin. Features accepts the optional query
`include=advanced_status` to list advanced route families. Status and WebSocket accept
the exact optional queries `include=snapshot_manifests`,
`include=snapshot_manifests_v2`, `include=snapshot_manifests_v3` and
`include=advanced_status`. All three
routes reject request bodies. The default and earlier opt-in profile schemas
remain compatible with existing clients. Opt-in profiles may include historical
`startup.snapshot_manifests`; v2 and v3 also include its optional ready marker.
V3 can additionally expose `consensus.safety_fault` independently of lifecycle
details. The `advanced_status` profile includes the v3 observations and adds
lifecycle, next-epoch signer, payment, shard-flush and enabled Harmonic,
cgroup and compaction observations. Clients must request it explicitly and
accept those additional fields. If its projection exceeds the response limit,
the profile is unavailable rather than silently returning a different shape.
Optional routes enforce their documented query limits. Forwarded
headers are not trusted. Public responses use `Cache-Control: no-store` and
`X-Content-Type-Options: nosniff`. The proxy must provide TLS and its own
appropriate traffic limits. These checks are not authentication: anyone who can
reach the public route may read the approved fields. Review the field disclosure,
proxy and host security before exposure. This example does not install a service
or publish a URL.

If the v3 projection cannot fit the public response limit, that profile reports
the source as unavailable rather than silently returning an older profile that
could omit the safety flag. This does not change the default or v1/v2 profiles.

### Reverse proxy boundary

Serve frontend assets and reader routes under the same HTTPS origin configured
by `dashboard.public_origin` in managed mode or `--public-origin` in manual
mode. On the reader host, forward the intended `/api/v1/...`
routes and exact `/websocket` path to the configured loopback reader listener
(default `127.0.0.1:8080`); serve UI files separately, as the reader has no UI.
Authenticate the UI, API and WebSocket handshakes at the gateway. The reader's
field allowlist is not an authentication mechanism.
If a separate hosting or edge provider is used, verify that the chosen
deployment supports both HTTP forwarding and WebSocket upgrades at that origin,
including the Host/Origin and query handling below. An HTTP-only rewrite can
leave the WebSocket unavailable. Forward the supported network negotiation
headers described above only on `/api/v1/details/network`, and preserve the
reader's freshness and no-store response headers.

Use an approved TLS certificate. Preserve Host and Origin and explicitly forward
the WebSocket upgrade. Disabled optional routes return `404`. Never forward an
unmatched path to the node, its RPC/admin interface or the private feed.

The public profile uses `/api/v1/features`, `/api/v1/status` and `/websocket`.
Do not forward an unrestricted prefix. Allow only
documented query shapes and reject unsupported queries instead of silently
stripping or rewriting them.

Disable upstream caching, apply host-appropriate connection and request limits,
and verify the certificate and WebSocket upgrade. The reader's own limits still
apply. nginx's [WebSocket proxying guide](https://nginx.org/en/docs/http/websocket.html)
explains Upgrade forwarding. Validate the deployed host, certificate and routing.

Before public exposure, test both a valid client connection and rejection of
wrong Host/Origin, extra paths, unsupported queries and application messages. Stop the
reader and confirm node replay continues; stop the source in a disposable test
and confirm the viewer marks its last data stale. Set and test reader CPU/memory
limits on the intended host. Do not infer a key-isolation sandbox or acceptable
validator overhead from these examples alone.

The ordinary public status WebSocket sends a single `mithril.public` envelope with the same
object as the status endpoint, then sends changed objects. It accepts no
application data messages, including the private application ping or queries;
the connection closes if one is sent. WebSocket control ping/pong remains in
use. The optional execution stream has its own query and challenge protocol.
The private profile does not serve `/api/v1/status` and retains the private
WebSocket contract below. Neither profile serves UI files.
[Execution WebSocket v2](dashboard-api-reference.md#experimental-fast-payload-websocket-v2)

The public model is a typed allowlist. It excludes private runtime diagnostics,
recovery hashes, raw logs and errors, paths, private keys, request contents and peer
endpoints. It exposes node identity and the fields described below; public access
therefore needs an explicit operator disclosure decision. Process and fixed-role
filesystem aggregates are excluded unless `--public-resources` is enabled.

`--public-peers` separately enables a `peers` group containing at most eight
recent signed contact adverts: identity, advertised base version and client ID,
shred version, local receipt time, and repair/TVU/Alpenglow service flags. The
version contains `major.minor.patch`; prerelease labels are omitted. No
endpoints, geographic guesses, stake, rank or health claims are included. The
group is omitted by default, unavailable before an observation, and an empty
array only after an observed empty sample. Both disclosure flags require the
public reader profile, configured by managed origin discovery or
`--public-origin`.

The gossip client keeps only the eight most recently updated matching-shred
contacts after its existing signature checks. Repeated or older `(outset,
wallclock)` adverts do not refresh the retained receipt time. Contacts expire
15 minutes after receipt; a relayed signed advert is not proof that its author
is currently reachable. Versions and services are self-reported. The cached
ten-second sample is independent of viewers and becomes stale if publication
stops. An old sample may still display historical contacts with their dated age.
This is a bounded sample, not a full gossip directory or a cluster health map.

Public status JSON has a 32 KiB cap; the private node-to-reader status snapshot
has a separate 33 KiB cap. Oversized input still fails closed, and status collection remains once per second.

### Releases and rollback

Record the reader binary's SHA-256 and `go version -m` output, proxy
configuration hash, enabled reader options and exact public origin. Do not
include certificate private keys or other credentials in that receipt. Retain
the previous compatible reader and proxy configuration for rollback.

Check features/status responses and WebSocket binding through the intended
HTTPS proxy, and verify any separately deployed client accepts the response
shapes. If validation fails, restore the previous compatible reader and proxy
configuration, then repeat the checks. Keep transport, client and browser test
results separate; an offline parsing test does not prove browser connectivity.

## Checks

```sh
go test -race -p 2 ./pkg/dashboard ./cmd/mithril/node ./pkg/rpcserver ./pkg/consensus ./pkg/blockstream ./pkg/gossip ./pkg/block ./pkg/blockprod ./pkg/global ./pkg/rewardcerts ./pkg/replay ./pkg/sealevel ./pkg/metrics
go vet ./...
```

The transport tests use real local Unix sockets, HTTP and WebSocket connections.
They cover source loss and restart, stale samples, identity/run replacement,
large integer precision, private paths, unsupported requests, client limits,
slow writes and shutdown. They do not prove live-cluster metric accuracy or
performance. Live accuracy needs same-run comparisons with each source. Cost
checks need bounded capture-off/on runs with their workload and instrumentation
recorded; whole-process timings do not isolate each measurement's cost.
