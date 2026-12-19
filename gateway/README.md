# Rust Gateway

`gateway/` owns shared ingress. The nested [`apiserver`](apiserver/README.md)
crate serves the public Environment control API and embeds Ingress by default. The
root `data-plane-gateway` crate contains the reusable Ingress-to-Node data plane
gateway and the standalone `adx-ingress` fallback. Its core
CONNECT protocol identifies a workload and target endpoint; environment routing is
the first adapter, not part of the generic relay contract:

* `adx-relay` accepts HTTP/2 `CONNECT` and relays one stream to one
  admitted `targetIP:targetPort` TCP connection.
* `DataPlaneL4Connector` is the Ingress-side connector used by HTTP, WebSocket,
  SSH and port-forwarding adapters.
* `IngressRouteResolver` reads the shared in-memory `RouteStore`. The production Ingress discovers Coordinator through Redis, receives an initial full route snapshot followed by gRPC deltas, and verifies API keys through Coordinator with a bounded short-lived cache.
* `ingress::IngressExtension` lets external recipes (such as [`adx-agent-gateway`](../recipes/adx-run/gateway/Cargo.toml) in [`recipes/adx-run/`](../recipes/adx-run/README.md)) compose domain routes and listeners in-process with `data-plane-gateway` without adding a dependency from core `gateway/` onto Agent crates.

The nested [`egress`](egress/Cargo.toml) crate (`adx-egress`) is the node-local Egress data plane. It is a bottom-layer, self-contained module of the relay domain: it depends only on platform infrastructure crates (`adx-core`, `adx-protocol`, `adx-observability`) and third-party libraries, and references no code of the process that hosts it. Relay hosts it in both process forms; see [Egress data plane](#egress-data-plane).

The typed public Ingress → Relay → EXECD operations are defined by the
[`data-plane.yaml`](../platform/api/openapi/data-plane.yaml) OpenAPI contract.
Generic port forwarding and reverse tunnels carry application-defined protocols
and remain outside that typed API.

The default `activity-client` feature builds the core `adx-ingress` and `adx-relay` entrypoints without Agent or DigitalMate dependencies. Embedded and standalone Ingress both use `ingress::IngressService`; only the owning process changes. Standalone Ingress requires `ADX_INGRESS_CONTROL_CONFIG` pointing to [ingress-control.json](../build/config/examples/ingress-control.json). In mTLS mode, Coordinator maps the Ingress client certificate to the `ingress` role. Public listener TLS and Ingress-to-Node security remain separate settings; see [certificate-free deployment](../docs/deployment/no-tls.md) for HTTP/WS with internal network mode. The optional `etcd-watch` library and legacy test fixtures are retained separately; the managed Ingress entrypoint uses the new Coordinator route service.

Agent business entrypoints (`/api/agent/v2/*`, `/agent/*`, and Agent SSH) live in [`recipes/adx-run/gateway/`](../recipes/adx-run/deploy/README.md) (`adx-run-ingress`), which embeds `data-plane-gateway` in-process. Extensions can mark authenticated application requests to preserve the business `Authorization` and raw query after the extension consumes platform credentials and routing selectors.

The gateway is a member of the root Cargo workspace. Run from repository root:

```sh
make data-plane-gateway-dev
make data-plane-gateway-ut
cargo build --locked -p data-plane-gateway --all-features --release
```

Root targets stage host-native binaries in `target/` (or `CARGO_TARGET_DIR`). Optional Linux static builds use `gateway/scripts/build-static-linux.sh` and `build/images/Dockerfile.gateway-static`; these require a Linux builder and are not part of the native migration checks. The source adx split-wheel/Buildkite/image harness is recorded in the migration manifest; it depended on the old full control-plane tree.

The node never resolves DNS, accepts a user API Key, or chooses an arbitrary target
address. The target IP must be present in
`ADX_DATA_PLANE_ALLOWED_TARGET_CIDRS`; for the current environment adapter this is
the node's environment bridge CIDR. The Ingress chooses the TCP port. Ingress-to-Node
defaults to plaintext H2/TCP inside a network-isolated trust boundary; optional
mTLS, Node peer CIDR admission, and Ingress client CIDR admission are implemented
in-process. Production configuration fails closed when required CIDR or mTLS
settings are absent.

Example development launch:

```text
ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR=/run/adx \
ADX_DATA_PLANE_RELAY_BIND=0.0.0.0:8443 \
ADX_DATA_PLANE_RELAY_ADVERTISE_ADDRESS=node-a.internal:8443 \
ADX_DATA_PLANE_ALLOWED_TARGET_CIDRS=10.88.0.0/16 \
ADX_DATA_PLANE_ALLOWED_INGRESS_CIDRS=127.0.0.1/32 \
ADX_DATA_PLANE_INGRESS_NODE_SECURITY_MODE=network \
cargo run --bin adx-relay
```

Ingress-to-Node has one shared deployment mode. `network` (the default) uses
plaintext H2/TCP and relies on a mandatory Ingress-only network boundary; `mtls`
adds mutually authenticated TLS. Untrusted or cross-cloud networks must use
mTLS.

The remaining platform ACL TODO is to install an immutable environment-egress
policy that rejects protected internal CIDRs, with only platform-managed DNS
and runtime-control exceptions. Until that is implemented, deployments must
provide equivalent environment-veth/host-firewall isolation before enabling
`network` mode. User NetworkPolicy must not be able to weaken that baseline.
`ADX_DATA_PLANE_RELAY_ALLOW_ANY_INGRESS=1` /
`ADX_DATA_PLANE_INGRESS_ALLOW_ANY_CLIENT=1` remain development-only ACL escapes.
By default, Ingress has separate TLS and plaintext listeners. Direct is accepted only on the
TLS listener and always requires a user token. The generic relay supports anonymous tunnel and port-forwarding/SSH routes. The managed Coordinator route resolver forces token authentication for port-forwarding/SSH; such routes require TLS. A published `portForwardRoutes` entry can
require a token for one target port; that port is then rejected on the plaintext
listener and authenticated on the TLS listener. Plaintext requests carrying
`Authorization`, `X-Auth`, or a token query parameter are rejected so credentials
cannot accidentally cross the clear-text entrypoint.
When `ADX_DATA_PLANE_INGRESS_PORT_HOST_DOMAIN=example.com` is set, the HTTP
port-forwarding route also accepts `Host: <instance-id>-<port>.example.com` and
passes the complete request path and query to the instance. A matching Host
route takes precedence over management and configured proxy paths. Unrelated
Hosts retain the existing path routing. Deployments serving this form to
browsers need wildcard DNS and a TLS certificate covering the subdomains; the
Ingress still applies the same route publication and authentication checks.
When E2B routing is enabled, a Host valid in both the native `<instance-id>-<port>`
and E2B `<port>-<sandbox-id>` forms defaults to the native target. To select the
E2B target instead, supply both `E2b-Sandbox-Id` and `E2b-Sandbox-Port` matching
its E2B Host interpretation. The selected target retains its published access
policy; an unavailable or unauthorized native target does not fall back to E2B.
Frontend is not a data-plane hop. Ingress removes credentials before opening Node
streams, so user API Keys never reach Node or the workload.

New Ingress-to-Node physical H2 connections complete a PING/PONG exchange before
entering the pool. TCP, optional TLS, and this protocol check share the pool's
connect timeout. A timeout or cancellation of the opening future closes the
socket without retaining a connection driver. This adds one round trip when
creating a physical connection; reused connections do not repeat the check.

Before CONNECT admission, failed transports (including refused or cancelled H2
streams and fatal H2 errors) are evicted individually, and dead pooled senders
encountered during selection are removed. A ready sender remains usable even below
the configured pool size; replenishment is attempted when no sender is ready.
Reconnection attempts are bounded by the
per-node pool maximum and share one transport-establishment deadline. Waiting for
Relay's final CONNECT response has an independent 10-second limit, so Relay's
default 3-second guest dial timeout can still return its 504 result; a response
timeout evicts that connection and reports RelayUnavailable (HTTP 503), distinct
from the Relay 504. Final Relay statuses are not retried; a draining response
evicts its sender. Transient TLS transport failures stay transient transport
errors, while certificate or protocol invalid-data failures remain non-transient
and never surface as Environment wake. Forwarded requests are never replayed.

Ordinary Direct HTTP requests use a bounded keep-alive pool keyed by the full
endpoint identity `(node, instance, workload, environment IP, port)`.
Consequently, a connection never moves between environments or execution bindings.
WebSocket/Upgrade and raw CONNECT traffic remain one logical H2 stream per client
connection. Route changes and Ingress drain invalidate matching idle HTTP
connections. Active sessions record the route-store revision at admission;
queued events from before admission cannot cancel a newly opened download.
Later revocations still close old sessions, including when an identical endpoint
is subsequently restored. HTTP pool keys include that instance's revision so a
new request cannot reuse a connection admitted before revocation; changes to
other instances do not change its pool key. Requests waiting for a connection
recheck the admitted revision and authorization metadata before forwarding.
An obsolete, unsent admission may retry the current route once within its original
deadline and authorization scope. Authorization changes are rejected; transient
route failures return a retryable response with `requestForwarded: false`.
Requests already sent are never replayed. Delayed revocations invalidate only
older pool revisions. Planned node upgrades wait for natural stream inactivity,
then close admission against the observed activity revision before checkpointing.

Full route replacements prepare entries, revisions and change notifications outside
request admission's publication lock. A short publication step exposes the cache
and its revisions together; unchanged routes retain their revisions. Incremental
updates continue during preparation and are merged before publication, including
deletions and execution-identity changes. Writers serialize only final revision
assignment, publication and ordered notification delivery. Large change sets can
still delay another writer during that final phase; admission reads continue.

HTTP endpoint membership is indexed by instance. Invalidation visits only that
instance's endpoints and fences their old revisions before draining idle queues.
The background reaper visits at most 256 endpoints and 16 idle connections per
endpoint every 10 ms, carrying a cursor between batches. Each sweep fixes its
maximum endpoint ID at the start; newer endpoints wait for the next sweep, so
continuous endpoint turnover cannot indefinitely postpone older endpoints. It checks endpoint
identity again before removing an empty pool, so an old candidate cannot evict a
new pool using the same key. Transport destruction runs outside registry and idle
queue locks. These are internal budgets; existing pool configuration is unchanged.

The backend HTTP pool tracks the lifetime of each connection task. If that task
exits or is canceled while a readiness check, response-header future or response
body remains pending, the pending operation fails and its connection is discarded.
A response already available takes precedence over the task-exit notification.
Dead idle connections are replaced before forwarding. For an already-sent
request, task exit before headers produces HTTP 502; after headers it terminates
the body with an error, without reporting success or replaying the request.
This retains the existing Tokio connection task handle, polled only when the
HTTP operation is pending, without another task or notification channel. It adds
no response timer and leaves slow transfers on live connections under the existing
caller timeout policy. It does not attest
that a frontend client has received the response.

The pool defaults to 64 concurrent connections per endpoint, 64 idle
connections per endpoint, 1024 idle connections globally, a 3 second acquire
timeout, and a 5 second idle lifetime. An idle pooled HTTP connection is still
an active Node CONNECT stream. Expired connections cannot be borrowed; physical
closure by the bounded reaper can lag the idle lifetime by a sweep, depending on
the endpoint count and executor scheduling. Continuously reused backend
HTTP connections also have a 30 second maximum lifetime: expiry prevents reuse
**after the current response completes**, and never truncates its body. This can
expose idle gaps without closing admission while clients remain active; overlapping
connections or continuous traffic can still prevent a planned upgrade. A long-lived
CONNECT, upgraded session or file transfer can exceed the pause budget; the
upgrade fails safely and reopens the source admission instead of forcibly closing
that stream. A pause budget shorter than the pool lifetime may likewise time out.
The connection and idle limits are tunable:

```text
ADX_DATA_PLANE_INGRESS_BACKEND_HTTP_MAX_CONNECTIONS_PER_ENDPOINT=64
ADX_DATA_PLANE_INGRESS_BACKEND_HTTP_MAX_IDLE_CONNECTIONS=1024
ADX_DATA_PLANE_INGRESS_BACKEND_HTTP_MAX_IDLE_CONNECTIONS_PER_ENDPOINT=64
ADX_DATA_PLANE_INGRESS_BACKEND_HTTP_IDLE_TIMEOUT_SEC=5
ADX_DATA_PLANE_INGRESS_BACKEND_HTTP_ACQUIRE_TIMEOUT_MS=3000
```

For an HTTP request carrying `X-ADX-Processing-Timeout-Ms` (one positive integer,
1–86400000 milliseconds), Ingress bounds authentication, route lookup, resume,
committed-route delivery and pool/CONNECT admission by the initial deadline.
Once forwarding starts, each non-empty request-body data frame renews the window
for waiting for upstream response headers. After the last upload data, the
upstream must still return its response headers within that window.
Successful `2xx` responses finish the processing window at their response headers.
Their file, tar, port-forwarded HTTP or SSE bodies may continue streaming beyond
that window. SDK read-inactivity timeouts and single-file Range retries still
apply. Error response bodies retain the latest processing deadline; WebSocket
sessions after `101` retain their independent lifetime.
Requests without this header retain their existing forwarding/streaming behavior.
The header is removed before forwarding. A cancelled or expired wake RPC returns
HTTP 503 `ENV_RESUMING` only while application bytes have not been sent, with
`Retry-After: 1`, a reserved `X-ADX-Error-Code` marker, and a structured error
containing `retry: same_operation`, `outcome: not_started`, `requestForwarded: false`
and the request/Environment IDs. Ingress strips that reserved response marker
from upstream replies. HTTP 504 after forwarding instead reports an unknown
outcome and `retry: never`; an expired error response stream with already-sent
headers is closed. Rejected checkpoint restoration reports HTTP 409 `ENV_UNAVAILABLE`.

For native `POST /direct/{environmentId}/invoke`, a final 504 on the
Ingress-to-Relay CONNECT stream means Relay ended the attempt before relaying
any application bytes to the guest. Ingress returns HTTP 504 with
`X-ADX-Error-Code: RELAY_CONNECT_TIMEOUT`, the original `X-Request-Id`, and a
JSON error with `requestForwarded: false`. Ingress emits this evidence when its
backend HTTP pool still owns the untouched request. The native proxy removes
`X-ADX-Error-Code` from guest responses. L4 CONNECT, generic HTTP forwarding,
and native file transfer continue to return their existing statuses.

A request's timeout or disconnection does not cancel a durable wake intent.
Independent Ingress replicas coalesce through Coordinator and can deliver retries
using their own route cache and connection pool. Without the HTTP deadline header,
wake plus committed-route delivery share one default 300-second deadline;
forwarding and upgraded-connection lifetimes otherwise retain their existing policy.
See the [SDK timeout and demand retry contract](../platform/sdk/environment/python/README.md).

Pool admission timeout returns HTTP 429. Metrics expose current idle
connections plus opened, reused, discarded, and acquire-timeout totals. The L4
connector presents the H2 CONNECT stream directly as `AsyncRead + AsyncWrite`;
there is no intermediate `DuplexStream` or per-stream byte-copy relay task.

### Configurable reverse proxy

Ingress uses a shared HTTP reverse proxy for Frontend and additional applications.
The existing `CONTROL_PLANE_ADDRESS` and `CONTROL_PLANE_ROUTES` settings continue
to select Frontend requests. To mount other applications, set
`ADX_DATA_PLANE_INGRESS_PROXY_ROUTES_FILE` to a JSON file:

```json
[
  {
    "name": "grafana",
    "path_prefix": "/grafana",
    "upstream": "http://grafana:3000",
    "strip_prefix": true
  }
]
```

Each route has a unique `name`, a `path_prefix`, and an HTTP origin `upstream`
(without a path or credentials). `strip_prefix` defaults to false. An optional
`host` restricts matching to a public hostname, ignoring case and the incoming
port. Routes are loaded and validated at startup; restart Ingress after editing the
file. Invalid or duplicate routes fail startup.

Configure these environment variables on the `ingress` service in the unified deployment JSON, then run `adxctl` as described in [process deployment](../docs/testing/process-deployment.md):

```text
ADX_DATA_PLANE_INGRESS_PROXY_ROUTES_FILE=/etc/adx/ingress-proxy-routes.json
ADX_DATA_PLANE_INGRESS_PROXY_MAX_IDLE_CONNECTIONS=512
ADX_DATA_PLANE_INGRESS_PROXY_IDLE_TIMEOUT_SEC=30
ADX_DATA_PLANE_INGRESS_PROXY_CONNECT_TIMEOUT_SEC=5
```

`adx-ingress` reads its environment; it does not accept the former `-s values.ingress...` CLI overrides. Supply TLS, `ADX_INGRESS_CONTROL_CONFIG`, authentication and deployment network settings alongside them.

Prefixes match whole path segments: `/grafana` matches `/grafana` and
`/grafana/api/live/`, but not `/grafana2`. A trailing slash in the configured
prefix is normalized. With `strip_prefix: true`, `/grafana/api/live/?x=1` becomes
`/api/live/?x=1`; with false the original path is retained. Query strings and
escaped path bytes are preserved. Host-specific routes take precedence over
host-independent routes; within that group the longest matching prefix wins.
Explicit application routes precede the legacy Frontend and environment HTTP routes.
The command-watch endpoint and CONNECT handling remain reserved. A `/` route is
therefore a catch-all for other HTTP requests on its matching host.

Application routes require the TLS ingress and use its existing client ACL.
Applications handle their own login/authorization, as the API Server does.
Application routes use plaintext HTTP/1.1; the control-plane upstream can use
verified HTTPS separately.

The proxy preserves the public Host, Authorization, Location, and separate
Set-Cookie headers. It replaces forwarding metadata with the client peer address,
public host, and HTTPS scheme, and adds `X-Forwarded-Prefix` when stripping a
prefix. Connection-specific headers are removed in both directions. Response
bodies are streamed, including SSE. WebSocket upgrades retain a dedicated
connection for the upgraded session and close both sides when either relay ends.
Upgrade requests open a fresh upstream connection rather than reusing an idle
HTTP connection, including when the downstream client reuses its connection.

Ingress HTTP listeners also accept legacy `GET ... HTTP/1.0` WebSocket
handshakes with `Connection: upgrade` and `Upgrade: websocket`. Compatibility
applies only when `Content-Length` is absent or zero and `Transfer-Encoding`
is absent. Header names and upgrade tokens are case-insensitive. Ingress
normalizes the request version before Hyper parses it, so both the client
connection and the HTTP/1.1 upstream connection can upgrade normally. Successful
handshakes receive `HTTP/1.1 101 Switching Protocols`.

The handshake can follow earlier requests on the same keep-alive connection,
including requests with fixed-length or chunked bodies and trailers. Ordinary
request bodies and upgraded WebSocket bytes pass through unchanged. A rejected
upgrade can be retried on the same connection when the response permits reuse.
Pre-read buffering uses Hyper's default HTTP/1 read-buffer bound; unrecognized
framing passes to Hyper for validation without normalization.

The standalone acceptance script uses a loopback TLS Ingress fixture, Execd
tunnel-only listeners, and the Python SDK `TunnelClient`. It sends HTTP/1.0
handshakes on the wire for control and application WebSockets, verifies
connection reuse after tunneled HTTP, and checks `tunnel hello`, text, binary
data, and ping/pong. With the Environment SDK dependencies and OpenSSL installed:

```bash
export CARGO_TARGET_DIR="$PWD/out/tunnel-http10-target"
cargo build --locked -p adx-execd --bin adx-execd -j 2
cargo build --locked -p data-plane-gateway --example tunnel_http10 -j 2
EXECD_RUNTIME="$CARGO_TARGET_DIR/debug/adx-execd" \
INGRESS_RUNTIME="$CARGO_TARGET_DIR/debug/examples/tunnel_http10" \
PYTHONPATH=platform/sdk/environment/python \
python3 gateway/tests/tunnel_http10_interop.py --output out/tunnel-http10
```

The script generates short-lived fixture certificates and writes handshake
evidence to `result.json` inside the output directory. `--tls` accepts an
existing directory containing `ca.pem`, `ingress.pem`, and `ingress.key`.

For Grafana with the stripping route above, configure its external URL, for
example `GF_SERVER_ROOT_URL=https://example.com/grafana/`, and its internal server
protocol as HTTP (`GF_SERVER_PROTOCOL=http`). Keep `serve_from_sub_path` false
with this prefix-stripping configuration. Grafana then generates the correct
subpath links, redirects, and cookie paths; Ingress does not rewrite HTML or
application-generated Location/Cookie paths. Grafana Live uses the same route
at `/grafana/api/live/`. See the
[Grafana reverse proxy guide](https://grafana.com/tutorials/run-grafana-behind-a-proxy/).

Connections are reused per upstream origin. Transport failures return to the
caller without automatically replaying requests. Pool defaults and overrides:

```text
ADX_DATA_PLANE_INGRESS_PROXY_MAX_IDLE_CONNECTIONS=512
ADX_DATA_PLANE_INGRESS_PROXY_IDLE_TIMEOUT_SEC=30
ADX_DATA_PLANE_INGRESS_PROXY_CONNECT_TIMEOUT_SEC=5
```

The idle limit is per origin and controls retained connections, not concurrent
requests. Set it to 0 to disable keep-alive reuse for comparisons. Busy responses
can open additional connections. Idle and connect timeouts must be non-zero.
The connect timeout covers DNS resolution, TCP connect, and any upstream TLS
handshake. It does not impose a response deadline on long-running create or SSE
requests.
A response connection is reused only after the HTTP message completes; canceling
an incomplete response discards that connection.

The data-plane processes raise their inherited soft `RLIMIT_NOFILE` to 65,536
by default without exceeding the hard limit or reducing a higher inherited
value. Override that target with `ADX_NOFILE_SOFT_LIMIT`; Node stream
admission is calculated only after the limit is applied. TCP listeners retry
transient accept failures with bounded exponential backoff, so an FD pressure
event does not permanently remove an ingress or health listener.

Both Rust processes can write bounded service logs. Ingress additionally writes a
separate access/audit file containing request ID, peer, ingress security,
access kind, instance/target port, status and duration. CONNECT completion
records include bytes in both directions and the close outcome. URI query
strings and credentials are never logged.

```text
ADX_DATA_PLANE_LOG_DIR=<directory>             # enables rolling files
ADX_DATA_PLANE_LOG_MAX_SIZE_MB=40              # size per active/rotated file
ADX_DATA_PLANE_LOG_MAX_FILES=10                # retained rotated files
ADX_DATA_PLANE_LOG_QUEUE_CAPACITY=32768         # bounded records per file writer
ADX_DATA_PLANE_LOG_FLUSH_INTERVAL_MS=200        # background flush interval
ADX_DATA_PLANE_LOG_STDOUT=true                 # true by default
ADX_DATA_PLANE_LOG_COMPRESSION=gzip            # gzip (default) or none
ADX_DATA_PLANE_INGRESS_ACCESS_LOG_ENABLED=true
```

The resulting files are `ingress-frontend.log`, `ingress-frontend-access.log`, and
`relay.log`, with `.1.gz` through `.N.gz` suffixes for older generations.
Gzip compression is the default; `ADX_DATA_PLANE_LOG_COMPRESSION=none` disables it. Each
tracing event is formatted into one record and offered to a bounded queue
without waiting for disk I/O. A dedicated writer thread performs rotation and
flushes to the operating-system page cache every 200 ms by default; it does not
`fsync` each record. Queue overflow drops the new record and emits a rate-limited
warning to stderr instead of stalling the data plane. Rotation hands the closed
file to a separate compressor thread, so gzip cannot pause queue consumption.
Compression failure retains the uncompressed staging file and reports an error
rather than deleting log data. When a dedicated access file exists, enabled access/audit events go there. Without a file sink, enabled events enter stdout. The access and audit enable switches are independent; disabling one drops its corresponding events.

Ingress also replaces Traefik for the existing public control-plane
surface. Only a fixed set of paths such as `/api/environment`, `/api/admin`, `/functions`,
`/serverless`, `/terminal`, `/invocations`, and `/global-scheduler` is proxied to the configured
`ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_ADDRESS` (leading and trailing whitespace
is ignored). For a separate HTTPS API Server,
set the address to an HTTPS origin (for example `https://apiserver:8888`) and set
`ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_CA_FILE` to the deployment's PEM CA bundle.
Ingress verifies the certificate chain against that bundle and verifies the
hostname in the origin against the certificate. A TLS failure returns 502 without
retrying over plaintext. Ingress logs the upstream origin and connection error
chain. An explicit port must be a decimal number from 1 to 65535. A bare
`host:port` (for example the loopback default `127.0.0.1:8888`) still selects HTTP
when the CA file variable is unset or empty. HTTPS always requires a CA file. Native
control paths require a TLS listener. The API Server still authenticates each
request using the original Authorization headers.

The Ingress directly exposes HTTP/direct and standard HTTP CONNECT ingress; it is
not placed behind Traefik. Native clients such as SSH use the included local adapter, which opens
CONNECT and presents a local TCP socket:

```text
adx-data-plane-forward port-forward \
  ingress.example.com:8080 <instance-id> 22 127.0.0.1:10022
ssh -p 10022 user@127.0.0.1
```

Client-to-Ingress TLS is selected by port: the TLS listener defaults to `8443` and
the plaintext tunnel/port-forwarding listener defaults to `8080`. Ingress
terminates TLS itself; configure the adapter with `ADX_DATA_PLANE_FORWARD_TLS_CA` and optionally
`ADX_DATA_PLANE_FORWARD_TLS_SERVER_NAME`. Direct TLS is mandatory. The
canonical internal header spelling follows Frontend style:
`X-Adx-Instance-Id`, `X-Adx-Workload-Id`, `X-Adx-Target-Ip`,
`X-Adx-Endpoint-Generation`, `X-Adx-Target-Port`, and `X-Request-Id`. HTTP field
names are case-insensitive; HTTP/2 requires lowercase names on the wire, so the
Rust h2 implementation encodes the same names as `x-adx-*` / `x-request-id`.

Set `ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR` to a dedicated node-local
control directory. Adxlet's `proxy_socket` must be `<dir>/route.sock`.
The managed Relay starts with admission closed. `GetBindingState`,
`BeginBindings`, and `ReplaceBindings` establish a complete binding snapshot;
only successful replacement opens admission. Beginning synchronization retires
existing relay sessions. Individual updates carry the proxy process UUID,
synchronization epoch, ownership generation and binding revision. A previous
controller or proxy session cannot reactivate an old binding. Adxlet
replays its complete local catalog when the proxy process restarts.
See [publication and recovery contract](../docs/testing/route-publication.md).

Activity snapshots go to Adxlet at `<dir>/adxlet.sock` using
`adx.node.v1.NodeActivityService`. Each complete snapshot carries the registered
proxy session and an increasing sequence. The reporting interval is configured
with `ADX_DATA_PLANE_RELAY_ACTIVITY_INTERVAL_SEC` (default 30 seconds).
Stream changes trigger a batch after a 10 ms coalescing window. Connection
failures retry at most once per second without stopping data traffic.

Adxlet validates the session and snapshot order. An absent or expired
observation is unknown, never evidence of idleness. Session registration, startup reconciliation and process assembly are wired by Adxlet in both process modes. See [protocol boundaries](../platform/api/proto/README.md).

### Egress data plane

Relay hosts the node's Egress data plane in both process forms, and the
node control plane (adxlet) drives it through one node-local contract in
both: [`egress_control.proto`](../platform/api/proto/egress_control.proto),
served on a Unix-domain socket reachable by the service account only
(mode 0600). Through it adxlet installs an Environment's static inline
access configuration, registers unmanaged Environments, releases an
Environment or runtime on teardown and restart, and reads the node-level
diversion state and health (`GetDiversionState`). The data plane holds no
Coordinator connection and keeps no policy, credential, grant or audit
state of its own. It is attached to the Relay service with
`node::RelayService::with_egress`.

* Embedded (`proxy_mode: embedded`): a node process that starts Relay
  in-process hands the data-plane keys of its `egress` configuration
  section and the node's runtime-control listener to
  `egress_host::EgressHost::embedded`, binds the host and attaches it to
  the Relay service with `node::RelayService::with_egress`. The control
  socket defaults to `egress-control.sock` next to the relay's
  `route.sock`.
* Standalone (`proxy_mode: standalone`): `adx-relay` reads the data-plane
  configuration from its environment (`egress_host::EgressHost::standalone`)
  and hosts the data plane next to Relay. A relay without
  `ADX_EGRESS_ENDPOINT` relays only.

The standalone form takes these settings from the `adx-relay` process:

* `ADX_EGRESS_ENDPOINT`: listener address of the data plane's front door.
  Together with `ADX_EGRESS_SANDBOX_CIDR`, its presence enables the data
  plane. The address must be a wildcard address (`0.0.0.0:<port>`): the
  node-level diversion delivers to the primary address of the sandbox
  bridge, not to one address of the Node Pod.
* `ADX_EGRESS_SANDBOX_CIDR`: IPv4 range sandboxd assigns sandbox addresses
  from on the node. Required with `ADX_EGRESS_ENDPOINT`.
* `ADX_EGRESS_CONTROL_SOCKET`: path of the control socket. It defaults to
  `egress-control.sock` inside `ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR`.
* `ADX_EGRESS_INTERNAL_ENDPOINTS`: comma-separated node-internal socket
  addresses whose diverted connections are relayed without adjudication.
  Write them as the sandbox dials them: the diversion is the first rule of
  the node's address translation, so the data plane sees the destination
  before any other translation of the node changes it.
* `ADX_EGRESS_MAINTENANCE_INTERVAL_SECONDS`: interval between two
  maintenance rounds of the node-level diversion; default 10.
* `ADX_EGRESS_HEAD_READ_TIMEOUT_SECONDS`: upper bound of each request-head
  read on a managed connection, both the first request and any later request
  on a reused connection. A first request whose head has not arrived by then
  is refused with `408 FIRST_PACKET_TIMEOUT`; an idle reused connection with
  no partial head bytes is closed without a response. Default 10.
* `ADX_EGRESS_DIVERSION_FAILURE_THRESHOLD`,
  `ADX_EGRESS_DIVERSION_FAILURE_SECONDS`: consecutive maintenance rounds
  that did not confirm the node-level diversion, and seconds of continued
  failure, that close its health gate; defaults 3 and 30.

#### Node-level diversion

The data plane is the only way out of the node for sandbox TCP traffic. When
it binds, the data plane puts one rule of the node's network configuration in
place, with the `iptables` binary sandboxd also uses:

```text
nat PREROUTING, first position:  -j ADX-EGRESS-DIVERSION
nat ADX-EGRESS-DIVERSION:        -s <sandbox_cidr> -p tcp -j REDIRECT --to-ports <front-door port>
```

The rule is node state, not sandbox state. It covers every sandbox on the
node alike: a sandbox start installs nothing and a teardown removes nothing,
and sandboxd is used unmodified. What a diverted connection may do is the
data plane's decision. A managed connection is handled one plain HTTP/1.x
request at a time and may stay open to carry more: every request, including
each later request on a reused keep-alive connection, is adjudicated again
against the installed rules and source registration rather than reusing an
earlier decision or injected header value. A request must match one of the
Environment's installed rules, the matching credential (when present) is
injected into its configured header, and only that request is forwarded to
the upstream over its own upstream connection. Response framing
(`Content-Length`, chunked, `HEAD`/`204`/`304` without a body, or
close-delimited) is honored; hop-by-hop response headers are stripped. The
client connection stays reusable unless the client asked for
`Connection: close`, the response is close-delimited, or the request is
refused or fails. Diverted TLS connections (a ClientHello) are refused with
`502 HTTPS_UNSUPPORTED`: HTTPS through the managed data plane is not
supported. An unsupported `CONNECT`, protocol upgrade, request
`Transfer-Encoding`, or malformed/unsupported response framing is
fail-closed. A malformed non-HTTP request is refused with
`501 PROTOCOL_UNIDENTIFIED`. A request that matches no rule, or a source
registered as managed but with no installed configuration, is refused with
`403 egress denied`; a source whose mapping changed away from the
connection's managed environment is refused with
`403 source_mapping_changed`. An unreachable upstream answers
`502 upstream unreachable`. A connection from a source the data plane has no
registration for is refused with `451 unmapped source` before its first
byte. A source registered as unmanaged is relayed transparently
to its original destination — no HTTP parsing, no credential injection;
when the source is later registered as managed, its live transparent
connections close. Connections to the node-internal endpoints are relayed
without adjudication.

* The rule is in place after the front door listens and before the control
  socket accepts its first action. The node control plane asks the data
  plane for the rule in place (`GetDiversionState`) before it registers
  with the Coordinator, so no sandbox creation is accepted on a node whose
  diversion is not confirmed.
* While the data plane serves, every maintenance round re-asserts the rule
  and then confirms it: a rule another party removed returns, and a rule
  another party inserted before the jump is placed behind the jump again.
  The confirmation ends in a verdict — `InPlace`, `Missing` (the rule is
  gone) or `Unknown` (the check itself did not answer) — and consecutive
  failures beyond `ADX_EGRESS_DIVERSION_FAILURE_THRESHOLD` within
  `ADX_EGRESS_DIVERSION_FAILURE_SECONDS` close the health gate. The gate
  state travels with `GetDiversionState` and closes node admission; the
  first confirmed probe reopens it.
* The rule is never removed. A data plane that is not running — a relay
  process that is restarting — leaves the rule in place, and the sandbox
  connections it redirects are refused instead of leaving the node directly.
  A data plane that starts again finds the rule and keeps it, or replaces it
  when the range or the port changed.
* Only TCP is diverted. The process that hosts the data plane needs the
  privilege to change the network configuration of the node.

The host binds the front door, puts the node-level diversion in place and
binds the control socket before Relay serves. An unusable setting — a
non-wildcard endpoint, a front-door port another process holds, an `iptables`
that refuses the rule — fails the hosting process at startup, and the
process stops when either service stops.

The source layout follows the process and responsibility boundary:

```text
src/bin/       Node, Ingress, and local port-forward process entrypoints
src/common/    CONNECT metadata and RouteInfo model
src/node/      H2 admission, TCP relay, activity tracking/client
src/ingress/      route store/watcher, resolver, H2 and backend HTTP pools,
               direct H2 L4 connector, HTTP/WebSocket and CONNECT serving
egress/        Node-local Egress data plane (`adx-egress`): diversion, static
               adjudication, HTTP forward plane and control contract server
src/egress_host.rs  Egress data plane hosted by the Relay service
```

Run the complete local protocol matrix with:

```text
cargo test --locked --all-features --test mock_e2e
```

It starts real in-process Node and Ingress listeners plus mock environment HTTP and TCP
services and covers readiness, tenant admission, direct HTTP, WebSocket,
CONNECT tunnel, port-forwarding, SSH/raw TCP, route retirement, status errors,
drain, H2 reuse, and activity-count convergence.

## Graceful shutdown and drain

Relay stops accepting new data connections at shutdown and keeps `/healthz`
and `/metrics` available while `/readyz` returns 503 throughout its configured
drain window. Once accepted streams finish or that window expires, it closes
activity subscriptions and health connections before the service exits.

SIGTERM starts the drain: new business work on the public listeners is rejected with HTTP 503 (HTTP/1.x rejections carry `Connection: close` so L4-pinned retries move to a healthy replica; h2 omits the forbidden header), `/readyz` reports not ready, and existing work is bounded by `ADX_DATA_PLANE_INGRESS_DRAIN_TIMEOUT_SEC` (default 15 seconds). `ADX_DATA_PLANE_INGRESS_WS_DRAIN_MODE` selects how existing long-lived connections are handled — WebSocket/command-watch/CONNECT tunnels and built-in SSH terminals: `continue_until_deadline` (default) keeps tunnels running to the budget and lets an established SSH terminal relay until the budget expires, then disconnects it in-protocol; `close_immediate` cancels backend streams and pushes a RECONNECT state to command-watch clients at drain start, and cuts established SSH terminals at the signal — a saturated outbound queue drops the frame with a warning and still closes the connection via its per-connection cancel signal, and a connection whose upgrade raced the drain start closes immediately after registering. An SSH connection that has not finished authenticating is a new login and closes at the signal under either mode. The health listener serves `/readyz`, `/healthz` and `/metrics` through the whole drain window and retires only after the drain completes, so the withdrawal stays observable while it happens.

Drain observability on the health listener's `/metrics`: `data_plane_ingress_draining`, `data_plane_ingress_frontend_connections` (active frontend connection/relay tasks the drain waits on; SSH terminal sessions are included), and `data_plane_ingress_frontend_connections_opened_total` (monotonic; a relay pump that outlives its admission task counts once, on admission — upgrade pumps adopted by a spawned task do not tick it again).

The historical `gateway/tests/real_process_mock.sh` and Lima harness below target the previous etcd/IAM bootstrap; they need adaptation before use with the managed Ingress entrypoint. For the new Redis/mTLS route and real H2/TCP collaboration check, run `python3 build/ci/run.py control-rpc` with `ADX_TEST_REDIS_SERVER` set. This fixture does not launch sandboxd or EXECD.

The reusable Lima topology has a separate project harness:

```text
LIMA_HOME=~/.lima-adx-local-3vm \
LIMACTL=/path/to/limactl \
bash gateway/tests/local_3vm_e2e.sh
```

It deploys one Ingress on `adx-coordinator`, one Relay on each worker,
and environment-like services behind worker-local netns/veth environment IPs. It covers
TLS direct/auth, plaintext standard CONNECT port forwarding, static control
proxying, two-node routing, a 65-second byte-idle stream, relay byte metrics,
latency/throughput, secret-free access/audit records, and size rotation. The
VM IPs are rediscovered on every run and all processes/netns are removed before
the reusable VMs are stopped. Evidence is retained under
`.adx-cache/data-plane-gateway-3vm/<run-id>/`.

For the current public Environment SDK platform acceptance, use [build/e2e](../build/e2e/README.md). The old full-cluster AIO harness was not imported and is not a runnable command in this repository.

The relay library supports tunnel, SSH and configured user-port forwarding. Public create validates forwarded ports and data-plane security settings, and Coordinator publishes the resulting routes. Generic reverse-proxy routes can forward Agent traffic to a separately supplied service; they do not implement the Agent backend.

For current production logging, use [structured collection](../docs/testing/log-collection.md) and [supervisor rotation](../docs/testing/log-rotation.md). Gateway's optional own file writer above is an alternative sink; the unified JSON collection deployment leaves it disabled to avoid double writing. Trace propagation and export are implemented in Ingress and Relay, see [distributed traces](../docs/testing/distributed-traces.md). Ingress `/metrics` exposes aggregate HTTP response classes and response-header latency buckets from 1 ms through 120 s, plus `+Inf`; it includes control-plane routes and does not measure the completion time of a streaming response body. Relay `/metrics` is served on its separate health listener, which defaults to `127.0.0.1:18443` unless `ADX_DATA_PLANE_RELAY_HEALTH_BIND` is set. Ingress also exports the owning Linux process's CPU time, resident/virtual memory, open file descriptors, threads and uptime through the shared `adx-observability` sampler. With embedded Ingress, these samples cover the API Server and Ingress together under one `process_pid`; with standalone Ingress, they cover the Ingress process. Scrape that endpoint once per process rather than treating the embedded roles as two processes.

When Relay rejects an obsolete execution binding before CONNECT opens, Ingress
waits up to 50 ms for that environment's route delta and opens the replacement
once. Unrelated updates do not extend this budget. Tenant or security-policy
changes reject reuse of the previous authorization; unchanged conflicts remain
errors. This recovery sends no application bytes to the rejected execution and
does not replay a command or an HTTP request already delivered to Execd.

### Management boundary

Core `adx-ingress` forwards data and environment file traffic only; it does not import Agent crates or call `adx-activator`. AgentBinding activation, Agent `/api/agent/v2/*` routes, `/agent/*`, and Agent SSH live in the optional [`adx-agent-gateway`](../recipes/adx-run/README.md) recipe (`adx-run-ingress`), which calls standalone `adx-activator` over HTTP while `adx-activator` uses the API Server's existing Environment REST API (`environment_url`). Common Environment file access authorizes requests against `RouteStore` (via `IngressService::bind`) and uses the shared data plane for Relay/Execd transport.

### Common Environment file access

Set `ADX_ENVIRONMENT_FILES_CONFIG` to a JSON configuration:
[standalone](examples/environment-files.json) or
[embedded](examples/environment-files-embedded.json). `token_env` references a protected
process environment variable containing the server-owned Execd token; no inline
secret is stored in JSON. `port` must equal the Ingress `default_direct_port`.
Both standalone Ingress (`adx-ingress` / `adx-run-ingress`) and embedded Ingress
share the same configuration schema and authorize Environment access directly against
the Coordinator-synced `RouteStore` (`bind`). Authorized transfers use the shared
Gateway `EnsureRunning` path before opening Execd; failed or unauthorized requests
never inject the Execd token.

Public `/direct` requests targeting the configured Execd port use the same
`ExecdAccess` authorization and server-owned credential; clients do not supply
Execd tokens. Files never pass through API Server.

API Server runtime profile, node and Ingress must use the same Execd port and
Secret. Cross-process configuration agreement is not automatically verified: node
environment overrides can change the actual
credential. Different per-node credentials and one-sided rotation are unsupported.
There is no old `spec.env` credential fallback; all participating processes must
use the new configuration before using this binary.

命令状态订阅 `/api/environment/v1/commands/watch` 在已配置 Execd access 时，会在后端 WebSocket 握手前检查 Environment 归属并注入服务端 Execd 令牌；调用方的业务凭据不会转发给 Execd。该认证与 `/direct` HTTP 路径共用同一配置。

后端 command-watch 连接按 Environment 复用并独立初始化。共享注册表的锁只用于查找和登记，不覆盖认证、网络建连、WebSocket 握手或控制队列等待；一个 Environment 的后端阻塞不会阻止其他 Environment 建立订阅。同一 Environment 的并发订阅共享一次建连，失败或取消的初始化允许后续重试。

同一条客户端 WebSocket 内的命令订阅也独立推进：一个 Environment 的建连或握手等待不会堵住其他 Environment 的订阅和状态通知，Ping、退订与连接 drain 继续处理。退订会取消尚未完成的初始化；连接退出会取消该连接的全部订阅，并释放已建立的下游订阅引用。正在初始化、已建立和正在清理的订阅任务共同受现有单连接订阅数量上限约束；重复订阅同一命令不会额外占用名额。


### Explicit HTTP E2B deployments

E2B management and envd/application routes require TLS by default. An operator
may explicitly set `ADX_DATA_PLANE_INGRESS_E2B_ALLOW_HTTP=true` together with
E2B enabled to admit those routes on the existing plaintext listener, including
HTTP/2. API keys, sandbox envd tokens, private-port traffic credentials, route
fencing and Relay restrictions remain enforced. Native control/administrator,
Execd, Agent and CONNECT policies remain unchanged. No forwarded header can
assert this opt-in. See the [configuration and limits](../docs/deployment/e2b-compatibility.md#显式-http-入口).

### Explicit ingress listeners

`ADX_DATA_PLANE_INGRESS_LISTENERS` optionally replaces the default public listeners with a JSON array. Each entry has `listen`, `tls` (default false), `allow_http_credentials` (default false), and optional `allowed_routes`. With the variable absent, existing TLS/plaintext binds and certificate requirements remain unchanged. An explicit HTTP-only list does not require public TLS certificates. Internal RPC security is configured independently.

```json
[{"listen":"127.0.0.1:8080","tls":false,"allow_http_credentials":true,
  "allowed_routes":[{"method":"GET","path":"exact:/healthz"},{"path":"prefix:/api/environment"},{"path":"prefix:/direct"}]}]
```

Credential-enabled HTTP must be explicitly selected on trusted interfaces. Authentication and tenant checks remain active. It does not enable E2B HTTP unless the E2B HTTP option is also enabled. The default plaintext listener continues rejecting credentials. HTTPS listeners cannot set `allow_http_credentials`.

Route filters run before dispatch. `method` is an optional HTTP method; `path` uses existing `exact:` or segment-bounded `prefix:` syntax. Missing `allowed_routes` retains all routes; an empty list denies every route. These restrictions apply to that public listener only, including health endpoints. They do not configure host firewall or network reachability.

### Native file transfer tracing

Ingress keeps native `/direct/{environment}/upload` and `/direct/{environment}/download`
HTTP spans open through response-body completion, error or cancellation. Header latency is
recorded separately as `transfer.headers_ms`; body byte counts and `transfer.outcome` describe
the server-side transfer boundary. Socket acceptance does not confirm client receipt.

Slow transfers use one cancellable deadline entry per active transfer and a shared scheduler,
with no periodic scan of all requests. Normal completion removes the entry immediately.
Detailed diagnostics are emitted only for slow transfers, at most once on detection and once
on completion, with a shared per-instance output budget. Configure
`ADX_DATA_PLANE_SLOW_TRANSFER_SECONDS` (10),
`ADX_DATA_PLANE_SLOW_TRANSFER_MIN_BYTES_PER_SECOND` (65536), and
`ADX_DATA_PLANE_SLOW_TRANSFER_LOGS_PER_MINUTE` (60).
Continuous low throughput is detected while bytes keep advancing. Relay also detects
repeated short H2 capacity waits when they occupy at least half the observation window
and H2 enqueue throughput is below the threshold. Idle CONNECT transports remain quiet.
Slow summaries and slow native file spans include cumulative/window H2 wait time,
blocking-episode count and wait ratio. Ingress upload counters start at each HTTP lease
and stop when it is returned; shared tunnel identifiers associate them with Relay data.
Normal requests do not export these H2 details. Ready I/O without a preceding wait
skips wait timing and atomic state changes; body progress shares one clock reading.
The scheduler processes at most 128 due entries before yielding to other tasks.
Slow summaries capture counters under the lifecycle lock, then enter a bounded
64-record queue with a lazy dedicated log thread per monitor. Full queues and
unavailable log workers increment the existing suppression counter; request
completion never waits for the log sink. Queued summaries may be lost at process exit.
The log budget applies to capture/submission attempts. Backlogs can write in a burst,
and detection/completion records can arrive out of order; use the captured elapsed/window
fields for correlation. Detailed span attributes follow the independent trace export policy.
Active slow transfers keep sampling
windows without generating additional periodic diagnostic records.
See [file transfer diagnostics](../docs/testing/distributed-traces.md#文件传输-trace-与慢传输诊断)
for counter boundaries, cancellation, CONNECT reuse and output limits.

Streaming HTTP/1 responses require Hyper 1.11.1 or newer. Earlier affected versions
can leave the chunked response terminator buffered after the body reaches EOF,
so a client receives the payload but continues waiting for message completion.
The minimum dependency and lockfile include the upstream
[write-recheck flush fix](https://github.com/hyperium/hyper/pull/4143).
The HTTP/1 streaming regression checks that the terminator reaches a raw client
before it sends the next request on the same connection.

## Traffic aggregation and contention checks

Forwarding updates each connection's byte atomics. One background sampler per
meter visits at most 256 connections in one of 16 registry shards every 10 ms.
Each shard fixes its maximum connection ID for a sweep, deferring newer IDs to
the next sweep. Removing that boundary connection still allows the sweep to
finish; continuous connection turnover cannot indefinitely skip older connections.
Metrics scrapes read the two published cumulative totals without scanning active
connections. Close merges only the bytes not already sampled, and decrements the
active gauge immediately. Published totals are monotonic and become exact when
connections close; active byte totals may lag by a sweep (roughly four seconds
for 100,000 evenly distributed live connections, plus scheduling delays).

`data_plane_ingress_traffic_sampled_at_seconds` and
`data_plane_relay_traffic_sampled_at_seconds` report the oldest completed shard
sweep's Unix timestamp, or zero before all shards have been visited. The Ingress
`data_plane_ingress_frontend_active_connections` gauge counts registered frontend
connections; Relay retains its existing active-stream gauge. The timestamp is a
sampling progress indicator, not a transactionally consistent cross-connection
measurement time. Embedded synchronous users have no sampler until a connection
is registered from a Tokio runtime; close still publishes final bytes.

The repeatable local contention probe is documented in
[Data-plane contention validation](../docs/testing/data-plane-contention.md).
Local synthetic and loopback results do not establish real cluster capacity.
