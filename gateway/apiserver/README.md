# ADX API Server

Rust public management HTTP service, binary `adx-apiserver`, in the root Cargo workspace. It owns API Key validation/cache, HTTP validation and compatibility responses, Environment ownership caching, immutable-target retries, snapshot/key endpoints and Agent route forwarding. Lifecycle state and scheduling stay in Adxlet and Coordinator.

With the `ingress-api` profile, set
`service_overrides.apiserver.config.workspace_affinity.enabled` to `false` to
skip Workspace owner lookup. Caller-supplied scheduling constraints and mount
permissions still apply. Restart each `adx-apiserver` replica after changing the
configuration. Only subsequent creates are affected; existing Environments are
not rescheduled. Replicas may apply different policies during a rolling restart.

Omitting `workspace_affinity` from a full configuration disables lookup. When
present, the block defaults to enabled and must pass validation even if disabled:
`root` must be an absolute directory other than `/`, `timeout_seconds` must be
positive, and endpoints must be HTTP(S) URLs without credentials. The profile
supplies these defaults without writing `enabled`.

For Environment creation, a Local mount under `root` takes precedence. The
first path component below the root identifies the owner. Lookup and placement
conflicts follow `on_error` (`fail_open` or `fail_closed`). When no public path
matches, the server sends all authorized Local sources in one batch to
`POST /v1/workspace-locations/resolve`. All endpoints share one
`timeout_seconds` budget for that batch. No extra path configuration is needed.
Time spent on either lookup counts toward `createTimeoutSeconds`, including
for SSE creates.

Keep the AFS import root outside `workspace_affinity.root`. Otherwise the API
Server treats the first directory under the public root as the owner and skips
the batch lookup.

A unique compatible Home adds a soft preference. A miss, an older AFS without
the route, a failure or a conflict leaves scheduling unchanged even under
`fail_closed`. The counter `adx_environment_create_workspace_resolutions_total`
records one final `result` per batch (`hit`, `miss`, `unsupported`, `conflict`,
`timeout` or `error`). Public path fallbacks are counted separately.
The `hit` result means that the API Server added a preference. With multiple
scheduling shards or `local_first`, the selected shard or entry node may
exclude Home even when it has capacity. Check the assignment for actual placement.

Older API Servers reject `enabled` even when it is `true`. Upgrade all replicas
before setting it. Before rolling back, remove the key from the deployment or
profile override and regenerate the service configuration. Keeping the block
restores owner lookup on the older version.

Requests are converted directly to the generated Environment RPC types. There is no Go adapter, function payload, generic Signal dispatch or legacy protobuf dependency. Public Environment paths and base64 JSON response envelopes remain compatible with the Environment SDK. Existing `functionProxyId` in a resume response is a public compatibility field containing the node ID.

Environment management operations enter through `environment_service::EnvironmentService`; Platform remains the lifecycle authority. HTTP callers share `prepare_create`/`create` for Environment request validation, EnvironmentSpec conversion and configured runtime injection. Agent-specific `CreateEnvironment`/`ExecutionSpec` conversion lives in `recipes/adx-run/activator` (`adx_activator::environment_request`), which calls `adx-apiserver` over public Environment HTTP APIs. The API Server itself has zero dependency on `recipes/adx-run/` crates and does not embed `adx-activator`. Ingress Environment v2 and Inline endpoints have been removed.

The API Server also owns the legacy-compatible scheduler HTTP paths while
Coordinator owns their state and decisions. `/global-scheduler/resources` reads the
watched in-memory node directory and renders the legacy `resource.fragment`
shape; `/api/environment/v1/resources` keeps the ADX `items` shape. Administrator-only
`/global-scheduler/scheduling_queue` reads the bounded, memory-only central
wait queue. Each waiting entry includes `schedulingRequirements.runtimeClass`,
the resolved runtime that a candidate node must support.
`POST /global-scheduler/node/localschedulingstatus?node_id=...`
pauses new allocation to a node and `DELETE` removes that pause. Existing
Environments keep running. The pause is persisted by Coordinator and is not cleared by
Adxlet heartbeats; local pressure or reconciliation can still keep a
resumed node closed.
API Server performs the administrator check before either internal RPC. Coordinator
does not repeat user or component authorization so trusted internal controllers
can use the same operations directly.
Both resource shapes include CPU millicores, Memory/Disk MiB and whole-card
`GPU/<model>` or `NPU/<model>` capacity and allocatable counts.
Both paths expose scheduling resources. Online nodes with admission disabled
retain their ID, labels and status 1, but report zero CPU/Memory/Disk capacity
and allocatable values and omit GPU/NPU resource entries. The legacy cluster
totals include only nodes accepting new allocations. The watched directory and
Coordinator ledger retain the underlying capacity and existing allocations;
resuming admission makes the current resources visible again.

## Modules

| Module | Responsibility |
|---|---|
| `volumes.rs` | Tenant Volume validation and direct management RPCs |
| `contract.rs` | Typed public JSON validation, resources, environment and affinity conversion |
| `http.rs` | REST routes, authentication boundary, JSON/SSE responses and Agent compatibility forwarding |
| `environment_service.rs` | Environment lifecycle semantics, create replay handling and durable-result checks |
| `clients.rs` | Configurable RPC clients, Redis discovery, API Key validation and ownership reads |
| [`ownership`](../src/common/cache.rs) | Bounded LRU caches with fixed expiration, using the shared Gateway implementation |
| `operations.rs` | Pause/delete/snapshot with pinned identity; resume through Coordinator EnsureRunning |
| `ingress.rs` | Default in-process Ingress lifecycle; same service as the standalone binary |
| `config.rs`, `main.rs` | Configuration, HTTPS or explicitly enabled HTTP, graceful shutdown |

```bash
cargo test --locked -p adx-apiserver -j 2
cargo build --locked -p adx-apiserver -j 2
./target/debug/adx-apiserver --config /path/to/api.json
```

The unified deployment role is `apiserver`. It embeds Ingress by default while preserving separate API Server and Ingress TLS identities and listeners. Set `ingress_mode: standalone` to run `adx-ingress` as a second process. Both modes use `gateway::ingress::IngressService`. In embedded mode, Ingress's health `/metrics` endpoint exports Linux process resource metrics for the hosting `adx-apiserver` PID, including both API Server and Ingress work. Collect this endpoint once; the embedded roles have one resource footprint. The sampler is shared with Coordinator and adxlet, and does not require a Collector sidecar to inspect the business process's `/proc`. Certificate identities trusted by Coordinator and Adxlet use `apiserver`. Certificates are supplied by deployment and loaded on process start. The default mTLS mode still requires an internal TLS identity when the public listener uses `loopback_http`. [Certificate-free deployment](../../docs/deployment/no-tls.md) selects `internal_security: network`; `allow_http_credentials: true` also permits an HTTP API listener reachable by a separate Ingress host.

Environment creation accepts `env.ADX_TOKEN` and preserves its value for the workload. API-key authentication determines the request identity and tenant by default. In a trusted single-tenant deployment, `unauthenticated_tenant` instead supplies a fixed tenant with administrator access to every request; it must also be set in the Ingress control configuration. Other `ADX_` keys, `EXECD_HTTP_TOKEN`, and `EXECD_TUNNEL_` keys remain reserved.

The Environment directory validates each revision in stream order and rebuilds from a snapshot after a history gap. With batched apply enabled, each write-lock batch normally contains at most 512 updates, 1 MiB, and 512 frames. A single delta above the update or byte budget uses a detached snapshot: each read section captures at most 256 shared records, tree construction and frame application run on the blocking pool outside the directory lock, and publication swaps the complete trees after checking the subscription, revision, and local mutation version. Concurrent targeted updates cause recapture with a 1 ms conflict backoff and a shared budget of 16 capture/publication attempts per batch; exhaustion returns Unavailable so the watcher can resubscribe, and cancellation invalidates publication. Large deltas use this path even without batching. This preserves whole-frame visibility but rebuilds the whole directory and uses additional memory outside the lock; queue budgets are not process RSS limits. This is bounded retry with rebuilding, not a throughput guarantee under continuous local mutations. Blocking work retains its queue reservation through disposal even if the asynchronous apply task is cancelled.

The API always uses the verified tenant, not tenant fields supplied in a request. Existing-environment node operations use the local ownership directory. Manual resume shares Coordinator EnsureRunning with Ingress traffic demand, using authoritative ownership for local-first admission and shared-checkpoint fallback. Reload first queries Coordinator for the latest committed record, so a just-completed workload checkpoint does not depend on its directory update arriving first; lookup failure prevents reload execution. Ordinary directory misses do not trigger an authoritative lookup. A successful create is returned only after the cache contains the same assignment generation and at least the published Running revision; an older directory event is refreshed before the response. A retry preserves the original assignment and lifecycle revision, and rejects a changed ownership generation. Only Published results are acknowledged as successful; SQLite Journaled results remain unavailable until publication. Within the original create deadline, a Pending retry drives the same node/generation through Coordinator and the serialized Adxlet controller. Terminal Failed results remain terminal for create replay. Cold backend preparation uses the total create budget; Execd initialization and readiness have their separate initialization budget. The absolute deadline requires synchronized clocks and a coordinated API Server/Coordinator/Adxlet upgrade.

Creates with `snapshotId` go directly to Coordinator even in `local_first` mode. Coordinator resolves the snapshot template and, unless the caller supplies placement rules, prefers its source node across scheduling shards for S3/AFS/JuiceFS. Other eligible nodes provide fallback when the source cannot admit the request; local-only snapshots retain a hard source-node constraint.

For E2B `POST /v2/sandboxes`, `Unavailable` from the shared create call or its subsequent control/detail reads maps to HTTP 500. The instance may already exist, so this response must not invite the E2B SDK's automatic retry of HTTP 503 with a new sandbox identity. Authentication and template-preflight failures retain their existing mappings, including 503; create timeouts remain 504, and other E2B routes retain their existing mappings. This adapter rule does not change the native ADX error contract, add request deduplication, or roll back a possibly successful create.

The API Server's legacy `/api/agent` compatibility routes forward to `agent_address` when configured and preserve streaming responses. Agent v2 routes (`/api/agent/v2/*`, `/agent/*`, and Agent SSH) are served by the optional [`adx-run-ingress`](../../recipes/adx-run/deploy/README.md) binary under `recipes/adx-run/`.

See [HTTP contract](docs/environment-lifecycle-api.md), [failure behavior](docs/environment-runtime-failure.md), [deployment](../../docs/testing/process-deployment.md), and [Rust migration status](../../docs/testing/rust-apiserver.md).

Local bind mounts accept `host_path`/`hostPath` when exactly one source is present; `rw` is preserved. Paths refer to sources visible to the node runtime. API Server `allowed_host_paths` limits these source paths: a `"*"` entry permits every valid host path, omitted or `[]` denies every inline Local mount, and a configured path permits itself and its descendants by path-component boundaries. Shipped API Server and deployment examples explicitly select `["*"]`; an explicit override such as `[]` or a list of paths replaces that default. Rejected mounts return HTTP 403 `PERMISSION_DENIED` before creation. This covers Environment HTTP and E2B creation, including specifications submitted by `adx-activator`.

Local directory binds can set `create_if_missing: true` (default false). With a capable Adxlet and sandboxd, missing parents can be created under a configured, verified storage root. Outside these roots or with a legacy worker, the parent must already exist. Creation rejects symlinks. Under configured roots even mounts with creation disabled must resolve to directories without symlinks or nested mounts. Optional `create_options: {"uid":10001,"gid":10001,"mode":"0700"}` requires creation and applies only to a new leaf. Existing directories are unchanged. See the [Local mount contract](docs/environment-lifecycle-api.md#local-mount-sources) for configuration and enforcement boundaries.

Volume endpoints and reference mounts are documented in the [Volume API](../../platform/api/http/volumes.md). The API Server forwards occupancy and initialization decisions to Coordinator.

## Memory reclamation

GNU/Linux builds enable `apiserver-jemalloc` by default for the API and embedded
Ingress. Startup enables one background reclamation thread for all arenas. If
initialization fails, startup continues with a warning only after confirming
background threads are disabled; foreground decay then depends on allocation
activity and does not guarantee idle-time reclamation. Unknown state, failed
rollback or external `_RJEM_MALLOC_CONF` pre-enablement stops startup.

Build with `cargo build -p adx-apiserver --no-default-features --bin adx-apiserver`
to retain the system allocator; other targets use it automatically. Reclamation
returns unused pages, not live objects.

The GNU/Linux startup regression checks readiness and the allocator thread
count in the actual API binary. When the binary has symbols, it also uses
`nm`/`objdump` (binutils) to verify the allocation path.

## Creation metrics

Set the optional private `metrics_listen` address (example `127.0.0.1:19093`) to expose creation request counters, final application-call outcomes, in-flight calls and duration histograms at `GET /metrics`. SSE acceptance is separate from background completion. Successful actual-new-call latency excludes replay/reuse and unknown outcomes. Bounded errors include scheduling failures; rejections are separate from admitted calls. First committed creation success is counted by Coordinator. See the [Sandbox metric contract](../../docs/testing/sandbox-observability.md) for the call success ratio, Redis authority boundaries and local collection tests. See [observability capacity](../../docs/testing/observability-capacity.md) for dashboard queries and collection.

Explicit public HTTP/HTTPS listener lists and per-listener route restrictions use `ADX_DATA_PLANE_INGRESS_LISTENERS` in both embedded and standalone mode; see [Gateway listener configuration](../README.md#explicit-ingress-listeners). An explicit HTTP-only list needs no public TLS certificate. It does not change internal RPC security or the default listener behavior.

## Graceful shutdown

On SIGTERM the process begins draining: new management operations are rejected before acceptance with the structured not-started contract (HTTP 503 with `Connection: close`), `/readyz` turns 503, and `/healthz` keeps answering 200 — on both the main listener and the optional plain-HTTP `readiness_listen` probe port (for kubelet httpGet probes in mTLS deployments). The metrics and readiness listeners serve through the whole drain window, so probes get an immediate answer instead of hanging on an un-polled listener, and new connections are accepted and rejected with the same contract instead of hanging in the accept backlog until process exit. Management HTTP tasks and background create-stream tasks then drain within one shared shutdown budget; stragglers are aborted when it expires, and the embedded Ingress drains in parallel over the same budget.

Coordinator calls retry across a primary change when the rejection carries `adx-not-accepted` (guaranteed not enqueued): the same request identity is retried against the next primary within the original budget; pure reads additionally retry plain `Unavailable`.

## Environment 归属目录并发

本地归属查询与分页使用同步目录读锁，可并行读取。Watch 更新和目标归属回写使用写锁，仍按原版本顺序应用。中心创建返回已确认的目录版本时，API 先校验任期、版本和删除栅栏再补录归属。DELETE 遇到本地归属缺失或目录未同步时向 Coordinator 回查一次。目录历史断档后立即尝试获取一次新快照，连续断档仍退避。

鉴权缓存与 Coordinator endpoint、RPC channel 缓存使用同步短锁。Redis 发现和鉴权 RPC 在锁外等待，过期和主节点切换时仍按原规则失效。

The directory watch uses bounded receive and apply queues. It prepares frames before
taking the write lock, applies ready updates in publication order, and disposes of
replaced entries after releasing the lock. Readiness latches after the first
successful Environment and node directory snapshots.
Full snapshots and large delta batches use byte-bounded begin/chunk/end transfers
with a 2 MiB chunk target and the existing 64 MiB per-frame hard limit. The API
Server assembles a temporary batch and publishes only at end. A history gap or
interrupted batch triggers a fresh subscription; partial data never makes the
initial directory ready. See the [directory protocol](../../platform/api/proto/directory-sync.md)
for ordering, memory bounds and single-record limits.

## Cluster resource oversubscription

Omitting `oversubscription`, or setting it to `null`, preserves independent
caller-supplied requests and limits, including the existing defaults and
validation that a positive limit cannot be below its request.

Use inline `oversubscription` in the API Server JSON config for startup policy.
An explicit object, including `{}`, enables limit-derived requests. Each omitted
ratio defaults to 1. All ratios must be finite and at least 1.

On Linux, set `oversubscription_file` to a JSON file containing
`{"oversubscription":{"cpu":4,"memory":2,"disk":8}}` or `{"oversubscription":null}`.
This file takes precedence over inline settings, must be valid at startup, and
is reloaded on directory events. Use a directory mount for ConfigMaps so that
kubelet projections reach the watch. Invalid updates retain the last valid
policy. See the [Helm instructions](../../deploy/helm/README.md#cluster-resource-oversubscription).

The private metrics listener exposes `adx_apiserver_oversubscription_enabled`,
`adx_apiserver_oversubscription_ratio` and `adx_apiserver_oversubscription_reload_total`.
A disabled policy reports ratios of 1.

With the policy enabled, for fresh Environment creates the API Server selects each nonzero limit,
falling back to the request when the limit is omitted or zero, and reserves
`ceil(limit / ratio)`. CPU uses millicores and memory/disk use bytes after MiB
conversion. Runtime limits remain unchanged. With neither supplied, CPU and
memory limits default to 1000 millicores and 2048 MiB; disk defaults to zero.
Native snapshot preparations use the same conversion and reuse the first
registered resources for the same tenant, preparation UUID and input.
Retry a preparation with the same UUID and request body, including optional
fields. The registration digest covers the complete parsed JSON, even fields
this server ignores during execution. Adding, removing or changing a field
under the same UUID returns HTTP 409 for a different valid input. The digest
excludes `registration_deadline_unix_ms`, which limits first registration,
and `environment.access`, which seeds never inherit.

A `rootfs` object and a string encoding the same JSON object share one
registration. Whitespace, member order and equivalent escapes do not
affect retries. Both forms reject duplicate keys with HTTP 400. Plain
image names remain strings.

An older API Server that hashes the original embedded JSON string assigns a
different registration name to the same request. A retry across that boundary
can return HTTP 409 in either direction. Before upgrading or rolling back,
stop submitting new preparations with embedded JSON strings and finish
outstanding retries on replicas using the original registration rule.
Use a JSON object or the top-level `image` for new preparations throughout
the mixed-version and rollback window. Keep the original body on retries.

A queued or Pending create with the same tenant, Environment ID and nonempty request ID
keeps its first admitted requests and limits, including after a ratio change.
Existing Environments and resumes keep their persisted resources. New
snapshot-based Environments resolve source defaults and apply the current
creation policy before admission. See the
[create contract](../../platform/api/http/environment-create.md) for resource
precedence and the [Helm configuration](../../deploy/helm/README.md).

E2B sandbox list and detail fields `cpuCount`, `memoryMB` and `diskSizeMB`
report effective runtime limits, including when scheduling reservations are
reduced by oversubscription. Each absent or zero execution limit falls back to
the recorded request, matching adxlet's backend resource selection.
