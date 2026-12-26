# Service configuration examples

`deployment.yaml` is the unified `adxctl` input; JSON deployment input is not supported. `adxctl config init` creates `/opt/adx/config/deployment.yaml` from the managed-Redis standalone template by default. Add `--compact` to write a versioned profile reference and use `service_overrides` for host-specific differences; `adxctl config dump` prints the fully resolved YAML. Use `--profile standalone-external-redis`, `coordinator`, `node`, or `ingress-api` for the other topologies. The individual JSON files describe generated service entrypoints rather than the operator-facing deployment format. Replace addresses and absolute certificate paths for your deployment. Coordinator, Adxlet and API Server use `--config /absolute/path/config.json`. In the default mode API Server embeds Ingress and receives its listener environment; explicit `ingress_mode: standalone` renders the Ingress control JSON and starts `adx-ingress` separately.

[Custom rootfs image affinity](../../../platform/crates/scheduling/README.md#custom-rootfs-image-affinity)
is enabled when the Coordinator service's `config` omits `image_affinity`.
Set `image_affinity: false` to disable it. Omit the field during a mixed-version
upgrade and remove any explicit value before rolling back to a Coordinator
that rejects unknown fields.

Shipped deployment examples:

Coordinator standby probes default to `standby_check_seconds: 5` for a small
header read and `standby_sync_seconds: 600` for complete validation after the
first successful check. Startup failures retry with backoff, by default from
5 to 60 seconds. Configure these periods through `service_overrides.coordinator.config`.
Explicit short sync overrides still request full scans. See
[standby and takeover](../../../docs/deployment/coordinator-standby.md).

| File | Host roles | Redis mode |
| --- | --- | --- |
| `deployment.yaml` | Single-host Coordinator, Adxlet with embedded Relay, API Server and Ingress | External Redis |
| `deployment-standalone-managed-redis.yaml` | Same single-host roles plus Redis | `adxctl`-managed local Redis with AOF |
| `deployment-coordinator.yaml` | Coordinator control host | Shared external Redis |
| `deployment-node.yaml` | One Worker's Adxlet with embedded Relay | Shared external Redis |
| `deployment-ingress-api.yaml` | Ingress and API Server ingress host | Shared external Redis |

Optional Agent FS (AFS) examples are under `afs/`. They are copied into release
packages only when `ADX_WITH_AFS=1` is used for the explicit filesystem package.
Default ADX packages do not include `afs-meta`, `afs-node`, AFS ports, data
directories, mount points or filesystem probes. The standalone AFS deployment
example uses `with_afs: true` and absolute AFS TOML paths; copy those TOML files
to `/opt/adx/config/afs/` or update the paths before running `adxctl`.

See the [`adxctl` deployment guide](../../../docs/deployment/adxctl.md) for exact commands, role boundaries and split-host startup order. `adx-apiserver` serves the public control API and embeds Ingress by default. The release package also includes `adx-ingress` for explicit split-process deployment with `ingress_mode: standalone`.

The standalone and ingress-api profiles explicitly set API Server
`allowed_host_paths: ["*"]`, permitting every valid caller-supplied host mount
source. Override `service_overrides.apiserver.config.allowed_host_paths` with a
list of absolute source paths to restrict admission, or `[]` to deny all inline
Local mounts. A raw API Server configuration that omits this field also denies
inline Local mounts. In YAML, quote the `"*"` entry.

Set `oversubscription: {cpu: 4, memory: 2, disk: 8}` in the API Server service
config to derive fresh Environment scheduling requests from execution limits.
For profiles, use `service_overrides.apiserver.config.oversubscription`. Apply
the same values to every API Server in the cluster and restart the processes.
Omitting the section or setting it to `null` preserves caller requests and
limits. An explicit object enables the policy, including `{}` or all ratios
set to 1. Within that object, omitted ratios default to 1; each must be finite
and at least 1. Existing
Environments and snapshot restores keep their saved resource values. See the
[API Server configuration](../../../gateway/apiserver/README.md#cluster-resource-oversubscription).

String values in deployment YAML may use `${VAR}` or `${VAR:-default}`. Expansion happens after YAML parsing, so environment values remain scalar strings and cannot inject mappings or lists. Missing variables without defaults fail configuration loading. Numeric and boolean fields remain native YAML values rather than implicitly converting environment strings.

Compact `service_overrides` keys are local role names. The default Node profile has one `adxlet` service that embeds Relay, so Proxy environment overrides also belong under `adxlet`. Each worker has its own deployment YAML; its cluster-wide identity is the `adxlet` configuration's `node_id`, not the supervisor service ID.

Certificates and private keys are PEM. Peer identity files are DER leaf
certificates, supplied by deployment. Certificates must include the configured
`server_name` as a DNS SAN. The API Server certificate also covers its public HTTPS
name. Keep private keys and bootstrap API key files readable only by the service.
API keys contain 32–512 bytes. Configurations do not embed the raw key.

The shipped deployment selects `resource_source.kind=auto`; `kind=sandboxd` selects the external resource collector. See [resource sources](../../../docs/testing/node-lifecycle.md). The compatible, mutually exclusive `capacity_file` input consumes an observation file with this shape:

```json
{
  "capacity": {"cpu_millis": 4000, "memory_bytes": 8589934592, "disk_bytes": 107374182400},
  "devices": [],
  "valid_until_unix_seconds": 0
}
```

The resource producer must atomically replace that file with measured capacity,
physical devices and a future expiry; `0` above is an expired placeholder. A
missing/invalid update retains the last successful observation, including after
expiry. Sample freshness is diagnostic and does not close admission. The file reader is separate from the implemented sandboxd collector and automatic capacity source. Do not publish a configured resource budget as a measurement.

Nodes configured with `sandboxd_socket` check sandboxd health independently of
capacity sampling, using `ListAvailableRuntimes` at `report_interval_seconds`.
Each check is bounded by the smaller of `rpc_timeout_seconds` and that period.
New admission closes only when both `sandboxd_health_failure_threshold`
(default `3`) consecutive checks fail and `sandboxd_health_failure_seconds`
(default `30`) have elapsed since the first failure. Both values must be positive.
One successful check clears this health gate. Heartbeats and accepted work
continue while it is closed; other admission conditions still apply.
Failed runtime-capability observations retain the last successful inventory.
Failed storage-mount observations withdraw volume eligibility for the affected
storage view and leave admission for work without volumes available.

The optional Adxlet `pressure` configuration has independent `memory_enabled`
and `disk_enabled` switches, both defaulting to `true`. Only enabled resources
are sampled and their thresholds validated. With disk sampling enabled, specify
either the legacy `disk_path` or a nonempty `disk_paths` list of absolute paths.
The default high/low thresholds are 90%/80% for both resources: any enabled
resource reaching its high threshold closes pressure admission, and all enabled
resources falling to or below their low thresholds reopens it.

In legacy or memory-only mode, a failed sample or sampling
task emits a warning and opens the pressure gate, resetting its hysteresis.
Failed rounds retain the last successful pressure snapshot and increment the
consecutive failure count. The next successful round starts fresh hysteresis
for each resource.
After sampling resumes, a new high-threshold observation is required to close
it again.

With `disk_paths`, admission waits for a complete first sample. The maximum
usage across disks drives admission. Read errors preserve the gate, while a
high reading or confirmed mount fault closes it until a complete low sample.
The [ordinary node](pressure-multi-disk-node.yaml) and [bare metal](pressure-multi-disk-baremetal.yaml)
snippets enable `require_distinct_mounts`. Replace both paths with actual mount
points on different filesystems visible to adxlet. Creating two directories on
one filesystem will keep admission closed. In strict mode, adxlet rechecks
mount IDs after all disk and memory reads. An unverified mount prevents
admission from reopening. Leave `resource_source.disk_path` unchanged unless
you also intend to change the capacity source.

Resource reservations, maintenance and the other node admission
checks continue to apply independently. See [node pressure](../../../docs/testing/node-lifecycle.md)
for the resource and admission contract.

For memory-only pressure, set the Adxlet service's `config.pressure` to:

```yaml
memory_enabled: true
disk_enabled: false
thresholds:
  memory_high_percent: 90
  memory_low_percent: 80
```

When generating a node config with memory sampling enabled, use sandboxd's
`[plugin.resource].cgroup_root_name` for `pressure.sandbox_cgroup_root`.
Helm supplies this value automatically. For example, a parent named
`/adx-sandboxd` must be visible to adxlet at `/sys/fs/cgroup/adx-sandboxd`.
Omit the field when the deployment does not manage a sandboxd cgroup.
Without the field or a healthy sandboxd, host sampling continues on its own.
With a fresh parent reading, admission, heartbeat reports and enabled
automatic Pause use the higher of host and estimated sandbox memory pressure.
[Raw usage, working set and memory events](../../../docs/testing/sandbox-observability.md)
are diagnostic only. The existing high and low thresholds apply to the combined value.

Disabled resources do not participate in pressure isolation, recovery or
automatic Pause. Their pressure metrics and heartbeat resource fields are
omitted. Setting both switches to `false` disables pressure sampling and its
gauge family. Capacity and device observation use `resource_source` separately.

Node startup obtains the complete authoritative catalog before reconciling
managed runtimes. It restores committed running Environments and cleans runtimes
confirmed unowned or left by uncommitted starts. An unavailable Coordinator never
means an empty catalog. Deployment examples use the default `shutdown_mode: preserve` to skip Environment drain for both plain `adxctl stop` and supervisor SIGTERM/SIGINT. `adxctl stop --mode preserve|drain` overrides one stop request; plain stop uses the running supervisor's startup configuration even if the YAML has changed. Use `adxctl stop --mode drain` for destructive cleanup. Adxctl sends SIGUSR1 to adxlet for preserve and SIGTERM after explicit drain; other services use SIGTERM. Adxlet closes new admission on shutdown, keeps heartbeats and runtime control alive throughout embedded Relay drain, then exits without unregistering the node in preserve mode. Preserve still stops supervised processes and does not itself guarantee runtime survival or recovery.


Coordinator publishes its `advertised_address` in Redis with a renewable lease
and a default TTL of 15 seconds. Node and Environment API examples discover it
through the same Redis namespace. An explicit `coordinator_address` is an
alternative; configure only one discovery mode. Coordinator's heartbeat timeout
defaults to 30 seconds, so Node reports should arrive much more frequently.
After restart, a Node registers as reconciling and admits new allocations only
after recovering the authoritative catalog. See [discovery and recovery](../../../docs/testing/recovery-discovery.md).

Ingress's `ingress-control.json` uses the same Redis namespace as Coordinator,
whose `tls.peers` must include the Ingress certificate. The default embedded
deployment sets `ADX_DATA_PLANE_RELAY_ACTIVITY_UDS_DIR=/opt/adx/run/node` in
Adxlet's `env`, with the matching `proxy_socket` at `/opt/adx/run/node/route.sock`.
Relay closes data admission during initial startup and resynchronization,
opening it after the full Adxlet binding sync. See [route publication and local synchronization](../../../docs/testing/route-publication.md).

The Adxlet service configuration may carry an `egress` section, which
decides whether the node has an Egress data plane. With the embedded Relay
the section holds the data plane settings themselves (`endpoint`,
`internal_endpoints`, ...). With `proxy_mode: standalone` it
holds only the node process's control socket (`control_socket`, omitted to
default to `egress-control.sock` next to `proxy_socket`); the `relay`
service takes the data plane settings from its `ADX_EGRESS_*` environment.
A node without the section cannot start or resume access-managed
Environments. See
[Egress data plane hosting](../../../docs/testing/relay-process-modes.md#egress-数据面的托管).

Nodes advertise Access separately for each runtime with sandboxd selective delivery while the transparent listener is live. Use sandboxd DNS for HTTP destinations. Node peer
aliases still apply to ACLs only. Do not store secrets in request headers. See
[Egress data plane hosting](../../../docs/testing/relay-process-modes.md#egress-数据面的托管)
and the [inline access API](../../../gateway/apiserver/docs/environment-lifecycle-api.md#inline-access).

See [process deployment](../../../docs/testing/process-deployment.md) for foreground supervisor commands, managed Redis AOF configuration and explicit stop cleanup. The deployment example requires environment-provided certificates, sandboxd and a configured resource source; it is not a self-contained E2E environment.

For a co-located Ingress, Environment API can set `loopback_http: true` with a literal
loopback `listen` address such as `127.0.0.1:8888`. Ingress forwards control requests
there; public SDK traffic still terminates TLS at Ingress and internal RPC remains
mTLS. HTTPS is the default. Wildcard, hostname and non-loopback HTTP listeners are
rejected.

Managed Redis listening beyond loopback requires `password_file`, an absolute
path to a deployment-owned secret (32–512 printable non-space ASCII bytes).
`adxctl` renders `requirepass` into its private configuration and keeps Redis
protected mode enabled. Set the matching credentials in the shared `redis_url`
(URI-escape special characters); protect the deployment file because that URL
contains a secret. Components use that URL for both storage and discovery.

Coordinator and Adxlet examples enable loopback `metrics_listen` on ports 19090 and 19091. See [instance and resource metrics](../../../docs/testing/environment-resource-metrics.md) for metric definitions and external collection.

Deployment examples enable component log rotation and gzip compression.
Retention limits apply per component. See [component log rotation and compression](../../../docs/testing/log-rotation.md)
for configuration and failure handling.

Adxlet's `runtime_logs.directory` is separate from Supervisor component logs.
Standalone and node examples use the corresponding `state_dir/logs/runtime`,
so the Collector example can read `.out/.err` files from `$ADX_LOG_DIR/runtime`.
Terminated Runtime logs are retained for 24 hours, with at most 50 pairs and a
total 1 GiB budget. See [Runtime logs](../../../docs/testing/runtime-logs.md)
for backend limits on files belonging to running Runtimes.

Coordinator always includes the platform `tenant_id` in `adx_environment_info`.
The Coordinator service configuration can omit `metrics`. Label export defaults
to off. Set `metrics.export_environment_labels: true` to export eligible Environment
labels as `label_*` on the private detail endpoint.
Each raw value is limited to 128 UTF-8 bytes and
`metrics.environment_labels_max_bytes` defaults to 512 encoded bytes per Environment.
See [label rules and Job queries](../../../docs/testing/observability-capacity.md).

Coordinator examples enable `autoscaling_listen: 127.0.0.1:19092` for direct HTTP queue, node admission and node Environment queries. This endpoint has no authentication or authorization checks. See [Coordinator autoscaling HTTP](../../../docs/deployment/coordinator-autoscaling.md) for request and shutdown semantics.

The optional adxlet setting `max_concurrent_checkpoints` limits simultaneous lifecycle Pause captures per `adxlet` and defaults to 100. Deployments with large snapshots or slower local storage can set a lower per-`adxlet` value. A request whose checkpoint budget expires while waiting for a slot returns unavailable before workload preparation or route retirement.

For S3-compatible, AFS, or JuiceFS checkpoint storage, replace `checkpoint_dir` with the `checkpoint_storage` object in the [checkpoint storage example](../../../docs/testing/snapshot-storage.md). Its optional `cache_max_entries` and `cache_budget_bytes` default to 500 and 53,687,091,200 (50 GiB). They bound reusable local copies; restore downloads and runtime-owned files can exceed those cache limits and still require real free disk space.

S3 restores reuse a local copy after manifest, path, file type, and size checks.
Fetching a manifest or downloading a replacement uses the per-store restore limit
of two concurrent operations. Each downloaded file is verified against its SHA-256 digest.

Configure matching `checkpoint_reclaimers` on Coordinator for every shared storage alias. Coordinator deletes shared objects/directories; adxlet only manages local files and cache eviction. AFS requires the same DFS namespace mounted on Coordinator and workers.

Cross-node Resume/Recover and planned migration require capture-time recovery evidence. In the Adxlet service's `config`, explicitly set `checkpoint_runtime_binaries: {runsc: /absolute/path/to/runsc}` to the executable actually configured in sandboxd. An empty map allows local full checkpoints without a cross-node recovery profile. This opt-in qualifies the deployment default-rootfs runsc profile and digest-pinned OCI rootfs executions using that profile. Each node measures executable bytes and rootfs identity and publishes reserved `ADX_RECOVERY_*` and `ADX_CHECKPOINT_SCOPE` labels. Host kernel release, CPU model and `/proc/cpuinfo` flags are not exact-match placement requirements; runsc validates the checkpoint's required CPU features during restore. Keep the measured inputs immutable throughout the node session. For OCI recovery, the capture must also contain the exact immutable image reference used by the Env, and targets must publish `ADX_RECOVERY_OCI=1`. Tagged OCI executions, other custom rootfs sources and other runtimes do not qualify. The runtime checks the checkpoint during restore.

The [local runsc profile](../../../docs/deployment/runtime-environment.md) mounts init and Execd separately.
The deployment templates point at the Execd parent directory. During render, `adxctl` uses the release manifest to select the immutable tree.
Raw process JSON requires the actual digest in place of the 64 zeros.

Prepare the recovery pool before updating Coordinator:

1. Stage compatible adxlet targets with enough reserved capacity outside the old Coordinator's scheduling pool. Keep the old compatible pool available during preparation. In staging, check the registered `ADX_RECOVERY_RUNTIME_runsc`, `ADX_RECOVERY_ROOTFS_SHA256`, `ADX_RECOVERY_ROOTFS_PATH`, and `ADX_CHECKPOINT_SCOPE` against the approved capture profile and storage namespace. The old Coordinator's wire schema discards `recovery_profile`. Its scheduler can send legacy artifacts to an updated target that rejects them.
2. Inventory every shared checkpoint that must survive an immediate source loss. Use audited records of the original capture to establish its runtime binary, rootfs, and backend namespace. Supply missing fields through Coordinator's `legacy_checkpoint_proofs` list, matching the recorded alias, location, size, runtime class and source runtime ID. If the original capture cannot be verified, resume on the original compatible source and recapture under independently verified conditions while the old pool remains available. Record that capture's evidence separately for the transition proof because the old Coordinator cannot persist its profile. Keep the existing deployment while any checkpoint that requires continuity still lacks reliable evidence. Measurements from newly registered targets only qualify those targets.
3. Update Coordinator with the verified proofs, then register and admit the measured targets. Verify that newly captured points persist their profile and scope. Exercise recovery with the source unavailable before expanding the rollout. Proofs qualify only ordinary cross-node Resume/Recover. Planned migration still requires evidence in its source restore point. Remove transition proofs as their restore points are replaced or retired. A legacy point without capture evidence or a matching proof still requires its original compatible owner.

标准本地部署保留默认 runsc 配置，使用同一发布包安装并渲染 API Server 和 adxlet。请求可用 `{"runtime":"kata"}` 或 `{"runtime":"firecracker"}` 选择节点已启用的后端。若把部署默认 runtime 改成这两种之一，请省略示例中的整个 `runtime_profile.bootstrap`，让 `adxctl` 推导独立 EROFS 启动盘。详见[运行环境配置](../../../docs/deployment/runtime-environment.md)。

`node-jiuwenbox.json` 是 Jiuwenbox／Conch 的 adxlet 配置示例；替换 `runtime_profile.bootstrap.root` 末尾的 Execd SHA256、Conch socket、镜像绑定和证书路径后使用。Linux 前置条件、配置语义及未完成的运行时验收见 [Jiuwenbox P0](../../../docs/testing/jiuwenbox-runtime.md)。

API Server examples enable private `metrics_listen` at `127.0.0.1:19093` for creation telemetry. Coordinator/adxlet expose optional per-Environment inventory/resource samples at `/metrics/environments`; use the separate short-retention collector described in [observability capacity](../../../docs/testing/observability-capacity.md).

可信内网的单租户配置使用 [deployment-no-tls.yaml](deployment-no-tls.yaml)，选择 `internal_security: network`、显式 HTTP 入口及 `unauthenticated_tenant: default`，无需证书或 API Key。详见[无 TLS 部署指南](../../../docs/deployment/no-tls.md)。

Node authority polling keeps `report_interval_seconds`; optional adxlet settings
`reconciliation_full_interval_seconds` (60) and `reconciliation_batch_size` (128)
control fallback inventory/audit cadence and per-round object work. Runtime exits
and control observations continue to drive each controller directly. See the
[node lifecycle contract](../../../docs/testing/node-lifecycle.md) for queue
bounds and detection latency.


### Filesystem capture prerequisites

Deploy a sandboxd build that advertises filesystem checkpoint for the selected runtime. Use an immutable local EROFS rootfs. Firecracker additionally requires matching KVM guest artifacts and a separate bootstrap image. Its filesystem points are consumed on the original node. Runsc requires a disk-backed root overlay, a measured Execd bind and the same runsc executable for capture and restore. Set `checkpoint_runtime_binaries.runsc` to the executable configured in sandboxd even when using only local filesystem checkpoints. The host must support EROFS loop mounts for default private `/etc/hosts`. Local capture and restore work without shared storage or target placement labels. Cross-node restore additionally requires the existing shared-store scope and target recovery checks.
