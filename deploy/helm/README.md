# `agent-dx` Core Helm Chart

Deploys the Core Agent-DX platform (`adx-coordinator`, `adx-apiserver`, `adx-node` / `adxlet`, optional managed Redis/SFS, and configurable generic Ingress). It has zero Agent recipe dependencies.

For Worker and registry preparation, installation, and the first Environment, see the [single-tenant HTTP quickstart](../../docs/deployment/helm-quickstart.md).

`helm show values deploy/helm` lists the default configuration. Helm merges the environment values into these defaults. Workload manifests live under `templates/`, and `files/node/` contains only the runtime assets bundled into the Node ConfigMap.

## `ingress.mode`

| `ingress.mode` | API Server `ingress_mode` | Rendered Core Ingress Resources |
| --- | --- | --- |
| `standalone` (default) | `standalone` | Renders `Deployment/ingress`, `ServiceAccount/adx-ingress`, `ConfigMap`, and `Service/ingress` selecting `app: ingress`. |
| `embedded` | `embedded` | Omits `Deployment/ingress` and `ServiceAccount/adx-ingress`; merges logical `ingress` service (`adxctl` writes `ingress_control`) into `adx-apiserver` and routes `Service/ingress` to `app: apiserver`. |
| `disabled` | `standalone` | Renders API Server management entrypoint only; omits Core data-plane Ingress `Deployment` and `Service` (for example when pairing with [recipes/adx-run/deploy/helm/](../../recipes/adx-run/deploy/helm/Chart.yaml)). |

## Rootfs image affinity

By default, Pack and Spread prefer nodes in the selected Shard with a same-tenant
Environment using the same custom image URL. Spread may use fewer nodes for a
burst of same-image requests. See [scheduling rules](../../platform/crates/scheduling/README.md#custom-rootfs-image-affinity).

The chart omits the Coordinator field when enabled, including with
`--set scheduling.image_affinity=true`. An older Coordinator can read the
default configuration and keeps its previous placement behavior. The preference
takes effect when an upgraded Coordinator becomes primary.

To opt out, set `scheduling.image_affinity=false` after all Coordinators have
been upgraded. Before rolling back the Coordinator image alone, remove the
override and render the default configuration again. Older binaries reject the
field even when it is false. A rollback to a chart revision predating the
option restores its original configuration.

## Usage

```bash
helm lint --strict deploy/helm -f deploy/helm/examples/minimal/values.yaml
helm template agent-dx deploy/helm -f deploy/helm/examples/minimal/values.yaml
```

Build the node image with `python3 /package/lib/package_manifest.py --host-architecture --install-prefix /opt/adx /package` as root.
Keep the installed `/opt/adx/runtime/init`, `/opt/adx/runtime/execd/<sha256>` and RootFS.
Both the control and node images need the release manifest at `/opt/adx/manifest.json`.
Set `runtime_payload_path` to the installed `/opt/adx/runtime/<rootfs-sha256>.erofs`.
The chart selects bind mounts by default. `adxctl` reads the Execd digest from the manifest.
For runsc bind mounts, adxlet defaults to a 512 MiB history cache per node
with `distributed_fs` or `s3` checkpoint storage with an explicit endpoint.
Other configurations default to disabled. Set `node.execd_cache_bytes` to
at least 134217728 bytes (128 MiB) or to `0` to disable archiving and downloading.
When enabled, both daemons must see the node-private Execd directory at the
same path and adxlet must be able to write there. An archive failure blocks
the shared checkpoint.
See [recovery and rollback](../../docs/deployment/runtime-environment.md).

Start with the [minimal values](examples/minimal/values.yaml) and replace the image and EROFS placeholders before installation. This example uses local sandbox storage. For SFS, set `node.sfs.enabled: true` and provide `sfs.server` and `sfs.export_path` for your environment. Coordinator's default `sfs` domain assigns tenant storage under `<release-namespace>/workspaces`. In API Key mode, use the bootstrap admin credential (`admin-key`) through the API Server management Service to create tenant keys with [adxadmin](../../docs/deployment/adxadmin.md).

The Node runtime uses `images.node` or its `images.adx-node` override. Helm renders its deployment config, sandboxd config, and sandbox resolver options into the Node ConfigMap. At Pod startup, Node reads its identity and IP from the Downward API, reads credentials from mounted Secrets, and uses the Pod DNS when `node.dns_address` is unset. Node uses a single runtime image and can be installed independently of the control-plane images.

To add the Agent recipe (`adx-activator` and `adx-run-ingress`), install [recipes/adx-run/deploy/helm/](../../recipes/adx-run/deploy/helm/Chart.yaml) as a separate release using the same namespace.

## Node upgrades

Defaults remain `node.mode: embedded` and `node.update_strategy: RollingUpdate`.
For controlled Pod rollout or adxlet process upgrades, select `OnDelete` and pin
`images.node` (or `images.adx-node`) to an image digest. Process upgrades also
require `standalone`, which runs adxlet and Relay as separate supervisor services:

```yaml
images:
  node: registry.example/adx-node@sha256:0000000000000000000000000000000000000000000000000000000000000000
node:
  mode: standalone
  update_strategy: OnDelete
  artifacts:
    adxlet:
      url: https://artifacts.example/adxlet
      sha256: "0000000000000000000000000000000000000000000000000000000000000000"
```

Replace the image, URL and SHA placeholders before use. `node.artifacts` is
optional; when present, Helm writes `artifacts.yaml` into the existing immutable
ConfigMap and sets the supervisor's `artifacts_file`. An optional `relay` entry
has the same URL/SHA fields and applies on Pod startup. Relay changes use Pod
rollout. Switching an existing embedded deployment to standalone also requires
a Pod rollout before process upgrades can run.

Publish the adxlet executable, update the Helm URL/SHA declaration, then run
`build/release/node_rollout.py apply-adxlet`. The script reads the target
StatefulSet's ConfigMap; the runtime image can stay unchanged. Old Pods retain
their original ConfigMap, while new Pods use the new declaration. `ADX_POD_UID`
enables same-Pod supervisor restart recovery of the committed adxlet version.
For a full release rollback, restore the Helm declaration as well as the running
version; see [Deployment upgrades](../../platform/deployment/README.md).

Node startup removes the previous resolved configuration, then uses `adxctl config dump`
to atomically publish `/work/deployment.yaml` with mode `0600` before starting sandboxd.
Normal shutdown removes this file; files left by a forced exit are removed at the
next startup. This resolved configuration also
serves independent `kubectl exec` calls from rollout, using its default config
path without inheriting the startup script's private environment.

## Coordinator inventory labels

The private `/metrics/environments` endpoint includes `tenant_id` on every
`adx_environment_info` sample. Enable `coordinator.metrics.export_environment_labels`
only if monitoring readers may see labels across tenants. The default is `false`.
While export is disabled, Helm omits the optional `metrics` block from the
Coordinator service configuration, even if a byte budget is set. Older Coordinator
versions reject this block. Upgrade all Coordinator replicas before enabling export.
Set `coordinator.metrics.environment_labels_max_bytes` to change the 512-byte
per-Environment budget. See [label constraints and PromQL](../../docs/testing/observability-capacity.md).

## Coordinator management listener

Coordinator exposes an optional plain-HTTP management listener for the external
autoscaler and node rollout. The chart defaults `coordinator.autoscaling_listen`
to `127.0.0.1:19092`, so it binds loopback inside the Coordinator Pod; set a
different address to override it, or an empty string to disable it. This listener has no authentication, so keep
it on loopback and reach it through a port-forward:

```bash
kubectl -n YOUR_NAMESPACE port-forward deployment/coordinator 19092:19092
```

Pass `--coordinator http://127.0.0.1:19092` to `build/release/node_rollout.py`.
The existing Coordinator `Service` ports and internal RPC transport are
unchanged; this listener is not exposed through the Service.

## Transport and tenant

`internal_security: mtls` is the default. It uses HTTPS on `service/ingress:8443` and TLS for internal RPC and Relay traffic.

`internal_security: network` uses HTTP on `service/ingress:8080` in standalone and embedded modes, HTTP on `service/apiserver:8888`, and plaintext internal RPC and Relay traffic. The chart bootstraps runtime credentials for a fresh network-mode release without issuing certificates. Use a trusted network and isolate the component ports from untrusted callers. Switch transport modes across components in a coordinated deployment.

`auth.unauthenticated_tenant` sets a fixed tenant across Coordinator, API Server and Ingress. The Coordinator uses `bootstrap_credentials: []` and API Server grants the fixed tenant administrator scope. When setting a fixed tenant, restrict access to Ingress and API Server to trusted callers in both `mtls` and `network` modes. For the optional Agent release, set the same tenant and transport under `core`.

## Ingress identity

Coordinator loads the Ingress peer certificate from `secrets.runtime`. Set
`secrets.ingress_der_key` when the binary leaf certificate is stored under a
different key. It must match the certificate presented by Ingress for mTLS.

## Node pressure

The optional `node.pressure` object accepts the [adxlet pressure settings](../../build/config/examples/README.md).
Omit it to keep pressure sampling and pressure-based admission disabled.
For example, `node.pressure.disk_enabled: false` enables memory pressure
and its admission thresholds without disk sampling. With memory sampling enabled,
Helm also sets `pressure.sandbox_cgroup_root` from the same release namespace
as sandboxd's `cgroup_root_name`. Admission, heartbeat reports and enabled
automatic Pause use the higher of the host and sandbox pressure readings.
The chart reuses the existing cgroup name and leaves its memory budget unchanged.
Only a finite, positive `memory.max` on that parent can supply sandbox pressure.
When the parent is unlimited (`max`), missing or stale, or when sandboxd is
absent, adxlet uses host pressure alone. It does not search ancestor cgroups
for a limit. The `memory.events` counters remain diagnostic only.

Upgrade adxlet before enabling memory sampling. Older binaries reject
`sandbox_cgroup_root`. To roll back only the binary, first remove `node.pressure`
or set `node.pressure.memory_enabled: false` and verify the rendered node config
no longer contains the automatically injected field.

Disk sampling defaults to enabled in a supplied pressure block. Specify either
`disk_path` or a nonempty `disk_paths` list. With `require_distinct_mounts: true`,
use the list. The chart rejects missing or conflicting path settings and
duplicates such as `/work` and `/work/` after path normalization.

Node readiness stays healthy when a complete pressure observation alone blocks
new allocations. This lets an OrderedReady StatefulSet add capacity while a
busy node waits for low water. The probe still checks resource and device
freshness and the RPC listener. For older adxlets without `adx_node_ready`,
it retains the original `adx_node_accepting_allocations` check.

## Node OCI image cache

Set `node.oci_zero_ref_ttl` to a Go duration such as `"240h"` to retain cached
OCI layers and lowerdir chains after their last sandbox reference is released.
An empty value uses the sandboxd default of `30m`. Set `"0s"` to disable
time-based eviction. Disk pressure can still evict unreferenced entries.

## Node demand restore

Use a Node image with a demand-capable runsc and a sandboxd that selects
the captured runsc version. The current release pins predate these changes.
Upgrade both runtime bundles before deploying this chart. Node startup checks
the default runsc flags even when demand restore is disabled.

Once the new bundles are pinned, build with
`ADX_WITH_SANDBOXD=1 make platform-release`. Copy the complete
`runtime/sandboxd/` tree to `/opt/adx/backend/` in the Node image.

- New sandboxes use the default runsc. With `node.demand_restore: true`
  (default), it reads pages on access from a separate uncompressed page file.
  Keep that file available while the sandbox runs. Set the option to
  `false` to load all pages with the same runsc.
- For upgrades, add the [amd64](examples/runsc-history-amd64.yaml) or
  [arm64](examples/runsc-history-arm64.yaml) values file for the packaged
  historical builds. These sandboxes keep their original runsc across
  restores, clones and subsequent pauses. Older runsc builds load all pages.
- Keep the original RootFS and required Execd versions. Retain the original
  nodes for checkpoints with no recorded runsc digest or a missing build.
  Nodes configured with history reject those checkpoints.

## Node checkpoint recovery

For Nodes that restore shared runsc checkpoints, set `node.checkpoint_runtime_binaries.runsc` to the absolute path of the runsc binary in the Node image. sandboxd runs that binary, and adxlet measures it alongside the configured EROFS payload to publish recovery compatibility information. If the path is omitted, sandboxd uses `/opt/adx/backend/runsc` and adxlet keeps its existing recovery defaults. Set `node.max_concurrent_checkpoints` to limit concurrent lifecycle checkpoints per Node. Preserve these settings and the compatible payload when upgrading Nodes with existing checkpoints.

## Egress access control

The opt-in `node.egress` section configures Relay's Linux TPROXY listener
(default `0.0.0.0:19004`). The chart selects bpfnat, enables the sandboxd ACL
even when `sandbox_network.enabled` is false and sets `selective_egress_port`
to the listener port. Node startup binds sandboxd `trusted_local_endpoints` to the Pod IPv4 and runtime control port. Execd connects directly, not through Relay. Drain and upgrade sandboxd to a build supporting this setting before updating ADX. Pod NetworkPolicy settings are unchanged. The chart configures runsc. Use a sandboxd build advertising selective delivery for that runtime and use its DNS proxy for sandbox lookups. The default pinned backend lacks this capability. See
[the deployment requirements](../../docs/testing/relay-process-modes.md#egress-数据面的托管).
Headers are plain configuration. Do not put secrets in these rules.

## Sandbox ACL and Node Pod egress

`sandbox_network.enabled` controls the sandboxd ACL. The optional `sandbox_network.pod_egress_policy_enabled` controls whether the Core Chart renders `adx-node-control-egress` and `adx-node-public-egress`. If omitted, it follows `sandbox_network.enabled`.

To enable the sandbox ACL and let the environment manage Node Pod egress separately, set the following Core values.

```yaml
sandbox_network:
  enabled: true
  pod_egress_policy_enabled: false
```

## Cluster resource oversubscription

The default `oversubscription: null` preserves caller requests and limits.
Set a top-level object to enable the policy for all API Server replicas.

```yaml
oversubscription:
  cpu: 4
  memory: 2
  disk: 8
```

An explicit object, including `{}` or all ratios set to 1, enables limit-based
requests. Each omitted ratio in that object defaults to 1. Ratios can be fractional
and must be at least 1. Setting the value to `null` disables the policy.

Upgrade Coordinator before changing live ratios so that Pending retries can
reuse their first admitted resources while API Server replicas converge.
Upgrade the chart with an API Server image that supports
`oversubscription_file`. The chart writes this key even when the policy is
disabled, and older API Server images reject it at startup. To roll back to
an older image, restore the corresponding chart configuration in the same
rollback.

Run `helm upgrade` with the updated values. Ratio-only changes update the
`adx-oversubscription` ConfigMap without restarting API Server Pods. Each
replica reloads the policy as kubelet projects the update, so replicas can
apply the change at different times. An invalid update retains the last policy.

For fresh Environment requests, API Server preserves execution
limits and reserves `ceil(limit / ratio)` for scheduling. A supplied positive
limit wins over the request. When only a request is supplied, it becomes the limit.
Existing Environments and snapshot restores keep their saved resource values.
See the [API contract](../../platform/api/http/environment-create.md).
