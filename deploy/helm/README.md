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

## Usage

```bash
helm lint --strict deploy/helm -f deploy/helm/examples/minimal/values.yaml
helm template agent-dx deploy/helm -f deploy/helm/examples/minimal/values.yaml
```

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

## Node OCI image cache

Set `node.oci_zero_ref_ttl` to a Go duration such as `"240h"` to retain cached
OCI layers and lowerdir chains after their last sandbox reference is released.
An empty value uses the sandboxd default of `30m`. Set `"0s"` to disable
time-based eviction. Disk pressure can still evict unreferenced entries.

## Node demand restore

Core Helm enables demand restore by default. Use a Node image that bundles
compatible sandboxd and runsc versions. The Chart configures the runtime
already in the image. It does not install or upgrade binaries.

For uncompressed checkpoints with a separate pages file, runsc can resume
the sandbox before reading all pages. Keep the pages file available for the
lifetime of the restored sandbox. Set `node.demand_restore: false` for full
restore with the same runtime. This omits both demand restore settings
from the sandboxd configuration.

On Linux amd64 and arm64, both modes require a compatible runsc. Before
starting sandboxd, the Node checks that the selected runsc accepts both flags.
If the check fails, update the Node image or correct the
`node.checkpoint_runtime_binaries.runsc` override. The check confirms flag
support only.

Before replacing Nodes, check whether existing checkpoints record the runsc
digest. If so, adxlet compares it on resume and Coordinator checks it on
cross-node recovery. Changing the binary changes that digest even when the
new runsc can read the files. Keep the original runtime and matching EROFS
available for those checkpoints. Disabling demand restore does not bypass
these checks or make newer checkpoints readable by an older runtime.

### Preparing the Linux Node runtime

Run `ADX_WITH_SANDBOXD=1 make platform-release` with the usual release inputs.
The [release build](../../build/release/build.sh) downloads and verifies the
paired sandboxd and gVisor demand-restore.2 bundles for Linux amd64 and arm64.
The [sandboxd release pin](../../third_party/sandboxd/release.json) records
the source and verified backend archives for both architectures. Copy the
complete `runtime/sandboxd/` directory from the package to `/opt/adx/backend/`
in the Node image. Keep the matching Execd EROFS and any older payloads still
in use. Point `images.node` at that image and `runtime_payload_path` at
`/opt/adx/runtime/<sha256>.erofs`. Standalone Nodes also need `adx-relay`.

Both Linux amd64 and arm64 packages include the new sandboxd and runsc, and
demand restore is enabled by default on both architectures.

## Node checkpoint recovery

On Linux amd64 the Node package includes akernel.3 and akernel.4; on Linux
arm64 it includes akernel.4. Use the matching
[amd64](examples/runsc-history-amd64.yaml) or
[arm64](examples/runsc-history-arm64.yaml) history values file with the
package when upgrading from those versions.

1. Pause running sandboxes before replacing a single-version Node. Retain
   legacy Nodes for checkpoints without a recorded runsc digest.
2. Include the original EROFS file in the replacement Node at the original
   path. Keep `runtime_payload_path` set to that path. Copying the file
   alongside a new default EROFS alone does not select it for recovery.
3. Add `-f deploy/helm/examples/runsc-history-amd64.yaml` or
   `-f deploy/helm/examples/runsc-history-arm64.yaml` to the Helm upgrade. All
   historical versions listed in the selected file must be present (amd64
   retains akernel.3 and akernel.4; arm64 retains akernel.4). Without these
   values, sandboxd uses only the default runsc even if older binaries are
   installed.

New sandboxes use `/opt/adx/backend/runsc`. Restores and clones use the
recorded runsc. Historical versions always restore in full. Keep the
required binaries and matching EROFS until no checkpoint or template
depends on them.

For Nodes that restore shared runsc checkpoints, set `node.checkpoint_runtime_binaries.runsc` to the absolute path of the runsc binary in the Node image. sandboxd runs that binary, and adxlet measures it alongside the configured EROFS payload to publish recovery compatibility information. If the path is omitted, sandboxd uses `/opt/adx/backend/runsc` and adxlet keeps its existing recovery defaults. Set `node.max_concurrent_checkpoints` to limit concurrent lifecycle checkpoints per Node. Preserve these settings and the compatible payload when upgrading Nodes with existing checkpoints.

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
Set a top-level object to enable the policy for all API Server replicas:

```yaml
oversubscription:
  cpu: 4
  memory: 2
  disk: 8
```

An explicit object, including `{}` or all ratios set to 1, enables limit-based
requests. Each omitted ratio in that object defaults to 1 and must be at least 1;
fractional ratios are supported. Setting the value to `null` disables the policy.
The chart passes these values to API Server in standalone, embedded and disabled
Ingress modes. For fresh Environment requests, API Server preserves execution
limits and reserves `ceil(limit / ratio)` for scheduling. A supplied positive
limit wins over the request; when only request is supplied it becomes the limit.
Existing Environments and snapshot restores keep their saved resource values.
See the [API contract](../../platform/api/http/environment-create.md).
