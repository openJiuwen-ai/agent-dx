# `agent-dx` Core Helm Chart

Deploys the Core Agent-DX platform (`adx-coordinator`, `adx-apiserver`, `adx-node` / `adxlet`, optional managed Redis/SFS, and configurable generic Ingress). It has zero Agent recipe dependencies.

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

Start with the [minimal values](examples/minimal/values.yaml) and replace the image and EROFS placeholders before installation. This example uses local sandbox storage. For SFS, set `node.sfs.enabled: true` and provide `sfs.server` and the export path for your environment; Coordinator's default `sfs` domain configures `base_path: "<release-namespace>/workspaces"` so tenants created later via `adxadmin` are dynamically isolated without redeploying the chart. Deployment creates only the bootstrap admin credential (`admin-key`); create operational tenants and API keys after rollout with `adxadmin`. For trusted-network single-tenant deployments without API key auth, set `auth.unauthenticated_tenant` (for example `default`), which configures `unauthenticated_tenant` across Coordinator, API Server, and Ingress with `bootstrap_credentials: []` and administrator scope for that fixed tenant; keep Ingress and API Server isolated from untrusted callers in that mode.

The Node runtime uses `images.node` or its `images.adx-node` override. Helm renders its deployment config, sandboxd config, and sandbox resolver options into the Node ConfigMap. At Pod startup, Node reads its identity and IP from the Downward API, reads credentials from mounted Secrets, and uses the Pod DNS when `node.dns_address` is unset. Node uses a single runtime image and can be installed independently of the control-plane images.

To add the Agent recipe (`adx-activator` and `adx-run-ingress`), install [recipes/adx-run/deploy/helm/](../../recipes/adx-run/deploy/helm/Chart.yaml) as a separate release using the same namespace.

## Ingress identity

Coordinator loads the Ingress peer certificate from `secrets.runtime`. Set
`secrets.ingress_der_key` when the binary leaf certificate is stored under a
different key. It must match the certificate presented by Ingress for mTLS.

## Node checkpoint recovery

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
