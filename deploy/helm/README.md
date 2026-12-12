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

## Node checkpoint recovery

For Nodes that restore shared runsc checkpoints, set `node.checkpoint_runtime_binaries.runsc` to the absolute path of the runsc binary in the Node image. sandboxd runs that binary, and adxlet measures it alongside the configured EROFS payload to publish recovery compatibility information. If the path is omitted, sandboxd uses `/opt/adx/backend/runsc` and adxlet keeps its existing recovery defaults. Set `node.max_concurrent_checkpoints` to limit concurrent lifecycle checkpoints per Node. Preserve these settings and the compatible payload when upgrading Nodes with existing checkpoints.

## Egress access control

Outbound access control (the Egress feature) is configured through two optional values blocks. Omit both to deploy without egress enforcement.

`node.egress` adds the `egress` block to the adxlet service config. `audit_sinks` is required (adxlet fails to start without a sink); `endpoint` defaults to `${ADX_NODE_HOST}:19004`; the chart appends the runtime-control dialable address to `internal_endpoints` when `node.runtime_control_port` is set (the listener binds a wildcard). When `tls` is present, the chart mounts the referenced Secret at `mount_path` (default `/egress-ca`) read-only into the Node Pod, keeps `secret`/`mount_path` out of the adxlet config, and defaults `ca_distribution_dir` to `/work/egress/sandbox-ca`. The Secret must provide the keys the paths point at (`ca_cert`, `ca_key`, optionally `java_truststore` and `upstream_roots`).

`access_control` adds the coordinator access-control config: `credential_providers` (publish-time precheck table), `adapters`, `monitors`, and `egress_default_managed` (cluster-level switch: when true, every create without an explicit access request defaults to egress-managed and the runtime denies all egress until policies are granted).

```yaml
node:
  egress:
    audit_sinks:
    - kind: file
      path: /work/egress/audit.jsonl
    providers:
    - name: demo
      backend: mock
      secrets:
        demo-secret: {value: demo-token, version: v1}
    tls:
      secret: adx-egress-ca
      ca_cert: /egress-ca/ca.pem
      ca_key: /egress-ca/ca.key
      java_truststore: /egress-ca/egress-truststore.p12
      ca_distribution_dir: /work/egress/sandbox-ca
access_control:
  egress_default_managed: true
  credential_providers:
  - name: demo
    backend: mock
    secrets:
      demo-secret: {value: demo-token, version: v1}
```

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
