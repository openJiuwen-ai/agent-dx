# `adx-run` Recipe Helm Chart

Deploys the optional Agent recipe (`adx-activator` and `adx-run-ingress`) alongside an existing [agent-dx](../../../../deploy/helm/Chart.yaml) Core release.

For installation and the first template-backed HTTP call, see the [Agent quickstart](../quickstart.md).

`helm show values recipes/adx-run/deploy/helm` lists the default configuration. The Activator and Ingress manifests live under `templates/`.

## Prerequisites

- Install `agent-dx` Core in the target namespace (for example with `ingress.mode=disabled` if you only want `adx-run-ingress` on the data plane, or alongside Core's generic `ingress`).
- Provide container images carrying `/opt/adx/bin/adx-activator` and `/opt/adx/bin/adx-run-ingress`, or supply `images.activator` and `images.run-ingress` separately.
- Reference Core's runtime Secret (`secrets.core`), API Server URL and platform state namespace (`core.apiserver_url`, `core.platform_namespace`), and Redis host/DB (`core.redis_host`, `run.redis_db`). The Activator uses Core's `service-token` as `ADX_ACTIVATOR_SERVICE_TOKEN` for delegated tenant calls and snapshot reference updates. If `secrets.activator` refers to a separate Secret, its `service-token` must match.
- For a trusted single-tenant deployment, set the Run Chart's `core.unauthenticated_tenant` to the same tenant ID as `auth.unauthenticated_tenant` in the Core Chart. Any reachable client can then use that tenant's Agent v2 management, HTTP, and WebSocket endpoints without a key. Restrict network access to Run Ingress and Core API Server to trusted clients. Leave both values empty to require a tenant key in `X-ADX-AUTH`.
- Match `core.internal_security` to Core's `internal_security`. The default `mtls` uses Core's Ingress certificate on `service/run-ingress:8443` and defaults to `https://apiserver:8888`. The `network` mode serves HTTP on `service/run-ingress:8080`, defaults to `http://apiserver:8888`, and connects to Coordinator and Relay without TLS.
- In mTLS mode, set `secrets.ingress_cert_key` and `secrets.ingress_private_key` to use a separate certificate and private key from `secrets.core`. Set Core's `secrets.ingress_der_key` to the matching DER leaf certificate. Verify the certificate covers the Service hostname and supports server and client authentication.

## Usage

```bash
helm lint --strict recipes/adx-run/deploy/helm -f recipes/adx-run/deploy/helm/examples/minimal/values.yaml
helm template adx-run recipes/adx-run/deploy/helm -f recipes/adx-run/deploy/helm/examples/minimal/values.yaml
```

The [minimal values](examples/minimal/values.yaml) use Core's default Service names and runtime Secret in the same namespace. Replace the image placeholder before installation. Set `core` and `secrets` overrides if the Core release uses different connection settings.


## 共享别名

```yaml
run:
  shared_pool:
    route_probe_url: https://run-ingress.internal.example:8443
    secret: agent-pool-credentials
    prometheus_url: https://prometheus.internal.example
    prometheus_allow_plaintext: false
    prometheus_token: false
    service_only_ingress: false
```

自行预置 Secret `agent-pool-credentials`。`route-probe-token` 供 Ingress 与 Activator 共享。私有管理入口可额外读取 `pool-operator-token`。启用 `prometheus_token` 时提供 `prometheus-token`。Prometheus URL 应使用 Activator 受信的 CA，探针 URL 使用 Core CA 签发且包含所用地址的证书。业务专用入口可设置 `service_only_ingress: true`，管理请求走保留管理路由的私有入口。

可信内网的单租户无 TLS 部署使用 HTTP Run Ingress 时，将 `run.shared_pool.route_probe_url` 指向该入口的 HTTP origin，并显式设置 `run.shared_pool.route_probe_allow_plaintext: true`。HTTP 探针仍使用 `route-probe-token`，和业务入口使用的租户认证分别配置。使用明文 Prometheus 查询端时，将 `run.shared_pool.prometheus_url` 设为 HTTP origin，并显式设置 `run.shared_pool.prometheus_allow_plaintext: true`。两个允许明文的选项默认关闭。完整的无 TLS 部署同时需要把 Core、Run Ingress 和 Relay 按 [network 模式](../../../../docs/deployment/no-tls.md) 配置。
