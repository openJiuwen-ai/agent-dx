# Agent Recipe Single-Hop Deployment

`recipes/adx-run/gateway` provides `adx-run-ingress`, which embeds `data-plane-gateway` in-process via `IngressExtension` and connects directly to Worker `adx-relay` instances over HTTP/2 CONNECT. The Agent recipe can use its own ingress endpoint alongside any Core Ingress mode.

## Process Topology

1. **`adx-apiserver`** (`gateway/apiserver`) provides the public `/api/environment/v1/environments` APIs, `RuntimeProfile` injection, snapshot/volume preparation, and authentication validation. Use the Core release's selected Ingress mode. The Activator calls this API directly.
2. **`adx-activator`** (`recipes/adx-run/activator`): Runs standalone, stores Templates/Bindings in Redis (`adx-agent-store`), and calls `adx-apiserver` Environment APIs over HTTP.
3. **`adx-run-ingress`** (`recipes/adx-run/gateway`): Embeds `data-plane-gateway` (`Ingress` / `IngressService`) with `AgentExtension`, handles `/api/agent/v2/*`, `/agent/*`, and optional SSH terminal sessions (`ADX_SSH_CONFIG`), and forwards data-plane traffic directly to Worker `adx-relay`.

## Connecting a Business Gateway

From the same namespace, use `https://run-ingress:8443` with the configured CA and a serving certificate that covers `run-ingress`. Check the SAN in the actual runtime Secret before changing the origin of an existing deployment. The chart reuses existing credentials.

With tenant key validation enabled, Agent v2 management and data requests use `X-ADX-AUTH`. For a trusted single-tenant deployment, set the same `unauthenticated_tenant` on Run Ingress and Core API Server. Agent v2 management, HTTP, and WebSocket requests then use that tenant without a key. For `/agent/http` and `/agent/ws`, pass any Harness credential in `Authorization`. The Ingress consumes the platform key and routing selectors and forwards `Authorization` and the remaining query to the Harness unchanged. Use a stable Binding ID for template requests. See the [Agent HTTP/WS contract](../README.md#统一-httpws-访问).

## Environment Variables for `adx-run-ingress`

`adx-run-ingress` loads the standard `data-plane-gateway` ingress environment configuration (`IngressConfig::from_env()`) plus:

- `ADX_INGRESS_CONTROL_CONFIG`: Path to JSON control configuration (`coordinator_routes::ControlConfig`) for Coordinator route synchronization and API Server metadata/auth validation.
- `ADX_AGENT_CONFIG`: Path to JSON `AgentConfig` pointing at one or more standalone `adx-activator` endpoints (or Redis discovery).
- `ADX_SSH_CONFIG` *(optional)*: Path to JSON `SshConfig` to enable SSH terminal forwarding into Agent environments.

### Example `ADX_AGENT_CONFIG`

```json
{
  "timeout_seconds": 120,
  "activator": {
    "urls": ["http://activator-1:18091"],
    "token_env": "ADX_ACTIVATOR_SERVICE_TOKEN",
    "allow_plaintext": true
  }
}
```

`adx-activator` listens over private-network HTTP (`0.0.0.0:18091`). If TLS is required between `adx-run-ingress` and `adx-activator`, place a TLS reverse proxy in front of `adx-activator` and configure `"ca_path"` with `"allow_plaintext": false`.

### Example `ADX_ACTIVATOR_CONFIG`

```json
{
  "listen": "0.0.0.0:18091",
  "redis_url": "redis://:password@redis:6379/",
  "namespace": "agent",
  "environment_url": "https://apiserver:8888",
  "environment_ca_file": "/etc/adx/pki/apiserver-ca.pem",
  "allow_plaintext_transport": true,
  "request_timeout_seconds": 120,
  "registration": {
    "instance_id": "activator-1",
    "advertise_url": "http://activator-1:18091",
    "lease_seconds": 15,
    "heartbeat_seconds": 5
  }
}
```

## Helm Deployment

Install the standalone `adx-run` chart (`adx-run`, located at [helm/](helm/Chart.yaml)) alongside an existing Core release (`agent-dx`, located at [deploy/helm/](../../../deploy/helm/Chart.yaml)):

```bash
helm install adx deploy/helm -f core-values.yaml
helm install adx-run recipes/adx-run/deploy/helm -f agent-values.yaml
```

See [deploy/helm/README.md](../../../deploy/helm/README.md) and [recipes/adx-run/deploy/helm/README.md](helm/README.md) for Core `ingress.mode` options (`standalone`, `embedded`, `disabled`) and Agent values.

## Building the `adx-run` Recipe

The `adx-run` recipe maintains an independent Cargo workspace, Makefile, release packager, and E2E suite with zero dependency from the outer repository build:

```bash
make -C recipes/adx-run check JOBS=4
# Or build a standalone release bundle in an isolated target directory:
CARGO_TARGET_DIR=/path/to/isolated-target recipes/adx-run/build/release.sh
```


## 共享别名部署

启动配置见 [共享别名成员就绪](../activator/README.md#共享别名成员就绪)。

- Run Ingress 与 Activator 通过同一份 `ADX_RUN_ROUTE_PROBE_TOKEN` 在私有 HTTPS 地址执行只读路由探针。证书名称须匹配地址。
- 受信业务入口只暴露共享会话业务路径。专用 Run Ingress 可用 `ADX_RUN_SERVICE_ONLY=true` 禁用原生直连、CONNECT、SSH 和管理路由。运营者使用独立的私有管理入口。通过网络策略限制原生 Environment API、底层 Gateway 和 Relay 的调用方。
- 最终用户的 Session 访问授权由受信业务入口处理，Harness 按会话隔离请求上下文、工作区与业务凭据。转发可以携带 Harness 所需的业务 Authorization。
- 可在 Activator 配置 `service_metrics.url` 指向私有 HTTPS Prometheus 查询端。必要时设置 `ca_file` 和 `token_env`。adxlet 抓取端需要提供 `/metrics/environments` 和三个 Environment 明细指标。缺少新鲜 CPU 或内存证据时，完整的缩容窗口无法形成。
