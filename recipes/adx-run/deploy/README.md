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

### Redis 连续性中断与回退

观测到 Redis 可能丢写时，先关闭受影响的业务入口。停止使用该 Redis 的 Activator，冻结新准入与容量操作，并保留原有运行代次及请求身份。使用持久化存储并保留恢复前后的 Redis 持久化证据。共享同一 Redis 的部署应按使用范围安排停写窗口。

恢复后，检查 Coordinator 的发现租约和节点注册，再在受限的私有入口启动兼容当前状态的组件。同一请求沿原 `X-Request-Id` 查询收据，按原 Environment ID 和 runtime ID 核对会话映射及运行状态。Redis 回档后的缺失记录须结合持久化证据、旧运行代次隔离和业务对账判断。保持业务入口关闭，直到写入连续性确认或遗留结果完成对账。

使用当前版本的管理入口发起别名退役，按原操作 ID 查询进度。退役操作完成、物理占用归零且 Platform 确认原成员已清退后，可以回退到不理解共享池记录的版本。仍有 `suspect` 收据或未确认删除的成员时，保留当前组件处理后续核对。

Activator 在成员接纳会话前，用受信服务凭据为租户、Environment ID 和 runtime ID 登记终止证明保留。节点完成物理清理后提交原 runtime 的证据，覆盖整个 Environment 删除以及同一 Environment 更换 runtime。已登记证据在 Coordinator 的持久存储中保留到成员回收。Activator 独立保存待释放证明的身份，因此旧版本在滚动期间先完成成员回收时，新版本仍能继续释放对应证明。旧代次证据缺失时，原收据继续待确认。

滚动升级时先升级 Coordinator 和 adxlet，再升级 API Server 与 Activator。保留 Coordinator 的 Redis 数据，并在启用流量前确认成员的 `runtime_deletion_retained` 为 `true`。旧 Coordinator 仅支持短期查询，Activator 只有收到保留确认后才会将新成员置为可路由。升级前由旧组件处理且已超过 600 秒的删除，需要独立的旧代次隔离证据和业务对账。
