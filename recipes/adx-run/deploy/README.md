# adx-run 部署

`adx-run-ingress` 通过 `IngressExtension` 在进程内接入 `data-plane-gateway`，使用 HTTP/2 CONNECT 直连工作节点上的 `adx-relay`。`adx-run` 使用独立入口，可与 Core 的各类入口模式配合部署。

## 进程拓扑

| 进程 | 职责 |
| --- | --- |
| `adx-apiserver` | 提供公开的 `/api/environment/v1/environments` 接口，负责注入 `RuntimeProfile`、准备快照与卷以及鉴权。Activator 直接访问该接口。Core 继续使用其部署配置指定的入口模式。 |
| `adx-activator` | 独立运行，通过 `adx-agent-store` 把模板和绑定保存到 Redis，并调用 Environment HTTP 接口。 |
| `adx-run-ingress` | 在共享数据面中装配 `AgentExtension`，处理 `/api/agent/v2/*`、`/agent/*` 和可选的 SSH 终端连接，并将业务流量转发至工作节点。设置 `ADX_SSH_CONFIG` 后启用 SSH。 |

## 业务网关接入

同一命名空间内的网关可使用 `https://run-ingress:8443`。客户端需要配置可信 CA，服务证书的 SAN 需要包含 `run-ingress`。更改现有部署的入口地址前，先核对运行时 Secret 中证书的 SAN。Helm Chart 复用已有凭据。

启用租户密钥鉴权时，Agent v2 管理和业务请求使用 `X-ADX-AUTH`。可信单租户部署可在 `adx-run-ingress` 和 Core API Server 上配置相同的 `unauthenticated_tenant`，此时管理、HTTP 和 WebSocket 请求均使用该租户，无需发送密钥。

访问 `/agent/http` 和 `/agent/ws` 时，在 `Authorization` 中携带业务服务所需的凭据。入口处理平台密钥和路由参数后，将 `Authorization` 和其余查询参数原样传给业务服务。访问模板时使用稳定的绑定 ID。[HTTP 与 WebSocket 接口](../reference.md#统一-httpws-访问)

## `adx-run-ingress` 环境变量

`adx-run-ingress` 通过 `IngressConfig::from_env()` 加载共享数据面入口的环境变量，并读取以下配置文件：

| 环境变量 | 配置 |
| --- | --- |
| `ADX_INGRESS_CONTROL_CONFIG` | `coordinator_routes::ControlConfig` 的 JSON 文件路径，用于同步 Coordinator 路由以及从 API Server 查询元数据和校验凭据。 |
| `ADX_AGENT_CONFIG` | `AgentConfig` 的 JSON 文件路径，指定一个或多个独立的 `adx-activator` 地址，或使用 Redis 发现。 |
| `ADX_SSH_CONFIG` | 可选的 `SshConfig` JSON 文件路径，用于启用 Agent 环境的 SSH 终端转发。 |

### `ADX_AGENT_CONFIG` 示例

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

`adx-activator` 在私有网络上监听 HTTP（`0.0.0.0:18091`）。如果入口和 Activator 之间需要 TLS，可在 Activator 前配置 TLS 反向代理，并设置 `ca_path` 和 `allow_plaintext: false`。

### `ADX_ACTIVATOR_CONFIG` 示例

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

## Helm 部署

在 Core 所在的命名空间安装 `adx-run`，两者的内部通信模式和租户配置须匹配。[Core 快速部署](../../../docs/deployment/helm-quickstart.md)、[adx-run 快速开始与案例](../quickstart.md)、[Helm 配置](helm/README.md)

## 构建与打包

`adx-run` 有独立的 Cargo 工作区、Makefile、打包脚本和端到端测试，可单独构建和验证。以下命令从仓库根目录执行。

```bash
make -C recipes/adx-run check JOBS=4
# 在独立输出目录打包发布产物
CARGO_TARGET_DIR=/path/to/isolated-target recipes/adx-run/build/release.sh
```


## 共享别名部署

启动配置见 [共享别名成员就绪](../activator/README.md#共享别名成员就绪)。

- Run Ingress 使用租户身份和运行代次检查只读路由。租户探针通过 `X-ADX-AUTH` 解析租户，Activator 可用已有服务凭据为指定租户探测。固定租户部署可发送无凭据探针，Ingress 始终按配置的租户匹配。默认使用私有 HTTPS 地址，证书名称须匹配地址。可信内网的无 TLS 部署可显式设置 `service_route_probe.allow_plaintext: true`，Helm 对应值为 `run.shared_pool.route_probe_allow_plaintext`。
- 受信业务入口只暴露共享会话业务路径。专用 Run Ingress 可用 `ADX_RUN_SERVICE_ONLY=true` 禁用原生直连、CONNECT、SSH 和管理路由。运营者使用独立的私有管理入口。通过网络策略限制原生 Environment API、底层 Gateway 和 Relay 的调用方。
- 最终用户的 Session 访问授权由受信业务入口处理，Harness 按会话隔离请求上下文、工作区与业务凭据。转发可以携带 Harness 所需的业务 Authorization。
- 可在 Activator 配置 `service_metrics.url` 指向私有 HTTPS Prometheus 查询端。必要时设置 `ca_file` 和 `token_env`。可信内网的 HTTP 查询端必须同时设置 `allow_plaintext: true`；Helm 对应值为 `run.shared_pool.prometheus_allow_plaintext`，默认关闭。adxlet 抓取端需要提供 `/metrics/environments` 和三个 Environment 明细指标。缺少新鲜 CPU 或内存证据时，完整的缩容窗口无法形成。

### Redis 连续性中断与回退

观测到 Redis 可能丢写时，先关闭受影响的业务入口。停止使用该 Redis 的 Activator，冻结新准入与容量操作，并保留原有运行代次及请求身份。使用持久化存储并保留恢复前后的 Redis 持久化证据。共享同一 Redis 的部署应按使用范围安排停写窗口。

恢复后，检查 Coordinator 的发现租约和节点注册，再在受限的私有入口启动兼容当前状态的组件。同一请求沿原 `X-Request-Id` 查询收据，按原 Environment ID 和 runtime ID 核对会话映射及运行状态。Redis 回档后的缺失记录须结合持久化证据、旧运行代次隔离和业务对账判断。保持业务入口关闭，直到写入连续性确认或遗留结果完成对账。

使用当前版本的管理入口发起别名退役，按原操作 ID 查询进度。退役操作完成、物理占用归零且 Platform 确认原成员已清退后，可以回退到不理解共享池记录的版本。仍有 `suspect` 收据或未确认删除的成员时，保留当前组件处理后续核对。

Activator 在成员接纳会话前，用受信服务凭据为租户、Environment ID 和 runtime ID 登记终止证明保留。节点完成物理清理后提交原 runtime 的证据，覆盖整个 Environment 删除以及同一 Environment 更换 runtime。已登记证据在 Coordinator 的持久存储中保留到成员回收。Activator 独立保存待释放证明的身份，因此旧版本在滚动期间先完成成员回收时，新版本仍能继续释放对应证明。Node 离线且该 runtime 的终止证明仍在等待时，Coordinator 保留失败实例的归属记录。Node 重新注册后可按原 runtime 清理并提交证明，Activator 随后释放成员占用。首次创建在 Ready 前失败时，Core 在回收初始归属记录时保留原 runtime 的清理凭据。只有 Node 提交物理清理成功后，Core 才确认删除。若 Activator 没有观察到 runtime ID，会按原创建请求 ID 查询。初始创建失败的凭据从发布失败起保留 600 秒。旧代次证据缺失时，原收据继续待确认。

滚动升级时先升级 Coordinator 和 adxlet，再升级 API Server 与 Activator。保留 Coordinator 的 Redis 数据，并在启用流量前确认成员的 `runtime_deletion_retained` 为 `true`。旧 Coordinator 仅支持短期查询，Activator 只有收到保留确认后才会将新成员置为可路由。升级前由旧组件处理且已超过 600 秒的删除，需要独立的旧代次隔离证据和业务对账。
