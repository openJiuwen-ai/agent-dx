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
