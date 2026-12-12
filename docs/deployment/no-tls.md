# 无 TLS 部署

可信内网的单租户部署可使用 HTTP/WS 和内部 `network` 模式，无需证书或 API Key。组件角色和 Node ID 由请求声明，内部端口依靠网络隔离；节点会话、Relay 来源网段和路由绑定检查继续执行。默认部署仍使用 TLS 和 API Key 鉴权。

Kubernetes 使用 [Helm 单租户 HTTP 快速部署](helm-quickstart.md)。下面的配置适用于使用 `adxctl` 的进程部署。

## 配置

源码提供 [deployment-no-tls.yaml](../../build/config/examples/deployment-no-tls.yaml)，发布包中的对应文件为 `etc/examples/deployment-no-tls.yaml`：

```yaml
schema_version: 1
profile: standalone
internal_security: network
ingress_http_listen: 0.0.0.0:8080
unauthenticated_tenant: default
```

按[单机部署](standalone.md)配置 sandboxd、运行环境、节点地址和允许的来源网段，将配置保存为 `/opt/adx/config/deployment.yaml`，再执行：

```bash
adxctl validate
adxctl render --output /opt/adx/config/rendered-http
adxctl run
```

`render` 的输出目录必须尚不存在。`unauthenticated_tenant` 必须是非空且没有前后空白的租户名：带 Key 和不带 Key 的请求都使用此固定租户，API Server 赋予管理员权限。Profile 同时清空 Coordinator 的初始 Key 文件配置。所有能访问入口的客户端都被视为同一可信调用方，可调用 `/api/admin/v1/keys` 等管理接口；入口端口必须与不可信沙箱网络隔离。

顶层 `ingress_http_listen`、`unauthenticated_tenant` 与 `service_overrides` 中的对应配置必须一致；免 Key 模式不能同时覆盖非空 `bootstrap_credentials`。需要自定义监听器列表时，省略 `ingress_http_listen`，直接配置 Ingress 的 `ADX_DATA_PLANE_INGRESS_LISTENERS`。

省略 `unauthenticated_tenant` 时保持现有 API Key 鉴权，可使用 HTTP 加 API Key。传输方式和用户鉴权分别配置。

## 两种 Ingress 部署方式

默认 API Server 内嵌 Ingress，API Server 自己的 HTTP 地址仍为 `127.0.0.1:8888`。用户请求进入 `ingress_http_listen`，该字段显式启用携带凭据的 HTTP 监听。

独立 Ingress 使用以下覆盖；如果 Ingress 在其他主机上，再设置 API Server 的实际监听地址和 Ingress 的后端地址：

```yaml
service_overrides:
  apiserver:
    config:
      ingress_mode: standalone
      listen: 0.0.0.0:8888
      loopback_http: false
      allow_http_credentials: true
  ingress:
    env:
      ADX_DATA_PLANE_INGRESS_CONTROL_PLANE_ADDRESS: http://10.0.0.10:8888
```

`allow_http_credentials` 只选择 HTTP 传输，鉴权由 `unauthenticated_tenant` 控制。手写完整 `services` 配置时，按 [network 模式说明](adxctl.md#内部通信使用-network-模式)设置内部连接，在 Coordinator、API Server、Ingress 控制配置中设置相同的 `unauthenticated_tenant`，并将 Coordinator 的 `bootstrap_credentials` 设为 `[]`。内嵌 Ingress 的控制配置位于 API Server 的 `ingress_control`。

## 客户端、探针和外部 TLS 终止

```bash
export ADX_SERVER_ADDRESS=adx.internal:8080
export ADX_TLS=0
curl -f "http://$ADX_SERVER_ADDRESS/api/environment/v1/capabilities"
curl -f http://127.0.0.1:18080/readyz
adxadmin --endpoint "http://$ADX_SERVER_ADDRESS" key list
```

只有集群显式配置 HTTP 入口后，客户端才应选择 HTTP 模式。Environment SDK 使用已有的 `ADX_TLS=0` 或 `ConnectionConfig(server_address="adx.internal:8080", token="local", use_tls=False)`；不设置单独的 Gateway 覆盖时，控制面和反向隧道共用入口，分别使用 HTTP 和 WS。

Environment SDK 保持非空 Token 的配置要求。连接上述固定租户集群时，可设置 `ADX_TOKEN=local`；服务端将请求归属到配置的固定租户，不校验该值。SDK 的 HTTP 控制请求保留原有鉴权头，WS 反向隧道不携带凭据，WSS 反向隧道携带配置的 Token。默认 HTTPS 部署和已有 HTTPS 控制面加独立 WS 网关的部署继续使用原有配置。

当 Run Ingress 与 Core API Server 配置相同的 `unauthenticated_tenant` 时，Agent CLI 可以省略租户 Key。Run Ingress 显式配置可鉴权的 HTTP 监听器后，CLI 使用 `adx --endpoint http://adx.internal:8080 --allow-http ...`。Activator 和 Run Ingress 的服务间请求使用 `ADX_ACTIVATOR_SERVICE_TOKEN`。其余配置见 [Activator 说明](../../recipes/adx-run/activator/README.md)。

使用共享别名池时，将 Activator 的 `service_route_probe.url` 设置为 Run Ingress 的 HTTP origin，并显式设置 `service_route_probe.allow_plaintext: true`。Helm 对应的值为 `run.shared_pool.route_probe_url` 和 `run.shared_pool.route_probe_allow_plaintext`。固定租户部署同时使用 `service_route_probe.unauthenticated: true`，由 Ingress 按配置的租户验证路由。Helm 会根据 `core.unauthenticated_tenant` 生成该选项。HTTP 探针默认关闭，启用后只应通过隔离的可信内网传输。

需要 API Key 鉴权时，省略服务端 `unauthenticated_tenant` 并设置 `ADX_TOKEN`；缺失或无效的 Key 由服务端拒绝。adxadmin 向远端 HTTP 发送 Key 时使用 `--allow-http-credentials --token-file /path/to/admin-key`。

外部代理可终止 HTTPS/WSS 并通过 HTTP 转发到 ADX Ingress，需保留路径、WebSocket Upgrade 和 API Key，ADX 来源网段须包含代理地址。HTTP 明文传输业务数据，健康检查使用独立的 Ingress health listener。

[E2B 兼容 API](e2b-compatibility.md) 的 HTTP 入口需另设 `ADX_DATA_PLANE_INGRESS_E2B_ALLOW_HTTP=true`，envd/业务端口令牌遵循 E2B 配置。可选 AFS 仍遵循自身 TLS 要求。
