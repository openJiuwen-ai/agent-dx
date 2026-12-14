# adx-run 部署

`adx-run-ingress` 通过 `IngressExtension` 在进程内接入 `data-plane-gateway`，使用 HTTP/2 CONNECT 直连工作节点上的 `adx-relay`。`adx-run` 使用独立入口，可与 Core 的各类入口模式配合部署。

## 进程拓扑

| 进程 | 职责 |
| --- | --- |
| `adx-apiserver` | 提供公开的 `/api/environment/v1/environments` 接口，负责注入 `RuntimeProfile`、准备快照与卷以及鉴权。Activator 直接访问该接口。Core 继续使用其部署配置指定的入口模式。 |
| `adx-activator` | 独立运行，通过 `adx-agent-store` 把模板和绑定保存到 Redis，并调用 Environment HTTP 接口。 |
| `adx-run-ingress` | 在共享数据面中装配 `AgentExtension`，处理 `/api/agent/v2/*`、`/agent/*` 和可选的 SSH 终端连接，并将业务流量转发至工作节点。共享请求由该进程直接读写 Redis 完成准入、排队和结算。设置 `ADX_SSH_CONFIG` 后启用 SSH。 |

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
  "session_store": {
    "redis_url": "redis://redis:6379/",
    "redis_password_env": "ADX_RUN_SESSION_REDIS_PASSWORD",
    "namespace": "agent"
  },
  "activator": {
    "urls": ["http://activator-1:18091"],
    "token_env": "ADX_ACTIVATOR_SERVICE_TOKEN",
    "allow_plaintext": true
  }
}
```

共享池入口必须连接到与 Activator 相同的 Redis 数据库和 namespace。静态地址部署使用上面的 `session_store`，通过 Secret 注入密码。仅使用普通绑定时可省略。动态发现部署默认复用 `activator.discovery` 的 Redis 连接参数，Helm 默认采用此方式。可显式设置 `session_store` 使用独立凭据。启用 Redis 键空间通知 `K$g` 并允许入口订阅 `service-member` 的变更，可在其他副本释放名额时立即唤醒本地队首。订阅失效期间由 150 ms 周期检查兜底。仅有注册目录读取权限的账号无法执行准入事务，需允许产品 schema 检查、模板和池状态读取，以及会话、收据、队列、成员计数和关联索引的原子读写。上线前验证该身份的权限。

从经 Activator 准入的版本升级时，先更新全部 Run Ingress 并排空旧连接，再更新 Activator。旧入口依赖已删除的内部准入和收据接口。回退时反向操作。升级期间保留原 Redis 数据。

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

在 Core 所在的命名空间安装 `adx-run`。按快速开始准备 Worker、镜像、镜像拉取 Secret 和两份 values 文件。安装前可按下面的章节调整租户鉴权与传输方式。[Core 快速部署](../../../docs/deployment/helm-quickstart.md#安装-core) · [adx-run 安装](quickstart.md#安装-adx-run) · [Helm 配置](helm/README.md)

### 多租户部署

一套 Core 和 `adx-run` 可以供多个租户使用。模板、别名和 Binding 按租户隔离，租户身份在入口验证 Key 后确定。不同租户可以使用同名模板和相同 Binding ID。

安装前，将 Core values 的 `auth.unauthenticated_tenant` 和 adx-run values 的 `core.unauthenticated_tenant` 都设为 `""`。两个 Chart 默认均为空值。从固定租户切换时，已有模板和 Binding 仍归原租户，签发 Key 时沿用原租户 ID 即可继续访问。

**无 TLS**时，保留两份 values 的 `network` 模式，按快速开始安装两个 release。Core 就绪后可直接安装 `adx-run`。按 adx-run 快速开始转发 `run-ingress` 并设置 `run_url` 和 `curl_args`，再在另一个终端转发 API Server。[安装 Core](../../../docs/deployment/helm-quickstart.md#安装-core) · [安装 adx-run](quickstart.md#安装-adx-run)

```bash
kubectl -n adx-demo port-forward --address 127.0.0.1 service/apiserver 18888:8888
```

**同时启用 TLS**时，完成 TLS 章节中的安装、端口转发和 CA 导出，再签发租户 Key。[TLS 部署](#tls-部署)

#### 签发租户 Key

从 Core 运行时 Secret 提取 `admin-key`。在后续执行 `curl` 的 Bash 终端中选择与部署对应的管理地址。

```bash
(umask 077
 kubectl -n adx-demo get secret runtime-credentials -o jsonpath='{.data.admin-key}' |
   base64 -d > out/helm-quickstart/admin.key)
```

无 TLS 时使用本机 HTTP 转发。

```bash
admin_url=http://127.0.0.1:18888
admin_args=(--allow-loopback-http)
```

启用 TLS 时使用本机 HTTPS 转发和 TLS 章节导出的 CA。

```bash
admin_url=https://localhost:18888
admin_args=(--ca out/helm-quickstart/ca.pem)
```

为 `team-a` 和 `team-b` 各签发一枚 Key，并将 `team-a` 的 Key 加入快速开始使用的 `curl_args`。[adxadmin 安装与 Key 管理](../../../docs/deployment/adxadmin.md)

```bash
for tenant in team-a team-b; do
  adxadmin --endpoint "$admin_url" "${admin_args[@]}" \
    --token-file out/helm-quickstart/admin.key \
    key create --tenant "$tenant" --output-file "out/helm-quickstart/$tenant.key"
done
curl_args+=(-H "X-ADX-AUTH: $(cat out/helm-quickstart/team-a.key)")
```

业务网关根据已登录账号所属的租户选择 Key，在 Agent 管理请求、HTTP 请求和 WebSocket 握手中发送 `X-ADX-AUTH`。业务服务的凭据继续使用 `Authorization`。[业务网关接入](#业务网关接入)

回到快速开始构建镜像、发布模板并触发 `first-demo` Binding。查询时把 `X-ADX-AUTH` 的值换成 `team-b` 的 Key，在 `team-b` 尚未发布该模板时，同一路径返回 `404`。省略 `X-ADX-AUTH` 时返回 `401`。[构建一个 HTTP 服务镜像](quickstart.md#构建一个-http-服务镜像)

### TLS 部署

在 Core values 中设置 `internal_security: mtls`，在 adx-run values 中设置 `core.internal_security: mtls`。两个 Chart 都默认使用 `mtls`。对外使用 HTTPS 和 WSS，平台内部的 RPC 和 Relay 链路使用 mTLS。`adx-run-ingress` 与 Activator 仍在私有网络上通过 HTTP 和服务令牌通信。

首次以 `mtls` 模式安装时，Core Chart 默认生成 `runtime-credentials` 和 Node 身份 Secret。`adx-run` 从 `runtime-credentials` 读取 `ca.pem`、`ingress.pem` 和 `ingress.key`。若已有部署的凭据由 `network` 模式自动生成，切换前需要为 Core、Node 和 Run 准备匹配的 TLS 凭据。

沿用快速开始的镜像、存储与命名空间，下例在已准备好的 `adx-demo` 命名空间安装。单租户部署保留两份 values 中的固定租户 `demo`。多租户部署同时应用空租户配置。[多租户部署](#多租户部署)

```bash
helm upgrade --install agent-dx deploy/helm --namespace adx-demo \
  -f out/helm-quickstart/core-values.yaml --set internal_security=mtls \
  --wait --timeout 10m
helm upgrade --install adx-run recipes/adx-run/deploy/helm --namespace adx-demo \
  -f out/helm-quickstart/run-values.yaml --set core.internal_security=mtls \
  --wait --timeout 10m
```

在另一个终端转发 Run Ingress。需要签发租户 Key 时，再用一个终端转发 API Server。

```bash
kubectl -n adx-demo port-forward --address 127.0.0.1 service/run-ingress 18443:8443
kubectl -n adx-demo port-forward --address 127.0.0.1 service/apiserver 18888:8888
```

在后续执行 `curl` 的 Bash 终端中，从 Core Secret 导出客户端信任的 CA 并设置连接参数。Chart 默认签发的 API Server 和入口证书均覆盖 `localhost`。

```bash
kubectl -n adx-demo get secret runtime-credentials -o jsonpath='{.data.ca\.pem}' |
  base64 -d > out/helm-quickstart/ca.pem
run_url=https://localhost:18443
curl_args=(--cacert out/helm-quickstart/ca.pem)
```

单租户部署可以直接回到快速开始。多租户部署先签发租户 Key 并追加到 `curl_args`。接下来的步骤会发布模板、访问服务并清理 Binding。[构建一个 HTTP 服务镜像](quickstart.md#构建一个-http-服务镜像) · [签发租户 Key](#签发租户-key)

同一命名空间内的业务网关可以直接使用 `https://run-ingress:8443` 和 `wss://run-ingress:8443`。通过其他域名访问时，证书的 SAN 须覆盖客户端实际使用的主机名。使用自备入口证书时，将 PEM 证书及私钥放在 adx-run 的 `secrets.core` 所指的 Secret 中，通过 `secrets.ingress_cert_key` 和 `secrets.ingress_private_key` 指定键名。将同一叶证书的 DER 版本放在 Core 的 `secrets.runtime` 所指的 Secret 中，通过 `secrets.ingress_der_key` 指定键名，供 Coordinator 验证入口的 mTLS 身份。证书需支持服务端和客户端认证。[Helm 凭据配置](helm/README.md#部署条件)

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
- 共享池生命周期操作与模板、别名管理共用 Run Ingress 和租户鉴权。通过可信网关的路由规则限制管理端点的访问，并用网络策略限制原生 Environment API、底层 Gateway 和 Relay 的调用方。
- 最终用户的 Session 访问授权由受信业务入口处理，Harness 按会话隔离请求上下文、工作区与业务凭据。转发可以携带 Harness 所需的业务 Authorization。
- 可在 Activator 配置 `service_metrics.url` 指向私有 HTTPS Prometheus 查询端。必要时设置 `ca_file` 和 `token_env`。可信内网的 HTTP 查询端必须同时设置 `allow_plaintext: true`；Helm 对应值为 `run.shared_pool.prometheus_allow_plaintext`，默认关闭。Prometheus 抓取 adxlet 的 `/metrics/environments` 以获取 CPU 和内存样本。资源阈值用于新会话保护和持续过载告警。并发计算、自动扩容与连续空闲回收使用共享存储的状态。
- 先用旧版本排空原有共享池，再用当前版本在独立、空的 Run 存储命名空间发布六字段策略。不要让新旧控制器共写一个池。GET 和 PATCH 运维设置沿用模板鉴权，变更影响同一 Run 命名空间的全部池。详见[自动扩缩容及运维配置](../reference.md#自动扩缩容及运维配置)。

### Redis 连续性中断与回退

观测到 Redis 可能丢写时，先关闭受影响的业务入口。停止使用该 Redis 的 Run Ingress 和 Activator，冻结新准入与容量操作，并保留原有运行代次及请求身份。使用持久化存储并保留恢复前后的 Redis 持久化证据。共享同一 Redis 的部署应按使用范围安排停写窗口。

恢复后，检查 Coordinator 的发现租约和节点注册，再在受限的私有入口启动兼容当前状态的组件。同一请求沿原 `X-Request-Id` 查询收据，按原 Environment ID 和 runtime ID 核对会话映射及运行状态。Redis 回档后的缺失记录须结合持久化证据、旧运行代次隔离和业务对账判断。保持业务入口关闭，直到写入连续性确认或遗留结果完成对账。

使用当前版本的管理入口发起别名退役，按原操作 ID 查询进度。退役操作完成、物理占用归零且 Platform 确认原成员已清退后，可以回退到不理解共享池记录的版本。仍有 `suspect` 收据或未确认删除的成员时，保留当前组件处理后续核对。

故障成员的原 Runtime 确认清理且在途收据结算后，旧 Session 的记录由 Redis 按原空闲截止时间独立过期。成员和物理名额可先回收。回收后仍可按原 `sessionId` 或请求 ID 核对会话与收据。 [共享池管理](../reference.md#共享池管理)

Activator 在成员接纳会话前，用受信服务凭据为租户、Environment ID 和 runtime ID 登记终止证明保留。节点完成物理清理后提交原 runtime 的证据，覆盖整个 Environment 删除以及同一 Environment 更换 runtime。已登记证据在 Coordinator 的持久存储中保留到成员回收。Activator 独立保存待释放证明的身份，因此旧版本在滚动期间先完成成员回收时，新版本仍能继续释放对应证明。Node 离线且该 runtime 的终止证明仍在等待时，Coordinator 保留失败实例的归属记录。Node 重新注册后可按原 runtime 清理并提交证明，Activator 随后释放成员占用。首次创建在 Ready 前失败时，Core 在回收初始归属记录时保留原 runtime 的清理凭据。只有 Node 提交物理清理成功后，Core 才确认删除。若 Activator 没有观察到 runtime ID，会按原创建请求 ID 查询。初始创建失败的凭据从发布失败起保留 600 秒。旧代次证据缺失时，原收据继续待确认。

滚动升级时先升级 Coordinator 和 adxlet，再升级 API Server 与 Activator。保留 Coordinator 的 Redis 数据，并在启用流量前确认成员的 `runtime_deletion_retained` 为 `true`。旧 Coordinator 仅支持短期查询，Activator 只有收到保留确认后才会将新成员置为可路由。升级前由旧组件处理且已超过 600 秒的删除，需要独立的旧代次隔离证据和业务对账。
