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

`/agent/files` 和 `/agent/exec` 按 Binding 读写 Environment 内的文件和执行命令。这两个入口要求部署配置 Execd 访问，即设置 `ADX_ENVIRONMENT_FILES_CONFIG`；调用方的 `Authorization` 不会被转发。[文件与命令访问](../reference.md#文件与命令访问)

## `adx-run-ingress` 环境变量

`adx-run-ingress` 通过 `IngressConfig::from_env()` 加载共享数据面入口的环境变量，并读取以下配置文件：

| 环境变量 | 配置 |
| --- | --- |
| `ADX_INGRESS_CONTROL_CONFIG` | `coordinator_routes::ControlConfig` 的 JSON 文件路径，用于同步 Coordinator 路由以及从 API Server 查询元数据和校验凭据。 |
| `ADX_AGENT_CONFIG` | `AgentConfig` 的 JSON 文件路径，指定一个或多个独立的 `adx-activator` 地址，或使用 Redis 发现。 |
| `ADX_SSH_CONFIG` | 可选的 `SshConfig` JSON 文件路径，用于启用 Agent 环境的 SSH 终端转发。 |
| `ADX_ENVIRONMENT_FILES_CONFIG` | 可选。内容为 `{"port", "token_env"}` 的 JSON 文件路径，`token_env` 指向保存 Execd 令牌的环境变量。共享数据面为发往该端口的请求注入令牌。 |

`ADX_ENVIRONMENT_FILES_CONFIG` 中的 `port`、`ADX_AGENT_CONFIG` 中的 `execd_http_port`（默认 50090）和共享数据面的直连端口必须相同，并且与 Environment 内 Execd 的监听端口一致。直连端口由环境变量 `ADX_DATA_PLANE_INGRESS_DIRECT_PORT` 设置，默认 50090。不相同时 `adx-run-ingress` 启动失败并报告这三个端口；修改 Execd 端口时这几处要一起修改。`ADX_ENVIRONMENT_FILES_CONFIG` 中 `token_env` 指向的令牌必须与节点上 Execd 使用的令牌相同，否则 `/agent/files` 和 `/agent/exec` 的请求会收到 Execd 的 401。Helm 部署从 Core 的 `runtime-credentials` Secret 读取 `execd-token`，并为两项配置使用端口 50090。

### `ADX_AGENT_CONFIG` 示例

```json
{
  "timeout_seconds": 120,
  "affinity_store": {
    "redis_url": "redis://redis:6379/",
    "redis_password_env": "ADX_REDIS_PASSWORD",
    "namespace": "agent"
  },
  "execd_http_port": 50090,
  "activator": {
    "urls": ["http://activator-1:18091"],
    "token_env": "ADX_ACTIVATOR_SERVICE_TOKEN",
    "allow_plaintext": true
  }
}
```

共享池客户端和上游代理需在 HTTP、SSE 请求与 WebSocket 握手中传递 `X-ADX-Affinity`。只传 URL 查询参数 `sessionId` 会进入普通 Binding 路径。多副本 Activator 应启用注册发现，静态未注册模式由各副本独立对账。

共享池入口必须连接到与 Activator 相同的 Redis 数据库和 namespace。静态地址和动态发现部署均须显式配置 `affinity_store`，密码通过 Secret 注入。普通访问可以省略该项，`activator.discovery` 只用于服务发现。Helm 仅在指定 `run.shared_pool` 时生成 Affinity 存储配置。启用 Redis 键空间通知 `K$g` 并允许入口订阅 `service-member` 的变更，可在其他副本释放名额时立即唤醒本地队首。订阅失效期间由 150 ms 周期检查兜底。仅有注册目录读取权限的账号无法执行准入事务，需允许产品 schema 检查、模板和池状态读取，以及亲和、收据、队列、成员计数和关联索引的原子读写。上线前验证该身份的权限。

共享池单活动版本的目标和创建预留使用新的 Redis 记录格式。请为新环境提供独立的 Redis namespace，并在全部 Run Ingress 和 Activator 使用同一版本。已有共享池记录未提供格式迁移，升级前必须排空旧池。

`execd_http_port` 可以省略，默认 50090。没有设置 `ADX_ENVIRONMENT_FILES_CONFIG` 时，能力声明不包含 `agent-files` 和 `agent-exec`，`/agent/files` 和 `/agent/exec` 的请求返回 501。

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

## 停机升级与回退

当前仅支持停机后在新的产品 Redis namespace 中重建，不支持新旧 Run Ingress、
Activator 混部、交叉调用或原地滚动回退。普通无卷 Binding 也受此限制：新版会写入
`creation_attempts[].acknowledged`，重建期间还可能写入
`secondary.replacement_environment_id`。兼容性修改前的旧版严格解码会拒绝这些字段。即使旧版能忽略新增字段，
混部和回退也缺少对新建、重建和清理语义的联合验证。

升级顺序：

1. 停止业务入口流量并排空在途请求，保留旧版管理接口和 Activator，禁止其他写入方。
2. 导出模板、Alias、Binding ID/参数以及 current、secondary、卷 ID/UID/owner 清单。
   需要保留的数据先由存储或应用完成备份，包含文件权限；Redis 元数据备份不包含卷文件。
3. 使用旧版公开 Binding DELETE 清理所有 Binding，等待 Deleting 和所引用的 Environment
   完成清理。最后一个卷 owner 释放后卷定义可能被回收，必须在此之前完成数据备份。
   共享卷仍有其他 owner 时保留它们；清理失败、结果未知或引用无法核对时停止升级。
   不通过直接删除 Redis 键跳过 Environment、Golden 或卷引用清理。
4. 停止全部旧版 Run Ingress 和 Activator，保留已清理的旧 namespace、配置和数据备份。
   统一部署同一版本的 recipe 组件，为 Activator、入口 Affinity 存储（`affinity_store`）和发现配置使用新的
   产品 namespace；Core 的 Platform namespace 不因本次升级而切换。
5. 通过新版管理接口重新发布模板和 Alias，按导出信息重建业务 Binding、恢复卷数据并
   核对文件内容与权限，再开放流量。此部署重建不保留原 Binding generation、Environment
   ID 或已被回收卷的 UID；运行期按需重建保留 generation 和固定卷 UID 的合同不变。

新版开始写入后，不能只回退二进制或删除新增字段。回退时先停流量，按上述备份和清理
步骤由**新版**管理接口完成新 Binding/Environment 的清理，再停止全部新版组件。
旧版使用升级前已清理的 namespace 或另一个空 namespace，重新发布模板、重建 Binding
并恢复所需数据，完成旧版读回和数据冒烟验证后再恢复流量。旧版不得连接新版写过的
namespace；不单独恢复 Redis 旧记录去引用已经删除或换代的 Environment/卷。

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

`adx-run` 有独立的 Cargo 工作区、Makefile、打包脚本和端到端测试，可单独构建和验证。构建机需要 Rust 工具链、GNU Make 4.2.1+、Node.js 22 和 npm。从仓库根目录执行以下命令。

```bash
make -C recipes/adx-run check JOBS=4
make -C recipes/adx-run release JOBS=4
(cd recipes/adx-run/out/release && sha256sum -c SHA256SUMS)
```

`release` 调用 `recipes/adx-run/build/release.sh`，也可以直接执行该脚本。每次发布都会按锁文件安装前端依赖并用 Vite 重新打包，Rust 编译时将静态资源嵌入 Console。运行时无需 Node.js。

默认发布目录为 `recipes/adx-run/out/release/`，包含 `SHA256SUMS` 和 `bin/` 下的 `adx-activator`、`adx-run-ingress`、`adx`、`adx-agent-console`。用 `CARGO_TARGET_DIR` 指定编译缓存目录，用 `ADX_RUN_RELEASE_OUTPUT` 指定发布目录。发布目录允许上述发布文件以及构建中断留下的 `.stage.XXXXXXXX` 暂存目录。脚本跳过仅含合法发布文件的暂存目录，发现无关文件或符号链接会终止。脚本只替换四个二进制和校验文件。执行 `bash recipes/adx-run/build/ci/verify-release.sh` 核对四条校验记录和文件内容。镜像封装和[部署 Console](../console/CLUSTER-DEPLOYMENT.md)是后续独立步骤。

## 共享别名部署

启动配置见 [共享别名成员就绪](../activator/README.md#共享别名成员就绪)。

- 每个 Run Ingress 通过 Coordinator 的路由订阅独立获取转发目标。成员就绪后若本地仍缺少匹配路由，该副本在原请求期限内等待更新。升级时从 Activator 和 Helm 覆盖值中移除旧的路由探测配置。
- 共享池查询与模板、别名管理共用 Run Ingress 和租户鉴权。通过可信网关的路由规则限制管理端点的访问，并用网络策略限制原生 Environment API、底层 Gateway 和 Relay 的调用方。
- 最终用户的 Session 访问授权由受信业务入口处理，Harness 按会话隔离请求上下文、工作区与业务凭据。转发可以携带 Harness 所需的业务 Authorization。
- 并发扩容和空闲缩容使用共享 Redis 中的亲和、等待、转发和创建记录。无需额外部署资源采集服务。
- 所有 Run Ingress 配置相同的 `ADX_RUN_AFFINITY_QUEUE_LIMIT` 和 `ADX_RUN_POOL_QUEUE_LIMIT`。省略时分别为 32 和 1000。使用新存储命名空间部署，避免不同协议版本共写。详见[自动扩缩容及运维配置](../reference.md#自动扩缩容及运维配置)。

### 组件重启与恢复

本功能假设 Redis 可用且元数据连续。Run 组件重启后从 Redis 读取池、成员、亲和、队列和收据。入口失联后，Activator 按 Redis 时间结算过期的转发租约。结果未知的收据保留为 `suspect`，按原请求 ID 查询和核对业务结果，禁止自动重放。

使用 `cleanup_pending` 和 Core 中的 Environment 状态核查资源清理进度。服务名额归零不能证明底层资源已释放。详见[共享池管理](../reference.md#共享池管理)。
