<p align="center">
  <img src="assets/logo/agent-dx-lockup-primary.png" alt="Agent DX" width="560">
</p>

<h3 align="center">openJiuwen Agent Runtime 的分布式执行底座</h3>

<p align="center"><a href="README.md">English</a> | <strong>中文</strong></p>

Agent DX（**Agent Distributed eXecutor**）是 openJiuwen Agent Runtime 的分布式执行底座。核心平台提供公开 Environment API 与 SDK、分布式调度、隔离执行、共享 Gateway 数据面转发、运行时操作、Checkpoint 恢复与部署工具，并保持执行后端可替换。可选的 Agent 能力支持发布模板、管理绑定，以及在首次访问时启动 Agent。[Agent 使用说明](recipes/adx-run/README.md)

<p align="center">
  <a href="#-快速开始">🚀 快速开始</a> ·
  <a href="docs/architecture/repository-layout.md">📐 架构</a> ·
  <a href="platform/sdk/environment/python/README.md">📦 Environment SDK</a> ·
  <a href="docs/deployment/adxctl.md">⚙️ 部署</a> ·
  <a href="docs/deployment/adxadmin.md">🔐 管理</a> ·
  <a href="docs/testing/control-plane-ci.md">✅ 测试门禁</a>
</p>

## 🎯 何时使用 Agent DX

| 目标 | 部署方式 | 所需条件 |
|---|---|---|
| 为单个 Agent 服务增加隔离命令、文件、终端和端口操作 | 单机部署 | 一台 Linux 主机、独立托管的 sandboxd、ADX 发布包和 Environment 网络 |
| 让多个 Agent 服务共享跨机器执行资源 | 按角色多机部署 | 持久化 Redis、一个 Coordinator 部署、一个或多个 Worker 部署和可访问的 Gateway |
| 以可重复验收方式运行生产形态集群 | Kubernetes | Linux Worker、持久化 Redis、组件证书、Worker 上的 sandboxd 和 ADX Kubernetes E2E 配置 |
| 暂停、恢复、克隆或接管长时间任务 | 单机或分布式 | 支持 Checkpoint 的运行时，以及本地或 S3 兼容 Checkpoint 存储 |
| 调度加速卡工作负载 | 分布式 | Worker 上报 GPU/NPU 清单，Environment 规格申请匹配设备 |

## 🧩 Agent DX 在技术栈中的位置

| 层 | 负责内容 | 与 Agent DX 的关系 |
|---|---|---|
| Agent 框架或业务应用 | Prompt、工具、会话、任务逻辑和业务策略 | 调用公开 Environment SDK 或 HTTP API，不进入平台调度或生命周期状态机 |
| Agent DX | 认证、放置、Environment 状态、路由、恢复和可观测 | 在多个节点和执行后端之上提供统一分布式执行契约 |
| sandboxd | 运行时创建、隔离、网络和 Checkpoint 原语 | 作为每个 Worker 上的外部服务，由 adxlet 的运行时驱动调用 |
| Runtime 内的 Execd | 命令、文件、终端、端口、活动统计和恢复协作 | Ingress 与 Relay 完成归属和 generation 校验后转发数据请求 |
| Redis 与对象存储 | 权威集群元数据和可选共享 Checkpoint 制品 | Redis 保存控制状态与服务发现；对象存储支持跨节点访问 Checkpoint |

## 🔄 工作流程

![Agent DX 架构](assets/architecture/agent-dx.svg)

| 步骤 | 发生的事情 | 所在模块 |
|---|---|---|
| 1 · 接入 | 调用方认证后，通过统一公开契约创建或操作 Environment。 | `gateway/apiserver/`、`platform/sdk/environment/python/` |
| 2 · 放置 | API Server 使用本地优先准入或提交 Coordinator。Coordinator 在 Shard 间轮转，Shard 负责排队、过滤、评分和节点预留。 | `platform/coordinator/`、`platform/crates/scheduling/` |
| 3 · 运行 | adxlet 完成本机最终准入、串行管理 Environment 生命周期，并调用 sandboxd 创建带 Execd 的 Runtime。 | `platform/adxlet/`、`third_party/sandboxd/`、`platform/runtime/execd/` |
| 4 · 操作与恢复 | Ingress 把数据请求路由到归属 Relay。版本化归属隔离旧 Runtime；暂停、恢复、快照、重启策略和对账在故障后收敛状态。 | `gateway/`、`platform/adxlet/`、Redis、Checkpoint 存储 |

API Server 默认内嵌 Ingress，adxlet 默认内嵌 Relay；显式拆分进程时仍复用同一套契约。

## 📦 安装

ADX 默认发布包（`ADX_WITH_AGENT=0`）面向 Linux，提供 `adx-coordinator`、默认内嵌 Relay 的 `adxlet`、默认内嵌 Ingress 的 `adx-apiserver`、供显式分进程部署的 `adx-ingress` 与 `adx-relay`、`adxctl`、Execd、Python Environment SDK 和托管 Redis 二进制；显式设置 `ADX_WITH_AGENT=1` 时额外包含来自 [`recipes/adx-run/`](recipes/adx-run/README.md) 的 `adx-activator` 与 `adx-run-ingress`。调试转发程序不随包发布。sandboxd 由部署环境独立托管，版本固定在 [`third_party/sandboxd/source.json`](third_party/sandboxd/source.json)。

```sh
mkdir adx-release
tar -xzf adx-release.tar.gz -C adx-release
sudo ./adx-release/install.sh
```

安装器校验清单、文件摘要和主机架构，将版本写入 `/opt/adx/releases/<commit>` 并原子切换 `/opt/adx/current`。升级会保留 `/opt/adx/config`、`/opt/adx/data` 和 `/opt/adx/run`，同时通过 `/usr/local/bin` 提供 `adxctl` 命令。

可选的 [Ascend OCI 适配器](plugins/ascend-oci-adapter/README.md) 位于 `plugins/`，独立构建供 sandboxd 对接 NPU。它保留原有 CLI 和协议，需要配套的 sandboxd XPU provider 与宿主驱动。

## 🔧 快速开始

在 Kubernetes 上部署时，查看 [Helm 单租户 HTTP 快速部署](docs/deployment/helm-quickstart.md)。部署 Core 后，可按 [Agent 快速启动](recipes/adx-run/deploy/quickstart.md) 发布模板并启动第一个 HTTP 服务。

默认 `standalone` profile 在一台主机启动托管 Redis、Coordinator、内嵌 Relay 的 adxlet，以及内嵌 Ingress 的 API Server。开始前先准备 sandboxd、网络、证书和初始管理员密钥。

```sh
sudo adxctl config init --profile standalone
sudoedit /opt/adx/config/deployment.yaml
sudo adxctl validate
sudo adxctl run
```

在管理员工作站安装平台无关的 wheel，然后通过公开 HTTPS API 创建首个租户 Key：

```sh
pipx install ./adxadmin-0.1.0rc2-py3-none-any.whl
export ADX_ENDPOINT=https://adx.example.com:8443
export ADX_CA_FILE=$HOME/.config/adx/public-ca.pem
export ADX_ADMIN_TOKEN_FILE=$HOME/.config/adx/admin.key
adxadmin key create --tenant example
```

查询、分页、吊销、JSON 输出和错误语义见 [`adxadmin` 指南](docs/deployment/adxadmin.md)。

在另一终端安装发布包中的 SDK，并连接公开 Gateway：

```sh
python3 -m venv /opt/adx-client
/opt/adx-client/bin/python -m pip install /opt/adx/current/sdk/adx_environment-*.whl

export ADX_SERVER_ADDRESS=adx.example.com:8443
export ADX_GATEWAY_ADDRESS=adx.example.com:8443
export ADX_TOKEN="$(cat /secure/path/tenant-api-key)"
export ADX_TLS=1
export ADX_GATEWAY_TLS=1
export ADX_ENVIRONMENT_IMAGE=python:3.12-slim
```

创建 Environment，通过 Execd 执行命令，然后显式删除：

```python
import os
from adx_environment import Environment

environment = Environment(
    image=os.environ["ADX_ENVIRONMENT_IMAGE"],
    cpu=1000,
    memory=2048,
    name="readme-demo",
)
try:
    result = environment.commands.run("printf 'hello from ADX\\n'")
    print(result.stdout)
finally:
    environment.kill()
```

使用本地根文件系统时，可以省略 `runtime_profile.bootstrap`，由 `adxctl` 从发布包推导启动方式。Kata 和 Firecracker 使用只读 EROFS 启动盘，标准 bind 部署也可以按请求选择这两种后端。显式配置优先。升级时，`adxctl` 会识别复用默认根镜像的旧启动配置，在内存中切换到独立挂载。镜像必须由当前 sandboxd 和 [ADX Runtime Environment](docs/deployment/runtime-environment.md) 支持。暂停恢复、可复用快照、放置约束、挂载、网络、数据面安全和重试语义见 [Environment SDK 指南](platform/sdk/environment/python/README.md)。

使用 runsc 和 bind 挂载时，分布式文件系统或固定 endpoint 的 S3 快照存储默认启用 Execd 历史归档与下载。在 adxlet 中设置 `execd_cache_bytes: 0` 可关闭。

## 🏗️ 部署组合

| 拓扑 | `adxctl` profile | 本机进程 |
|---|---|---|
| 单机托管 Redis | `standalone` | Redis、Coordinator、adxlet + Relay、API Server + Ingress |
| 单机外置 Redis | `standalone-external-redis` | Coordinator、adxlet + Relay、API Server + Ingress |
| 控制节点 | `coordinator` | Coordinator；Redis 可独立部署，也可加入完整 YAML |
| Worker 节点 | `node` | 默认 adxlet + Relay |
| 接入节点 | `ingress-api` | 默认 API Server + Ingress |

每台主机使用独立的 `/opt/adx/config/deployment.yaml`。集群成员共享 Redis URL、namespace 和 mTLS 信任；每个 Worker 使用唯一 `node_id` 和可访问的控制、代理地址。启动顺序为 Redis → Coordinator → Worker → API Server。仅在确实需要分进程时设置 `proxy_mode: standalone` 或 `ingress_mode: standalone`。

YAML 字符串支持 `${VAR}` 与 `${VAR:-default}`。使用 `adxctl config dump` 查看合并后的 profile 和主机覆盖。完整字段与证书说明见 [`adxctl` 参考](docs/deployment/adxctl.md)、[单机部署指南](docs/deployment/standalone.md)和[配置示例](build/config/examples/README.md)。

## 📐 核心抽象

ADX 将稳定逻辑身份与可替换物理执行分开：

| 抽象 | 含义与边界 |
|---|---|
| Agent `AgentBinding` | 保存业务绑定及其到稳定逻辑 Environment 的映射，由无状态 Activator 管理 |
| `Environment` | 面向应用的公开 API 与 SDK 句柄 |
| Platform `Environment` | 稳定内部身份，包含租户、规格、生命周期和期望／实际状态 |
| `RuntimeProfile` | 部署侧 rootfs、bootstrap 与启动环境变量配置；不是运行中的 Environment |
| `Runtime` | Environment 在一个节点上的一次 sandboxd 执行；重启或恢复可替换 Runtime |
| `Assignment` | 带 `generation` 的权威节点和设备归属，用于隔离迟到的旧执行 |
| `Route` / `Binding` | 发布到 Ingress 的版本化归属，以及 Relay 转发前的本机复核 |
| `Restore Point` / `Snapshot` | 恢复点保留 Environment ID；可复用 Snapshot 创建新的 Environment |
| `Request ID` / `Operation ID` | 用于重试、去重、结果查询和对账的一次逻辑写身份 |

固定控制链路为 Agent／应用 → Environment SDK／HTTP API → API Server → Coordinator／Shard 调度器或本地优先 adxlet → sandboxd。运行时数据请求走 Ingress → Relay → Execd，不进入生命周期队列。公开生命周期与错误响应使用 `environmentId`；目录查询保留 `/api/instances` 及其 `instance_id` 查询参数。内部 Rust 类型、RPC、持久化字段、指标和运行身份统一使用 Environment 命名。

Execd 支持主动向 adxlet 建立独立双向控制流，上报 Ready 和 checkpoint 状态，接收准备与完成命令。通过[节点运行时控制配置](docs/deployment/runtime-control-stream.md)启用，需要同时更新节点程序和运行镜像内的 Execd；未配置时运行时协作使用 HTTP。[接口契约](platform/api/proto/runtime-control.md)与[组件验证](docs/testing/runtime-control-stream.md)说明执行身份隔离、重连及权威结果提交后的应答规则。

local-only checkpoint 成功表示所属节点的制品可读且恢复点元数据已提交；adxlet 不强制刷盘，不保证突然断电或宿主机崩溃后的制品完整性。对象存储仍要求上传完成后才返回成功。详见[Checkpoint 存储契约](docs/testing/snapshot-storage.md)。

[组件命名与抽象](docs/architecture/naming.md)。

## ✨ 能力

- Environment 创建、查询、删除、暂停、恢复、可复用快照和基于快照的克隆。
- 中心调度与本地优先创建，支持 CPU、内存、磁盘、GPU/NPU 设备、标签、亲和约束和偏好评分。
- API Key 管理员／租户身份和可配置内部 mTLS。
- 版本化路由发布与同步本机绑定检查。
- 节点对账、重启策略、空闲删除、Checkpoint 恢复、本地／S3 兼容存储和引用感知制品清理。
- Prometheus Metrics、OpenTelemetry Trace、结构化日志、滚动、gzip 压缩和外部 Collector 对接。
- 托管或外置 Redis 的进程部署，以及 Kubernetes 端到端部署配置。

## 🛠️ 开发与测试

根 Cargo workspace 包含平台和 Agent 组件；Python 包独立构建。构建产物放在 `out/` 或显式配置的外部缓存。

```sh
make help
make rust-check
make rust-test
make agent-test
PYTHONPATH=platform/sdk/environment/python \
  python -m pytest -q -c platform/sdk/environment/pytest.ini \
  platform/sdk/environment/python/tests
make package PYTHON=/path/to/venv/bin/python
```

Agent FS（AFS）由 OwnerFs 与 DistributedFs（DFS）组成，是 ADX 的可选文件系统子系统。默认构建、测试和发布包不包含它的运行二进制，也不引入它的系统依赖。共享 source gate 只在显式设置 `ADX_WITH_AFS=1` 时纳入 AFS 检查，并且不会把 AFS artifact 注入默认发布包。本地运行文件系统 gate 或构建显式带文件系统的包时设置 `ADX_WITH_AFS=1`：

```sh
ADX_WITH_AFS=1 make afs-check
ADX_WITH_AFS=1 make platform-release
python3 build/ci/run.py afs
```

`afs-check` 使用默认 OwnerFs 和 DFS feature。可选 all-features/RDMA lint 必须显式执行（`ADX_AFS_ALL_FEATURES=1 make afs-lint`），并先检查 `libibverbs` 开发文件。

OwnerFs 支持通过 `[ownerfs_workspace_init]` 在 Home 节点为新 workspace 初始化九问用户配置和工作区资源，默认关闭。配置和升级顺序见 [AFS 部署说明](docs/deployment/afs.md)。

子系统职责、当前范围和真实限制见 [架构边界](docs/architecture/afs.md)、[部署说明](docs/deployment/afs.md)、[测试验收](docs/testing/afs.md)和 [支持边界与已知限制](docs/architecture/afs-support-boundary.md)。来源与带日期的历史证据保留在 `docs/migration/`；它们不定义当前运行合同。发布包配置示例位于 [AFS 示例目录](build/config/examples/afs/)。

组件与集成测试使用 `python3 build/ci/run.py <suite>`。端到端门禁使用已安装发布包、公开 Environment SDK、Redis、Gateway、控制面、sandboxd 和 Execd。环境要求与门禁定义见[控制面 CI](docs/testing/control-plane-ci.md)和 [Kubernetes E2E 指南](build/e2e/kubernetes/README.md)。

Buildkite 使用相互独立的 `agent-dx`、`agent-dx-python-sdk`、`agent-dx-admin` 和
`agent-dx-full-test` 四条流水线。SDK 和 admin 流水线始终构建并检查 wheel/sdist；
各自的 PyPI 上传需要独立显式开关与仓库 release tag。Full 流水线只消费显式指定的
基础包与 SDK build UUID，不重新构建任一候选；契约见 [Buildkite 流水线说明](.buildkite/README.md)。

SDK 发布名为 `adx-environment`，Python 导入名为 `adx_environment`，CLI 为 `adx-environment`。ADX 环境变量使用 `ADX_` 前缀，内部品牌 HTTP 头使用 `X-ADX-`。

## 📚 深入了解

- [架构与仓库目录](docs/architecture/repository-layout.md)
- [Agent recipe](recipes/adx-run/README.md)
- [Environment API](gateway/apiserver/docs/environment-lifecycle-api.md)与 [OpenAPI](platform/api/openapi/environment.yaml)
- [数据面 OpenAPI](platform/api/openapi/data-plane.yaml)
- [运行时 HTTP 操作与错误](platform/api/http/runtime-data.md)
- [Environment Python SDK](platform/sdk/environment/python/README.md)
- [部署配置](docs/deployment/adxctl.md)与[配置示例](build/config/examples/README.md)
- [远程集群管理](docs/deployment/adxadmin.md)与 [API Key 管理](docs/testing/api-key-management.md)
- [调度](docs/testing/scheduling-performance.md)、[节点生命周期](docs/testing/node-lifecycle.md)与[路由发布](docs/testing/route-publication.md)
- [Checkpoint 与快照存储](docs/testing/snapshot-storage.md)
- [Metrics](docs/testing/environment-resource-metrics.md)、[按租户和业务 Label 汇总沙箱](docs/testing/observability-capacity.md)、[日志](docs/testing/log-collection.md)与[分布式 Trace](docs/testing/distributed-traces.md)
- [Rust 编程规范](docs/development/rust-coding-guidelines.md)
- [发布流水线与软件包布局](docs/development/release-pipelines-and-packaging.md)
- [品牌与架构资源](assets/README.md)

## 许可证

Agent DX 使用 [Apache License 2.0](LICENSE)。

实验性的 [E2B 兼容入口](docs/deployment/e2b-compatibility.md) 可显式启用管理协议适配、固定 envd、凭据路由和绝对运行期限；部署、支持范围与验证入口见该能力文档。
