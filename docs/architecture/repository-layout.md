# Agent DX 当前目录与组件边界

核对日期：2026-10-29。此页描述当前源码布局；首次导入记录保留在 [迁移报告](../migration/2026-09-14-import.md)。[HTML 阅读版](repository-layout.html) 从本文件生成，架构图为仓库内 SVG。

![当前组件与调用方向](../../assets/architecture/current-architecture.svg)

## 分层与当前接入状态

| 层 | 职责 | 当前状态 |
|---|---|---|
| `recipes/adx-run/` | Template、AgentBinding、独立 Activator、`adx-run-ingress` | 官方可选 Agent 配方，位于 `recipes/adx-run/`；`adx-run-ingress` 在进程内通过 `IngressExtension` 组合 `data-plane-gateway` 与 Agent v2 / SSH 入口；`adx-activator` 经公开 Environment HTTP API 调用平台；核心平台与 `gateway/` 不反向依赖它 |
| 公开能力 `platform/sdk/environment` | Environment 生命周期、命令/文件、快照、放置约束 | Python SDK 已实现；客户端保留字段与新服务端支持范围不同 |
| 执行平台 `platform/` | 通用 Environment、调度、持久化、节点生命周期、Execd | Coordinator、adxlet、本地优先创建及 EROFS/OCI 运行环境已接入；沿用已有实现；本次验证见 [命名调整记录](../testing/environment-naming.md) |
| 共享接入 `gateway/` | Environment API Server、Ingress、Relay、反向代理与转发 | API Server 默认内嵌核心 `adx-ingress`（不依赖 Agent 层）；adxlet 默认内嵌 Relay；扩展钩子 `IngressExtension` 供 `recipes/adx-run/gateway` 等组合复用 |

核心平台与 `gateway/` 通过 `IngressExtension` 实现依赖反转：外层根工作区（`Cargo.toml`、`Makefile`、`.buildkite/`、`build/`、`deploy/`、`platform/`、`gateway/`）仅构建、测试并发布 `platform/` 与核心 `gateway/`，对 `recipes/` 保持零依赖；`recipes/adx-run/` 拥有完全独立的 Cargo 工作区（`recipes/adx-run/Cargo.toml`）、`Makefile`、打包脚本（`recipes/adx-run/build/`）、CI 流水线、Helm Chart（`recipes/adx-run/deploy/helm/`）与 E2E 夹具（`recipes/adx-run/e2e/`），产出的 `adx-activator` 与 `adx-run-ingress` 作为可选配方部署在独立发布的 Core 集群旁，保持单跳转连接 Worker `adx-relay`。Activator 持久化 Template/AliasConfig/AgentBinding 并以独立无状态服务运行，通过 Rendezvous Hash（静态 URL 列表或 Redis 发现）路由亲和请求；Gateway 与 Activator 均缓存不可变模板，Activator 维护有界 LRU AgentBinding 激活缓存与绕过缓存刷新语义。用户 Harness 的 HTTP/WS/SSH 经共享数据面转发，业务协议由用户定义。

API Server 仍保留原有九条 `/api/agent` 兼容转发路由，由 `agent_address` 指向外部 Agent 服务；这是平台侧既有入口，不属于当前 Ingress Agent API／Activator 链路，本轮保持不变。

平台内部以 **Environment + Runtime** 建模。Environment 是跨节点、暂停恢复和故障接管期间保持不变的逻辑身份，持有期望规格、生命周期、归属和 checkpoint 引用；Runtime 是运行时后端在某个节点创建的一次物理执行，具有独立 `runtime_id`，重启、恢复或接管时可以替换。二者通过 `RuntimeIdentity { environment_id, runtime_id, ownership_generation }` 绑定，adxlet 只允许当前 generation 的 Runtime 对外提供服务。

Coordinator 在启动或权威写入恢复时从 Redis 载入记录。进程内权威恢复串行执行，失败后退避重试。单个挂卷 Environment 的分配和生命周期提交点查涉及的控制记录、引用和卷，占用校验与状态仍通过同一 Redis CAS 提交。正常节点对账使用提交后同步更新的缓存，只比较归属、版本及制品引用。Autoscaling 归属查询使用提交目录快照，在权威恢复期间返回不可用。节点启动／会话恢复执行完整运行时对账；进程 crash 或 preserve 重启后，旧会话未过期且未退役、相同节点 ID 与 RPC/Relay 地址经身份校验通过时，才可接管现存 Runtime。adxctl 默认 preserve 向 adxlet 发送 SIGUSR1，关闭准入并保留节点会话，Relay 排水期间继续心跳；显式 drain 清理成功后发送 SIGTERM，执行 planned unregister 并使旧 owner 会话失效；直接向 adxlet 发送 SIGTERM/SIGINT 同样表示 planned departure；节点或后端计划升级先 Pause 并确认持久化恢复点，或迁移／删除实例完成排空，再退出升级和恢复。正常生命周期由 Execd 主动控制流、Relay 活动增量、后端退出通知及 owner 内存中的每实例单调时钟推进；独立资源采样默认每 15 秒采集 CPU、内存，不推进生命周期。异常断流先等待重连，再按需确认后端状态；创建结果不明确时保留带退避的定向清理重试。部署要求配置 `runtime_control`，并随节点部署配套的 Execd。

adxlet 接管先完成权威目录、资源计账和 Relay 路由目录同步，再由各 Environment 控制器恢复运行及开放路由。单个环境恢复失败由后续周期定向重试，不重复整节点启动对账。计时器交接快照在第一阶段完成后消费一次；尚未消费便再次 Preserve 退出时保留原快照和计时起点，避免覆盖动态超时。

Environment 自动暂停复用 idle timeout，策略为 delete/pause；匿名恢复点可按配置发布到共享对象存储。Ingress 认证首请求后与 API Server 手动 resume 共用 Coordinator `EnsureRunning`。Coordinator 持久化恢复意图并优先原节点准入。原归属已失效时，仍健康且兼容共享 Checkpoint 的原节点优先获得新 generation。明确拒绝或节点不可用时可调度其他兼容节点。adxlet 按节点并发上限执行 Pause，并在恢复后提交 Running。节点失效保留 Paused，等待需求或到期/删除。Ingress 获得该执行的已发布路由后才转发业务字节。详见 [节点生命周期](../testing/node-lifecycle.md)。

公开 Environment 生命周期 HTTP 契约使用 `/api/environment/v1/environments` 与 `environmentId`，Python SDK 使用 `adx_environment.Environment` 与 `environment_id`；`/api/instances` 保留为目录查询入口。内部 Rust 类型、gRPC、持久化字段与 Metrics 使用 Environment/Runtime，执行设置位于 `EnvironmentSpec.execution`。详见 [命名与抽象](naming.md)。

AFS（Agent FS）是可选文件系统组件，源码、整体文档、构建、CI 和发布入口统一使用 `afs`。OwnerFs 与 DFS 是其内部平级模式；模式模块及 `ownerfs_*`／`dfs_*` 配置沿用各自名称。参见 [AFS 架构与关键时序图](afs.md)，其中包含 OwnerFs／DFS 总览、workspace bind 与远端路径、DFS 外部 S3 发布和读取流程。

OwnerFs 的读窗口、预读与目录批量由读会话管理。Node 公共数据面负责批量拉取与槽校验，`afs/crates/transport` 负责 native runtime 与槽池。`AFS_WITH_HIXL=1` 构建支持 HIXL 的进程和独立原生模块。进程根据 `data_mode` 按需加载模块，默认走 gRPC。A2 RoCE 与故障恢复尚待验收。详见 [AFS 部署](../deployment/afs.md) 与 [测试门禁](../testing/afs.md)。

## 控制面能力校验

先升级全部 Coordinator、adxlet 和 API Server，再让调用方依赖新能力。旧接收端可能忽略请求头或 Metadata，预查也不能保证下一次请求命中同一个进程。回滚到基线之前应先停用依赖新能力的操作并处理完在途请求、重试和待恢复实例。无必需能力时省略声明。Ingress、Relay、Execd 数据转发与 Tunnel 帧保持原协议。

SDK 通过 `GET /api/environment/v1/capabilities` 预查 API Server。API Server 复用 `Coordinator.GetCapabilities` 检查带 inline access 的创建请求。HTTP 头与 gRPC Metadata 统一使用 `x-adx-required-capabilities`。每一跳只校验本服务的能力，接收方在进入业务处理前拒绝非法声明或缺失的能力。授权、归属、会话、版本及目标运行时校验继续生效。见 [HTTP 契约](../../gateway/apiserver/docs/environment-lifecycle-api.md#required-control-plane-capabilities)。

Cap 表示该组件版本理解并支持的协议语义。组件启动后能力集合保持不变。adxlet 在每次 `RegisterNode` 心跳中携带本进程的完整静态集合。Coordinator 只从有效会话的报告生成 `WatchNodes` 目录，不把能力集合写入 Redis。

以 `inline-access-v1` 为例，Relay 重启或 sandboxd 暂时不可用时，adxlet 保留协议声明，用 `ADX_INLINE_ACCESS` 标签动态报告已就绪的运行时范围。Coordinator 和 LocalFirst 只将同时声明该能力且标签匹配目标运行时的节点用于受管创建，缺少能力列表的旧节点需要先升级。既有环境沿用 Owner 查询。目标节点仍需检查运行时支持并在环境就绪前完成出口策略安装。

接入新语义时，定义稳定的版本化名字，让发现结果和入口校验共用同一张静态能力表。将运行时状态和依赖健康度留给调度及执行检查。发送方用 `adx_protocol::capabilities::require` 在新请求上声明本跳所需集合。根据业务字段逐跳生成，禁止透传上游声明。例如 API Server 依据 access 配置向 Coordinator 或本地 adxlet 声明要求，重试、转发、调度后下发和恢复从请求或已保存的规格重建。若执行语义需要跨进程恢复，必须能从业务记录还原。能力本身不替代业务参数，也不授权降级执行。

## 可选 E2B 兼容链路

E2B 管理协议适配属于 `gateway/apiserver/src/e2b`，直接调用平台镜像准备和快照能力，不经过 Agent Template/Activator。首版支持公开 OCI 镜像的 `fromImage` 构建：平台创建 seed、生成 Golden Snapshot 并清理 seed；适配层将 E2B templateID/标签解析为 snapshotID，创建复用 EnvironmentService 的快照创建路径。准备状态与恢复归 Coordinator，Golden 通过原生 Snapshot 查询和创建入口复用；部署 RuntimeProfile 提供受信任的 bootstrap/envd 配置，Pause/Snapshot 不回查当前模板别名；可选运行期限由平台 `EnvironmentSpec.run_policy` 配置默认时长和到期动作，当前 owner adxlet 使用单调内存 timer，仅在 crash 后满足原生同节点未过期会话接管条件时按默认时长重建，不持久化动态 deadline；内部不依赖 E2B 身份，复用原生 Pause/Delete 和操作重放，当前仅 E2B 公共入口启用；E2B metadata 直接映射到 `EnvironmentSpec.scheduling.labels`，复用原生校验、调度选择、快照继承和 LabelSelector 查询；创建时覆盖同名标签，不保留独立 metadata 存储。Ingress 读取平台发布的凭据摘要、envd Ready 与当前执行身份，经 Relay 将 commands/files/PTY 请求发往 guest envd 49983。Execd 管理固定 envd 的初始化和健康，adxlet 的 Ready 同时要求 Execd 与 envd 成功；原生 ADX 沙箱不启动 envd。E2B 入口由 Ingress 校验 SDK token 和文件签名，guest envd 不配置 token，跨沙箱隔离依赖后端入站 ACL；克隆时换发独立的网关凭据。profile 只配置受信任 rootfs/bootstrap，不成为第二个生命周期状态机。接口、配置、请求图与验证入口见 [E2B 能力文档](../deployment/e2b-compatibility.md)。

## 实际目录

```text
agent-dx/
├── Cargo.toml / Cargo.lock / rust-toolchain.toml
├── Makefile / build.sh / VERSION / pytest.ini
├── assets/                       # Logo、设计语言与架构图的统一来源
│   ├── logo/                     # 黑白标志、独立图标和反相版本
│   └── architecture/             # 系统架构与当前组件调用图
├── recipes/
│   └── adx-run/                   # 官方可选 Agent 配方（完全独立 Cargo workspace / Makefile / CI / E2E）
│       ├── Cargo.toml             # 独立工作区配置，仅通过公开契约或 gateway 库组合
│       ├── Makefile               # 独立构建、检查与 E2E 入口（make -C recipes/adx-run ...）
│       ├── api/                   # Activator 客户端与受管选择
│       ├── activator/             # 无状态产品管理与按需激活（调用公开 Environment API）
│       ├── gateway/               # adx-run-ingress：组合 data-plane-gateway 与 Agent v2 / SSH
│       ├── cli/                   # Rust adx CLI
│       ├── build/                 # 独立 CI 与发布打包脚本
│       ├── e2e/                   # 独立 Activator E2E 用例与驱动测试
│       ├── deploy/                # 单跳部署示例与 adx-run Helm Chart（deploy/helm/）
│       └── crates/                # core 协议模型、store 产品状态；测试随各 crate 放置
├── afs/                           # 可选 Agent FS，ADX_WITH_AFS=1 显式启用
│   ├── src/node/vfs/ownerfs/       # OwnerFs workspace / Home 路径
│   ├── src/node/vfs/dfs/           # 与 OwnerFs 平级的 DistributedFs 路径
│   ├── client/                    # DFS 专用客户端 crate
│   └── common/                    # AFS 域内公共 crate
├── crates/                        # 跨 Gateway / Platform / Runtime 的横切库
│   ├── error/                     # 稳定错误码、重试与操作结果语义
│   ├── observability/             # 日志、Metrics、Trace 与进程日志捕获
│   ├── process/                   # 进程配置、退出信号和宿主资源准备
│   └── transport/                 # TLS、请求上下文和 deadline 传播
├── platform/
│   ├── coordinator/              # Rust Coordinator；Global + 内嵌 Shard
│   ├── adxlet/                   # Rust 本机生命周期和后端/存储适配
│   ├── crates/
│   │   ├── core/                  # Environment、资源、恢复点、调度纯类型
│   │   ├── credential-provider/   # 访问控制凭据提供方（mock）与租约缓存
│   │   ├── protocol/              # gRPC 生成、转换与组件身份
│   │   ├── discovery/             # Redis 服务地址发现
│   │   └── scheduling/            # Filter / Score、快照与查询索引
│   ├── api/
│   │   ├── proto/environment.proto   # Coordinator / Node 管理服务
│   │   ├── proto/environment_types.proto # Environment / 资源 / 调度类型
│   │   ├── proto/snapshot.proto   # 快照目录与引用
│   │   ├── proto/credentials.proto # 认证和密钥管理
│   │   ├── proto/routes.proto     # 路由发布
│   │   ├── proto/node.proto       # Relay 绑定与活动
│   │   ├── proto/runtime_control.proto # Execd 主动控制连接
│   │   └── http/runtime-control.md
│   ├── runtime/execd/            # HTTP 数据操作与双向控制流
│   ├── deployment/                # adxctl / supervisor；配置启动与 adxlet 进程升级
│   │   ├── src/artifacts.rs        # 二进制获取、校验、回滚副本与手动清理
│   │   ├── src/artifact_boot.rs    # 启动时按配置选取二进制
│   │   ├── src/upgrade_adxlet.rs   # adxlet 进程替换、状态查询与回滚
│   │   └── tests/                 # 部署配置、监督与进程升级验证
│   └── sdk/environment/python/        # adx-environment / adx_environment
├── gateway/
│   ├── apiserver/                # Rust HTTP、认证缓存和 Environment RPC
│   │   ├── src/                   # contract、http、clients、operations
│   │   ├── tests/                 # HTTP 契约与校验
│   │   └── docs/                  # Environment HTTP 支持范围
│   ├── egress/                    # 节点本地 Egress 数据面 adx-egress：选择性引流接入、静态规则裁决、HTTP 转发与控制契约服务端
│   └── src/
│       ├── common/                # Gateway 内部监听、路由与数据面协议
│       ├── ingress/               # 环境路由订阅、认证、连接池、IngressExtension、反向代理与文件接入
│       ├── node/                  # RelayService、绑定、活动、转发
│       └── bin/                   # Ingress、Relay、forwarder
├── plugins/                      # 可选扩展；各插件说明实际调用方与构建方式
│   └── ascend-oci-adapter/        # sandboxd 调用的 Ascend 设备发现与 OCI 配置插件
├── tools/
│   └── admin/                     # adxadmin Python wheel；经公开 HTTPS 管理租户 API Key
├── third_party/sandboxd/          # 锁定后端协议、来源与许可证
├── third_party/mind-cluster/      # Ascend 适配器的固定版本上游子模块
├── build/
│   ├── ci/ / images/              # 本地检查、镜像配方
│   ├── config/examples/           # 统一部署 YAML 和按角色示例
│   ├── release/                   # 二进制、Execd、SDK、Redis 汇总与验证
│   ├── e2e/                       # 本地 Docker 公共 SDK 验收
│   │   ├── kubernetes/            # 基础 K8s 部署、证据与清理
│   │   ├── firecracker/           # 本地 FC；可选 K8s FC 驱动
│   │   └── example/               # 安装示例验收
│   ├── observability/             # 外部 Collector / Prometheus 示例
│   ├── docs/                      # 架构页生成与文档检查
│   └── dev/                       # 自动刷新本地进度页
├── deploy/
│   └── helm/                      # Core agent-dx Helm Chart（支持 standalone / embedded / disabled Ingress）
├── .buildkite/                    # 独立 build / images / K8s E2E 步骤
└── docs/                          # 架构、部署、契约、验收和迁移记录
```

此树只展示主要已存在路径。语言构建输出与测试证据放在 `out/` 或显式外部缓存，`build/` 保存源码脚本。运行时数据库、日志与 checkpoint 使用部署配置的数据目录。

Pod 由 Kubernetes 按既有部署配置启动，发布脚本负责排空、替换与就绪确认。Core Helm Chart 通过 `node.artifacts` 把二进制 HTTP(S) 地址和 SHA-256 写入既有 ConfigMap，供启动时下载以及 adxlet 进程升级创建计划时读取；发布计划保存选定目标，继续执行时复用。受控升级选择 `node.update_strategy: OnDelete`，进程升级还需 `node.mode: standalone`。具有非空 `ADX_POD_UID` 的 adxlet 升级与成功回滚将已确认版本写入现有升级日志，同 Pod 内 supervisor 重启从已校验缓存恢复该版本；新 Pod 仍按部署配置启动，旧任务身份不被继承。`platform/deployment` 提供获取、校验、回滚副本和手动清理，见 [Deployment upgrades](../../platform/deployment/README.md)。

## 控制面内部模块

| 组件 | 现有主要模块 | 职责 |
|---|---|---|
| Coordinator | `lib.rs`、`shard.rs`、`queue.rs`、`journal.rs` | Global 轮转、Shard 内存队列、预留、增量调度视图；租户间轮转，租户内优先级/FIFO |
| Coordinator | `storage.rs`、`storage/`、`rpc.rs`、`rpc/` | Redis 条件提交、原子归属、目录、节点失效、快照克隆、共享恢复协调；不执行节点普通生命周期 |
| Coordinator | `auth.rs`、`routes.rs`、`metrics.rs` | API Key 摘要、路由发布、集群指标 |
| adxlet | `controller.rs`、`controller/{lifecycle,monitor,snapshots}.rs` | 每 Environment 串行任务、暂停/恢复/删除、空闲回收、owner 运行 timer 与重启 |
| adxlet | `runtime_router.rs`、`sandboxd.rs`、`jiuwenbox/` | 按 runtime class 创建、按执行归属分发；Jiuwenbox 从权威目录重建内存关联，复用独立 EROFS 和原生 ACL；后端源码不变 |
| adxlet | `runtime_control.rs`、`readiness.rs` | Execd 双向控制流／HTTP 协作与就绪 |
| adxlet / checkpoint-storage | `platform/adxlet/src/checkpoint.rs`、`platform/crates/checkpoint-storage/` | CheckpointAccess 捕获/恢复与本地缓存；Coordinator ArtifactReclaimer 负责共享制品物理回收，registry/GC 回收已登记共享制品，Deleted outbox 仅保留本地/未登记待办 |
| adxlet | `node_reconciliation.rs`、`reconciliation.rs`、`journal.rs` | 全后端共用启动和周期性权威对账、孤儿/晚到资源清理、准入及心跳协调；既有可选 SQLite 结果降级日志 |
| adxlet | `resources.rs`、`routes.rs`、`activity.rs`、`proxy.rs` | 容量源/准入、绑定同步、活动采集、代理进程组合 |
| Rust API Server | `contract.rs`、`http.rs`、`clients.rs`、`operations.rs` | HTTP 兼容字段到 Environment RPC；认证、版本化 Environment 目录订阅、入口节点轮转、直达节点、快照目录 |

`core` 不依赖 Redis/SQLite/tonic/sandboxd 客户端；`protocol` 不承载调度、状态机、证书文件读取或 TLS 构建。稳定错误语义、可观测、服务进程支持和传输机制位于根级 `crates/`。adxlet 可依赖 Gateway 的 node 库，Gateway 不依赖 Coordinator/adxlet 业务实现。Shard 当前与 Coordinator 同进程。

普通创建经 Global 轮转进入 Shard Filter/Score。启用 `create_mode=local_first` 时，API Server 轮转可用入口节点，adxlet 用同一 Admission 暂留资源，Coordinator 分配 generation 并同步内存预留，成功时原子发布唯一有效结果；独立开关 `persist_local_claim` 默认关闭，开启后才为普通请求提前持久化 Claim；受管卷保留提前持久化的授权执行身份，exclusive 占用与分配原子提交；本地不满足时使用同一 Environment ID 回退 Shard。带 `snapshotId` 的创建始终由 Coordinator 调度：共享制品默认弱亲和来源节点，先跨分片比较可用候选，原节点不满足时使用其他兼容节点；排队期间也可跨分片回退。显式放置规则覆盖默认偏好，local-only 保留来源节点硬约束。Coordinator 向 API Server 首次全量、后续增量发布活跃 Environment 目录；删除通过增量撤销并从 Redis 主目录移除，已有 Environment 操作命中本地目录后直达 adxlet。受管卷调度还会把卷可访问节点集合纳入选点，未分配的带卷请求可转移到有容量的可访问分片；exclusive 卷在下发节点前由 Coordinator 原子持久化执行分配与占用。本地与中心创建共享卷准入，节点不直接访问 Redis。

## adxlet / Relay 进程组合

| 模式 | 配置与装配 | 共同契约 |
|---|---|---|
| embedded（默认） | adxlet 省略 `proxy_mode` 或配置 `proxy_mode=embedded`，托管同一 RelayService；Proxy 环境项放到 adxlet 服务 | 仍走同一 UDS 和完整绑定同步，不绕过版本/身份检查 |
| standalone | 两个 supervisor 服务；adxlet 显式配置 `proxy_mode=standalone` | adxlet 经受保护 UDS 控制 RelayService |

Proxy 首次启动关闭 Environment 准入，adxlet 完成权威对账与全量绑定同步后开放。数据请求直接进入 Relay，不经过 Environment 生命周期队列。共进程共享进程和 Tokio 执行器，故障域与分进程不同。详见 [模式配置与验证](../testing/relay-process-modes.md)。

## API Server / Ingress 进程组合

| 模式 | 配置与装配 | 共同契约 |
|---|---|---|
| embedded（默认） | 部署文件保留 `apiserver` 与 `ingress` 两个逻辑角色；API Server 省略 `ingress_mode` 或配置 `ingress_mode=embedded`，渲染为一个 `adx-apiserver` 进程 | API 与 Ingress 保持各自监听端口、TLS 身份、路由订阅和认证缓存；Ingress 控制请求仍转发到 API 回环监听 |
| standalone | API Server 显式配置 `ingress_mode=standalone`，Supervisor 启动 `adx-apiserver` 与独立 ingress（核心 `adx-ingress` 或扩展后的 `adx-run-ingress`） | 两种模式复用同一 `IngressService`，不复制路由或转发实现 |

默认共进程时，Ingress 监听绑定失败会阻止 API Server 就绪，运行期监听异常会使整个进程退出并由 Supervisor 重启。详见 [模式配置与验证](../testing/api-ingress-process-modes.md)。`adx-apiserver` 本身不内嵌 Activator，也不依赖 `recipes/adx-run/`。

## Agent 首次访问与模板参数

通用 HTTP/WS 接入的 `X-ADX-Parameters` 使用 URL 表单编码。Ingress 将原始字节交给共享解析/激活流程，只有 Binding 不存在时才解析、校验并原子保存参数；已有 Binding 忽略新输入，包括格式错误。并发首次访问复用成功落库的 Binding。Template.env 和 mounts.host_path 使用持久化参数渲染，挂载参数仍受路径约束；Binding 参数当前明文保存。业务网关在首次请求时通过该过程提供模板参数。`adx-run-ingress` 使用配置的固定租户，或者在启用 Key 鉴权时验证 `X-ADX-AUTH`。Ingress 剥离平台凭据及参数 Header，并通过共享数据面把业务 `Authorization` 和剩余 query 原样传给 Harness。

Binding 也可以由 Agent v2 的 `activate` 显式创建，参数放在 JSON 请求体中，生效规则与请求头方式相同。`status`、`pause`、`resume` 每次从 Redis 读取 Binding 并通过 Environment 能力接口查询或操作 Platform，Agent 不保存运行状态。`/agent/files` 和 `/agent/exec` 按 Binding 定位 Environment，只放行白名单内的 Execd 路径，由共享 Ingress 注入 Execd token；Ingress 为此移除调用方的 `Authorization`。接口说明见 [adx-run 接口与配置参考](../../recipes/adx-run/reference.md)。

模板发布定义不携带版本号；Agent 用同一持久化 CAS 事务推进 tenant/template 序列并保存数字版本快照。统一 template URN 中的纯数字 reference 选择版本，非数字 reference 选择 Alias；Binding ID 独立放在 HTTP/WS 的 `X-ADX-Binding-Id` Header 或 SSH 的 `binding_id` 路由选项。内部 Scope 继续保存显式类型。Orbit 入口配置 `template_ref` 字符串并复用此解析，用户和 workspace 身份不变；其模板通过受管 Volume 挂载原目录。已有字符串模板转成同名 Alias 由独立的人工运维流程完成，不在运行时自动迁移。

## 协议与持久化

公开 HTTP 路由和请求响应由 Rust HTTP handler 实现，SDK 调用公开契约；`platform/api/openapi/environment.yaml` 与 `data-plane.yaml` 记录当前公开接口，但尚未用于生成服务端代码。参考 [HTTP 文档](../../gateway/apiserver/docs/environment-lifecycle-api.md)。

内部 gRPC 按 Environment、快照、凭证、路由及节点本地控制拆分，详见 [协议目录](../../platform/api/proto/README.md)。Execd 用户操作使用 HTTP。配置 `adxlet.runtime_control` 后，Execd 主动建立到节点的双向 gRPC 控制流，上报 Ready／checkpoint 状态并接收准备与完成命令；未配置时使用 HTTP 控制。共享类型在 `core/src/runtime.rs`，见 [运行时控制契约](../../platform/api/proto/runtime-control.md) 与 [部署配置](../deployment/runtime-control-stream.md)。

镜像继承入口可配置 readiness 与 healthcheck。Execd 在实例内执行探测，readiness 首次成功后才报告 Running；adxlet 直接等待该状态再绑定路由。Healthcheck 达到失败阈值后，通过现有串行控制器清理并应用既有恢复策略。Initializing 仅保留在运行时内存；最终 failure 元数据随现有 Environment 状态提交。暂停/恢复重新探测，内部探测不增加用户活动。详见 [SDK](../../platform/sdk/environment/python/README.md#workload-probes) 与 [Probe 契约](../../gateway/apiserver/docs/environment-lifecycle-api.md#workload-probes-on-image-startup)。

正常结果经 Coordinator 写 Redis；SQLite 只在提交不可用时保存待补交结果。Journaled 不发布 Ingress 路由。节点重启而 Coordinator 不可用时等待对账，不从不完整日志重建目录。快照制品走独立的本地/S3 存储抽象。Redis 使用 `environment:<environment_id>`，SQLite journal 使用 `environment` 字段；Coordinator 启动时仅将已删除且不占资源的旧 `capsule:*` 记录原子迁移为 `environment:*`。其他旧控制状态和节点 SQLite journal 不能据此视为兼容，升级前需要单独评估和迁移。详见 [持久化契约](../testing/coordinator-storage.md)和[节点契约](../testing/node-lifecycle.md)。

## 构建、部署和验收

Rust 共用根 Cargo workspace，Python 工具独立打包；外部 sandboxd 按其锁定版本构建。`adxctl` 是平台运维 CLI，支持 validate/render/run/start/status/stop；`adxadmin` 是只访问公开 HTTPS API 的平台无关 Python 管理 CLI。统一平台包带控制面、Gateway、`adxctl`、静态 Execd、Environment SDK、EROFS 运行环境和锁定 Redis；`adxadmin` 以独立 wheel 发布。平台可选择外部 Redis，sandboxd 始终由部署环境托管。运行环境也可使用不可变 OCI image；本地 runsc 部署对默认根和自定义用户镜像都只读挂载独立的 `/__adx` 和 `/__adx_init`。

Linux 包只构建一份不含 Execd 的根文件系统。普通 runsc 节点对默认根和自定义根均[独立挂载](../deployment/runtime-environment.md)只读 init 和按 SHA-256 安装的 Execd。只有 PID 1 进入 sealed memfd。标准 bind 部署也提供按摘要安装的 EROFS 启动盘。普通创建 Kata 或 Firecracker 实例时，Coordinator 检查节点是否支持该运行时并上报了启动盘，adxlet 将本机配置的启动盘只读挂载到 `/__adx`。

本地 runsc bind 部署使用分布式文件系统或固定 endpoint 的 S3 快照后端时默认启用历史归档。节点在共享 checkpoint 时将实例实际挂载的 Execd 按 ELF 的 SHA-256 归档到同一存储范围。归档先于运行时 Prepare，升级迁移时还先于停止接收新连接。Coordinator 在 Pause 前依据源节点归档能力和实例所用版本预选目标，在提交归属时复核实际恢复点。只有确认归档的共享恢复点才允许选用提供历史下载能力的其他版本节点。目标 Adxlet 在实际恢复时按需下载原始 ELF，并与快照记录的 SHA-256 核对。恢复和再次拍快照都沿用原版本。

普通进程与 Pod 内都使用相同组件和 supervisor。Buildkite 先构建，再发布不可变镜像，最后独立执行 K8s 八组用例及清理。[Buildkite #30](../testing/2026-09-18-runtime-environment-k8s.md) 已验证 Rust API Server、本地优先创建及 OCI default/runtime-only/custom 三种环境路径；两个 Pod 同宿主。本地 FC 与基础 K8s 分开统计，实际未完成项和后置项见 [路线图](../testing/control-plane-roadmap.md)。

## 可观测

Coordinator/adxlet 的 Environment 数、资源预留与使用量，Ingress/Relay 的连接、流量与请求指标由各自 `/metrics` 导出。Trace 由组件 OpenTelemetry SDK 经 OTLP/HTTP 发往外部 Collector；结构化 stdout 由 supervisor 滚动压缩，Collector filelog 采集。Pod 可部署 Collector sidecar，进程环境独立托管。统一实时 Trace 队列丢弃指标已后置，不能与已有导出失败计数混同。

Jiuwenbox 接入路径和验收边界见 [Jiuwenbox P0](../testing/jiuwenbox-runtime.md)。正常创建经 Jiuwenbox，Conch 原生 UDS 仅用于失联后的发现和清理。此驱动不提供 checkpoint。Supervisor 和 Conch 通过 bind 或 virtiofs 只读挂载节点的 Execd 目录并直接启动。

## Checkpoint 存储边界

`platform/crates/checkpoint-storage/` 共享 local、S3+缓存和 AFS 文件适配。
adxlet 使用 `CheckpointAccess` 捕获和取得恢复目录；Coordinator 使用
`ArtifactReclaimer` 回收 S3/AFS。匿名恢复点属于 Environment，运行时文件使用独立保护；
可复用 Snapshot 通过引用被恢复使用，使用中删除直接返回 Sandbox 列表。
配置、流程和故障边界见[Checkpoint 存储](../testing/snapshot-storage.md)。

## E2B 兼容入口与公共平台能力

E2B 入口复用 Platform Environment、可靠 fromImage → Golden Snapshot 准备和原生 Snapshot 查询，不经过 Agent Template/Activator。公共准备目录只保留单个 current preparation 与 latest-success 指针，同名准备串行；不保存多 build 历史或 tag 目录。E2B 仅接受 default tag，旧 buildID 不再是当前准备或 latest-success 时返回 404；`GET /v2/templates` 明确不支持，Golden 使用原生 Snapshot 列表。

运行策略默认值保存在 EnvironmentSpec.run_policy，动态 timer 只属于当前 owner adxlet。Connect 只延长、setTimeout 替换（0 到期），由 owner 串行接受；crash 重启后成功接管现存 Runtime 时按默认时长重建 timer，而计划内 Preserve 热替换通过本地交接文件保留剩余期限与序列并扣减切换耗时。非维护期 preserve 须在心跳期限内通过同节点身份和地址复核，独立进程维护期（`/v1/node-process-maintenance/*`）在 Redis 持久化保护既有执行所有权并允许授权同地址热接替，同时保留既有已发布路由。Ingress 在 CONNECT 准入前按连接池上限有界重试失效的物理连接，传输建立共享连接超时；等待 Relay 响应遵循调用方期限，保留 Relay 到环境连接超时的 504 结果。Relay 不可用时返回 503，不等待同地址进程替换，也不误唤醒休眠环境。H2 连接排空或关闭后，HTTP 连接池淘汰旧隧道；已转发请求不因断流而自动重放。显式 drain 计划退役会使旧 owner 会话失效。节点计划升级默认等待自然空闲后再 Pause 并确认恢复点／结果持久化，亦可按任务配置 `disconnect_streams_after_seconds`（`node_rollout.py apply-pod --disconnect-streams-after`）在宽限到期后断开残留 Relay 流并照常完成 checkpoint 迁移与排空；升级后通过 Connect 恢复，恢复节点须保留匹配原 Spec 的 profile/bootstrap，必要时沿原生恢复调度重新分配。Pause 停 timer，Resume 新周期；暂停态更新仅影响下一周期一次，Snapshot 源流程保留原 deadline 并计入拍摄时间。Coordinator 转发读写到 owner，不保存动态 control、不扫描或 claim 运行到期；Gateway 只负责鉴权、执行身份和正常路由撤销，不承担运行 deadline 准入或逐流 expiry guard。`startedAt` 来自原生首次成功 Running，运行态 `endAt` 为估计，暂停态来自真实恢复点保留期限。

E2B 列表沿 EnvironmentDirectory 的现有分页，在分页前过滤租户、兼容范围、状态和 labels；时间字段批量查询公共 control 摘要，专用 DTO 直接返回列表字段。目录未同步时失败，游标绑定查询条件；metadata 继续复用原生 labels。

启用 E2B 即启用 Gateway envd 鉴权，不保留 gatewayEnvdAuth 配置开关；原生 envd 可继续选择 guest-token。envd ACL 构造与最终校验共享 core::envd 小函数，各原生入口仍校验保护，Ingress 私有端口检查与 backend ACL 保留各自职责。

已登记共享制品由 registry、引用和执行 holds 保护。Coordinator 每轮最多处理 16 个回收候选，使用提交目录及对账缓存复核引用，并在删除前检查 epoch。已登记制品不重复写入 cleanup outbox。本地及确实未登记制品的最小 pending 在 Deleted 退役时原子保留，完整 ACK 后移除；源节点永久丢失不代表清理成功。删除幂等沿用 600 秒 DeletedReceipt，并保存规范化 cleanup 摘要，不保留永久 cleanup/artifact fence。journal 重放在 fresh assignment 明确撤销后可丢弃旧记录，但不宣称原提交成功；正常 Snapshot 发布在同一 CAS 比较源记录，防止退役后的迟到发布。artifact scope 继续校验实际物理存储目标。
