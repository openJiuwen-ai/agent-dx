# Coordinator 发现、节点心跳与重启对账

本文介绍 Coordinator 服务发现、节点存活管理和本机控制器恢复。

## 模块与调用链

| 模块 | 职责 |
|---|---|
| `platform/crates/discovery` | Rust Redis 客户端，读取并校验 Coordinator 地址与 epoch |
| `coordinator/storage.rs` | 发布带 TTL 的 Coordinator 地址；持久化节点进程会话、心跳序号、路由可见性 |
| `coordinator/rpc.rs` | 心跳时效、注册／对账握手、完整节点目录、过期节点关闭调度、拒绝旧进程提交 |
| `adxlet/reconciliation.rs` | 校验权威目录与运行时清单，恢复资源账本／控制器，清理确认未归属的运行时 |
| `adxlet/controller.rs` | 串行恢复运行实例的本机绑定；清理缺失或未提交的启动并提交失败结果 |
| `gateway/apiserver/src/clients.rs` | API Server 查询 Coordinator 地址，缓存和刷新 RPC 连接 |
| 三个服务进程入口 | 配置加载、续期／心跳循环、连接替换、重启对账装配 |

```text
Coordinator 取得主租约 → Redis 建立新 epoch → 绑定租约并恢复状态
            → 首次发布配置的 Coordinator 地址 → 服务期间独立续期

Node 启动 → Redis 发现 Coordinator → 注册 session_id（对账中、关闭新分配）
          → InspectNode 获取本节点完整目录
          → RuntimeDriver.inventory 获取实际运行时
          → 恢复控制器／占用／本机绑定，提交清理结果
          → 后续心跳开放准入
```

配置示例在 `build/config/examples/`。Coordinator 的 `advertised_address` 支持带明确端口的 HTTP(S) 地址或 `auto`，省略时不发布。`discovery_ttl_seconds` 默认 15 秒。Node 与 API Server 的 `discovery` 指定 Redis URL 和 namespace；也保留显式 `coordinator_address` 配置，两者互斥。Node 按 `report_interval_seconds` 查询发现并上报；API Server 按 `discovery.poll_seconds` 刷新。mTLS 仍使用部署环境提供的 CA／证书和组件身份映射。

Redis 地址记录位于 `adx:{namespace}:coordinator:v1`，包含 schema、epoch、address。读取时同时读取 `control:v1` 的 header，精确比较 u64 epoch；旧 Coordinator 即使还留下未过期地址，也不再是有效发现结果。主 Coordinator 在就绪前首次发布地址，服务期间每隔发现 TTL 的三分之一续期一次。续期不等待节点探测或退役回收。Redis 在同一次写入中校验控制记录、租约持有者、绑定的 epoch 和租约有效期。进入排水后停止续期，已发布的地址按 TTL 过期或由新主替换。

发现或实例目录流暂时失败不清空 API Server 最近完成同步的 Environment 目录。已有节点操作仍可按缓存的 generation 直达 Node 并由节点复核；新 Coordinator 地址出现后 resolver 重连，首帧全量替换旧目录。revision 断档或非法 epoch 增量会清空目录并等待新的全量帧。认证缓存继续受其 TTL 和密钥到期时间限制。

## 心跳契约

节点每次启动生成 `session_id`，每次报告递增 `heartbeat_sequence`。相同序号且相同请求可重试，但不会延长存活期限；倒退序号或同序号不同内容被拒绝。正常进程重启可在心跳期限内接续：Coordinator 通过 mTLS 向原注册地址调用 `NodeService.GetSession`，确认该地址已由新会话服务，才接受新会话并要求对账；旧会话立即被拒收。地址改变或复核不通过时不能提前接续。

Coordinator 使用单调时钟判断心跳是否过期，`heartbeat_timeout_seconds` 默认 30 秒。节点维护按心跳超时的三分之一调度，向下取整到秒，最短 1 秒。发现记录的 TTL 不影响维护周期。已在本进程注册的节点心跳过期后，Coordinator 关闭其调度和路由，撤销旧执行的归属。没有恢复请求的 Paused Environment 保留休眠意图和恢复点。维护开关、容量不足与节点是否可路由分别存储，停止新调度不等同于下线已有实例。

Coordinator 重启后，未显式注销的旧会话有一个心跳超时周期的报到宽限期。逾期未报到时，Coordinator 探测旧地址，连续失败达到 `unconfirmed_probe_failures`（默认 3 次）或达到 `unconfirmed_retention_seconds`（默认 600 秒）的保留上限后才判失。探测期间重新注册的会话不会被迟到的探测结果撤销。Helm 的 `node.shutdown_mode` 默认为 `preserve`，该模式下 adxlet 保留会话并跳过显式注销，缩容后可能仍有旧地址需要探测。

节点需要重新对账时，第一阶段继续发送关闭准入的心跳；账本可信后，即使单实例补交未完成，也按本机实际容量上报可分配状态。CommitEnvironment 校验节点证书、当前进程 session、完整 Assignment、不可变 Spec 字段和 revision。Coordinator 派发 Create 也携带目标 Node session，节点拒绝发送给旧进程身份的迟到请求。

`InspectNode` 返回需要节点继续管理或清理的当前目录。尚未完成、运行中、暂停中和 `Failed` 记录均返回；Failed 即使已释放资源或归属失效，也需要控制器清理残留并受理显式删除。失效结果受存储校验限制，只能保持 Failed 或提交 Deleted，不能重新发布 Running、占用资源或触发重启。已完成且不占资源、不等待重启的 Deleted 不再下发，其完整记录在持久化时退役。节点会清理实际运行时清单中没有当前权威归属的执行。Failed 元数据尚无自动 GC；大量 Failed 累积的目录大小仍是独立容量边界，不能以过滤记录代替可执行的删除契约。权威 Deleted 提交成功后同时清除 Coordinator 内存中的失效调度标记，使同名新请求可再次进入中心队列；Failed 未删除时仍保持冲突保护。

失效标记在 Redis/Coordinator 重启后继续有效。迟到的 Running、Paused 或自动重启结果不能恢复旧执行资格。原 adxlet 恢复连接后先将旧执行纳入账本和保护范围，再逐实例清理；占用有约束且容量允许时，无须等旧执行全部清理才开放新分配。有效共享 checkpoint 的跨节点恢复和归属转移已实现，并通过本地 FC 验收，详见 [节点失效契约](node-failure-takeover.md)。

## 本机恢复规则

没有 Coordinator 完整目录或无法读取实际运行时清单时，保持生命周期入口关闭；查询错误不能转换成空目录。启动时不依赖 SQLite 中的完整实例目录，SQLite 只在提交不可用时作为降级日志，不能覆盖权威失效记录。若 Coordinator 的预留／注册持久化结果不确定而进入恢复保护，仍需重启 Coordinator，从 Redis 重建调度内存；地址重连不清除这类一致性保护。

| 权威记录与实际状态 | 处理 |
|---|---|
| 已提交 Running，运行时身份匹配且运行中 | 从持久化记录恢复 IP／资源和整卡占用，复核 Execd、补齐完整状态订阅，就绪后重新绑定；不执行 Start |
| 已提交 Running，但实际运行时缺失／停止 | 退役绑定、确认清理、释放占用，递增 revision 提交 Failed |
| 只有已提交分配，没有完成状态 | 清理可能残留的启动，提交 Failed；不从镜像重建 |
| Failed 但仍持有资源 | 重试清理；确认删除后释放资源并提交结果 |
| Deleted 或已释放资源的 Failed | 保持终态，清理该执行身份可能存在的残留 |
| 完整目录确认不存在的 managed runtime／本地控制器 | 串行排空操作，退役绑定并删除运行时，释放本机占用；关闭旧控制器、拒绝旧代次重建，不补造集群记录 |
| 目录格式／身份／设备分配冲突 | 整体拒绝，在任何清理前报错 |

恢复有两个完成条件：第一阶段确认权威目录、实际执行、资源／设备账本和必要输入的引用保护，种下完整的本机归属绑定目录；该阶段不读取输入文件、不访问远端对象存储，也不等待 Journal 网络补交。第二阶段逐实例在串行队列中完成缺失输入的下载／校验、结果补交和执行接管或清理。引用 pin 从第一阶段保留至取得文件访问保护或确认执行清理，文件尚不存在时也有效，不能因物化而丢失保护。恢复占用允许超过新容量，消失／不健康的整卡仍保留占用，超额期间关闭新分配。已撤销归属但仍存在的执行也计量至确认清理；删除或路由退役失败不能提前释放资源。

启动时完整目录、清单或账本不可信，保持生命周期入口关闭；已运行节点的周期快照格式错误先限制新分配，不使用坏快照接管或清理执行，已有可信 Controller 继续服务。第一阶段完成后，单实例探测、输入保护、路由或发布失败只限制该 Controller，保留执行身份、Journal 和文件保护，独立重试。健康实例可控制、暂停及删除，容量可信且充足时允许新分配，无须等待所有实例达到 Published。未计量孤儿的清理失败仅限制新分配。

运行时清单只包含带 ADX 管理标签且可验证执行身份的实例。不会按不完整身份猜测其他运行时的归属。Execd 和本机绑定恢复失败时保留实例与资源，等待依赖恢复。

Journal 保存已完成的本地结果，不授予归属。第一阶段用它补齐占用和输入事实，并保留完整停止证明及待清理制品；第二阶段由各 Controller 按序幂等补交。归属与不可变规格分别校验，不能用完整 Spec 相等判断网络策略更新是否仍有归属。旧 Paused 目录不能删除较新的待补交 Running；明确撤销的旧归属不能因日志重新发布 Running。

Running 控制器可能先于运行时控制槽位注册而恢复。注册完成后，即使执行身份未变，也必须补齐订阅并读取最新完整快照；补订阅和临时权威冻结均不清空同一执行的代理观察、断连状态或既有截止时间。用户连接断开后，运行时请求与代理流同时为空闲才开始计时，到达 lifecycle 的空闲期限后自动执行 Pause／Delete；Pause 确认后端停止并完成状态提交后释放资源及独占卷占用。

## 验证入口与范围

```sh
cargo test --locked -p adxlet -p adx-coordinator -p adx-discovery -p adx-protocol -j2
cargo clippy --locked -p adxlet -p adx-coordinator -p adx-discovery -p adx-protocol --all-targets -j2 -- -D warnings
ADX_TEST_REDIS_SERVER=/path/to/redis-server python3 build/ci/run.py storage --jobs 2
ADX_TEST_REDIS_SERVER=/path/to/redis-server python3 build/ci/run.py control-rpc --jobs 2
ADX_TEST_REDIS_SERVER=/path/to/redis-server ADX_TEST_APISERVER=/path/to/adx-apiserver python3 build/ci/run.py api-control --jobs 2
```

`storage` 套件的 `discovery_survives_slow_probes_after_scale_in_and_two_restarts` 使用真实 Redis 和 Coordinator 子进程。测试从 8 个节点缩到 6 个，连续两次启动 Coordinator。每次让旧地址的探测跨过两个发现 TTL，检查当前代次的地址、调度队列、可调度节点、Environment 目录初始同步和暂停记录。节点上报和 API Server 订阅使用 gRPC 测试客户端。

早期本地红灯、回归、真实 Redis、mTLS RPC 和 Go 进程验证证据保存于 `out/ci/recovery-discovery/`。红灯首先确认 RuntimeObservation／inventory／reconcile 接口缺失。真实 Redis 检查发现过期与 epoch 切换，RPC 检查心跳重复／过期／重新对账／旧 session 拒绝，Node 测试检查不重新启动、资源恢复、未提交实例清理以及失败时保留占用。

这些是组件与服务协作验证：运行时、Execd 就绪与本机路由部分使用测试后端。后续 [路由发布阶段](route-publication.md) 已接入 Ingress 订阅与 Relay 完整启动同步。真实 sandboxd、统一 supervisor 和两节点 SDK 链路已通过 [Buildkite #21](2026-09-17-observability-k8s.md)；本段所列早期组件结果仍不等同于该 E2E。


## 本轮结果

验证对象为 `refactor/monorepo-layout` 分支基准 `1e49d86f2123173a8f5358182ca294fab9a9b1e4` 上的未提交工作树。Rust／Redis／服务 RPC 在 macOS ARM64 执行；Go 在 Linux ARM64 工具链容器内测试，并构建本机 ARM64 服务程序。

| 检查 | 结果 | `out/ci/recovery-discovery/` 下的证据 |
|---|---|---|
| 四个变更 Rust 包及测试目标 | 92 通过，11 个专用入口测试默认忽略 | `rust-v5.log` |
| 严格 Clippy | 通过 | `clippy-v5.log` |
| Go 全包测试、vet、服务构建 | 206 项测试通过；vet／构建通过 | `go-v5.log` |
| 真实 Redis 存储与发现 | 7 通过，0 忽略 | `storage-v5/result.json` |
| 真实 mTLS RPC、节点恢复及 Coordinator 进程重启 | 3 通过，0 忽略 | `rpc-v5/result.json` |
| Go HTTP 进程使用 Redis 发现，与 Rust RPC／Redis 协作 | 同一 RPC 套件的 3 个用例再次通过，0 忽略 | `frontend-v5/result.json`、`frontend-http.log` |

默认忽略项不计为通过；Redis／RPC 已由上面的专用入口实际执行，性能基准本阶段未重跑。`red.log` 与中间告警日志保留；`source-manifest.json` 记录验证源码及服务二进制 SHA256。

## 离线节点退役与主动注销

Coordinator 的 `node_retention_seconds` 默认 1800 秒，必须大于零。从首次持久确认
心跳失效时开始计算，Coordinator 重启不重置该时间。维护循环每轮最多退役 16 个节点。
仍被保留的 Environment 引用或尚有本地预留的节点延后退役；相关对象完成恢复、删除
或 Failed 回收后再清理，不能为了删节点而删除用户休眠的 Environment。

退役原子移除完整注册、发布 token 和 ownership 版本，折叠业务累计数，保留
`retired-node:<id>` 中的分片、管理准入开关及旧会话/序号。容量、设备、地址不继续
导出为当前节点指标；目录发布器执行全量刷新。旧时序仍按 Prometheus 保留策略可查。
节点重新加入须重新对账，保留其分片和管理暂停设置。自然失联后，同一进程可以用
更高心跳序号重新握手；重复的旧心跳不能重新激活已退役节点。

`UnregisterNode` 只接受与节点身份匹配的认证调用，并校验精确 boot session。
重复注销幂等；旧进程不能注销替代它的新进程，已主动注销的会话不能重新注册。
已排空的节点立即退役；仍有关联 Environment 时先撤销执行归属和路由，再按现有
恢复/回收流程处理。主动注销不增加 Worker Incidents；尚在运行的执行中断按 unknown
原因记录，并保留“节点主动注销”的证据，避免混同心跳超时。

adxlet 收到退出信号后关闭本地准入，内嵌 Relay 排水期间继续心跳与运行时控制。
adxctl 默认 preserve 向 adxlet 发送 SIGUSR1，不删除 Environment，也不发送注销；后端执行仍存活、节点 ID 和原
RPC/Relay 地址保持一致的新进程，可在心跳期限内通过 GetSession 身份复核接续会话。
preserve 不延长心跳期限；超时或复核失败仍沿既有失效对账路径处理。

显式 `adxctl stop --mode drain` 先通过 Drain 删除本地 Environment。
资源清理完成后，提交删除结果成功或 Coordinator 返回 `NotFound` 均继续清理其余实例；
`NotFound` 表示对应记录已不存在。资源清理失败或其他提交错误仍会使 drain 失败。
清理成功后向 adxlet 发送 SIGTERM；完成 Relay 排水，再通过当前 Coordinator 连接
发送注销。直接给 adxlet 的 SIGTERM/SIGINT 同样保留 planned departure 语义。通知最多等待 `min(rpc_timeout_seconds, 5)` 秒，失败记录一次 WARN
并继续退出，由心跳失效与超时退役兜底。

主动注销的 boot session 另存为 `node-departed:<digest>` 最小身份记录。新会话加入及
Coordinator 再次重启都不清除此记录，避免已注销进程的迟到注册重新激活节点。
普通已登记会话的周期心跳仍走内存路径，不增加 Redis 写入。
注销的所有权事务由独立任务完成；调用方断开或等待超时不会中途丢弃已经受理的退役。

Coordinator shutdown closes active route and Environment-directory subscriptions
before draining the gRPC server. Idle watch streams must not keep a stopped
Coordinator alive until the supervisor timeout, which can otherwise restart an
old instance and fence its replacement. The real-Redis/TCP regression
`coordinator_shutdown_finishes_with_live_directory_subscriptions` retains both
clients while verifying server shutdown and rejection of new subscriptions.
