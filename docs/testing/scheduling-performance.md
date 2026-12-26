# 调度优化迁移与验证

本轮以 `feature/distribute_env` 超仓提交 `f3d3d52029be361a895acd775ef939008a37a3dd` 固定的 FunctionSystem 子仓提交 `7cb717dc27778954773c3745ab7fca4c77912377` 为对照，迁移调度热路径优化。Global 只轮转选择 Shard；Shard 与 Coordinator 同进程，负责实际调度；adxlet 保留本机最终准入。

拓扑分布不作为本轮扩展或性能验收目标。现有节点/实例亲和、反亲和、GPU/NPU 整卡规则参与回归，候选复用保留这些规则。

## 源码映射

| 原分支优化 | ADX 实现与边界 |
|---|---|
| `schedule_snapshot.*` 的不可变单元、增量发布及查询索引 | [snapshot.rs](../../platform/crates/scheduling/src/snapshot.rs)：`im::OrdMap/OrdSet` 共享树节点；节点、实例、租户、标签、反亲和索引只更新受影响路径。旧版本可继续只读。节点 ID 查找不再线性扫描 |
| 查询上下文复用 | [query.rs](../../platform/crates/scheduling/src/query.rs)：每请求准备一次匹配结果，多个候选和 Filter/Score 共用；按租户/精确标签中最小集合筛选，NotIn/DoesNotExist 等表达式仍按原语义复核 |
| `schedule_queue_actor.cpp` 的 256 请求 / 10 ms 有界轮次 | [coordinator/lib.rs](../../platform/coordinator/src/lib.rs)：`schedule_round` 在请求之间检查预算；记录轮次开始时的快照版本，轮内每次预留进入后续请求视图。外部读者仍持有不可变快照。到界返回给调用者处理心跳、更新等事件 |
| `RequestMutationJournal` 与预分配增量对账 | [journal.rs](../../platform/coordinator/src/journal.rs)：按序号直接读取新增区间，合并重复节点；缓存刷新该节点的当前可分配量，避免重复扣减；游标过旧时重建候选 |
| `SchedulingInputSignature` / `SupportsSemanticAggregation` | [shard.rs](../../platform/coordinator/src/shard.rs)：内置 profile 按 CPU、内存、磁盘、设备需求、runtime、启动配置和节点选择条件区分基础排名。显式实例亲和与反亲和、实例条件组、拓扑分布、已有反向硬反亲和、recovering 标记和自定义插件仍逐请求计算 |
| `SelectFeasible` 候选复用 | 排序候选集按上述签名复用；资源预留、释放和状态变化后，仅重新评估变化节点并更新排序。Pack/Spread 与未启用复用时逐次结果一致；没有重复使用旧分数 |
| 发布完成后再唤醒等待调度 | Coordinator 先更新快照及变更序列，再合并唤醒事件。包括只有维护状态变化的上报；停滞队列等待新事件，不自行忙循环 |

资源账本不再在每次分配时完整克隆：Shard 先预留标量，再预留卡，卡预留失败撤回本次标量预留。设备忙闲索引随分配/释放更新，不遍历全部实例重建。adxlet 的最终本机复核不变。

节点选择条件包括必选、偏好和以节点为目标的条件组，保留反亲和、顺序及权重。设备需求按种类、型号、数量区分。节点重新注册、预留和释放沿用变更日志更新排名。实例标签仍写入快照索引，单独设置标签可共享基础排名。

所有新排名从队尾插入。缓存已满时，带实例标签、`access`、磁盘、设备或节点选择条件的请求仍可命中已有排名。新策略规格需要连续两次未命中才准入。首次未命中时完整选址，找到节点才记住签名。重复准入时按 FIFO 淘汰，并标记该策略借用的排名位置。

多个策略借用位置时，普通请求未命中可直接回收最早借用的位置。只剩一个借用位置时，普通规格首次未命中也先完整选址。中间的缓存命中保留普通规格的待准入记录。下一次未命中仍是该普通规格时，按 FIFO 正常准入，让活跃规格有机会共存。如果连续缺少两个不同普通规格，则优先回收最早借用的位置。没有策略借用时，普通请求按原 FIFO 处理。每个 Shard 只保留一个待准入签名，排名总数上限不变。工作集超过容量时仍可能反复完整选址。

`access` 不进入排名签名。共享排名保留全部满足其他条件的节点，选取普通候选和同镜像候选时都检查当前节点对目标 runtime 的 Inline Access 支持。只有显式配置 `access` 的请求需要这项能力。

## 请求顺序与失败契约

聚合的是调度计算。每个请求仍独立排队、独立分配 ID 和 generation、独立占用资源。租户和优先级不进入共享基础排名的签名，仍完整保留在请求和队列中。租户间轮转、租户内高优先级优先、同优先级 FIFO 不改变。

每轮只取有限数量的请求；暂时无法适配的请求进入本次扫描的 deferred 队列，保留原顺序票据，不反复挡住后面的可执行请求。预算中断后继续未扫描部分，完成扫描后等待资源变化或下一次有效调度机会。

`RoundOutcome` 同时包含 `assignments` 和 `error`。后续请求的插件失败不撤销前面的成功预留，也不丢弃失败请求。调用者必须处理已返回分配，再按错误策略重试。`schedule(domain)` 保留单个结果接口；大量工作应使用 `schedule_round(domain)`。

典型事件循环：取 `take_ready_shard()`，调用 `schedule_round`，派发其已完成分配，再处理错误。只有资源变化、请求到达或预算用尽且还有工作时继续唤醒。插件错误交给调用者退避处理。一个插件调用和一个请求的候选扫描不会被强行抢占，因此 10 ms 是协作预算，不是实时硬截止。

`MutationJournal` 是进程内缓存变更日志，不是 Redis/SQLite 持久化日志。Coordinator 直接拥有内存账本及预留增量，不再搬入旧实现的异步镜像账本/确认协议；恢复持久化状态后才能开放调度仍是服务接线要求。

## 配置

通过 `Coordinator::with_config` 或 `Coordinator::with_framework_config` 传入 `SchedulerConfig`：

| 字段 | 默认值 | 含义 |
|---|---:|---|
| `max_attempts` | 256 | 每轮最多尝试请求数，包括未适配请求 |
| `max_duration` | 10 ms | 请求之间检查的时间预算 |
| `candidate_cache_entries` | 32 | 每 Shard 最多保存的计算签名；普通请求按进入顺序淘汰，0 关闭复用 |
| `mutation_history` | 65,536 | 有界变更日志条数；溢出后消费者重建 |

请求数、时间和日志容量须大于零。这些调优项当前只通过 Rust 配置接口设置；Coordinator 服务 JSON 暴露 `scheduler_shards` 与 `placement`，未暴露上述 SchedulerConfig 调优字段。

Pack 和 Spread 默认开启 `image_affinity`。升级后 Spread 可能将同镜像请求分配到更少的节点。设置 `image_affinity: false` 可关闭亲和，回滚到不识别该字段的版本前需删除该字段。开启时，自定义镜像的普通创建请求可跨镜像复用资源排名。Shard 在选址时按同租户、同镜像的当前预留加分。匹配节点较多时可在原候选缓存中按租户与镜像隔离增量排名，详见[镜像亲和规则](../../platform/crates/scheduling/README.md#custom-rootfs-image-affinity)。

镜像使用按 Shard 隔离的内部标签，只查询本 Shard 的同镜像节点。用户标签保持原有的跨 Shard 匹配范围，无法写入或匹配内部标签。实例标签索引在每个租户和精确标签值下按节点组织实例 ID。普通同节点单标签匹配和镜像匹配均可直接读取节点集合。复合选择器继续按实例核对全部条件。镜像亲和只影响所选 Shard 的候选，关闭后跳过内部标签写入。

## 自动验证入口

```sh
cargo test --locked -p adx-coordinator -p adx-scheduling -p adx-core -p adx-protocol -p adxlet -j2
cargo clippy --locked -p adx-coordinator -p adx-scheduling -p adx-core -p adx-protocol -p adxlet --all-targets -j2 -- -D warnings
make scheduler-bench JOBS=2
```

新增普通测试包括快照隔离和共享、索引与全量扫描一致性、预算中断后的队列进度、缓存淘汰/签名区分、Spread 重评分、状态发布先于唤醒、日志游标溢出、批内反亲和、跨域反向反亲和、插件错误的部分成功及租户顺序。普通 `rust-test` 自动运行它们。性能基准使用 ignored test 显式运行，不给普通 CI 设置容易抖动的耗时断言。

TDD 红灯日志 `/tmp/adx-scheduler-optimization-red.log`：先确认缺少 `SchedulerConfig` 等实现接口。

## 本地性能证据（ADX 内部对照）

测试场景：128 个节点、4,096 次请求，最多 256 个未释放实例；窗口满后先释放一个再提交。调度调用本身逐个同步执行，因此这不是 256 个并发调度请求。混合场景使用 4 个租户、3 档 CPU 请求，每 16 次请求更新一个节点容量。每个模式预热一次、交替运行开启/关闭缓存的版本，共 7 轮取中位数。每轮检查全部放置结果完全相同，并验证候选评估次数至少减少 75%。

2026-09-14 当次工作树、macOS arm64、Rust release 历史结果（不是当前 HEAD 重测）：

| 场景 | 关闭候选复用 | 开启候选复用 | 比值 | 候选评估次数：关闭 → 开启 |
|---|---:|---:|---:|---:|
| 同类请求 | 38.231 ms | 22.188 ms | 1.72× | 524,288 → 8,063 |
| 混合请求＋节点容量更新 | 40.331 ms | 27.358 ms | 1.47× | 524,288 → 15,921 |

日志 `/tmp/adx-scheduler-optimization-benchmark-v2.log`。对照是同一 ADX 实现关闭候选复用，**不是**旧 C++ 分支的性能比较；双方都使用新快照和索引，因此这些数字也不单独衡量快照增量化的收益。

首次基准发现增量读取仍扫描全部历史，混合场景出现约 18% 回退。已改为按游标直接读取新增区间；之后去掉仅影响排队的租户/优先级签名字段，并用顺序和结果一致性测试约束这项优化。失败和中间证据单独保留在 `/tmp/adx-scheduler-optimization-benchmark.log` 与 `/tmp/adx-scheduler-optimization-benchmark-final.log`。

以上属于本地调度库功能/性能验证。没有启动完整平台或真实 sandboxd，不构成 Buildkite 端到端验收，也不替代生产规模和长稳压测。

最终验证：此前 workspace 全特性 250 项通过；收尾 FIFO 修复后 5 个相关 crate 的 87 项定向测试与严格 Clippy 通过，benchmark 作为独立 release 基准执行。日志 `/tmp/adx-scheduler-optimization-workspace-v2.log`、`/tmp/adx-scheduler-optimization-final-tests.log`、`/tmp/adx-scheduler-optimization-final-check.log`。


## 与 feature/distribute_env 的性能基线对比

已完成同一 Linux ARM64 容器内的历史基准二进制与当前 ADX 工作树复测。1,000 节点、Pack、七轮中位数：开启聚合／候选复用的持续调度与上报确认闭环，该次旧侧 14,219 QPS、ADX 21,180 QPS；生命周期 P99 为 373.46 → 236.24 ms。关闭复用时 13,937 → 14,171 QPS，基本持平。

完整模式对照、重试／更新成本、制品摘要、运行命令及日志见 [Linux 基线比较报告](scheduling-baseline-comparison.md)。旧侧执行文件与分支内历史报告的 SHA256 一致，但没有重新编译当前分支 HEAD。两侧上报应用职责不同，测试属于进程内调度与消息队列闭环，没有覆盖完整平台服务。

为完成冲突重试比较，新增 `Coordinator::retry`：节点明确拒绝执行或确认清理后，释放精确代次的旧分配并重新排队；请求保留失败节点排除列表。重试沿用共享候选排序，仅在选择时跳过当前请求拒绝的节点，避免全量扫描退化，也不影响其他请求使用同一节点。定向测试覆盖过期代次和资源回收。

后续 2026-09-16 的源码复测见 [基线复测](2026-09-16-scheduling-recheck.md) 与 [条件组接线后复测](2026-09-16-placement-groups-recheck.md)；这些历史微基准不代表完整当前服务性能。
