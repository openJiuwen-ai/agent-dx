# Coordinator Redis 持久化与恢复

2026-09-17 核对。Coordinator 存储、RPC、Node StateSink 和 Ingress 路由订阅均已接通；普通生命周期状态决策仍在 adxlet。下文末尾保留 2026-09-14 存储组件测试记录。

## 模块与边界

备用实例的轻量检查、完整校验、readiness 与接管边界见
[备用与接管说明](../deployment/coordinator-standby.md)，真实 Redis 和十万条记录的
组合验收入口见 [任务 09/11 验证](coordinator-standby.md)。

| 模块 | 职责 |
|---|---|
| `coordinator/src/storage.rs`：`RedisStore` | Redis 连接、超时、断线后重新连接、原子条件提交 |
| 同上：`Session` | Coordinator 启动代次、节点自动分域、分配持久化、节点结果核验与提交 |
| 同上：`StoredSnapshot` | 一致读取持久化目录，生成已提交的 Running 路由视图 |
| `Coordinator::restore/restore_with_config` | 恢复节点归属、代次下限、标量和设备占用；保留调度配置入口 |
| `ResourceLedger::restore` / `DeviceLedger::restore` | 恢复既有占用，允许当前容量不足或设备缺失；拒绝重复卡归属 |
| `build/ci/run.py storage` | 启动独立 Redis 进程、执行集成用例、保存版本/二进制摘要和诊断日志 |

普通调度算法仍只处理内存状态，不在每次 Filter/Score 中访问 Redis。异步服务接线时，由服务层按下面的提交顺序协调持久化和派发。

## Redis 数据布局

每个部署使用独立命名空间；节点和实例主目录位于单实例 Redis 的 Hash：`adx:{namespace}:control:v1`。

| 字段 | 内容 |
|---|---|
| `header` | schema（1/2）、域数量、Coordinator epoch、generation 下限、全局发布 revision、节点分域轮转位置 |
| `node:<node_id>` | 节点资源和设备、固定 shard_id、adxlet 地址、Relay 地址 |
| `environment:<environment_id>` | 活跃 Environment 的原始 EnvironmentSpec、精确 Assignment、最后一次已提交的节点结果、策略访问期望 revision/引用与当前有效执行的最近应用观测；删除成功后原子移除 |

其他现有键：主目录后缀 `:snapshots` 保存快照目录，`:credentials` 保存凭证摘要，`:revoked-credentials` 保存吊销标记；`adx:{namespace}:coordinator:v1` 保存带 TTL 的 Coordinator 发现信息。它们不等同于持久化路由事件队列。

节点更新和实例提交使用 HMGET 读取头部与目标字段，再通过比较旧头部的 Lua 脚本提交。不含托管访问状态时头部保持 schema 1；首次持久化策略发布或 policy-access 托管环境时，在同一写入 Lua 中把头部升级为 schema 2，避免出现 schema 1 的托管记录或失败的托管写入留下 schema 升级。schema 1 携带托管字段的记录会被拒绝，schema 2 不再被只接受 schema 1 的旧 Coordinator 接受。只有首次节点注册需要统计各域节点数；全量 HGETALL 用于启动恢复和完整目录读取，不用于每次实例结果提交。

任期推进与服务发现发布在各自的 Lua 脚本内读取租约 JSON，利用 Redis TIME 判断是否过期，同时校验持有者、绑定任期及控制头。Redis 保证脚本执行期间不被其他命令插入。[Redis 脚本语义](https://redis.io/docs/latest/develop/programmability/eval-intro/)

实例和发布版本不存在两份独立提交的状态：Redis 中的节点、Environment 和控制头仍由一次 CAS 原子推进。revision 是集群目录发布游标，允许包含不改变路由的更新；不是 adxlet 的实例 revision。Coordinator 进程内维护有界变更流，只记录已确认提交的 revision 与受影响字段，用于从 Redis 定点读取并生成 gRPC 增量；它不是第二份持久化账本。进程重启、revision 断档或内存变更流溢出时仍从同一个 Redis 全量视图恢复。

这个布局面向已选的单 Coordinator、单 Redis。全局头部 CAS 会串行化持久化写入，有限重试 32 次后返回暂不可用。全量读取用于启动恢复、备用完整校验、订阅重置和变更断档恢复等路径；普通 claim、commit 和节点心跳不得让历史终态记录重新进入发布热路径。数据规模增大时，仍需分别测量启动全量读取、CAS 提交争用和增量发布，不能沿用调度内核基准作为存储性能证据。

## 写入与恢复契约

1. **Coordinator 启动**：取得租约后由 `RedisStore::begin_leased` 增加持久化 epoch，返回 Session；加载目录并通过 `Coordinator::restore` 重建调度状态。旧 `capsule:<id>` 或 `environment:<id>` 只有在确认已删除且不占资源时才原子移除；仍可能运行、格式不明或同 ID 新旧字段共存时不自动丢弃。缺少头部、未知 schema、域数量不兼容、非法归属或重复卡占用也会阻止恢复。暂不可用时进程保持运行但不开放服务，每 5 秒重试并记录原因；不会把损坏目录重新初始化为空集群。
2. **节点注册**：首次按节点数量最少的域分配，并列时轮转；已有节点保留 shard_id。节点地址与资源更新也通过条件提交。恢复到内存后的所有节点暂时关闭新调度，重新注册后才参与选点。
3. **首次分配**：调度内核产生 Assignment；`Session::reserve` 持久化后才能向节点派发。请求仍在等待资源时不写 Redis，重启后由客户端重试。不能把仅有的内存分配当作可执行的持久化授权。
4. **节点结果**：adxlet 完成本机操作后提交结果，Coordinator 核验 EnvironmentSpec、完整 Assignment、实例 revision 和占用一致性，再调用 `Session::commit`。普通生命周期操作没有新增一轮 Coordinator 操作意图登记。Running 才进入路由视图；Failed 移除路由但保留诊断状态；Deleted 在同一次 Redis Lua 提交中推进 header、删除完整记录并写入 10 分钟最小幂等回执。
5. **释放资源**：Failed 不等于资源可用；`resources_held=true` 时恢复占用。服务层必须先确认节点清理、提交终态，再释放调度账本；不能仅以 State=Failed 释放。节点心跳失效是单独的持久化失效路径，会释放逻辑预留并关闭节点资格；物理旧执行在返回对账时清理，见 [节点失效](node-failure-takeover.md)。
6. **节点明确拒绝分配**：确认未执行或已清理后，可以通过 `replace_rejected` 条件替换精确旧分配，新的 generation 必须更高。Running、Deleted 或仍占用资源的 Failed 不能走这个入口。旧分配之后的迟到结果会被拒绝；这不是运行中实例的跨节点接管协议。

`reserve/commit/replace_rejected` 支持相同内容的重复调用。同一实例 revision 携带不同内容、旧 revision 或旧 assignment 均返回冲突。删除提交的结果与规范化 cleanup payload 只以摘要、ID 和 generation 形成600秒最小回执，用于应答丢失后的相同结果重试；它不会进入实例目录，也不另留永久cleanup/artifact fence；未完成的本地或未登记制品由独立最小pending承担清理责任，完成后删除。删除后可用同一 ID 创建新 Environment，新 Assignment 使用更高的全局 generation；旧 generation 的迟到结果不能修改新记录。已释放的 Failed 仍保留，便于查询失败原因，后续清理由独立策略决定。

每次 Coordinator 真正启动才调用 begin；Redis 连接恢复不增加 epoch。旧 Session 的写入和全量读取会被拒绝。这个机制用于排除旧 Coordinator 写者，不提供主备选举，也不证明失联节点上的旧执行已经停止。

## 创建与提交的性能路径

- 普通无卷、无快照的新建，在健康发布目录、生命周期目录和请求回执成员缓存共同确认两种公开身份均不存在时，直接进入中心准入，不再先等 Redis HMGET／GET。成员缓存只保存 Request ID 对应 Redis key 的摘要，不缓存回执结果；已知存在或无法确认时仍访问 Redis。已有命名空间在任期隔离后、Session 对外提供服务前，使用一次 SCAN 读取存活回执 key；新命名空间使用空集合。成功发布前登记待完成成员，成功应答后至少保留 600 秒。取消、失败、连接代次变化、容量耗尽或锁异常都会停用缺失判断，回到权威查询。缓存最多保存 4,194,304 项，不淘汰尚未过期的成员来制造缺失证据。
- 需要权威检查的带 Request ID 中心创建，仍将已就绪请求按最多 32 笔合并到一次只读 Redis 事务，共用一次任期和目标记录的 HMGET，逐个读取请求回执。最多 4 个批次同时在途，空闲时立即发送。回执优先，命中后由对应请求解析其指向的实例。本地 claim 的任期与请求回执读取、最终发布 Lua 的幂等及 CAS 检查不变。
- 中心创建在请求与实例身份锁内，使用完整本地缺失证据或一次权威检查判断重放，再规范化请求和选点。Worker 返回已发布的 Running 时，若健康发布目录覆盖相同记录，直接返回带任期和目录版本的归属信息，API 校验目录版本和删除栅栏后补录。无法确认的情况使用权威查询。
- 创建的 Request ID 或 Environment ID 身份锁发生争用时，可以先查询已持久化结果并重放，不必等待原调用回包后释放身份锁；尚未发布的结果不能绕过身份锁，取得锁后重新检查。回执优先级与租户隔离保持不变。
- 普通 Running 替换和最终 Deleted 从目录移除的旧记录、规格与瞬态请求数据，在现有有界批次中保留到 State／分片锁释放后再析构。不新增异步销毁队列，容量发布与回执仍在已提交状态应用之后完成。
- 普通删除没有 checkpoint 或待清理制品时跳过共享制品目录查询。
- 首次发布和普通生命周期提交将环境记录与统计预读放在同一个 Redis pipeline。持久化提交仍由 Lua 比较条件裁决。节点报告的普通删除在写入幂等回执的同一事务里保存按实例代次区分的统计，Coordinator 后台按页归并到固定统计桶。归并前后的统计都纳入总量，事务同时更新统计桶和移除原始条目。卷、快照和 checkpoint 清理等路径仍同步归并。
- 首次 Running 事务返回的完整记录可省去应用前的 Redis 补读。仅当本地发布目录中的记录完全一致、发布目录无待修复字段、任期与连接代次未变化时复用。恢复分支仍执行原权威读取。
- 节点报告的普通 Running 和 Deleted 可以在第一次 CAS 中复用同任期、同健康连接代次已确认的环境和计数原始值。Redis 继续比较实际存储的旧值。比较失败、重放或目录不健康时走权威读取。
- 普通且资源占用不变的 Running 在持久化确认后按 Environment ID 分片应用。恢复开始时更新栅栏，旧任期、连接代次变化或不匹配的归属回到完整应用路径。
- 节点报告的普通最终删除按 Worker ID 进入八路队列。处理器在调度锁内解除实例索引，随后使用对应 Worker 的账本锁归还资源。每次最多合并八个已归还批次，按 Worker 去重发布容量变化，发布后才完成请求。涉及恢复、卷和快照等路径仍走完整应用。
- 普通中心创建最多合并 16 个就绪请求登记后选点。每个请求保留原截止时间、租户排队和最终权威发布检查。
- 环境目录历史同时限制编码字节、更新条目和帧数。订阅按实际消费速度读取，历史缺口返回 OutOfRange 并触发快照重订阅。
- Coordinator 存储的 Redis TCP 连接启用 TCP_NODELAY，重连沿用相同配置。健康 Redis 连接只读短快照。连接替换单独串行化，旧连接仍在新连接发布前完成隔离。
- 无卷、无快照的本地临时分配遇到健康发布目录的 miss 时省去第一次 State 获取。Redis 回执命中回到中心重放，最终预留仍核对 Worker 会话和内存归属，并在目录状态或 Redis 连接代次发生变化时回退。
- 提交后的状态应用只检查一次调度账本中的分配，移除重复写入同一结果，在释放 State 后通知等待者。
- 普通中心创建合并本地记录清理、规格校验和请求登记的取锁。本地预留完成登记后，在通知和编码响应前释放调度状态锁。
- Coordinator 复用同一 Worker 会话及地址的创建 RPC 连接。每请求仍受自身连接和响应期限约束，Worker 更换会话或地址时重建连接。

## 滚动升级与回滚

同一协议版本内，Coordinator 读取 Environment 的生命周期、调度、运行时配置、探针、工作进程以及快照、卷和升级任务时，忽略这些 JSON 对象中可选的扩展字段。重新写入时只保存本版本认识的字段。服务发现仍核对 schema、地址和 epoch，升级任务仍核对协议版本和旧任务的收尾状态。控制 Hash 新增键不属于 JSON 对象扩展。

新增字段应有兼容缺省值。影响授权、隔离或恢复正确性的变化需要单独处理。已经发布的旧二进制仍可能拒绝新字段，混用前应核对目标版本能读取的格式。回滚时同步恢复匹配的部署配置。

## 故障与持久性

| 情况 | 行为 |
|---|---|
| Redis 不可用／超时／调用取消 | 将该连接标记为失效；后续调用在自身超时预算内建立新连接，确认旧 Redis 会话已终止后才能接管，不在传输层重放写入 |
| 写入已应用但响应丢失 | 调用方以相同实例身份和结果重试；通过读取现值与条件提交判定结果 |
| Coordinator 重启 | 保留原 Assignment/generation 和资源占用，新分配从持久化 generation 下限继续 |
| 旧版本已删除的 `capsule:*` / `environment:*` 记录 | 启动时校验终态和资源释放条件后原子移除；全局 header generation 保留旧写入隔离下限 |
| 旧版本仍可能运行的 capsule 记录或控制 Hash 中未知的键 | 不忽略、不自动删除；Coordinator 保持未就绪并重试，需先完成明确的数据迁移或处理 |
| 资源容量缩小／卡暂时消失 | 保留原占用；可分配资源不足时继续拒绝新请求，不擦除历史占用 |
| 未分配的内存等待队列 | 不恢复，由客户端重试 |
| 本地降级日志 | 由 adxlet 的 SQLite 降级包装实现；底层 Redis/RPC 返回 Unavailable 本身不等于 Journaled |

客户端提交成功的持久性遵从 Redis 部署的 AOF 配置。库不执行 CONFIG SET，也不擅自改变已选的可配置刷盘策略。集成测试使用 `appendonly yes`、`appendfsync always` 验证进程 SIGKILL 后恢复；这不证明 everysec/no 配置下断电零丢失，也不覆盖 Redis 数据盘丢失或恢复旧备份后的代次回退。[Redis 持久化说明](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)

连接建立时读取 `CLIENT ID` 和 `INFO SERVER` 的 `run_id`。恢复到同一 Redis 进程时，新连接先等待 `CLIENT KILL ID <old-id>` 应答，再用于读取和对象级修复：旧会话的写入要么已经执行，要么已无法迟到执行。正常命令错误保留健康连接；旧连接的迟到错误只标记它自己的 lease。Redis 进程重启后不使用旧进程的 Client ID 终止新进程的客户端。部署凭证须允许这些连接管理命令；无法确认旧会话已终止时返回 Unavailable，继续保留待修复状态。连接管理仅发生在建立和故障恢复阶段，正常提交及心跳不增加此类 Redis 往返，也不推进 Coordinator epoch。

`transport_recovery` 真实 Redis 回归使用按连接隔离的 RESP 代理，覆盖既有连接无响应而新连接健康、写入已执行但应答丢失、写入在 Redis 前迟到及调用取消。后两种场景在恢复为空目录后释放旧命令，验证其不能补写；相同 Environment ID／Request ID 重试仍只发布一个有效结果。

共享 [Coordinator 发现库](../../platform/crates/discovery/README.md) 单独管理只读发现连接：瞬态连接故障在同一绝对期限内至多重读一次，旧连接的迟到错误不会清除新连接；坏记录、epoch 不匹配和永久错误仍拒绝发现。`transport_recovery` 同时覆盖其缓存代理连接断开后的当前调用恢复，以及 Redis 停机时拒绝、重启后恢复。此处的发现重读不扩展为状态写入重放。

恢复目录与调度状态共用有界的权威快照刷新：发现目录 revision 或连接代次已推进时，丢弃旧快照并重新读取，最多三次，且整个操作受存储响应期限约束。epoch 不匹配仍拒绝。新目录映射在 Catalog 锁外构造；锁内再次复核 epoch、revision 和连接代次后交换映射，旧映射在解锁后释放。真实 Redis 回归固定构造前台读取 revision 9、后台目录恢复推进到 10 的交错，检查首次删除、相同删除重放和统计幂等性。该验证不替代部署环境的故障演练。

## RPC 锁与存储等待边界

中心创建先在共享状态锁内选点并预留容量，释放该锁后执行卷预留、恢复或迁移的 Redis 操作，再重新加锁核对 Coordinator epoch、恢复代次、Environment 身份及来源／目标 Worker 会话，最后应用结果。独立调度轮次锁保留轮次串行顺序，避免两个恢复轮次互相误判来源检查状态；轮次内最多 4 笔持久化并发，等待轮次不会占用共享状态锁。每个 Environment 的发布锁贯穿写入和结果同步；调用方取消不会取消已经取得容量的后台同步。持久化结果不明确或身份失效时进入权威恢复，不把旧结果写入新归属，也不提前归还可能已经生效的容量。

普通 resume、启动重试／丢弃和卷准备使用相同的“取证、锁外访问、锁内复核”边界。该边界不表示全局权威重建、管理清理等所有路径均已移出共享锁。恢复／resume 维护扫描直接读取共享生命周期目录和已发布的任期、恢复代次及健康状态；游标由独立小锁管理，每页最多读取 16 个目录条目，不获取 State。过滤和协作让出在游标锁外执行；稀疏目录的未处理候选不因截断丢失。每页及返回前复核恢复视图，提交实际变更时仍在 State 内核对实例、generation 和 Worker 会话。`metrics` 与 `environment_metrics` 同样不获取 State：节点和队列变化时增量发布数据，采集在线程池内分页读取共享句柄并聚合、格式化；采集本身不触发 State 全量快照，也没有新增周期复制任务。全目录读取使用复制 key 与 Arc 句柄的有序快照，不深拷贝实例记录；节点 inspect 的制品保留与目标 Worker 过滤共用一次快照。有界维护任务继续使用游标分页，不通过全目录快照截取候选。

本地优先模式重放已有完成结果时，在锁内捕获实例与 Worker 身份及恢复代次，锁外读取 Redis，回锁后复核再应用。身份或连接代次已变化时回退，不应用旧结果。节点 inspect 在锁内取得 key＋Arc 快照，制品扫描、节点过滤和 RPC 转换在线程池执行；返回前再次核验任期、恢复代次、Worker 会话、通道身份和连接代次，成功后才标记已检查。快照获取仍有随全目录条目数增长的复制成本；节点失效、注销和全局权威重建不在本次移锁边界内。

中心批调度的待处理清理使用轮转游标，每轮最多检查 64 个请求，并在检查间设置 1 ms 协作让出检查点。请求 ID 与期限均有索引，取消不再扫描所有租户队列。仅锁内确认未分配并取消成功时才允许返回 `never / not_started`；失败原因诊断与回包在解锁后执行。每轮复制一次 Worker 共享句柄列表，成本仍随 Worker 数量增长，1 ms 检查点不是严格的持锁时长上限。Worker 指标仅在资源锁内捕获标量和设备条目快照，型号聚合、标签构造及文本格式化在解锁后执行，不扫描普通实例的空设备占用记录。

共享指标是多个实体在各自读取时刻的观察，不是全局同一瞬间的调度快照。节点心跳年龄按已发布的时间点在采集时计算；跨权威恢复的读取会被恢复代次复核拒绝。单个指标缓存读取页最多复制 64 个 key 与 Arc，解锁后继续遍历；点更新仍可能短暂等待这把缓存锁，但不会等待全队列或全目录的聚合。

这些边界由真实 Redis 暂停、会话替换和取消用例检查；性能结论仍需以同版本部署压测为准，不能从单元测试推断吞吐提升。

## 本地验证入口

```sh
export ADX_TEST_REDIS_SERVER=/absolute/path/to/redis-server
export CARGO_TARGET_DIR=/your/cache/cargo-target
python3 build/ci/run.py storage --jobs 2
cargo test --locked -p adx-coordinator -p adx-core -p adx-scheduling -j2
cargo clippy --locked -p adx-coordinator -p adx-core -p adx-scheduling --all-targets -j2 -- -D warnings
```

测试依赖一个真实 redis-server 可执行文件；没有可执行文件时失败，不回退为模拟服务或跳过用例。每个集成用例创建独立临时目录和 Unix Socket，不连接部署中的 Redis，不使用 FLUSHALL。子进程由测试退出清理；运行器超时会终止本轮进程组。

实际测试环境：macOS ARM64，官方 Redis 7.2.5 源码独立编译，Rust 1.97.1。本次 Redis 是测试依赖，没有据此确定统一产品发布包的 Redis 版本。源码包与二进制摘要见 `out/ci/coordinator-storage/provenance.json`（当次本地产物）。

覆盖：

- 两域节点归属保持、重启后占用和 generation 恢复、等待队列不恢复、删除后同名新 generation 可重建且旧写入不能复活。
- 完全相同的并发提交幂等；租户/Assignment/revision 不匹配时不改变记录或路由。
- 大于 2^53 的 generation 不丢精度；计数器到达上限时停止分配，不回绕。
- AOF 写入后 SIGKILL Redis、重新启动，复用原 Session 重连并读取相同结果。
- 缺失 header 和未知 schema 不触发空库初始化；原节点数据保持。
- 已删除且不占资源的旧 `capsule:*` / `environment:*` 记录在启动时自动原子移除；仍在运行的旧记录不被清理。
- 拒绝后的分配替换、旧结果拒绝、运行中结果不可被该接口接管。
- 容量缩小、设备暂时缺失与恢复后的占用保持，以及重复物理卡归属导致恢复失败。

证据保存在 `out/ci/coordinator-storage/`：`red.log` 是接口未实现时的红灯；`regression-final.log`、`clippy-final.log`、`integration-final/result.json` 和各测试 Redis 日志是最终验证入口。后续完整平台已通过 [Buildkite #21](2026-09-17-observability-k8s.md)，与这些早期组件结果分别记录。

2026-09-28 删除回收改造的当前证据位于 `out/ci/redis-delete-contract/`：真实 Redis storage suite 32 项通过，真实 Redis/mTLS control RPC suite 27 项通过，adxlet 普通测试 18 项通过，Coordinator 与 adxlet 严格 Clippy、格式和 diff 检查通过。覆盖删除主记录、10 分钟回执 TTL、同名更高 generation 重建、旧 generation 拒绝、旧版本 `capsule:*` / `environment:*` 清理，以及目录删除增量。
